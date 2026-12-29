package mediabrowser

import (
	"context"
	"crypto/rand"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontend/kit/caps"
	"github.com/braedonsaunders/ether/internal/frontend/kit/clientnet"
	"github.com/braedonsaunders/ether/internal/frontend/kit/ids"
	"github.com/braedonsaunders/ether/internal/frontend/kit/route"
)

// anonSessionTTL bounds how long a credential-less stream may ride a session
// opened through PlaybackInfo. It is deliberately short: the index exists to
// carry the window between PlaybackInfo and the client's first ranged GET of
// the direct file, not to keep an anonymous grant alive for a whole movie.
const anonSessionTTL = 3 * time.Minute

// anonSessionCap bounds the in-memory index so a burst of PlaybackInfo calls
// cannot grow it without limit. Entries are evicted oldest-first.
const anonSessionCap = 1024

// anonEntry records a playback session an authenticated viewer opened, so a
// following credential-less stream request from the same peer for the same
// item can be served as that viewer. The viewer is stored by value: the
// session already belongs to it, and holding a pointer would share mutable
// state across requests.
type anonEntry struct {
	sessionID string
	peerAddr  netip.Addr
	item      frontend.RatingKey
	channel   string
	version   string
	detailSrc string
	// sourceID is the MediaSource Id PlaybackInfo returned (an Auto switch
	// returns a release handle the client then names as mediaSourceId).
	sourceID string
	viewer   frontend.Viewer
	device   frontend.Device
	// plan is the PlaybackInfo plan request the session was opened from. A
	// session superseded by a later PlaybackInfo on the same device is
	// reopened from it when the client streams this item again.
	plan *frontend.PlanRequest
	// superseded is set once the same viewer and device opened a different
	// item from this peer. Findroid posts PlaybackInfo for every queued
	// episode before it reads the one it plays; the broker keeps one session
	// per device, so those later opens retire the playing title's session.
	superseded bool
	// served is when a stream was last served from this entry.
	served time.Time
	// servedHLS marks a served time earned by an HLS playlist or piece,
	// the reads that prove a converted title is the one playing.
	servedHLS bool
	// deferredToken is the unguessable mark a deferred neighbour's
	// answer carries in its address. It names this note alone — its
	// person, device and episode go with the entry, never in the
	// address — and it is carried onto the session the note opens.
	deferredToken string
	expires       time.Time
	seq           uint64
}

// anonIndex is a bounded, per-instance map from (peer, item) to the most
// recent session opened for that item from that peer.
type anonIndex struct {
	mu      sync.Mutex
	entries map[anonKey][]anonEntry
	seq     uint64
	// reopen serialises reopening superseded sessions, so the parallel
	// ranged GETs of one player open one session, not one each.
	reopen sync.Mutex
	// deferred serialises opening deferred Findroid neighbours. It is
	// its own lock: a slow Findroid plan must never hold another app's
	// reopen.
	deferred sync.Mutex
}

type anonKey struct {
	peer netip.Addr
	item frontend.RatingKey
}

func newAnonIndex() *anonIndex {
	return &anonIndex{entries: map[anonKey][]anonEntry{}}
}

// remember stores one session, replacing any earlier entry for the same peer
// and item so a superseded session never wins. The index is pruned first.
func (x *anonIndex) remember(e anonEntry) {
	if !e.peerAddr.IsValid() || (e.item == 0 && e.channel == "") {
		return
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	x.seq++
	e.seq = x.seq
	e.expires = now.Add(anonSessionTTL)
	key := anonKey{peer: e.peerAddr, item: e.item}
	for other, list := range x.entries {
		// A deferred queue entry opened nothing, so it retired nothing.
		if e.sessionID == "" || other.peer != e.peerAddr || other.item == e.item {
			continue
		}
		for idx := range list {
			if sameAnonDevice(list[idx], e) {
				list[idx].superseded = true
			}
		}
	}
	kept := x.entries[key][:0]
	for _, existing := range x.entries[key] {
		if existing.channel != e.channel || existing.version != e.version || existing.detailSrc != e.detailSrc {
			kept = append(kept, existing)
			continue
		}
		if !findroidEntry(existing) {
			// Every other app replaces as it always has, other people's
			// notes included.
			continue
		}
		if e.device.ID != "" && !sameAnonDevice(existing, e) {
			kept = append(kept, existing)
			continue
		}
		// Same viewer, device and source shape. For Findroid a deferred
		// note does not erase the session a kept address still names,
		// and a new session keeps the old one, marked retired, for that
		// address; lookup still wins for the newest. A session replaces
		// its own deferred note, and a deferred note replaces an older
		// one. Every other app replaces as it always has.
		if findroidEntry(existing) && e.sessionID == "" && existing.sessionID != "" {
			kept = append(kept, existing)
			continue
		}
		if findroidEntry(existing) && e.sessionID != "" && existing.sessionID != "" && existing.sessionID != e.sessionID {
			existing.superseded = true
			kept = append(kept, existing)
			continue
		}
	}
	x.entries[key] = append(kept, e)
	x.trimLocked()
}

// findroidEntry reports whether a note belongs to Findroid, the one app
// the HLS neighbour rule applies to.
func findroidEntry(e anonEntry) bool {
	return strings.EqualFold(strings.TrimSpace(e.device.Client), "Findroid")
}

func sameAnonDevice(a, b anonEntry) bool {
	return a.viewer.ID == b.viewer.ID && a.device.ID != "" && a.device.ID == b.device.ID
}

// touchDevice extends every window the viewer's device holds on this peer.
// An authenticated progress report proves the app is still playing from
// here, so a seek, a reconnect after a pause, or the next queued episode
// keeps streaming. Without reports the windows still lapse.
func (x *anonIndex) touchDevice(peer netip.Addr, viewerID int64, deviceID string) {
	if !peer.IsValid() || deviceID == "" {
		return
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	for key, list := range x.entries {
		if key.peer != peer {
			continue
		}
		for idx := range list {
			if list[idx].viewer.ID == viewerID && list[idx].device.ID == deviceID {
				list[idx].expires = now.Add(anonSessionTTL)
			}
		}
	}
}

// touch extends the window of the entry a stream was just served from.
func (x *anonIndex) touch(peer netip.Addr, item frontend.RatingKey, seq uint64) {
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	for idx, e := range x.entries[anonKey{peer: peer, item: item}] {
		if e.seq == seq && e.expires.After(now) {
			x.entries[anonKey{peer: peer, item: item}][idx].expires = now.Add(anonSessionTTL)
			x.entries[anonKey{peer: peer, item: item}][idx].served = now
		}
	}
}

// anonStreamingWindow is how recently a credential-less stream must have been
// served for its device to count as playing it.
const anonStreamingWindow = 30 * time.Second

// streamingOther reports whether the viewer's device on this peer is playing
// another item through a credential-less stream right now. A title read
// over HLS is not this: its neighbours go through deferHLSNeighbour.
func (x *anonIndex) streamingOther(peer netip.Addr, viewerID int64, deviceID string, item frontend.RatingKey) bool {
	e, ok := x.playingOther(peer, viewerID, deviceID, item)
	return ok && !e.servedHLS
}

// playingOther is the entry of the other item the device is reading now.
func (x *anonIndex) playingOther(peer netip.Addr, viewerID int64, deviceID string, item frontend.RatingKey) (anonEntry, bool) {
	if !peer.IsValid() || deviceID == "" {
		return anonEntry{}, false
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	for key, list := range x.entries {
		if key.peer != peer || key.item == item {
			continue
		}
		for _, e := range list {
			if e.viewer.ID == viewerID && e.device.ID == deviceID && !e.superseded && e.sessionID != "" && now.Sub(e.served) < anonStreamingWindow {
				return e, true
			}
		}
	}
	return anonEntry{}, false
}

// noteHLSRead records a successful read of a session's own HLS playlist or
// piece. The device belongs to what it reads: this, not a PlaybackInfo,
// is what makes a converted title the playing one.
func (x *anonIndex) noteHLSRead(peer netip.Addr, sessionID string) {
	if !peer.IsValid() || sessionID == "" {
		return
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	var playing *anonEntry
	for key, list := range x.entries {
		if key.peer != peer {
			continue
		}
		for idx := range list {
			if list[idx].sessionID == sessionID && !list[idx].superseded && findroidEntry(list[idx]) {
				list[idx].served = now
				list[idx].servedHLS = true
				list[idx].expires = now.Add(anonSessionTTL)
				playing = &list[idx]
			}
		}
	}
	if playing == nil {
		return
	}
	// Pieces arriving prove the play as progress reports do: the
	// device's other windows on this peer, its deferred neighbours
	// among them, last as long as the play does.
	for key, list := range x.entries {
		if key.peer != peer {
			continue
		}
		for idx := range list {
			if list[idx].viewer.ID == playing.viewer.ID && list[idx].device.ID == playing.device.ID {
				list[idx].expires = now.Add(anonSessionTTL)
			}
		}
	}
}

// forget drops a peer's windows for an item its viewer stopped, so a stopped
// title is never reopened by a credential-less request.
func (x *anonIndex) forget(peer netip.Addr, item frontend.RatingKey, viewerID int64, deviceID string) {
	if !peer.IsValid() || item == 0 {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	key := anonKey{peer: peer, item: item}
	kept := x.entries[key][:0]
	for _, e := range x.entries[key] {
		if e.viewer.ID == viewerID && e.device.ID == deviceID {
			continue
		}
		kept = append(kept, e)
	}
	if len(kept) == 0 {
		delete(x.entries, key)
	} else {
		x.entries[key] = kept
	}
}

// lookupFor returns the newest unexpired entry for one viewer and
// device on a peer and item: a home's shared outside address holds
// several people's notes for the same episode.
func (x *anonIndex) lookupFor(peer netip.Addr, item frontend.RatingKey, viewerID int64, deviceID string) (anonEntry, bool) {
	if !peer.IsValid() || item == 0 {
		return anonEntry{}, false
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	var best anonEntry
	found := false
	for _, e := range x.entries[anonKey{peer: peer, item: item}] {
		if e.viewer.ID != viewerID || e.device.ID != deviceID || !e.expires.After(now) {
			continue
		}
		if !found || e.seq > best.seq {
			best, found = e, true
		}
	}
	return best, found
}

// lookupToken finds the one note a deferred address's mark names.
func (x *anonIndex) lookupToken(token string) (anonEntry, bool) {
	if token == "" {
		return anonEntry{}, false
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	for _, list := range x.entries {
		for _, e := range list {
			if e.deferredToken == token && e.expires.After(now) {
				return e, true
			}
		}
	}
	return anonEntry{}, false
}

// lookup returns the newest unexpired entry for a peer and item.
func (x *anonIndex) lookup(peer netip.Addr, item frontend.RatingKey) (anonEntry, bool) {
	if !peer.IsValid() || item == 0 {
		return anonEntry{}, false
	}
	now := time.Now()
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(now)
	live := x.entries[anonKey{peer: peer, item: item}]
	var best anonEntry
	found := false
	for _, e := range live {
		if !e.expires.After(now) {
			continue
		}
		if !found || e.seq > best.seq {
			best, found = e, true
		}
	}
	return best, found
}

func (x *anonIndex) pruneLocked(now time.Time) {
	for key, list := range x.entries {
		kept := list[:0]
		for _, e := range list {
			if e.expires.After(now) {
				kept = append(kept, e)
			}
		}
		if len(kept) == 0 {
			delete(x.entries, key)
			continue
		}
		x.entries[key] = kept
	}
}

// trimLocked enforces the entry cap oldest-first.
func (x *anonIndex) trimLocked() {
	total := 0
	for _, list := range x.entries {
		total += len(list)
	}
	for total > anonSessionCap {
		var oldestKey anonKey
		oldestIdx, oldestSeq := -1, ^uint64(0)
		for key, list := range x.entries {
			for idx, e := range list {
				if e.seq < oldestSeq {
					oldestSeq, oldestKey, oldestIdx = e.seq, key, idx
				}
			}
		}
		if oldestIdx < 0 {
			return
		}
		list := x.entries[oldestKey]
		list = append(list[:oldestIdx], list[oldestIdx+1:]...)
		if len(list) == 0 {
			delete(x.entries, oldestKey)
		} else {
			x.entries[oldestKey] = list
		}
		total--
	}
}

// peerAddr returns the verified transport peer for a request, or an invalid
// address when the host cannot resolve one or the request arrived through an
// untrusted forwarder whose clients would share a single peer IP.
func (i *instance) peerAddr(r *http.Request) netip.Addr {
	if i.host.ClientIP == nil {
		return netip.Addr{}
	}
	ip, ok := i.host.ClientIP(r)
	if !ok {
		return netip.Addr{}
	}
	if untrustedForwardedPeer(r, ip) {
		return netip.Addr{}
	}
	return ip
}

// untrustedForwardedPeer reports whether r carries forwarding headers while
// ClientIP still resolved to the direct non-loopback peer, meaning a reverse
// proxy is not in TrustedProxyCIDRs and all callers behind it share one IP.
func untrustedForwardedPeer(r *http.Request, resolved netip.Addr) bool {
	if r == nil || !resolved.IsValid() || resolved.Unmap().IsLoopback() {
		return false
	}
	if len(r.Header.Values("X-Forwarded-For")) == 0 && len(r.Header.Values("Forwarded")) == 0 && len(r.Header.Values("X-Real-IP")) == 0 {
		return false
	}
	host := r.RemoteAddr
	if h, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		host = h
	}
	direct, err := netip.ParseAddr(strings.Trim(host, "[]"))
	return err == nil && direct.Unmap().WithZone("") == resolved.Unmap().WithZone("")
}

// rememberAnonymousSession records a session an authenticated viewer just
// opened so a following credential-less stream from the same peer and item
// can be served as that viewer. Only item streams are indexed: a live
// channel is opened and read through the LiveStreams endpoints, and a
// credential-less channel request has no session to match against.
func (i *instance) rememberAnonymousSession(r *http.Request, viewer *frontend.Viewer, sessionID string, item frontend.RatingKey, channel string, device frontend.Device, version, detailSrc, sourceID string, plan frontend.PlanRequest) {
	i.rememberAnonymousSessionMarked(r, viewer, sessionID, item, channel, device, version, detailSrc, sourceID, plan, "")
}

// rememberAnonymousSessionMarked files a session together with its
// deferred mark in one step, so no read can find the session without it.
func (i *instance) rememberAnonymousSessionMarked(r *http.Request, viewer *frontend.Viewer, sessionID string, item frontend.RatingKey, channel string, device frontend.Device, version, detailSrc, sourceID string, plan frontend.PlanRequest, token string) {
	if i.anon == nil || viewer == nil || sessionID == "" || item == 0 {
		return
	}
	peer := i.peerAddr(r)
	if !peer.IsValid() {
		return
	}
	plan.Viewer = nil
	i.anon.remember(anonEntry{
		sessionID: sessionID, peerAddr: peer, item: item, channel: channel,
		version: version, detailSrc: detailSrc, sourceID: sourceID, viewer: *viewer,
		device: device, plan: &plan, deferredToken: token,
	})
}

// deferQueuedPlayback reports whether a PlaybackInfo is a queue prefetch from
// a device that is playing another item through a credential-less stream
// (Findroid asks for the previous and next episode as it starts one). Opening
// it would retire the session that device is reading; it is answered from the
// plan alone, and its stream opens a session when the player reaches it.
func (i *instance) deferQueuedPlayback(r *http.Request, viewer *frontend.Viewer, device frontend.Device, item frontend.RatingKey) bool {
	if i.anon == nil || viewer == nil || item == 0 {
		return false
	}
	return i.anon.streamingOther(i.peerAddr(r), viewer.ID, device.ID, item)
}

// explicitBitrateChoice is the neighbour rule's own bitrate test: a
// per-request limit below the profile's own maximum as sent. It is not
// ExplicitMaxBitrate, which counts any limit the app sends on purpose.
func explicitBitrateChoice(body playbackRequest) bool {
	return body.RequestedMaxBitrate > 0 &&
		(body.ProfileMaxBitrate == 0 || body.RequestedMaxBitrate < body.ProfileMaxBitrate)
}

// plainNeighbourAsk reports whether a PlaybackInfo carries nothing a
// person picked: no session retry, no track index, no version, and no
// bitrate limit below the profile's own maximum. A queue built by the
// player asks plainly; a track or quality change does not.
func plainNeighbourAsk(r *http.Request, body playbackRequest, wireID, versionFromItem string) bool {
	if body.PlaySessionId != "" || body.LiveStreamId != "" || body.AudioStreamIndex != nil || body.SubtitleStreamIndex != nil || explicitBitrateChoice(body) || versionFromItem != "" {
		return false
	}
	for _, name := range []string{"AudioStreamIndex", "SubtitleStreamIndex", "PlaySessionId", "LiveStreamId"} {
		if values := route.Query(r.URL.Query(), name); len(values) != 0 {
			return false
		}
	}
	for _, source := range append([]string{body.MediaSourceId}, route.Query(r.URL.Query(), "MediaSourceId")...) {
		if source != "" && !strings.EqualFold(source, wireID) {
			return false
		}
	}
	return true
}

// deferHLSNeighbour reports whether this PlaybackInfo is a plain ask for
// the episode beside the converted one the device is reading now. Such
// an ask is answered from the plan alone, as a credential-less queue
// prefetch is; its first HLS read opens the session then.
func (i *instance) deferHLSNeighbour(r *http.Request, viewer *frontend.Viewer, device frontend.Device, item frontend.RatingKey) bool {
	if i.anon == nil || viewer == nil || item == 0 || i.host.Experience == nil {
		return false
	}
	playing, ok := i.anon.playingOther(i.peerAddr(r), viewer.ID, device.ID, item)
	if !ok || !playing.servedHLS {
		return false
	}
	current, ok := i.storedListTitle(r, viewer, playing.item)
	if !ok {
		return false
	}
	candidate, ok := i.storedListTitle(r, viewer, item)
	if !ok {
		return false
	}
	show := parentShowKey(current)
	if show == 0 || show != parentShowKey(candidate) || current.Type != frontend.TypeEpisode || candidate.Type != frontend.TypeEpisode {
		return false
	}
	page, err := i.host.Experience.Children(r.Context(), viewer, device, show,
		frontend.ItemQuery{Recursive: true, Types: []frontend.MediaType{frontend.TypeEpisode}, AdjacentTo: playing.item})
	if err != nil {
		return false
	}
	for _, neighbour := range page.Items {
		if neighbour.Key == item {
			return true
		}
	}
	return false
}

// deferredTokenParam is the query name carrying a deferred neighbour's
// mark in the address its answer names.
const deferredTokenParam = "etherDeferred"

// rememberQueuedPlayback records a deferred queue entry: no session yet, and
// the plan request its stream opens one from. It returns the note's mark
// for the address the answer carries.
func (i *instance) rememberQueuedPlayback(r *http.Request, viewer *frontend.Viewer, item frontend.RatingKey, device frontend.Device, version, detailSrc, sourceID string, plan frontend.PlanRequest) string {
	if i.anon == nil || viewer == nil || item == 0 {
		return ""
	}
	peer := i.peerAddr(r)
	if !peer.IsValid() {
		return ""
	}
	plan.Viewer = nil
	plan.Intent.Estimate = false
	// A second ask for the same pending episode keeps the first mark:
	// the player's queue may still hold the first address.
	token := ""
	if existing, ok := i.anon.lookupFor(peer, item, viewer.ID, device.ID); ok &&
		existing.sessionID == "" && existing.version == version && existing.detailSrc == detailSrc && existing.deferredToken != "" {
		token = existing.deferredToken
	} else {
		token = rand.Text()
	}
	i.anon.remember(anonEntry{
		peerAddr: peer, item: item, version: version, detailSrc: detailSrc, sourceID: sourceID,
		viewer: *viewer, device: device, plan: &plan, superseded: true, deferredToken: token,
	})
	return token
}

// noteAnonymousTimeline keeps a device's credential-less windows in step
// with its authenticated progress reports: reports extend them, and a stop
// ends the stopped item's window.
func (i *instance) noteAnonymousTimeline(r *http.Request, viewer *frontend.Viewer, device frontend.Device, item frontend.RatingKey, stopped bool) {
	if i.anon == nil || viewer == nil || device.ID == "" {
		return
	}
	peer := i.peerAddr(r)
	if stopped {
		i.anon.forget(peer, item, viewer.ID, device.ID)
		return
	}
	i.anon.touchDevice(peer, viewer.ID, device.ID)
}

// liveAnonymousSession reports the broker sessions visible to an entry and
// whether the entry's own session is among them.
func (i *instance) liveAnonymousSession(r *http.Request, entry anonEntry) (frontend.SessionAccess, []frontend.Session, bool) {
	viewer := entry.viewer
	access := frontend.SessionAccess{Viewer: &viewer, Device: entry.device, Protocol: i.protocol}
	if access.Device.ID == "" {
		return access, nil, false
	}
	sessions, err := i.host.Sessions.Sessions(r.Context(), access)
	if err != nil {
		return access, nil, false
	}
	for _, session := range sessions {
		if session.ID == entry.sessionID && session.Item == entry.item && session.Channel == entry.channel {
			return access, sessions, true
		}
	}
	return access, sessions, false
}

// reopenAnonymous replans and reopens a session that a later PlaybackInfo on
// the same device superseded, as the viewer that opened it. A stopped or
// expired session is never reopened: its entry is gone or not superseded.
func (i *instance) reopenAnonymous(r *http.Request, peer netip.Addr, key frontend.RatingKey) (anonEntry, frontend.SessionAccess, []frontend.Session, bool) {
	i.anon.reopen.Lock()
	defer i.anon.reopen.Unlock()
	entry, ok := i.anon.lookup(peer, key)
	if !ok {
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	// Another request of the same player may have reopened it meanwhile.
	if access, sessions, live := i.liveAnonymousSession(r, entry); live {
		return entry, access, sessions, true
	}
	if !entry.superseded || entry.plan == nil {
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	viewer := entry.viewer
	request := *entry.plan
	request.Viewer = &viewer
	request.Intent.ViewerPlay = r.Method == http.MethodGet
	ctx := r.Context()
	if request.Intent.ViewerPlay {
		ctx = frontend.WithPlaybackDelivery(ctx)
	}
	plan, err := i.host.Sessions.Plan(ctx, request)
	if err != nil || plan.Estimated {
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	session, err := i.host.Sessions.Open(r.Context(), frontend.OpenRequest{Protocol: i.protocol, PlanID: plan.ID, Viewer: &viewer, Device: entry.device})
	if err != nil {
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	// As PlaybackInfo does: the direct file is served, and the session
	// listed, only once its stream has started.
	access := frontend.SessionAccess{Viewer: &viewer, Device: entry.device, Protocol: i.protocol}
	if _, err := i.host.Sessions.StartStream(r.Context(), access, session.ID, frontend.StreamRequest{Format: frontend.StreamDirect, Position: request.Intent.Position}); err != nil {
		_ = frontend.StopAfterRequest(r.Context(), func(ctx context.Context) error {
			return i.host.Sessions.Stop(ctx, access, session.ID)
		})
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	if i.host.Log != nil {
		i.host.Log.Debug("reopened superseded credential-less stream", "item", key, "old", entry.sessionID, "session", session.ID)
	}
	i.rememberAnonymousSession(r, &viewer, session.ID, key, entry.channel, entry.device, entry.version, entry.detailSrc, entry.sourceID, request)
	entry, ok = i.anon.lookup(peer, key)
	if !ok || entry.sessionID != session.ID {
		return anonEntry{}, frontend.SessionAccess{}, nil, false
	}
	access, sessions, live := i.liveAnonymousSession(r, entry)
	return entry, access, sessions, live
}

// entryBySession finds a peer's entry by the session it was opened under.
func (x *anonIndex) entryBySession(peer netip.Addr, sessionID string) (anonEntry, bool) {
	if !peer.IsValid() || sessionID == "" {
		return anonEntry{}, false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	x.pruneLocked(time.Now())
	for key, list := range x.entries {
		if key.peer != peer {
			continue
		}
		for _, e := range list {
			if e.sessionID == sessionID {
				return e, true
			}
		}
	}
	return anonEntry{}, false
}

// openDeferredHLS opens a deferred neighbour at its first HLS read, or
// reopens one whose session a later open on the device retired. The ask
// is planned and opened then, as an ordinary play, so permission is
// checked as it stands at the read and the title left behind keeps its
// place. The reopen lock covers plan, open and note only; serving is
// the caller's, after it. The note takes the session id only once its
// stream has started, so a failed first read leaves the note as it was.
// A second first read finds that session live and is served from it.
// want, when given, is the note a by-session lookup already found: the
// reopen works on that person's and device's note, never on the newest
// note somebody else at the same address holds for the same episode.
func (i *instance) openDeferredHLS(r *http.Request, peer netip.Addr, key frontend.RatingKey, viewer *frontend.Viewer, device frontend.Device, want *anonEntry) (string, bool) {
	if i.anon == nil || i.host.Sessions == nil {
		return "", false
	}
	if want != nil && viewer != nil && (want.viewer.ID != viewer.ID || want.device.ID != device.ID) {
		return "", false
	}
	if want != nil && viewer == nil {
		stored := want.viewer
		viewer, device = &stored, want.device
	}
	selectEntry := func() (anonEntry, bool) {
		if want != nil {
			if entry, ok := i.anon.lookupFor(peer, key, want.viewer.ID, want.device.ID); ok {
				return entry, true
			}
			// The phone may have changed network since the answer: the
			// note is still filed at its old address.
			if want.peerAddr != peer {
				return i.anon.lookupFor(want.peerAddr, key, want.viewer.ID, want.device.ID)
			}
			return anonEntry{}, false
		}
		if viewer != nil {
			return i.anon.lookupFor(peer, key, viewer.ID, device.ID)
		}
		return i.anon.lookup(peer, key)
	}
	// Nothing here for any other app: the deferred lock is taken only
	// once the note is known to be Findroid's, and it is never the
	// shared reopen lock another app's direct reopen waits on.
	if peek, found := selectEntry(); !found || peek.plan == nil || peek.channel != "" || !findroidEntry(peek) {
		return "", false
	}
	i.anon.deferred.Lock()
	defer i.anon.deferred.Unlock()
	entry, ok := selectEntry()
	if !ok || entry.plan == nil || entry.channel != "" || !findroidEntry(entry) {
		return "", false
	}
	if viewer == nil {
		stored := entry.viewer
		viewer, device = &stored, entry.device
	}
	if entry.viewer.ID != viewer.ID || entry.device.ID == "" || entry.device.ID != device.ID {
		return "", false
	}
	if entry.sessionID != "" {
		if _, sessions, live := i.liveAnonymousSession(r, entry); live {
			for _, session := range sessions {
				if session.ID == entry.sessionID && session.MediaPath != "" {
					return session.MediaPath, true
				}
			}
			return "", false
		}
		if !entry.superseded {
			return "", false
		}
	}
	if _, ok := i.authorizePlaybackItem(r, viewer, key); !ok {
		return "", false
	}
	request := *entry.plan
	request.Viewer = viewer
	request.Device = device
	request.Intent.Estimate = false
	request.Intent.ViewerPlay = true
	request.Intent.Queued = false
	plan, err := i.host.Sessions.Plan(frontend.WithPlaybackDelivery(r.Context()), request)
	if err != nil || plan.Estimated {
		return "", false
	}
	session, err := i.host.Sessions.Open(r.Context(), frontend.OpenRequest{Protocol: i.protocol, PlanID: plan.ID, Viewer: viewer, Device: device})
	if err != nil {
		return "", false
	}
	access := frontend.SessionAccess{Viewer: viewer, Device: device, Protocol: i.protocol}
	url, err := i.host.Sessions.StartStream(r.Context(), access, session.ID, frontend.StreamRequest{Format: frontend.StreamHLS, Position: request.Intent.Position, FullTimeline: true})
	if err != nil {
		_ = i.host.Sessions.Stop(r.Context(), access, session.ID)
		return "", false
	}
	i.rememberAnonymousSessionMarked(r, viewer, session.ID, key, entry.channel, device, entry.version, entry.detailSrc, entry.sourceID, request, entry.deferredToken)
	if entry.peerAddr != peer {
		// Filed now under the reader's address; the old note goes.
		i.anon.forget(entry.peerAddr, key, viewer.ID, device.ID)
	}
	return url, true
}

// reopenDeferredHLS serves a deferred neighbour's first HLS read from
// the session openDeferredHLS opened for it.
func (i *instance) reopenDeferredHLS(w http.ResponseWriter, r *http.Request, peer netip.Addr, key frontend.RatingKey, viewer *frontend.Viewer, device frontend.Device) bool {
	url, ok := i.openDeferredHLS(r, peer, key, viewer, device, nil)
	if !ok {
		return false
	}
	return i.serveAliasVideoHLS(w, r, ids.RatingKeyGUID(key), url, true)
}

// reopenDeferredToken serves a first read at a deferred address's mark.
// The mark alone names the note: an unknown or expired mark is refused
// and never falls back to another note at the same address. With
// credentials, the signed-in person and device must be the note's own.
func (i *instance) reopenDeferredToken(w http.ResponseWriter, r *http.Request, key frontend.RatingKey, token string, viewer *frontend.Viewer, device frontend.Device) bool {
	if i.anon == nil {
		return false
	}
	entry, ok := i.anon.lookupToken(token)
	if !ok || entry.item != key || !findroidEntry(entry) {
		return false
	}
	url, opened := i.openDeferredHLS(r, i.peerAddr(r), key, viewer, device, &entry)
	if !opened {
		return false
	}
	return i.serveAliasVideoHLS(w, r, ids.RatingKeyGUID(key), url, true)
}

// reopenRetiredHLSMaster opens the episode a kept master address names
// when its session has been retired by a later open on the device.
// Findroid only: for every other app the retired address answers as it
// always has.
func (i *instance) reopenRetiredHLSMaster(r *http.Request, session string) (string, anonEntry, bool) {
	if i.anon == nil {
		return "", anonEntry{}, false
	}
	peer := i.peerAddr(r)
	entry, ok := i.anon.entryBySession(peer, session)
	if !ok || !entry.superseded || entry.plan == nil || !findroidEntry(entry) {
		return "", anonEntry{}, false
	}
	if _, _, live := i.liveAnonymousSession(r, entry); live {
		return "", anonEntry{}, false
	}
	mediaPath, opened := i.openDeferredHLS(r, peer, entry.item, nil, frontend.Device{}, &entry)
	return mediaPath, entry, opened
}

// serveAnonymousStream answers a credential-less stream alias by matching a
// session an authenticated viewer recently opened from the same peer for the
// same item. It reports whether it wrote a response; the caller keeps the
// 401 when it did not.
func (i *instance) serveAnonymousStream(w http.ResponseWriter, r *http.Request, name string) bool {
	if i.host.Sessions == nil || i.anon == nil {
		return false
	}
	key, err := ids.ParseRatingKeyGUID(r.PathValue("id"))
	if err != nil {
		return false
	}
	format := frontend.StreamDirect
	switch {
	case r.PathValue("rendition") != "":
		format = frontend.StreamHLS
	case name == "stream", strings.HasPrefix(name, "stream."), name == "universal":
	case name == "master.m3u8", name == "main.m3u8":
		format = frontend.StreamHLS
	default:
		return false
	}
	if tokens := route.Query(r.URL.Query(), deferredTokenParam); len(tokens) > 0 {
		if format != frontend.StreamHLS || r.Method != http.MethodGet || len(tokens) != 1 {
			return false
		}
		return i.reopenDeferredToken(w, r, key, tokens[0], nil, frontend.Device{})
	}
	peer := i.peerAddr(r)
	entry, ok := i.anon.lookup(peer, key)
	if !ok {
		return false
	}
	if r.PathValue("rendition") != "" {
		if ids := route.Query(r.URL.Query(), "PlaySessionId"); len(ids) > 0 && (len(ids) != 1 || ids[0] != entry.sessionID) {
			return false
		}
	}
	// A mediaSourceId/version handle given on the anonymous URL must be the
	// one the session was opened for; nothing else is served.
	if sourceIDs := route.Query(r.URL.Query(), "MediaSourceId"); len(sourceIDs) > 1 {
		return false
	} else if len(sourceIDs) == 1 && sourceIDs[0] != "" && !sameItemID(sourceIDs[0], key) {
		if sourceIDs[0] != entry.sourceID && !sameVersionHandle(sourceIDs[0], entry.version) && !sameVersionHandle(sourceIDs[0], entry.detailSrc) {
			return false
		}
	}
	if format == frontend.StreamHLS && (entry.sessionID == "" || entry.superseded) && r.Method == http.MethodGet &&
		findroidEntry(entry) && entry.plan != nil {
		// A Findroid note whose open failed is final for this read: no
		// second plan and open through the direct-file path. The note
		// itself is unchanged, so the next read can try again. Every
		// other app takes its original path below untouched.
		return i.reopenDeferredHLS(w, r, peer, key, nil, frontend.Device{})
	}
	access, sessions, found := i.liveAnonymousSession(r, entry)
	if !found {
		if !entry.superseded || r.PathValue("rendition") != "" {
			return false
		}
		if entry, access, sessions, found = i.reopenAnonymous(r, peer, key); !found {
			return false
		}
	}
	r = r.WithContext(context.WithValue(r.Context(), verifiedDeviceKey{}, entry.device))
	i.anon.touch(peer, key, entry.seq)
	viewer := entry.viewer
	if _, ok := i.authorizePlaybackItem(r, &viewer, key); !ok {
		http.NotFound(w, r)
		return true
	}
	versionScope, err := i.versionScope(r, &viewer)
	if err != nil {
		return false
	}
	i.serveAliasSession(w, r, access, sessions, entry.sessionID, versionScope, entry.version, entry.detailSrc, format, false)
	return true
}

// serveAliasSession serves one already-verified broker session: a direct file
// from its scoped media path, or an HLS start. The version/detail handles are
// re-checked against the session so a forged handle can never select it.
func (i *instance) serveAliasSession(w http.ResponseWriter, r *http.Request, access frontend.SessionAccess, sessions []frontend.Session, sessionID string, versionScope frontend.VersionScope, version, detailSource string, format frontend.StreamFormat, explicitSession bool) {
	reqStarted := time.Now()
	if i.answeredByOwner(w, r, sessionID) {
		return
	}
	if version != "" && i.host.VersionHandles != nil && i.host.VersionHandles.MatchSession(i.identityContext(r), versionScope, version, sessionID) != nil {
		http.NotFound(w, r)
		return
	}
	if detailSource != "" {
		planner, ok := i.host.Sessions.(frontend.DetailPlanner)
		if !ok || planner.MatchDetailSession(i.identityContext(r), versionScope, detailSource, sessionID) != nil {
			http.NotFound(w, r)
			return
		}
	}
	serveMedia := func(mediaPath string) {
		req := r.Clone(r.Context())
		u := *req.URL
		u.Path = mediaPath
		u.RawPath = ""
		req.URL = &u
		i.serveSessionMedia(w, req)
	}
	if resource := hlsRenditionResource(r); resource != "" {
		for _, session := range sessions {
			if session.ID == sessionID && strings.HasPrefix(session.MediaPath, "/sessions/media/") {
				if dir, ok := strings.CutSuffix(session.MediaPath, "/master.m3u8"); ok {
					serveMedia(dir + "/" + resource)
					return
				}
			}
		}
		http.NotFound(w, r)
		return
	}
	query := r.URL.Query()
	explicitSize := caps.ExplicitVideoSizeLimit(query, format == frontend.StreamHLS)
	var streamWidth, streamHeight int
	if format == frontend.StreamDirect && explicitSize && strings.HasPrefix(strings.ToLower(r.URL.Path), "/videos/") {
		streamWidth, streamHeight = caps.VideoSizeLimits(query)
	}
	requestedSize := streamWidth > 0 || streamHeight > 0
	adaptiveHLS := queryBool(r, "EnableAdaptiveBitrateStreaming", false)
	jellyfinStatic := i.protocol == "jellyfin" && queryBool(r, "Static", false)
	// Infuse's HLS offer uses a scoped master URL. Its Static file alias
	// requests the original, even when PlaySessionId names an HLS session.
	if format == frontend.StreamDirect && !requestedSize {
		for _, session := range sessions {
			if session.ID != sessionID {
				continue
			}
			if jellyfinStatic && strings.EqualFold(session.Device.Client, "Findroid") && strings.HasPrefix(session.MediaPath, "/sessions/media/") &&
				strings.HasSuffix(session.MediaPath, "/master.m3u8") && !strings.ContainsAny(session.MediaPath, "\r\n?#") {
				url := clientnet.RedirectPath(requestRedirectPrefix(r, i.host.Origin), "", videoHLSURL(videoHLSItem(session.Item, session.Channel), session.MediaPath))
				http.Redirect(w, r, url, http.StatusTemporaryRedirect)
				return
			}
			progressiveVideo := jellyfinStatic && !infuseVideoClient(i.protocol, session.Device.Client) &&
				strings.HasPrefix(session.MediaPath, "/sessions/media/") && strings.HasSuffix(session.MediaPath, "/stream.mp4") &&
				!strings.ContainsAny(session.MediaPath, "\r\n?#")
			if !directFilePath(session.MediaPath) && !progressiveVideo {
				continue
			}
			serveMedia(session.MediaPath)
			return
		}
	} else if format == frontend.StreamHLS {
		for _, session := range sessions {
			if session.ID != sessionID || !strings.HasPrefix(session.MediaPath, "/sessions/media/") || !strings.HasSuffix(session.MediaPath, "/master.m3u8") || strings.ContainsAny(session.MediaPath, "\r\n") {
				continue
			}
			if adaptiveHLS && session.Channel == "" && (session.Media == nil || session.Media.Video() != nil) {
				hs, _ := i.host.Sessions.TranscodeFor(r.Context(), sessionID)
				negotiated, ok := hs.(frontend.AdaptiveHLSSession)
				if !ok || negotiated.AdaptiveRungs() == nil {
					break
				}
			}
			if i.serveAliasVideoHLS(w, r, videoHLSItem(session.Item, session.Channel), session.MediaPath, session.Channel == "") {
				return
			}
			url := clientnet.RedirectPath(requestRedirectPrefix(r, i.host.Origin), "", videoHLSURL(videoHLSItem(session.Item, session.Channel), session.MediaPath))
			http.Redirect(w, r, url, http.StatusTemporaryRedirect)
			return
		}
	}
	fullTimeline := format == frontend.StreamHLS
	if fullTimeline {
		streamWidth, streamHeight = caps.VideoSizeLimits(query)
	}
	startStreamStarted := time.Now()
	url, err := i.host.Sessions.StartStream(r.Context(), access, sessionID, frontend.StreamRequest{
		Format: format, FullTimeline: fullTimeline, AdaptiveHLS: adaptiveHLS,
		StreamMaxWidth: streamWidth, StreamMaxHeight: streamHeight, StreamSizeHint: !explicitSize,
	})
	if err != nil {
		abortCanceledStream(r)
		streamError(i.protocol, w, err, r.Header.Get("Accept-Language"))
		return
	}
	startStreamDur := time.Since(startStreamStarted)
	if i.host.Log != nil {
		i.host.Log.Info("mediabrowser start stream timing",
			"frontend", i.protocol,
			"session", sessionID,
			"format", string(format),
			"start_hls_ms", startStreamDur.Milliseconds(),
			"total_ms", time.Since(reqStarted).Milliseconds(),
		)
	}
	if !strings.HasPrefix(url, "/sessions/media/") || strings.ContainsAny(url, "\r\n") {
		http.Error(w, "Unavailable", 503)
		return
	}
	if format == frontend.StreamDirect && (requestedSize || !explicitSession && directFilePath(url)) {
		serveMedia(url)
		return
	}
	if format == frontend.StreamHLS {
		for _, session := range sessions {
			if session.ID == sessionID {
				item := videoHLSItem(session.Item, session.Channel)
				if i.serveAliasVideoHLS(w, r, item, url, session.Channel == "") {
					return
				}
				url = videoHLSURL(item, url)
				break
			}
		}
	}
	url = clientnet.RedirectPath(requestRedirectPrefix(r, i.host.Origin), "", url)
	http.Redirect(w, r, url, http.StatusTemporaryRedirect)
}

// sameItemID reports whether a mediaSourceId names the item itself, in
// either GUID form: the Jellyfin Kotlin SDK (Findroid) puts the dashed form
// in the path and the bare form in mediaSourceId.
func sameItemID(sourceID string, key frontend.RatingKey) bool {
	parsed, err := ids.ParseRatingKeyGUID(sourceID)
	return err == nil && parsed == key
}
