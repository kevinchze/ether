package mediabrowser

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontend/kit/ids"
)

// One record per signed-in Findroid device: its person, the device's
// abilities and its playback choices, written at that device's signed-in
// questions and living as long as that sign-in. A deferred neighbour's
// address is the record's id plus the episode plus a keyed hash of what
// belongs to that episode alone (its version and asked track numbers);
// there is no list of addresses, and nothing per episode to replace or
// expire. Opening an address joins the episode already playing on that
// device or starts it, under the one deferred lock. Sign-out ends the
// record, and a read checks the sign-in fresh before it opens anything.

const deferredAddressPurpose = "ether-deferred-v1"

type deferredKey struct {
	viewer int64
	device string
}

type deferredRecord struct {
	id     string
	token  string // the sign-in credential, revalidated at every open
	viewer int64
	device frontend.Device
	plan   frontend.PlanRequest // abilities and choices; episode parts are reset at open
}

type deferredRecords struct {
	mu    sync.Mutex
	key   []byte
	byKey map[deferredKey]*deferredRecord
	byID  map[string]*deferredRecord
}

func newDeferredRecords() *deferredRecords {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		key = []byte(rand.Text())
	}
	return &deferredRecords{key: key, byKey: map[deferredKey]*deferredRecord{}, byID: map[string]*deferredRecord{}}
}

// update writes the record for a signed-in question. A different
// credential is a new sign-in: a new id, and old addresses die with it.
func (r *deferredRecords) update(viewer *frontend.Viewer, device frontend.Device, token string, plan frontend.PlanRequest) *deferredRecord {
	if r == nil || viewer == nil || device.ID == "" {
		return nil
	}
	plan.Viewer = nil
	r.mu.Lock()
	defer r.mu.Unlock()
	k := deferredKey{viewer: viewer.ID, device: device.ID}
	rec := r.byKey[k]
	if rec == nil {
		rec = &deferredRecord{id: rand.Text(), viewer: viewer.ID}
		r.byKey[k] = rec
		r.byID[rec.id] = rec
	} else if token != "" && rec.token != "" && rec.token != token {
		delete(r.byID, rec.id)
		rec.id = rand.Text()
		r.byID[rec.id] = rec
	}
	if token != "" {
		rec.token = token
	}
	rec.device = device
	rec.plan = plan
	return rec
}

func (r *deferredRecords) get(viewerID int64, deviceID string) *deferredRecord {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.byKey[deferredKey{viewer: viewerID, device: deviceID}]
}

func (r *deferredRecords) drop(viewerID int64, deviceID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := deferredKey{viewer: viewerID, device: deviceID}
	if rec := r.byKey[k]; rec != nil {
		delete(r.byID, rec.id)
		delete(r.byKey, k)
	}
}

func (r *deferredRecords) dropToken(token string) {
	if r == nil || token == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, rec := range r.byKey {
		if rec.token == token {
			delete(r.byID, rec.id)
			delete(r.byKey, k)
		}
	}
}

// deferredEpisode is what belongs to one episode in a deferred address.
type deferredEpisode struct {
	version         string
	audio, subtitle *int
}

func (e deferredEpisode) params() string {
	parts := []string{"a=", "s=", "v="}
	if e.audio != nil {
		parts[0] += strconv.Itoa(*e.audio)
	}
	if e.subtitle != nil {
		parts[1] += strconv.Itoa(*e.subtitle)
	}
	parts[2] += e.version
	return strings.Join(parts, "|")
}

func (r *deferredRecords) mac(rec *deferredRecord, item frontend.RatingKey, ep deferredEpisode) []byte {
	h := hmac.New(sha256.New, r.key)
	h.Write([]byte(deferredAddressPurpose + "|" + rec.id + "|" + ids.RatingKeyGUID(item) + "|" + ep.params()))
	return h.Sum(nil)[:16]
}

// address builds the mark an answer carries for one episode.
func (r *deferredRecords) address(rec *deferredRecord, item frontend.RatingKey, ep deferredEpisode) string {
	return rec.id + "." + hex.EncodeToString(r.mac(rec, item, ep))
}

// deferredQuery is the full query an answer's address carries.
func (r *deferredRecords) deferredQuery(rec *deferredRecord, item frontend.RatingKey, ep deferredEpisode) string {
	q := url.Values{deferredTokenParam: {r.address(rec, item, ep)}}
	if ep.version != "" {
		q.Set("v", ep.version)
	}
	if ep.audio != nil {
		q.Set("a", strconv.Itoa(*ep.audio))
	}
	if ep.subtitle != nil {
		q.Set("s", strconv.Itoa(*ep.subtitle))
	}
	return q.Encode()
}

// resolve finds the record a mark names for this episode and its
// per-episode choices. The hash is compared in constant time.
func (r *deferredRecords) resolve(mark string, item frontend.RatingKey, ep deferredEpisode) (*deferredRecord, bool) {
	if r == nil {
		return nil, false
	}
	id, sum, found := strings.Cut(mark, ".")
	if !found || id == "" {
		return nil, false
	}
	given, err := hex.DecodeString(sum)
	if err != nil {
		return nil, false
	}
	r.mu.Lock()
	rec := r.byID[id]
	r.mu.Unlock()
	if rec == nil {
		return nil, false
	}
	if subtle.ConstantTimeCompare(given, r.mac(rec, item, ep)) != 1 {
		return nil, false
	}
	return rec, true
}

// deferredEpisodeOf reads the per-episode choices an address carries,
// all of which the hash covers.
func deferredEpisodeOf(r *http.Request) deferredEpisode {
	q := r.URL.Query()
	ep := deferredEpisode{version: q.Get("v")}
	if v := q.Get("a"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			ep.audio = &n
		}
	}
	if v := q.Get("s"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			ep.subtitle = &n
		}
	}
	return ep
}

// openDeferredRecord opens one episode from a device record, or joins
// the session that device already has for it with the choices it
// started with. Rights are checked fresh: the sign-in is resolved
// again, never read from a stored copy of the person. The record's
// plan is used without its episode parts — version and tracks come
// from the address, and the position from the person's saved place.
func (i *instance) openDeferredRecord(r *http.Request, rec *deferredRecord, key frontend.RatingKey, ep deferredEpisode) (string, bool) {
	if rec == nil || i.host.Sessions == nil || i.host.Identity == nil {
		return "", false
	}
	viewer, err := i.host.Identity.Resolve(r.Context(), rec.token)
	if err != nil || viewer == nil || viewer.ID != rec.viewer {
		i.deferred.drop(rec.viewer, rec.device.ID)
		return "", false
	}
	device := rec.device
	if _, ok := i.authorizePlaybackItem(r, viewer, key); !ok {
		return "", false
	}
	access := frontend.SessionAccess{Viewer: viewer, Device: device, Protocol: i.protocol}
	i.anon.deferred.Lock()
	defer i.anon.deferred.Unlock()
	if sessions, err := i.host.Sessions.Sessions(r.Context(), access); err == nil {
		for _, session := range sessions {
			if session.Item == key && session.Device.ID == device.ID && session.MediaPath != "" {
				return session.MediaPath, true
			}
		}
	}
	request := rec.plan
	request.Item = key
	request.Viewer = viewer
	request.Device = device
	request.Version = ep.version
	request.ResolvedRelease, request.ListedRelease, request.ExpectedSourceETag, request.DetailSource = "", "", "", ""
	request.Intent.Estimate = false
	request.Intent.ViewerPlay = true
	request.Intent.Queued = false
	request.Intent.Position = 0
	request.Intent.StartOver = false
	request.Intent.ExactVersion, request.Intent.KeepVersion, request.Intent.AutoVersion, request.Intent.AllowVersionFallback = false, false, false, false
	request.Intent.AudioOrdinal, request.Intent.AudioSet = ep.audio, ep.audio != nil
	request.Intent.SubtitleOrdinal, request.Intent.SubtitleSet = ep.subtitle, ep.subtitle != nil
	plan, err := i.host.Sessions.Plan(frontend.WithPlaybackDelivery(r.Context()), request)
	if err != nil || plan.Estimated {
		return "", false
	}
	session, err := i.host.Sessions.Open(r.Context(), frontend.OpenRequest{Protocol: i.protocol, PlanID: plan.ID, Viewer: viewer, Device: device})
	if err != nil {
		return "", false
	}
	url, err := i.host.Sessions.StartStream(r.Context(), access, session.ID, frontend.StreamRequest{Format: frontend.StreamHLS, FullTimeline: true})
	if err != nil {
		_ = i.host.Sessions.Stop(r.Context(), access, session.ID)
		return "", false
	}
	i.rememberAnonymousSession(r, viewer, session.ID, key, "", device, ep.version, "", "", request)
	return url, true
}

// serveDeferredAddress serves a read at a deferred record address. An
// unknown mark is refused here and never falls back to anything else.
func (i *instance) serveDeferredAddress(w http.ResponseWriter, r *http.Request, key frontend.RatingKey, mark string, viewer *frontend.Viewer, device frontend.Device) bool {
	if i.deferred == nil {
		return false
	}
	ep := deferredEpisodeOf(r)
	rec, ok := i.deferred.resolve(mark, key, ep)
	if !ok {
		return false
	}
	if viewer != nil && (rec.viewer != viewer.ID || rec.device.ID != device.ID) {
		return false
	}
	url, opened := i.openDeferredRecord(r, rec, key, ep)
	if !opened {
		return false
	}
	return i.serveAliasVideoHLS(w, r, ids.RatingKeyGUID(key), url, true)
}
