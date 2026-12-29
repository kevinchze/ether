package mediabrowser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontend/frontendtest"
	"github.com/braedonsaunders/ether/internal/frontend/kit/ids"
)

type neighbourStage struct {
	inst     frontend.Instance
	episodes []frontend.Title
	auth     string
	opened   *int
	live     *[]frontend.Session
	intents  *[]frontend.PlayIntent

	currentAnswer neighbourAnswer
	failStarts    *int
	blockSession  *string
	blockEntered  chan struct{}
	blockRelease  chan struct{}

	mu           *sync.Mutex
	protocol     string
	peer         string
	plans        *int
	sessionsSeen chan struct{}
	holdPlan     *frontend.RatingKey
	planEntered  chan struct{}
	planRelease  chan struct{}
}

// as returns the same stage speaking as another person and device.
func (s *neighbourStage) as(client, deviceID, token string) *neighbourStage {
	other := *s
	other.auth = `MediaBrowser Client="` + client + `", Device="Phone", DeviceId="` + deviceID + `", Version="1.2.0", Token="` + token + `"`
	other.currentAnswer = neighbourAnswer{}
	return &other
}

func (s *neighbourStage) peerIP() string {
	if s.peer == "" {
		return "192.0.2.1"
	}
	return s.peer
}

func (s *neighbourStage) liveSessions() []frontend.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(*s.live)
}

type neighbourAnswer struct {
	code          int
	PlaySessionID string `json:"PlaySessionId"`
	MediaSources  []struct {
		Path                   string
		Protocol               string
		TranscodingUrl         string
		TranscodingSubProtocol string
		SupportsTranscoding    bool
	} `json:"MediaSources"`
}

func setupNeighbourStage(t *testing.T, client string) *neighbourStage {
	t.Helper()
	return setupNeighbourStageProto(t, client, "jellyfin", "phone", "grant-a")
}

func setupNeighbourStageProto(t *testing.T, client, protocol, deviceID, token string) *neighbourStage {
	t.Helper()
	show := core.ShowKey(42)
	episodes := []frontend.Title{
		{Key: core.EpisodeKey(42, 1, 1), Type: core.TypeEpisode, Title: "One", ShowKey: show, Season: 1, Episode: 1},
		{Key: core.EpisodeKey(42, 1, 2), Type: core.TypeEpisode, Title: "Two", ShowKey: show, Season: 1, Episode: 2},
		{Key: core.EpisodeKey(42, 1, 3), Type: core.TypeEpisode, Title: "Three", ShowKey: show, Season: 1, Episode: 3},
	}
	byKey := map[frontend.RatingKey]frontend.Title{}
	for _, ep := range episodes {
		byKey[ep.Key] = ep
	}
	exp := frontendtest.Experience{
		ItemFunc: func(_ context.Context, req frontend.ItemRequest) (frontend.ItemDetail, error) {
			title, ok := byKey[req.Key]
			if !ok {
				return frontend.ItemDetail{}, frontend.ErrNotFound
			}
			return frontend.ItemDetail{Title: title}, nil
		},
		ChildrenFunc: func(_ context.Context, _ *frontend.Viewer, _ frontend.Device, parent frontend.RatingKey, q frontend.ItemQuery) (frontend.Page, error) {
			if parent != show {
				return frontend.Page{}, frontend.ErrNotFound
			}
			if q.AdjacentTo == 0 {
				return frontend.Page{Items: episodes, Total: len(episodes)}, nil
			}
			for n, ep := range episodes {
				if ep.Key != q.AdjacentTo {
					continue
				}
				from, to := max(0, n-1), min(len(episodes), n+2)
				return frontend.Page{Items: episodes[from:to], Total: to - from}, nil
			}
			return frontend.Page{}, frontend.ErrNotFound
		},
	}
	var mu sync.Mutex
	var live []frontend.Session
	var intents []frontend.PlayIntent
	planItems := map[string]frontend.RatingKey{}
	opened := 0
	plans := 0
	failStarts := 0
	blockSession := ""
	blockEntered := make(chan struct{}, 1)
	blockRelease := make(chan struct{})
	blocked := false
	sessionsSeen := make(chan struct{}, 100)
	var holdPlan frontend.RatingKey
	planEntered := make(chan struct{}, 1)
	planRelease := make(chan struct{})
	planHeld := false
	broker := frontendtest.Sessions{
		PlanFunc: func(_ context.Context, req frontend.PlanRequest) (frontend.PlayPlan, error) {
			mu.Lock()
			plans++
			id := "plan-" + ids.RatingKeyGUID(req.Item)
			planItems[id] = req.Item
			intents = append(intents, req.Intent)
			hold := holdPlan != 0 && req.Item == holdPlan && !planHeld
			if hold {
				planHeld = true
			}
			mu.Unlock()
			if hold {
				planEntered <- struct{}{}
				<-planRelease
			}
			return frontend.PlayPlan{
				ID: id, HLS: true, Transcoding: true, Estimated: req.Intent.Estimate,
				Decision: frontend.Decision{Kind: "transcode"},
				Media: frontend.MediaInfo{Container: "mkv", Duration: 40 * time.Minute, Streams: []frontend.StreamInfo{
					{Type: "video", Codec: "h264", Width: 1920, Height: 1080},
					{Type: "audio", Codec: "aac", Index: 1, Channels: 2},
				}},
			}, nil
		},
		OpenFunc: func(_ context.Context, req frontend.OpenRequest) (frontend.Session, error) {
			mu.Lock()
			defer mu.Unlock()
			opened++
			id := fmt.Sprintf("session-%d", opened)
			// One session per device, as the broker keeps it: an open
			// retires what that device had before, nobody else's.
			live = slices.DeleteFunc(live, func(s frontend.Session) bool { return s.Device.ID == req.Device.ID })
			session := frontend.Session{ID: id, Item: planItems[req.PlanID], Protocol: frontend.Protocol(protocol), ViewerID: req.Viewer.ID, Device: req.Device, MediaPath: "/sessions/media/" + id + "/scoped/master.m3u8"}
			live = append(live, session)
			return session, nil
		},
		SessionsFunc: func(context.Context, frontend.SessionAccess) ([]frontend.Session, error) {
			mu.Lock()
			out := slices.Clone(live)
			mu.Unlock()
			select {
			case sessionsSeen <- struct{}{}:
			default:
			}
			return out, nil
		},
		StartStreamFunc: func(_ context.Context, _ frontend.SessionAccess, id string, req frontend.StreamRequest) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			if failStarts > 0 {
				failStarts--
				return "", errors.New("stream start failed")
			}
			if req.Format == frontend.StreamDirect {
				return "/sessions/media/" + id + "/scoped/file", nil
			}
			return "/sessions/media/" + id + "/scoped/master.m3u8", nil
		},
		StopFunc: func(_ context.Context, _ frontend.SessionAccess, id string) error {
			mu.Lock()
			defer mu.Unlock()
			live = slices.DeleteFunc(live, func(s frontend.Session) bool { return s.ID == id })
			return nil
		},
		ServeMediaFunc: func(w http.ResponseWriter, r *http.Request) {
			parts := strings.Split(r.URL.Path, "/")
			mu.Lock()
			serving := len(parts) >= 4 && slices.ContainsFunc(live, func(s frontend.Session) bool { return s.ID == parts[3] })
			block := serving && blockSession != "" && parts[3] == blockSession && !blocked
			if block {
				blocked = true
			}
			mu.Unlock()
			if !serving {
				http.NotFound(w, r) // a retired session answers nothing
				return
			}
			if block {
				blockEntered <- struct{}{}
				<-blockRelease
			}
			switch {
			case strings.HasSuffix(r.URL.Path, "master.m3u8"):
				_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=400000\nbase/index.m3u8\n"))
			case strings.HasSuffix(r.URL.Path, "index.m3u8"):
				_, _ = w.Write([]byte("#EXTM3U\n#EXTINF:4,\n0.ts\n#EXTINF:4,\n1.ts\n#EXT-X-ENDLIST\n"))
			default:
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write([]byte("piece"))
			}
		},
	}
	host := frontend.Host{
		Identity: frontendtest.Identity{ResolveFunc: func(_ context.Context, credential string) (*frontend.Viewer, error) {
			if credential == "grant-b" {
				return &frontend.Viewer{ID: 2}, nil
			}
			return &frontend.Viewer{ID: 1}, nil
		}, RevokeFunc: func(context.Context, string) error { return nil }},
		Sessions: broker, Capabilities: frontendtest.Capabilities{}, Experience: exp, ClientIP: anonClientIP,
		SurfaceURL: func(context.Context, *http.Request) (string, error) { return "https://ether.example/" + protocol, nil },
	}
	var inst frontend.Instance
	var err error
	if protocol == "emby" {
		inst, err = (Emby{MachineID: "test"}).Mount(context.Background(), host)
	} else {
		inst, err = (Jellyfin{MachineID: "test"}).Mount(context.Background(), host)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Close(context.Background()) })
	return &neighbourStage{
		inst: inst, episodes: episodes, opened: &opened, live: &live, intents: &intents,
		failStarts: &failStarts, blockSession: &blockSession, blockEntered: blockEntered, blockRelease: blockRelease,
		mu: &mu, protocol: protocol, plans: &plans, sessionsSeen: sessionsSeen,
		holdPlan: &holdPlan, planEntered: planEntered, planRelease: planRelease,
		auth: `MediaBrowser Client="` + client + `", Device="Phone", DeviceId="` + deviceID + `", Version="1.2.0", Token="` + token + `"`,
	}
}

func (s *neighbourStage) playbackInfo(t *testing.T, key frontend.RatingKey) neighbourAnswer {
	t.Helper()
	body := `{"IsPlayback":true,"MaxStreamingBitrate":100000000,"DeviceProfile":{"Name":"Direct play all","MaxStreamingBitrate":40000000,"DirectPlayProfiles":[],"TranscodingProfiles":[]}}`
	r := httptest.NewRequest("POST", "/"+s.protocol+"/Items/"+ids.RatingKeyGUID(key)+"/PlaybackInfo", strings.NewReader(body))
	r.Header.Set("Authorization", s.auth)
	r.Header.Set("X-Test-IP", s.peerIP())
	w := httptest.NewRecorder()
	s.inst.Handler().ServeHTTP(w, r)
	var answer neighbourAnswer
	answer.code = w.Code
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatalf("PlaybackInfo answer %d: %v: %s", w.Code, err, w.Body.String())
	}
	return answer
}

func (s *neighbourStage) get(t *testing.T, path string, withAuth bool) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest("GET", path, nil)
	if withAuth {
		r.Header.Set("Authorization", s.auth)
	}
	r.Header.Set("X-Test-IP", s.peerIP())
	w := httptest.NewRecorder()
	s.inst.Handler().ServeHTTP(w, r)
	return w
}

// answerPath is the address the answer itself names, and nothing else:
// Findroid reads Path for an HTTP source.
func answerPath(t *testing.T, answer neighbourAnswer) string {
	t.Helper()
	if len(answer.MediaSources) != 1 {
		t.Fatalf("answer sources = %+v", answer.MediaSources)
	}
	source := answer.MediaSources[0]
	if source.Path != "" {
		parsed, err := url.Parse(source.Path)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.RawQuery != "" {
			return parsed.EscapedPath() + "?" + parsed.RawQuery
		}
		return parsed.EscapedPath()
	}
	return "/jellyfin" + source.TranscodingUrl
}

// readPiece follows a playlist body to its first piece and reads it.
func (s *neighbourStage) readPiece(t *testing.T, body, itemID string, withAuth bool) {
	t.Helper()
	next := ""
	for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
		if line != "" && !strings.HasPrefix(line, "#") {
			next = line
		}
	}
	if next == "" {
		t.Fatalf("no reference in playlist %q", body)
	}
	path := next
	if strings.HasPrefix(next, "http") {
		parsed, err := url.Parse(next)
		if err != nil {
			t.Fatal(err)
		}
		path = parsed.EscapedPath()
	} else if !strings.HasPrefix(next, "/") {
		path = "/" + s.protocol + "/Videos/" + itemID + "/" + next
	}
	w := s.get(t, path, withAuth)
	if strings.Contains(next, ".m3u8") {
		if w.Code != 200 {
			t.Fatalf("media playlist = %d: %s", w.Code, w.Body.String())
		}
		s.readPiece(t, w.Body.String(), itemID, withAuth)
		return
	}
	if w.Code != http.StatusPartialContent || w.Body.String() != "piece" {
		t.Fatalf("piece = %d %q", w.Code, w.Body.String())
	}
}

func (s *neighbourStage) playCurrent(t *testing.T) (current frontend.RatingKey) {
	t.Helper()
	current = s.episodes[1].Key
	s.currentAnswer = s.playbackInfo(t, current)
	id := s.currentAnswer.PlaySessionID
	if s.currentAnswer.code != 200 || id == "" {
		t.Fatalf("play current episode: %+v", s.currentAnswer)
	}
	if w := s.get(t, "/"+s.protocol+"/Videos/"+ids.RatingKeyGUID(current)+"/master.m3u8?PlaySessionId="+id, true); w.Code != 200 {
		t.Fatalf("current playlist = %d: %s", w.Code, w.Body.String())
	}
	if w := s.get(t, "/sessions/media/"+id+"/scoped/base/0.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("current piece = %d", w.Code)
	}
	return current
}

// D6, as a person sees it: a converted (HLS) episode is playing in
// Findroid; about ten seconds in the player asks PlaybackInfo for the
// previous and next episode to build its queue, and the playing
// episode stops with "Source error". Films, with no neighbours, go on.
// The neighbours must not retire the session being read; one of them
// opens only when the player actually reads the address its answer
// carried.
func TestConvertedEpisodeNeighboursDoNotStopIt(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	current := s.playCurrent(t)
	previous, next := s.episodes[0].Key, s.episodes[2].Key

	answers := map[frontend.RatingKey]neighbourAnswer{}
	for _, neighbour := range []frontend.RatingKey{previous, next} {
		answer := s.playbackInfo(t, neighbour)
		answers[neighbour] = answer
		if answer.code != 200 || answer.PlaySessionID != "" {
			t.Fatalf("neighbour ask = %+v; want no session opened", answer)
		}
		if len(answer.MediaSources) != 1 {
			t.Fatalf("neighbour answer sources = %+v", answer.MediaSources)
		}
		source := answer.MediaSources[0]
		if !strings.Contains(source.TranscodingUrl, "/master.m3u8?etherDeferred=") || source.TranscodingSubProtocol != "hls" || !source.SupportsTranscoding ||
			source.Protocol != "Http" || !strings.Contains(source.Path, "/master.m3u8?etherDeferred=") || strings.Contains(source.Path, "/sessions/lazy/") {
			t.Fatalf("neighbour answer names no HLS address: %+v", source)
		}
	}
	if *s.opened != 1 {
		t.Fatalf("neighbour asks opened %d sessions, want still 1", *s.opened)
	}
	if w := s.get(t, "/sessions/media/session-1/scoped/base/1.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("current piece after neighbour asks = %d, want it still playing", w.Code)
	}

	// Next, read at the address its answer carried, with credentials.
	nextID := ids.RatingKeyGUID(next)
	w := s.get(t, answerPath(t, answers[next]), true)
	if w.Code != 200 {
		t.Fatalf("next at its answer's address = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), nextID, true)
	if *s.opened != 2 || len(*s.live) != 1 || (*s.live)[0].Item != next {
		t.Fatalf("after next: opened=%d live=%v", *s.opened, *s.live)
	}
	if last := (*s.intents)[len(*s.intents)-1]; last.Queued || last.Estimate || !last.ViewerPlay {
		t.Fatalf("the read that opens next must be an ordinary play, intent=%+v", last)
	}

	// The first episode's late stop report must not end the new one.
	stop := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/jellyfin/Sessions/Playing/Stopped",
		strings.NewReader(`{"ItemId":"`+ids.RatingKeyGUID(current)+`","PlaySessionId":"session-1","PositionTicks":6000000000}`))
	r.Header.Set("Authorization", s.auth)
	r.Header.Set("X-Test-IP", "192.0.2.1")
	s.inst.Handler().ServeHTTP(stop, r)
	if len(*s.live) != 1 || (*s.live)[0].Item != next {
		t.Fatalf("old stop report ended the new episode: live=%v", *s.live)
	}
	if w := s.get(t, "/sessions/media/session-2/scoped/base/1.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("next piece after old stop report = %d", w.Code)
	}

	// Previous, at its answer's address, without credentials.
	prevID := ids.RatingKeyGUID(previous)
	w = s.get(t, answerPath(t, answers[previous]), false)
	if w.Code != 200 {
		t.Fatalf("previous at its answer's address without credentials = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), prevID, false)
	if *s.opened != 3 || len(*s.live) != 1 || (*s.live)[0].Item != previous {
		t.Fatalf("after previous: opened=%d live=%v", *s.opened, *s.live)
	}
}

// A first read whose stream start fails leaves the note as it was: the
// same address opens on a second read.
func TestDeferredHLSFirstStartFailureRetriesSameAddress(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	answer := s.playbackInfo(t, next)
	if answer.PlaySessionID != "" {
		t.Fatalf("neighbour ask opened %+v", answer)
	}
	address := answerPath(t, answer)
	*s.failStarts = 1
	if w := s.get(t, address, true); w.Code == 200 {
		t.Fatalf("first read with a failed start = 200, want an error")
	}
	w := s.get(t, address, true)
	if w.Code != 200 {
		t.Fatalf("second read of the same address = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(next), true)
	if len(*s.live) != 1 || (*s.live)[0].Item != next {
		t.Fatalf("after retry live = %v", *s.live)
	}
}

// Two first reads of the same address at once both get the session the
// first one opened. The first read's plan is held until the second has
// also looked and seen no session, so both really race the open.
func TestDeferredHLSConcurrentFirstReadsShareSession(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	address := answerPath(t, s.playbackInfo(t, next))
	*s.holdPlan = next
	codes := make(chan int, 2)
	go func() { codes <- s.get(t, address, true).Code }()
	select {
	case <-s.planEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("the first read never reached its plan")
	}
	for len(s.sessionsSeen) > 0 {
		<-s.sessionsSeen
	}
	go func() { codes <- s.get(t, address, true).Code }()
	select {
	case <-s.sessionsSeen:
	case <-time.After(10 * time.Second):
		t.Fatal("the second read never looked for a session")
	}
	close(s.planRelease)
	for range 2 {
		select {
		case code := <-codes:
			if code != 200 {
				t.Fatalf("concurrent first read = %d, want 200 for both", code)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent first reads did not finish")
		}
	}
	s.mu.Lock()
	opened := *s.opened
	s.mu.Unlock()
	if opened != 2 {
		t.Fatalf("concurrent first reads opened %d sessions, want current plus one", opened)
	}
}

// Serving one reopened neighbour slowly must not hold another reopen:
// the lock covers plan, open and note, not the answer's delivery.
func TestDeferredHLSServeDoesNotBlockOtherReopen(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	previousAnswer := s.playbackInfo(t, s.episodes[0].Key)
	nextAnswer := s.playbackInfo(t, s.episodes[2].Key)
	*s.blockSession = "session-2"
	first := make(chan int, 1)
	go func() { first <- s.get(t, answerPath(t, nextAnswer), true).Code }()
	select {
	case <-s.blockEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("the blocked serve never started")
	}
	other := make(chan int, 1)
	go func() { other <- s.get(t, answerPath(t, previousAnswer), true).Code }()
	select {
	case code := <-other:
		if code != 200 {
			t.Fatalf("other reopen while one serves = %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("another reopen waited on a slow serve")
	}
	close(s.blockRelease)
	if code := <-first; code != 200 {
		t.Fatalf("blocked serve = %d", code)
	}
}

// Next to episode 3, then Previous back to episode 2 at the address the
// player kept for it, which names its retired session: that read opens
// episode 2 again, as a credential-less file's read does.
func TestKeptAddressOfLeftEpisodeReopensIt(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	current := s.playCurrent(t)
	kept := answerPath(t, s.currentAnswer)
	next := s.episodes[2].Key
	nextAnswer := s.playbackInfo(t, next)
	if w := s.get(t, answerPath(t, nextAnswer), true); w.Code != 200 {
		t.Fatalf("next = %d: %s", w.Code, w.Body.String())
	}
	if len(*s.live) != 1 || (*s.live)[0].Item != next {
		t.Fatalf("after next live = %v", *s.live)
	}
	// The player asks about episode 2 again before Previous; that ask
	// must not erase what the kept address names.
	if answer := s.playbackInfo(t, current); answer.code != 200 || answer.PlaySessionID != "" {
		t.Fatalf("prefetch of the left episode = %+v, want deferred", answer)
	}
	w := s.get(t, kept, false)
	if w.Code != 200 {
		t.Fatalf("kept address %q of the left episode = %d: %s", kept, w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(current), false)
	if len(*s.live) != 1 || (*s.live)[0].Item != current {
		t.Fatalf("after previous back live = %v", *s.live)
	}
	// The same kept address again is served from the reopened session.
	if w := s.get(t, kept, false); w.Code != 200 {
		t.Fatalf("kept address second read = %d: %s", w.Code, w.Body.String())
	}
}

// The deferral is Findroid's alone: the same ask from another app opens
// a session at once, as it always has, and a delayed retry of the left
// episode's kept address answers 404 while the new one keeps playing.
func TestNeighbourAskFromOtherAppsOpensAtOnce(t *testing.T) {
	for _, tc := range []struct{ client, protocol string }{
		{"Jellyfin Web", "jellyfin"}, {"Jellyfin Android TV", "jellyfin"}, {"Swiftfin", "jellyfin"}, {"Emby", "emby"},
	} {
		t.Run(tc.client, func(t *testing.T) {
			s := setupNeighbourStageProto(t, tc.client, tc.protocol, "phone", "grant-a")
			s.playCurrent(t)
			kept := answerPath(t, s.currentAnswer)
			answer := s.playbackInfo(t, s.episodes[2].Key)
			if answer.code != 200 || answer.PlaySessionID == "" || *s.opened != 2 {
				t.Fatalf("neighbour ask = %+v opened=%d, want a session at once", answer, *s.opened)
			}
			if w := s.get(t, kept, true); w.Code != http.StatusNotFound {
				t.Fatalf("delayed retry of the left episode = %d, want 404 as before", w.Code)
			}
			if w := s.get(t, "/sessions/media/"+answer.PlaySessionID+"/scoped/base/0.ts", false); w.Code != http.StatusPartialContent {
				t.Fatalf("new episode piece after the retry = %d, want it still playing", w.Code)
			}
			// The scoped form of the kept address too.
			if w := s.get(t, "/sessions/media/"+s.currentAnswer.PlaySessionID+"/scoped/master.m3u8", false); w.Code != http.StatusNotFound {
				t.Fatalf("scoped retry of the left episode = %d, want 404 as before", w.Code)
			}
			if w := s.get(t, "/sessions/media/"+answer.PlaySessionID+"/scoped/base/1.ts", false); w.Code != http.StatusPartialContent {
				t.Fatalf("new episode piece after the scoped retry = %d", w.Code)
			}
		})
	}
}

// A kept address with a retired session id whose reopen fails to start
// is also one try: no second plan through another path on that read,
// and the next read of the same address opens it.
func TestKeptAddressFailedStartStaysOneTry(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	current := s.playCurrent(t)
	kept := answerPath(t, s.currentAnswer)
	nextAnswer := s.playbackInfo(t, s.episodes[2].Key)
	if w := s.get(t, answerPath(t, nextAnswer), true); w.Code != 200 {
		t.Fatalf("next = %d: %s", w.Code, w.Body.String())
	}
	s.mu.Lock()
	plansBefore := *s.plans
	s.mu.Unlock()
	*s.failStarts = 1
	if w := s.get(t, kept, false); w.Code == 200 {
		t.Fatalf("kept address with a failed start = 200, want an error")
	}
	s.mu.Lock()
	plansAfter := *s.plans
	s.mu.Unlock()
	if plansAfter != plansBefore+1 {
		t.Fatalf("failed kept read planned %d times, want one try", plansAfter-plansBefore)
	}
	if w := s.get(t, kept, false); w.Code != 200 {
		t.Fatalf("kept address retry = %d: %s", w.Code, w.Body.String())
	} else {
		s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(current), false)
	}
}

// For another app, two people at one address keep beta.1's answer: the
// second person's note replaced the first one's, so after the second
// stops a credential-less read is refused, not answered from the first.
func TestOtherAppTwoPeopleStopLeavesNoNote(t *testing.T) {
	a := setupNeighbourStageProto(t, "Jellyfin Web", "jellyfin", "phone-a", "grant-a")
	b := a.as("Jellyfin Web", "phone-b", "grant-b")
	current := a.playCurrent(t)
	b.playCurrent(t)
	stop := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/jellyfin/Sessions/Playing/Stopped",
		strings.NewReader(`{"ItemId":"`+ids.RatingKeyGUID(current)+`","PlaySessionId":"`+b.currentAnswer.PlaySessionID+`","PositionTicks":600000000}`))
	r.Header.Set("Authorization", b.auth)
	r.Header.Set("X-Test-IP", "192.0.2.1")
	a.inst.Handler().ServeHTTP(stop, r)
	if w := a.get(t, "/jellyfin/Videos/"+ids.RatingKeyGUID(current)+"/master.m3u8", false); w.Code == 200 {
		t.Fatalf("credential-less read after the second person stopped = 200, want refused as on beta.1")
	}
}

// Two people in one home, one outside address, the same three episodes:
// each 2 -> 3 -> 2 gets their own session, and the other's keeps running.
func TestTwoViewersOneAddressKeepTheirOwnSessions(t *testing.T) {
	a := setupNeighbourStageProto(t, "Findroid", "jellyfin", "phone-a", "grant-a")
	b := a.as("Findroid", "phone-b", "grant-b")
	current := a.episodes[1].Key
	next := a.episodes[2].Key
	a.playCurrent(t)
	b.playCurrent(t)
	keptA := answerPath(t, a.currentAnswer)
	keptB := answerPath(t, b.currentAnswer)
	answerA := a.playbackInfo(t, next)
	answerB := b.playbackInfo(t, next)
	if answerA.PlaySessionID != "" || answerB.PlaySessionID != "" {
		t.Fatalf("neighbour asks opened: A %+v B %+v", answerA, answerB)
	}
	if w := a.get(t, answerPath(t, answerA), false); w.Code != 200 {
		t.Fatalf("A next = %d: %s", w.Code, w.Body.String())
	}
	if w := b.get(t, answerPath(t, answerB), false); w.Code != 200 {
		t.Fatalf("B next = %d: %s", w.Code, w.Body.String())
	}
	live := a.liveSessions()
	if len(live) != 2 || live[0].Item != next || live[1].Item != next || live[0].ViewerID == live[1].ViewerID {
		t.Fatalf("after both next live = %v, want each viewer's own episode 3", live)
	}
	bNext := live[1].ID
	if w := a.get(t, keptA, false); w.Code != 200 {
		t.Fatalf("A back to episode 2 = %d: %s", w.Code, w.Body.String())
	}
	if w := b.get(t, "/sessions/media/"+bNext+"/scoped/base/0.ts", false); w.Code != http.StatusPartialContent {
		t.Fatalf("B's episode 3 after A went back = %d, want it still playing", w.Code)
	}
	if w := b.get(t, keptB, false); w.Code != 200 {
		t.Fatalf("B back to episode 2 = %d: %s", w.Code, w.Body.String())
	}
	live = a.liveSessions()
	byViewer := map[int64]frontend.Session{}
	for _, session := range live {
		byViewer[session.ViewerID] = session
	}
	if len(live) != 2 || byViewer[1].Item != current || byViewer[2].Item != current ||
		byViewer[1].Device.ID != "phone-a" || byViewer[2].Device.ID != "phone-b" {
		t.Fatalf("after both back live = %v, want each on their own episode 2", live)
	}
}

// A credential-less first read whose stream start fails does not fall
// through to a second plan and open on the same request; the next read
// of the same address tries again and opens.
func TestDeferredHLSCredentialLessFailedStartStaysOneTry(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	address := answerPath(t, s.playbackInfo(t, next))
	s.mu.Lock()
	plansBefore, openedBefore := *s.plans, *s.opened
	s.mu.Unlock()
	*s.failStarts = 1
	if w := s.get(t, address, false); w.Code == 200 {
		t.Fatalf("credential-less first read with a failed start = 200, want an error")
	}
	s.mu.Lock()
	plansAfter, openedAfter := *s.plans, *s.opened
	s.mu.Unlock()
	if plansAfter != plansBefore+1 || openedAfter != openedBefore+1 {
		t.Fatalf("failed read planned %d and opened %d times, want one try", plansAfter-plansBefore, openedAfter-openedBefore)
	}
	w := s.get(t, address, false)
	if w.Code != 200 {
		t.Fatalf("credential-less retry = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(next), false)
}

// Asking about the same pending episode twice keeps the first mark:
// Next at the FIRST address, without credentials, opens it, and the
// second address gives the same play.
func TestSecondAskKeepsFirstMark(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	first := answerPath(t, s.playbackInfo(t, next))
	second := answerPath(t, s.playbackInfo(t, next))
	if first != second {
		t.Fatalf("second ask changed the address: %q then %q", first, second)
	}
	w := s.get(t, first, false)
	if w.Code != 200 {
		t.Fatalf("Next at the first address = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(next), false)
	opened := *s.opened
	if w := s.get(t, second, false); w.Code != 200 {
		t.Fatalf("second address again = %d: %s", w.Code, w.Body.String())
	}
	if *s.opened != opened {
		t.Fatalf("second read opened another session: opened %d -> %d", opened, *s.opened)
	}
}

// The phone changes network between the answer and Next: the mark is
// not tied to the address, the session is filed under the reader's
// address, and a second read gives the same one session.
func TestDeferredMarkSurvivesNetworkChange(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	address := answerPath(t, s.playbackInfo(t, next))
	s.peer = "192.0.2.77"
	w := s.get(t, address, false)
	if w.Code != 200 {
		t.Fatalf("Next from the new network = %d: %s", w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(next), false)
	opened := *s.opened
	if w := s.get(t, address, false); w.Code != 200 {
		t.Fatalf("same address again from the new network = %d: %s", w.Code, w.Body.String())
	}
	if *s.opened != opened {
		t.Fatalf("second read opened a second session: opened %d -> %d", opened, *s.opened)
	}
}

// While a Findroid plan for a deferred neighbour is held, another app's
// existing direct reopen runs on its own lock and does not wait.
func TestFindroidPlanHeldDoesNotBlockDirectReopen(t *testing.T) {
	a := setupNeighbourStageProto(t, "Findroid", "jellyfin", "phone-a", "grant-a")
	b := a.as("Jellyfin Web", "phone-b", "grant-b")
	current := a.playCurrent(t)
	b.playCurrent(t)
	if answer := b.playbackInfo(t, b.episodes[2].Key); answer.PlaySessionID == "" {
		t.Fatalf("the other app's next ask = %+v, want a session at once", answer)
	}
	next := a.episodes[2].Key
	address := answerPath(t, a.playbackInfo(t, next))
	*a.holdPlan = next
	first := make(chan int, 1)
	go func() { first <- a.get(t, address, false).Code }()
	select {
	case <-a.planEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("the deferred read never reached its plan")
	}
	direct := make(chan int, 1)
	go func() {
		direct <- b.get(t, "/jellyfin/Videos/"+ids.RatingKeyGUID(current)+"/stream?static=true", false).Code
	}()
	select {
	case code := <-direct:
		if code != http.StatusPartialContent {
			t.Fatalf("direct reopen while the Findroid plan is held = %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("another app's direct reopen waited on the Findroid plan")
	}
	close(a.planRelease)
	if code := <-first; code != 200 {
		t.Fatalf("deferred read after release = %d", code)
	}
}

// Sign-out ends the record at once: its address then opens nothing.
func TestDeferredAddressEndsAtSignOut(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	address := answerPath(t, s.playbackInfo(t, s.episodes[2].Key))
	out := httptest.NewRecorder()
	r := httptest.NewRequest("POST", "/jellyfin/Sessions/Logout", nil)
	r.Header.Set("Authorization", s.auth)
	r.Header.Set("X-Test-IP", s.peerIP())
	s.inst.Handler().ServeHTTP(out, r)
	if out.Code != 204 {
		t.Fatalf("logout = %d: %s", out.Code, out.Body.String())
	}
	if w := s.get(t, address, false); w.Code == 200 {
		t.Fatalf("deferred address after sign-out = 200, want refused")
	}
}

// Only a playlist or a media piece counts as reading; a HEAD is filtered
// by method at the serve, and side files never reach noteHLSRead.
func TestHLSMediaResourceCountsOnlyPlaylistsAndPieces(t *testing.T) {
	for resource, want := range map[string]bool{
		"master.m3u8": true, "base/index.m3u8": true, "base/0.ts": true,
		"base/seg1.m4s": true, "base/init.mp4": true,
		"subtitles/0.vtt": false, "base/subtitle.m3u8": false,
		"trickplay/320.jpg": false, "base/poster.jpg": false,
	} {
		if got := hlsMediaResource(resource); got != want {
			t.Errorf("hlsMediaResource(%q) = %v, want %v", resource, got, want)
		}
	}
}

// ExplicitMaxBitrate counts any limit the app sends, on purpose. The
// neighbour rule's own test is narrower: a limit below the profile's
// own maximum as sent.
func TestExplicitBitrateChoiceOnlyBelowProfileMax(t *testing.T) {
	for _, tc := range []struct {
		limit int
		want  bool
	}{{100_000_000, false}, {40_000_000, false}, {10_000_000, true}} {
		var body playbackRequest
		payload := fmt.Sprintf(`{"MaxStreamingBitrate":%d,"DeviceProfile":{"MaxStreamingBitrate":40000000}}`, tc.limit)
		if err := json.Unmarshal([]byte(payload), &body); err != nil {
			t.Fatal(err)
		}
		if !body.ExplicitMaxBitrate {
			t.Errorf("limit %d: ExplicitMaxBitrate = false, want any sent limit to count", tc.limit)
		}
		if got := explicitBitrateChoice(body); got != tc.want {
			t.Errorf("limit %d: explicitBitrateChoice = %v, want %v", tc.limit, got, tc.want)
		}
	}
}
