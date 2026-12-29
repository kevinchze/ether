package mediabrowser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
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
	var live []frontend.Session
	var intents []frontend.PlayIntent
	planItems := map[string]frontend.RatingKey{}
	opened := 0
	failStarts := 0
	blockSession := ""
	blockEntered := make(chan struct{}, 1)
	blockRelease := make(chan struct{})
	blocked := false
	broker := frontendtest.Sessions{
		PlanFunc: func(_ context.Context, req frontend.PlanRequest) (frontend.PlayPlan, error) {
			id := "plan-" + ids.RatingKeyGUID(req.Item)
			planItems[id] = req.Item
			intents = append(intents, req.Intent)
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
			opened++
			id := fmt.Sprintf("session-%d", opened)
			// One session per device, as the broker keeps it: an open
			// retires what the device had before.
			live = []frontend.Session{{ID: id, Item: planItems[req.PlanID], Protocol: "jellyfin", Device: req.Device, MediaPath: "/sessions/media/" + id + "/scoped/master.m3u8"}}
			return live[0], nil
		},
		SessionsFunc: func(context.Context, frontend.SessionAccess) ([]frontend.Session, error) { return live, nil },
		StartStreamFunc: func(_ context.Context, _ frontend.SessionAccess, id string, _ frontend.StreamRequest) (string, error) {
			if failStarts > 0 {
				failStarts--
				return "", errors.New("stream start failed")
			}
			return "/sessions/media/" + id + "/scoped/master.m3u8", nil
		},
		StopFunc: func(_ context.Context, _ frontend.SessionAccess, id string) error {
			if len(live) == 1 && live[0].ID == id {
				live = nil
			}
			return nil
		},
		ServeMediaFunc: func(w http.ResponseWriter, r *http.Request) {
			parts := strings.Split(r.URL.Path, "/")
			if len(parts) < 4 || len(live) == 0 || live[0].ID != parts[3] {
				http.NotFound(w, r) // a retired session answers nothing
				return
			}
			if blockSession != "" && parts[3] == blockSession && !blocked {
				blocked = true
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
		Identity: frontendtest.Identity{ResolveFunc: func(context.Context, string) (*frontend.Viewer, error) {
			return &frontend.Viewer{ID: 1}, nil
		}},
		Sessions: broker, Capabilities: frontendtest.Capabilities{}, Experience: exp, ClientIP: anonClientIP,
		SurfaceURL: func(context.Context, *http.Request) (string, error) { return "https://ether.example/jellyfin", nil },
	}
	inst, err := (Jellyfin{MachineID: "test"}).Mount(context.Background(), host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Close(context.Background()) })
	return &neighbourStage{
		inst: inst, episodes: episodes, opened: &opened, live: &live, intents: &intents,
		failStarts: &failStarts, blockSession: &blockSession, blockEntered: blockEntered, blockRelease: blockRelease,
		auth: `MediaBrowser Client="` + client + `", Device="Phone", DeviceId="phone", Version="1.2.0", Token="grant"`,
	}
}

func (s *neighbourStage) playbackInfo(t *testing.T, key frontend.RatingKey) neighbourAnswer {
	t.Helper()
	body := `{"IsPlayback":true,"MaxStreamingBitrate":100000000,"DeviceProfile":{"Name":"Direct play all","MaxStreamingBitrate":40000000,"DirectPlayProfiles":[],"TranscodingProfiles":[]}}`
	r := httptest.NewRequest("POST", "/jellyfin/Items/"+ids.RatingKeyGUID(key)+"/PlaybackInfo", strings.NewReader(body))
	r.Header.Set("Authorization", s.auth)
	r.Header.Set("X-Test-IP", "192.0.2.1")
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
	r.Header.Set("X-Test-IP", "192.0.2.1")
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
		path = "/jellyfin/Videos/" + itemID + "/" + next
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
	if s.currentAnswer.code != 200 || s.currentAnswer.PlaySessionID != "session-1" {
		t.Fatalf("play current episode: %+v", s.currentAnswer)
	}
	if w := s.get(t, "/jellyfin/Videos/"+ids.RatingKeyGUID(current)+"/master.m3u8?PlaySessionId=session-1", true); w.Code != 200 {
		t.Fatalf("current playlist = %d: %s", w.Code, w.Body.String())
	}
	if w := s.get(t, "/sessions/media/session-1/scoped/base/0.ts", false); w.Code != http.StatusPartialContent {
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
		if !strings.HasSuffix(source.TranscodingUrl, "/master.m3u8") || source.TranscodingSubProtocol != "hls" || !source.SupportsTranscoding ||
			source.Protocol != "Http" || !strings.HasSuffix(source.Path, "/master.m3u8") || strings.Contains(source.Path, "/sessions/lazy/") {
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
// first one opened.
func TestDeferredHLSConcurrentFirstReadsShareSession(t *testing.T) {
	s := setupNeighbourStage(t, "Findroid")
	s.playCurrent(t)
	next := s.episodes[2].Key
	address := answerPath(t, s.playbackInfo(t, next))
	codes := make(chan int, 2)
	for range 2 {
		go func() { codes <- s.get(t, address, true).Code }()
	}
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
	if *s.opened != 2 {
		t.Fatalf("concurrent first reads opened %d sessions, want current plus one", *s.opened)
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
	w := s.get(t, kept, false)
	if w.Code != 200 {
		t.Fatalf("kept address %q of the left episode = %d: %s", kept, w.Code, w.Body.String())
	}
	s.readPiece(t, w.Body.String(), ids.RatingKeyGUID(current), false)
	if len(*s.live) != 1 || (*s.live)[0].Item != current {
		t.Fatalf("after previous back live = %v", *s.live)
	}
}

// The deferral is Findroid's alone: the same ask from another app opens
// a session at once, as it always has.
func TestNeighbourAskFromOtherAppsOpensAtOnce(t *testing.T) {
	for _, client := range []string{"Jellyfin Web", "Jellyfin Android TV", "Swiftfin"} {
		t.Run(client, func(t *testing.T) {
			s := setupNeighbourStage(t, client)
			s.playCurrent(t)
			if answer := s.playbackInfo(t, s.episodes[2].Key); answer.code != 200 || answer.PlaySessionID == "" || *s.opened != 2 {
				t.Fatalf("neighbour ask = %+v opened=%d, want a session at once", answer, *s.opened)
			}
		})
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
