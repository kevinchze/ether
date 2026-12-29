package livetv

import (
	"cmp"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// Only a silence that a viewer notices counts, never the pauses of a provider that sends in
// bursts, those of our own producer, or what nobody was there for. A play has to be free of
// them for half an hour to clear the ones before it.
func TestWhichSilencesCount(t *testing.T) {
	const steady = 2 * time.Second
	for _, tc := range []struct {
		name          string
		burst         time.Duration // of programme, every so many seconds
		silences      []string      // when, how long
		restart       time.Duration // our producer starts anew and has a piece 4 s later
		away          time.Duration // from when nobody fetches a piece any more
		renew         time.Duration // how often the source gets another address
		other         string        // another source plays, from when, how long
		minutes       int
		before, after int
		again         bool
	}{
		{name: "steady", burst: steady, minutes: 10},
		{name: "bursts of 6 s", burst: 6 * time.Second, minutes: 10},
		{name: "bursts of 10 s", burst: 10 * time.Second, minutes: 10},
		{name: "bursts of 20 s, one of them 6 s late", burst: 20 * time.Second, silences: []string{"100s 6s"}, minutes: 10, after: 1},
		{name: "the same, and the viewer paused before", burst: 20 * time.Second, silences: []string{"100s 6s"}, away: 70 * time.Second, minutes: 10},
		{name: "bursts of 20 s for 31 minutes", burst: 20 * time.Second, minutes: 31, before: 2},
		{name: "one short pause", burst: steady, silences: []string{"60s 1500ms"}, minutes: 10},
		{name: "while it opens", burst: steady, silences: []string{"5s 7s"}, minutes: 10},
		{name: "one", burst: steady, silences: []string{"60s 7s"}, minutes: 10, after: 1},
		{name: "one in each of two plays", burst: steady, silences: []string{"60s 7s"}, minutes: 10, before: 1, after: 2},
		{name: "two within ten minutes", burst: steady, silences: []string{"60s 7s", "5m 12s"}, minutes: 20, after: 2, again: true},
		{name: "one with a few pictures in it", burst: steady, silences: []string{"60s 7s", "68s 7s"}, minutes: 10, after: 1},
		{name: "two far apart", burst: steady, silences: []string{"60s 7s", "15m 7s"}, minutes: 20, after: 1},
		{name: "our producer starts anew in a burst's pause", burst: 6 * time.Second, restart: 120 * time.Second, minutes: 10},
		{name: "nobody watches", burst: steady, silences: []string{"60s 7s", "5m 7s"}, away: 30 * time.Second, minutes: 10},
		{name: "nobody watches, for longer than half an hour", burst: steady, away: 30 * time.Second, minutes: 40, before: 2, after: 2},
		{name: "none for 29 minutes", burst: steady, minutes: 29, before: 2, after: 2},
		{name: "none for 31 minutes", burst: steady, minutes: 31, before: 2},
		{name: "bursts of 6 s for 31 minutes", burst: 6 * time.Second, minutes: 31, before: 2},
		{name: "none for 31 minutes, a new address every 20", burst: steady, renew: 20 * time.Minute, minutes: 31, before: 2},
		{name: "none for 31 minutes after one", burst: steady, silences: []string{"5m 7s"}, minutes: 37},
		{name: "cleared, and then two more", burst: steady, silences: []string{"60s 7s", "5m 7s", "40m 7s", "45m 7s"}, minutes: 50, after: 2, again: true},
		{name: "another source for 30 minutes", burst: steady, other: "60s 30m", minutes: 32, before: 2, after: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			within := func(spans []string, at time.Duration) bool {
				for _, span := range spans {
					from, long, ok := strings.Cut(span, " ")
					begin, _ := time.ParseDuration(from)
					length, _ := time.ParseDuration(long)
					if ok && at >= begin && at < begin+length {
						return true
					}
				}
				return false
			}
			now := time.Now()
			began := now
			clock := func() time.Time { return now }
			s := testService(t, Options{Now: clock})
			// A plugin's entry: the address it opens is another one each time.
			first, second := StreamSource{ID: "one", URL: "http://one.invalid", streamOpenURL: "plugin:one"}, StreamSource{ID: "two", URL: "http://two.invalid"}
			for range tc.before {
				s.noteUnsound("c", first, silentTimes, true, 0)
				now = now.Add(time.Hour)
			}
			began = now
			tl := newOwnedTimeline("c", s.logger(), clock, 0, nil)
			w := silenceWatch{}
			last, next, producer, again := now, now, 1, false
			var pieces []time.Time // when the ones that are sent can be listed
			for ; now.Sub(began) < time.Duration(tc.minutes)*time.Minute; now = now.Add(100 * time.Millisecond) {
				at, src := now.Sub(began), first
				if tc.renew > 0 {
					src.URL = "http://one.invalid/" + (at / tc.renew).String()
				}
				if within([]string{tc.other}, at) {
					src = second
				}
				if !within(tc.silences, at) && !now.Before(next) {
					last, next = now, now.Add(tc.burst)
					ready := now
					if tc.restart > 0 && at >= tc.restart && producer == 1 {
						producer, ready = 2, now.Add(4*time.Second)
					}
					for range tc.burst / steady {
						pieces = append(pieces, ready)
					}
				}
				for len(pieces) > 0 && !pieces[0].After(now) {
					tl.mu.Lock()
					tl.publishLocked(&ownedSegment{dur: steady, ext: "ts"}, now)
					tl.mu.Unlock()
					pieces = pieces[1:]
					if tc.away == 0 || at < tc.away {
						tl.viewed()
					}
				}
				if !tl.watched() {
					continue
				}
				if w.seen(sourceHealthKey("c", src), producer, tl.dry(), UpstreamHealth{Kind: "ts", DataAge: now.Sub(last)}, now) {
					again = w.count(s, "c", src, now) || again
				}
				w.clear(s, "c", src, now)
			}
			if h, _ := s.sourceHistory("c", first); len(h.Unsound.Silent) != tc.after || again != tc.again {
				t.Errorf("%d silences are remembered, want %d; asked for the shared encoder %t, want %t", len(h.Unsound.Silent), tc.after, again, tc.again)
			}
		})
	}
}

// One incident that several outputs or servers find is one. One that comes later is another.
func TestOneIncidentIsRememberedOnce(t *testing.T) {
	now := time.Now()
	s := testService(t, Options{Now: func() time.Time { return now }})
	src := StreamSource{ID: "src"}
	for _, list := range []func(*unsoundSource) *[]time.Time{silentTimes, tornTimes} {
		for i, tc := range []struct {
			after time.Duration
			want  int
		}{{0, 1}, {0, 1}, {silenceOpening - time.Second, 1}, {-2 * time.Second, 1}, {5 * time.Second, 2}, {time.Second, 2}} {
			now = now.Add(tc.after)
			s.noteUnsound("c", src, list, true, 0)
			if h, _ := s.sourceHistory("c", src); len(*list(&h.Unsound)) != tc.want {
				t.Errorf("note %d: %d are remembered, want %d", i, len(*list(&h.Unsound)), tc.want)
			}
		}
	}
}

// A viewer who comes back in the middle of an outage sees the same one as somebody who has
// been there all the time, however much later the output finds it.
func TestAnOutageIsOneForAViewerWhoComesBack(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	s := testService(t, Options{Now: clock})
	src := StreamSource{ID: "src"}
	began := now
	var outputs [2]*ownedTimeline
	var watch [2]silenceWatch
	for i := range outputs {
		outputs[i] = newOwnedTimeline("c", s.logger(), clock, 0, nil)
	}
	counted := [2]bool{}
	for ; now.Sub(began) < 3*time.Minute; now = now.Add(500 * time.Millisecond) {
		at := now.Sub(began)
		for i, tl := range outputs {
			if at < time.Minute && at%(2*time.Second) == 0 {
				tl.mu.Lock()
				tl.publishLocked(&ownedSegment{dur: 2 * time.Second, ext: "ts"}, now)
				tl.mu.Unlock()
			}
			// The second one pauses, and fetches reconnect screens 18 s into the outage.
			if i == 0 || at < 30*time.Second || at > 78*time.Second {
				tl.viewed()
			}
			if tl.watched() && watch[i].seen("src", 1, tl.dry(), UpstreamHealth{Kind: "ts", DataAge: max(0, at-time.Minute)}, now) {
				watch[i].count(s, "c", src, now)
				counted[i] = true
			}
		}
	}
	if h, _ := s.sourceHistory("c", src); !counted[0] || !counted[1] || len(h.Unsound.Silent) != 1 {
		t.Errorf("found by the outputs %v, %d silences are remembered", counted, len(h.Unsound.Silent))
	}
}

// A converted play clears the silences of a source that sends without one for half an hour,
// and counts none. Of a list that comes late nothing is concluded.
func TestAConvertedPlayClearsSilences(t *testing.T) {
	one, two := StreamSource{ID: "one", URL: "http://one.invalid"}, StreamSource{ID: "two", URL: "http://two.invalid"}
	for _, tc := range []struct {
		name          string
		kind          string
		every         time.Duration // so much programme, this often
		silent        time.Duration // from when, for 7 s
		other         bool          // the other source from the first minute to the 31st
		paused        bool          // the viewer, from the first minute on
		minutes       int
		before, after int
	}{
		{name: "steady", kind: "ts", every: 500 * time.Millisecond, minutes: 31, before: 2},
		{name: "not long enough", kind: "ts", every: 500 * time.Millisecond, minutes: 29, before: 2, after: 2},
		{name: "in bursts of 6 s", kind: "ts", every: 6 * time.Second, minutes: 31, before: 2},
		{name: "a silence in between", kind: "ts", every: 500 * time.Millisecond, silent: 20 * time.Minute, minutes: 45, before: 1, after: 1},
		{name: "another source in between", kind: "ts", every: 500 * time.Millisecond, other: true, minutes: 33, before: 2, after: 2},
		{name: "the viewer is paused", kind: "ts", every: 500 * time.Millisecond, paused: true, minutes: 33, before: 2, after: 2},
		{name: "a list 3 s late each time", kind: "hls", every: 9 * time.Second, minutes: 45, before: 1, after: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t, Options{})
			for i := range tc.before {
				s.history.update("c", one, func(h *SourceHistory) {
					h.Unsound.Silent = append(h.Unsound.Silent, time.Date(1999, 12, 31, 20+i, 0, 0, 0, time.UTC))
				})
			}
			synctest.Test(t, func(t *testing.T) {
				ctx, stop := context.WithCancel(t.Context())
				ss := &session{}
				g := &inputGrant{ctx: ctx}
				s.inputRelay.health.Store(ss, g)
				defer s.inputRelay.health.Delete(ss)
				p := &providerBroadcastPlanner{s: s, channel: Channel{ID: "c"}, link: &steadyLink{src: one, ss: ss}}
				done := make(chan struct{})
				go func() { defer close(done); p.watchSilences(ctx) }()
				edge, last := int64(0), time.Now()
				for began := time.Now(); time.Since(began) < time.Duration(tc.minutes)*time.Minute; time.Sleep(100 * time.Millisecond) {
					at := time.Since(began)
					if !tc.paused || at < time.Minute {
						p.viewedAt.Store(time.Now().UnixNano())
					}
					if quiet := tc.silent > 0 && at >= tc.silent && at < tc.silent+7*time.Second; !quiet && time.Since(last) >= tc.every {
						last = time.Now()
						edge += int64(tc.every/time.Millisecond) * 90
					}
					h := UpstreamHealth{Kind: tc.kind, Connected: true, DataAge: time.Since(last), EdgePTS: edge}
					if tc.kind == "hls" {
						h.EdgePTS, h.DataAge = 0, max(0, h.DataAge-6*time.Second)
					}
					g.snap.Store(&healthSnap{h: h})
					src := one
					if tc.other && at >= time.Minute && at < 31*time.Minute {
						src = two
					}
					p.mu.Lock()
					p.link = &steadyLink{src: src, ss: ss}
					p.mu.Unlock()
				}
				stop()
				<-done
			})
			if h, _ := s.sourceHistory("c", one); len(h.Unsound.Silent) != tc.after {
				t.Errorf("%d silences are remembered, want %d", len(h.Unsound.Silent), tc.after)
			}
		})
	}
}

// A provider that stops sending twice within minutes: the copy in a transport stream goes to
// the shared encoder, and the next start of either kind begins there. After one play of half
// an hour without it, a day, or where the owner wants copies first, the channel is copied.
func TestAChannelThatFallsSilentTwiceIsConverted(t *testing.T) {
	for _, tc := range []struct {
		name, container, codec string
		full                   bool // the server has no room to convert it
	}{
		{"H.264 in a transport stream", "mpegts", "libx264", false},
		{"HEVC in MP4", "fmp4", "libx265", false},
		{"H.264 in a transport stream, on a server without room", "mpegts", "libx264", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			args := []string{"-c:v", tc.codec, "-preset", "ultrafast", "-g", "50", "-b:v", "800k"}
			if tc.codec == "libx265" {
				args = append(args, "-x265-params", "keyint=50:min-keyint=50:scenecut=0:repeat-headers=1:log-level=none")
			}
			up := silentProvider(t, func(second int) bool { return second >= 18 && second < 25 || second >= 42 && second < 49 }, args...)
			var later atomic.Int64
			m := oneEncoder(t)
			var converter core.Transcoder = m
			if tc.full {
				converter = room{Manager: m}
			}
			s := testService(t, Options{HTTPClient: up.Client(), Transcoder: converter, Now: func() time.Time { return time.Now().Add(time.Duration(later.Load())) }})
			c, err := s.SaveChannel(t.Context(), Channel{Name: "One", Number: "1", Kind: "iptv", Enabled: true, StreamURL: up.URL + "/one.ts"})
			if err != nil {
				t.Fatal(err)
			}
			if err := normalizeStreamSources(&c); err != nil {
				t.Fatal(err)
			}
			u := &core.User{ID: 1, IsOwner: true}
			start := func() (copied *relayProducer, ss *session, stop func()) {
				t.Helper()
				info, err := s.Tune(t.Context(), u, c.ID, core.ClientCaps{ClientID: "tv", Protocol: "vela", VideoCodecs: []string{"h264", "hevc"}, AudioCodecs: []string{"aac"}, HLSContainers: []string{tc.container}})
				if err != nil {
					t.Fatal(err)
				}
				ss, err = s.getSession(t.Context(), info.ID, u)
				if err != nil {
					t.Fatal(err)
				}
				ss.mu.Lock()
				defer ss.mu.Unlock()
				stop = func() { s.Stop(context.Background(), info.ID, u) }
				if ss.broadcast == nil {
					copied = ss.owned.relay
				}
				return copied, ss, stop
			}
			remembered := func() int {
				h, _ := s.sourceHistory(c.ID, c.StreamSources[0])
				return len(h.Unsound.Silent)
			}
			p, watched, stop := start()
			if p == nil {
				t.Fatal("the channel does not start as a copy")
			}
			shared := func() bool { p.mu.Lock(); defer p.mu.Unlock(); return p.steady != nil }
			began, handed, longest := time.Now(), time.Duration(0), time.Duration(0)
			for time.Since(began) < 58*time.Second && !(shared() && remembered() == 2) {
				if since := time.Since(began); since > 38*time.Second && since < 39*time.Second && (remembered() != 1 || shared()) {
					t.Fatalf("after one silence %d are remembered, on the shared encoder %t", remembered(), shared())
				}
				s.touchMedia(watched) // the app goes on reading
				p.tl.mu.Lock()
				for _, piece := range p.tl.window {
					longest = max(longest, piece.dur)
				}
				p.tl.mu.Unlock()
				time.Sleep(50 * time.Millisecond)
			}
			handed = time.Since(began)
			if remembered() != 2 || shared() != (tc.container == "mpegts" && !tc.full) {
				t.Fatalf("%d silences are remembered, on the shared encoder %t", remembered(), shared())
			}
			t.Logf("on the shared encoder %t after %.1f s, %d reconnect pieces", shared(), handed.Seconds(), func() int64 { p.tl.mu.Lock(); defer p.tl.mu.Unlock(); return int64(p.tl.slateSegments) }())
			if longest > 5*time.Second {
				t.Errorf("a piece of %v holds the silence once more", longest)
			}
			if shared() {
				// Its viewer counts for the shared encoder too, or a play without a silence
				// would never clear these.
				p.mu.Lock()
				lease := p.steady.(*steadyFeed).lease
				p.mu.Unlock()
				lease.mu.Lock()
				planner := lease.broadcast.planner.(*providerBroadcastPlanner)
				lease.mu.Unlock()
				seen := func() bool { return planner.viewedAt.Swap(0) > 0 }
				seen()
				for began := time.Now(); time.Since(began) < 3*time.Second; time.Sleep(50 * time.Millisecond) {
					s.touchMedia(watched)
				}
				if !seen() {
					t.Error("the shared encoder doesn't know of the viewer")
				}
				p.tl.mu.Lock()
				p.tl.viewedAt = time.Time{} // paused for longer
				p.tl.mu.Unlock()
				time.Sleep(time.Second)
				seen()
				time.Sleep(3 * time.Second)
				if seen() {
					t.Error("a paused viewer counts for the shared encoder")
				}
			}
			stop()

			p, _, stop = start()
			if tc.full {
				if stop(); p == nil {
					t.Fatal("the next start is converted without room for it")
				}
				return
			}
			if p != nil {
				t.Fatal("the next start is a copy")
			}
			stop()
			busy, err := m.ReserveChannelEncoder(t.Context(), transcode.ChannelWork{Codec: "h264", Height: 720, FPSNum: 25, FPSDen: 1}, "")
			if err != nil {
				t.Fatal(err)
			}
			if p, _, stop = start(); p == nil {
				t.Fatal("no encoder is free, and the channel is not copied")
			}
			stop()
			busy.Release()
			later.Store(int64(unsoundFor))
			if p, _, stop = start(); p == nil {
				t.Fatal("a day later the channel is not copied again")
			}
			stop()
		})
	}
}

// While the viewer of a copy has nothing left to see, a provider that sends in bursts, and so
// has a long time to be late, is left for a backup at once. One backup that sends nothing
// either doesn't end the search, and the silence says nothing of a channel that had another.
func TestASilentCopyGoesOnToTheSecondBackup(t *testing.T) {
	video := []string{"-c:v", "libx264", "-preset", "ultrafast", "-g", "50", "-b:v", "800k"}
	first := silentProvider(t, func(second int) bool { return second >= 18 }, video...)
	good := silentProvider(t, func(int) bool { return false }, video...)
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(func() { dead.CloseClientConnections(); dead.Close() })
	s := testService(t, Options{HTTPClient: &http.Client{}, Transcoder: oneEncoder(t)})
	c, err := s.SaveChannel(t.Context(), Channel{Name: "One", Number: "1", Kind: "iptv", Enabled: true, OwnerStreamSources: true, StreamSources: []StreamSource{
		{ID: "first", URL: first.URL + "/one.ts", Enabled: true}, {ID: "dead", URL: dead.URL + "/two.ts", Enabled: true, Priority: 1}, {ID: "good", URL: good.URL + "/three.ts", Enabled: true, Priority: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	u := &core.User{ID: 1, IsOwner: true}
	info, err := s.Tune(t.Context(), u, c.ID, core.ClientCaps{ClientID: "tv", Protocol: "vela", VideoCodecs: []string{"h264"}, AudioCodecs: []string{"aac"}, HLSContainers: []string{"mpegts"}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop(context.Background(), info.ID, u)
	ss, err := s.getSession(t.Context(), info.ID, u)
	if err != nil {
		t.Fatal(err)
	}
	if ss.owned == nil || ss.owned.relay == nil {
		t.Fatalf("no copy of its own: shared %t, input %q", ss.broadcast != nil, ss.inputSource.ID)
	}
	p := ss.owned.relay
	var line *upstreamTap
	s.inputRelay.health.Range(func(_, v any) bool {
		g := v.(*inputGrant)
		g.mu.Lock()
		defer g.mu.Unlock()
		line = cmp.Or(line, g.tap)
		return line == nil
	})
	if line == nil {
		t.Fatal("no shared connection")
	}
	line.mu.Lock()
	line.rhythmGap, line.stallAfter = 2*tapStallMax/3, tapStallMax // as learnt from its bursts
	line.mu.Unlock()
	var silent, left time.Time
	for began := time.Now(); ; time.Sleep(20 * time.Millisecond) {
		s.touchMedia(ss)
		input, dry := p.inputID(), p.tl.dry()
		if silent.IsZero() && time.Since(began) > 14*time.Second && dry > 0 {
			silent = time.Now()
		}
		if left.IsZero() && input != "first" {
			left = time.Now()
		}
		if input == "good" && dry < 0 {
			break
		}
		if time.Since(began) > 55*time.Second {
			t.Fatalf("still on %q, nothing new to see for %v", input, dry)
		}
	}
	t.Logf("left %.1f s after the last picture, on the second backup after %.1f s", left.Sub(silent).Seconds(), time.Since(silent).Seconds())
	if left.Sub(silent) > 5*time.Second {
		t.Errorf("waited %v for the silent input", left.Sub(silent))
	}
	if h, _ := s.sourceHistory(c.ID, c.StreamSources[0]); len(h.Unsound.Silent) != 0 {
		t.Error("a silence with a backup at hand counts against the copy")
	}
}

// watchedPlay is a play of a channel, and its app when somebody watches.
func watchedPlay(t *testing.T, ctx context.Context, s *Service, channel, app string, caps core.ClientCaps, watch bool) (*session, func()) {
	t.Helper()
	u := &core.User{ID: 1, IsOwner: true}
	caps.ClientID, caps.Protocol, caps.AudioCodecs = app, "vela", []string{"aac"}
	info, err := s.Tune(ctx, u, channel, caps)
	if err != nil {
		t.Fatal(err)
	}
	ss, err := s.getSession(t.Context(), info.ID, u)
	if err != nil {
		t.Fatal(err)
	}
	gone := make(chan struct{})
	if watch {
		go func() {
			for {
				select {
				case <-gone:
					return
				case <-time.After(250 * time.Millisecond):
					s.touchMedia(ss)
				}
			}
		}()
	}
	return ss, sync.OnceFunc(func() { close(gone); s.Stop(context.Background(), info.ID, u) })
}

// What a provider's silence, and what looks like one, leaves in the history of its source.
func TestOneSilenceIsOneWhoeverWatches(t *testing.T) {
	video := []string{"-c:v", "libx264", "-preset", "ultrafast", "-g", "50", "-b:v", "800k"}
	silent := silentProvider(t, func(second int) bool { return second >= 22 && second < 29 }, video...)
	torn, _ := tornProvider(t, "-c:v", "libx264", "-preset", "ultrafast", "-g", "50", "-sc_threshold", "0", "-b:v", "2M")
	bursts := burstProvider(t, 6, func(int) bool { return false }, video...)
	s := testService(t, Options{HTTPClient: &http.Client{}, Transcoder: oneEncoder(t)})
	viewer := func(height int) core.ClientCaps {
		return core.ClientCaps{VideoCodecs: []string{"h264"}, HLSContainers: []string{"mpegts"}, MaxHeight: height}
	}
	recorder := context.WithValue(t.Context(), dvrTuneKey{}, true)
	relayOf := func(ss *session) *relayProducer {
		ss.mu.Lock()
		defer ss.mu.Unlock()
		if ss.broadcast != nil || ss.owned == nil || ss.owned.relay == nil {
			t.Fatal("the channel does not start as a copy")
		}
		return ss.owned.relay
	}
	for _, tc := range []struct {
		name string
		play func(channel string) []func()
		want int
	}{
		{"two viewers with an output each", func(c string) []func() {
			one, stopOne := watchedPlay(t, t.Context(), s, c, "one", viewer(1080), true)
			two, stopTwo := watchedPlay(t, t.Context(), s, c, "two", viewer(720), true)
			if relayOf(one) == relayOf(two) {
				t.Fatal("both have one output")
			}
			return []func(){stopOne, stopTwo}
		}, 1},
		{"nobody fetches a piece", func(c string) []func() {
			_, stop := watchedPlay(t, t.Context(), s, c, "one", viewer(1080), false)
			return []func(){stop}
		}, 0},
		{"a recording", func(c string) []func() {
			_, stop := watchedPlay(t, recorder, s, c, "one", viewer(1080), true)
			return []func(){stop}
		}, 0},
		{"a recording of torn pictures", func(c string) []func() {
			_, stop := watchedPlay(t, recorder, s, c, "one", viewer(1080), true)
			return []func(){stop}
		}, 0},
		{"the play is stopped", func(c string) []func() {
			_, stop := watchedPlay(t, t.Context(), s, c, "one", viewer(1080), true)
			time.AfterFunc(17*time.Second, stop)
			return []func(){stop}
		}, 0},
		{"our producer starts anew in the pause of a burst", func(c string) []func() {
			ss, stop := watchedPlay(t, t.Context(), s, c, "one", viewer(1080), true)
			p := relayOf(ss)
			time.AfterFunc(18*time.Second, func() {
				p.mu.Lock()
				defer p.mu.Unlock()
				if p.cancel != nil {
					p.cancel()
				}
			})
			return []func(){stop}
		}, 0},
	} {
		up := silent
		if strings.HasPrefix(tc.name, "our") {
			up = bursts
		} else if strings.HasSuffix(tc.name, "torn pictures") {
			up = torn
		}
		c, err := s.SaveChannel(t.Context(), Channel{Name: tc.name, Number: "1", Kind: "iptv", Enabled: true, StreamURL: up.URL + "/one.ts"})
		if err != nil {
			t.Fatal(err)
		}
		if err := normalizeStreamSources(&c); err != nil {
			t.Fatal(err)
		}
		stops := tc.play(c.ID)
		defer func() {
			for _, stop := range stops {
				stop()
			}
			if h, _ := s.sourceHistory(c.ID, c.StreamSources[0]); len(h.Unsound.Silent) != tc.want || len(h.Unsound.Torn) != 0 {
				t.Errorf("%s: %d silences and %d torn starts are remembered, want %d", tc.name, len(h.Unsound.Silent), len(h.Unsound.Torn), tc.want)
			}
		}()
	}
	time.Sleep(32 * time.Second)
}

// A recording keeps the picture as it is sent, whatever the source did before, unless it joins
// an output that runs. Where the owner wants copies first, a viewer gets one as well.
func TestARecordingStaysACopy(t *testing.T) {
	up := silentProvider(t, func(int) bool { return false }, "-c:v", "libx264", "-preset", "ultrafast", "-g", "50", "-b:v", "800k")
	s := testService(t, Options{HTTPClient: up.Client(), Transcoder: oneEncoder(t)})
	caps := core.ClientCaps{VideoCodecs: []string{"h264"}, HLSContainers: []string{"mpegts"}}
	recorder := context.WithValue(t.Context(), dvrTuneKey{}, true)
	for _, mode := range []PlaybackMode{PlaybackAutomatic, PlaybackCopyFirst} {
		c, err := s.SaveChannel(t.Context(), Channel{Name: "One", Number: "1", Kind: "iptv", Enabled: true, StreamURL: up.URL + "/" + string(mode) + ".ts", PlaybackMode: mode})
		if err != nil {
			t.Fatal(err)
		}
		if err := normalizeStreamSources(&c); err != nil {
			t.Fatal(err)
		}
		s.history.update(c.ID, c.StreamSources[0], func(h *SourceHistory) {
			twice := []time.Time{time.Now().Add(-2 * time.Hour), time.Now().Add(-time.Hour)}
			h.Unsound = unsoundSource{Torn: twice, Silent: twice}
		})
		converted := func(who string, ctx context.Context) (bool, func()) {
			ss, stop := watchedPlay(t, ctx, s, c.ID, who, caps, true)
			ss.mu.Lock()
			defer ss.mu.Unlock()
			return ss.broadcast != nil || !ss.owned.relay.dec.VideoCopy, stop
		}
		got, stop := converted("recorder", recorder)
		if got {
			t.Errorf("%s: a recording starts converted", mode)
		}
		stop()
		got, stop = converted("viewer", t.Context())
		if got != (mode == PlaybackAutomatic) {
			t.Errorf("%s: a viewer's start is converted %t", mode, got)
		}
		joined, leave := converted("recorder", recorder)
		if joined != got {
			t.Errorf("%s: a recording beside it is converted %t", mode, joined)
		}
		leave()
		stop()
	}
}
