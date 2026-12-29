package livetv

import (
	"strings"
	"testing"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
)

// Only a picture that came torn from the provider counts, only while somebody watches, and
// a start that stays sound for five minutes forgets the torn one before it.
func TestWhichStartsCountAsTorn(t *testing.T) {
	bin := brokenIfBad(t)
	for _, tc := range []struct {
		name   string
		start  string // from s on another source plays and nobody watches; pieces of 30 s: - whole, + packets of the picture missing, r and l broken behind a reconnect or a skip of our reader, b broken without
		before int    // torn starts remembered
		after  int
	}{
		{"torn", "- + + +", 0, 1},
		{"the second in a row", "- + + +", 1, 2},
		{"broken pictures, all packets there", "- b b b", 0, 1},
		{"broken behind reconnects", "- r r r", 0, 0},
		{"broken where our reader skipped", "- l l l", 0, 0},
		{"torn between reconnects", "- r + +", 0, 0},
		{"a whole piece in between", "- r - + + +", 0, 1},
		{"nobody saw it", "- + + +", 0, 0},
		{"whole for less than five minutes", "- - - - - - - - -", 1, 1},
		{"whole for five minutes", "- - - - - - - - - -", 1, 0},
		{"whole for five minutes, and then another source that nobody sees", "- - - - - - - - - - s -", 1, 1},
		{"torn once within them", "- - - - - + - - - - -", 1, 1},
		{"torn later", "- - - - - - - - - - + + +", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t, Options{Transcoder: &decoderAt{path: bin}})
			src, other := StreamSource{ID: "src"}, StreamSource{ID: "other"}
			ss := &session{ctx: t.Context(), info: SessionInfo{ID: "torn", Channel: Channel{ID: "c"}}, inputSource: src}
			g := &inputGrant{ctx: t.Context(), cancel: func() {}}
			s.inputRelay.health.Store(ss, g)
			for range tc.before {
				for _, src := range []StreamSource{src, other} {
					s.history.update("c", src, func(h *SourceHistory) { h.Unsound.Torn = append(h.Unsound.Torn, s.o.Now().Add(-time.Hour)) })
				}
			}
			info := core.MediaInfo{Container: "mpegts", Streams: []core.StreamInfo{{Type: "video", Codec: "h264", Width: 1280, Height: 720}}}
			p := s.newRelayProducer(ss, info, core.ClientCaps{}, core.Decision{Container: transcode.ContainerMPEGTS, VideoCopy: true}, 2*time.Second)
			p.openedMedia = true
			h := UpstreamHealth{Kind: "ts"}
			for _, piece := range strings.Fields(tc.start) {
				if piece == "s" {
					src, ss.inputSource = other, other
					p.tl.mu.Lock()
					p.tl.viewedAt = time.Time{}
					p.tl.mu.Unlock()
					continue
				}
				if tc.name != "nobody saw it" && src.ID != other.ID {
					p.tl.viewed()
				}
				switch piece {
				case "+":
					h.torn += 6
				case "r":
					h.Reconnects++
				case "l":
					h.lapped++
				}
				g.snap.Store(&healthSnap{h: h})
				data := "good"
				if strings.ContainsAny(piece, "rlb") {
					data = "bad"
				}
				p.accept(&ownedSegment{ext: "ts", dur: 30 * time.Second, data: []byte(data), format: mediaFormat{known: true, video: "h264", width: 1280, height: 720}})
				if piece == "-" {
					p.tl.mu.Lock()
					p.tl.window = []*ownedSegment{{dur: 30 * time.Second}}
					p.tl.mu.Unlock()
				}
			}
			if got, _ := s.sourceHistory("c", src); len(got.Unsound.Torn) != tc.after {
				t.Errorf("%d torn starts are remembered, want %d", len(got.Unsound.Torn), tc.after)
			}
		})
	}
}

// Two torn starts convert the next one, both within a day by the clock.
func TestTwoTornStartsConvertTheNext(t *testing.T) {
	now := time.Now()
	ago := func(ages ...time.Duration) (h SourceHistory) {
		for _, age := range ages {
			h.Unsound.Torn = append(h.Unsound.Torn, now.Add(-age))
		}
		return h
	}
	for _, tc := range []struct {
		name string
		h    SourceHistory
		want bool
	}{
		{"what earlier versions stored", SourceHistory{DamageEvents: 5000, MediaSeconds: 60, LastMode: "copy", LastOutcome: "escalated"}, false},
		{"one", ago(time.Hour), false},
		{"two", ago(2*time.Hour, time.Hour), true},
		{"the first a day ago", ago(24*time.Hour, time.Hour), false},
		{"the clock was put back", ago(-time.Hour, -2*time.Hour), false},
	} {
		if got := tc.h.Unsound.torn(now); got != tc.want {
			t.Errorf("%s: converted %t", tc.name, got)
		}
	}
}

// room is a server with so many cores for converting channels, with or without a card.
type room struct {
	*transcode.Manager
	cores float64
	card  bool
}

func (r room) ContinuousBudget() (float64, bool) { return r.cores, r.card }

// A channel that is remembered starts converted only where the server keeps up with its
// picture beside what runs already.
func TestARememberedChannelIsConvertedOnlyWithRoom(t *testing.T) {
	const two, eight = 1.2, 4.8 // of 2 and of 8 cores
	for _, tc := range []struct {
		name    string
		cores   float64
		card    bool
		height  int
		fps     float64
		hdr     bool // goes to an encoder of its own
		running bool // another channel at 1080p30 is converted
		want    bool
	}{
		{name: "2 cores, 1080p60", cores: two, height: 1080, fps: 60},
		{name: "2 cores, 1080p30", cores: two, height: 1080, fps: 30},
		{name: "2 cores, 720p25", cores: two, height: 720, fps: 25, want: true},
		{name: "2 cores and a card, 1080p60", cores: two, card: true, height: 1080, fps: 60, want: true},
		{name: "8 cores, 1080p60", cores: eight, height: 1080, fps: 60, want: true},
		{name: "8 cores, 1080p60, another channel has the room", cores: eight, height: 1080, fps: 60, running: true},
		{name: "2 cores, HDR 1080p60", cores: two, height: 1080, fps: 60, hdr: true},
		{name: "8 cores, HDR 1080p60", cores: eight, height: 1080, fps: 60, hdr: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testService(t, Options{Transcoder: room{oneEncoder(t), tc.cores, tc.card}})
			c := Channel{ID: "c", Kind: "iptv", Enabled: true, StreamSources: []StreamSource{{ID: "src", URL: "http://src.invalid", Enabled: true}}}
			src := s.orderedSourceCandidates(c)[0]
			info := core.MediaInfo{Container: "mpegts", Streams: []core.StreamInfo{{Type: "video", Codec: "h264", Width: tc.height * 16 / 9, Height: tc.height, FrameRate: tc.fps}, {Type: "audio", Codec: "aac"}}}
			if tc.hdr {
				info.Streams[0].ColorTransfer = "smpte2084"
			}
			now := s.o.Now()
			s.history.update(c.ID, src, func(h *SourceHistory) {
				h.TuneFacts = &tuneFacts{Info: info, At: now}
				h.Unsound.Torn = []time.Time{now.Add(-2 * time.Hour), now.Add(-time.Hour)}
				h.Unsound.Silent = h.Unsound.Torn
			})
			if tc.running {
				s.broadcasts.outputs = map[broadcastKey]*broadcast{{channelID: "other"}: {format: transcode.RawFormat{Width: 1920, Height: 1080, FPSNum: 30, FPSDen: 1}}}
				defer func() { s.broadcasts.outputs = nil }()
			}
			ss := &session{info: SessionInfo{Channel: c}, inputSource: src}
			got := s.startsUnsound(ss, c)
			if tc.hdr {
				if got {
					t.Error("HDR goes to the shared encoder")
				}
				ss.steadyRefused = steadyRefusedHDR
				got = s.convertsTorn(ss, info)
			}
			if got != tc.want {
				t.Errorf("converted %t, want %t", got, tc.want)
			}
		})
	}
}
