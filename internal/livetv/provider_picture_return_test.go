package livetv

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
)

func TestProviderPictureReturn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		h := newStepOutput(&stagedChannel{c: Channel{ID: "live"}, now: time.Now(), b: &broadcast{ctx: ctx, cancel: cancel, segment: 2 * time.Second, renditions: map[string]*broadcastRendition{}}}, 1)
		defer h.stop()
		b := h.b
		b.format.FPSNum, b.ladder, b.picture = 50, pictureLadder{}, libraryPicture{}
		r, _, err := b.attachRendition(t.Context(), "live", core.Decision{VideoCodec: "h264", MaxHeight: 1080, BitrateKbps: 12000}, core.ClientCaps{})
		if err != nil {
			t.Fatal(err)
		}
		defer b.releaseRendition("live", r, 0)
		load := func() {
			for range 50 {
				h.runner.mu.Lock()
				r.encoder.(*stepEncoder).speed = .7
				h.runner.mu.Unlock()
				r.queue.mu.Lock()
				r.queue.repeats += 10
				r.queue.mu.Unlock()
				time.Sleep(time.Second)
				synctest.Wait()
			}
		}
		load()
		b.mu.Lock()
		reduced := r.now.height
		b.mu.Unlock()
		if reduced >= 1080 {
			t.Fatal("did not shrink")
		}
		h.runner.mu.Lock()
		r.encoder.(*stepEncoder).speed = 1.0
		h.runner.mu.Unlock()
		time.Sleep(35 * time.Second)
		r.queue.mu.Lock()
		r.queue.frames = append(r.queue.frames, make([]broadcastQueuedFrame, 20)...)
		r.queue.mu.Unlock()
		time.Sleep(time.Second)
		synctest.Wait()
		r.queue.mu.Lock()
		r.queue.frames = r.queue.frames[:len(r.queue.frames)-20]
		r.queue.mu.Unlock()
		time.Sleep(50 * time.Second)
		synctest.Wait()
		b.mu.Lock()
		if r.now.height != reduced {
			t.Error("returned too soon")
		}
		b.mu.Unlock()
		time.Sleep(15 * time.Second)
		synctest.Wait()
		b.mu.Lock()

		if r.now.height != 1080 {
			t.Errorf("1080 lowered to %d, after a healthy minute still %d, busy %v", reduced, r.now.height, r.busy)
		}
		b.mu.Unlock()
		// The return failed soon after the change. Wait five quiet minutes.
		load()
		h.runner.mu.Lock()
		r.encoder.(*stepEncoder).speed = 1
		h.runner.mu.Unlock()
		time.Sleep(290 * time.Second)
		synctest.Wait()
		b.mu.Lock()
		if r.now.height >= 1080 {
			t.Error("returned before the longer wait")
		}
		b.mu.Unlock()
		time.Sleep(20 * time.Second)
		synctest.Wait()
		b.mu.Lock()
		if r.now.height != 1080 {
			t.Errorf("second return did not restore height: %d", r.now.height)
		}
		b.mu.Unlock()
	})
}

func TestPictureReturnWaitsForHealthyDelivery(t *testing.T) {
	for _, provider := range []bool{false, true} {
		h := pictureHealth{}
		start := time.Unix(100, 0)
		for i := range 106 {
			s := pictureSample{provider: provider, seq: int64(i), segment: 2 * time.Second, fps: 25, speed: 1}
			if i == 45 {
				s.lag = 2 * time.Second
			}
			down, up := h.observe(start.Add(time.Duration(i)*time.Second), s)
			if down || up != (i >= 105) {
				t.Fatalf("provider=%t second %d down=%t up=%t", provider, i, down, up)
			}
		}
		waits := []time.Duration{2, 4, 8, 10, 10}
		if provider {
			waits = []time.Duration{5, 25, 60, 60, 60}
		}
		for i, want := range waits {
			h.returned(start)
			h.lowered(start.Add(time.Second), provider)
			if h.wait != want*time.Minute {
				t.Fatalf("failed return %d: wait %v", i, h.wait)
			}
		}
	}
}

func TestProviderReturnSchedule(t *testing.T) {
	for _, weak := range []bool{false, true} {
		h := pictureHealth{}
		start := time.Unix(100, 0)
		full := true
		var attempts []int
		for sec := range 3 * 60 * 60 {
			now := start.Add(time.Duration(sec) * time.Second)
			s := pictureSample{provider: true, fps: 25, speed: 1, repeating: sec < 30 || weak && full}
			down, up := h.observe(now, s)
			if down && full {
				h.lowered(now, true)
				full = false
			} else if up && !full {
				h.returned(now)
				full = true
				attempts = append(attempts, sec)
			}
		}
		// Second 29 was the last sample under load.
		want := 1
		if weak {
			want = 5
		}
		if len(attempts) != want || attempts[0] != 89 || !weak && !full {
			t.Errorf("weak=%t returns at seconds %v", weak, attempts)
		}
	}
}

func TestProviderReturnLateOverload(t *testing.T) {
	h := pictureHealth{wait: 5 * time.Minute}
	now := time.Unix(100, 0)
	h.returned(now)
	h.lowered(now.Add(3*time.Minute), true)
	if h.wait != 25*time.Minute {
		t.Errorf("three-minute return left wait %v", h.wait)
	}
	now = now.Add(time.Hour)
	h.returned(now)
	h.lowered(now.Add(10*time.Minute), true)
	if h.wait != time.Minute {
		t.Errorf("ten-minute return left wait %v", h.wait)
	}
}
