package livetv

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/transcode"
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

func TestPictureReturnAfterInterruption(t *testing.T) {
	for _, kind := range []string{"queue", "hold", "paced", "cut", "screen", "standby", "refused"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				h := newStepOutput(&stagedChannel{c: Channel{ID: "live"}, now: time.Now(), b: &broadcast{ctx: ctx, cancel: cancel, segment: 2 * time.Second, renditions: map[string]*broadcastRendition{}}}, 1)
				defer h.stop()
				b := h.b
				if kind == "queue" {
					ss, err := h.tune(t.Context(), "full", 0)
					if err != nil {
						t.Fatal(err)
					}
					defer ss.broadcast.close()
					b.mu.Lock()
					r := b.renditions["1080-8000"]
					b.mu.Unlock()
					for i := range 111 {
						r.queue.mu.Lock()
						r.queue.repeating = i < 20
						r.queue.frames = nil
						if i == 64 || i == 109 {
							r.queue.frames = make([]broadcastQueuedFrame, 8)
						}
						r.queue.mu.Unlock()
						time.Sleep(time.Second)
						synctest.Wait()
						if i == 19 && h.running() != "5000" {
							t.Fatal("did not lower")
						}
					}
					if h.running() != "8000" {
						t.Fatal("brief queue bumps prevented recovery")
					}
					return
				}
				b.format.FPSNum, b.ladder, b.picture = 50, pictureLadder{}, libraryPicture{}
				p := &providerBroadcastPlanner{}
				b.planner = p
				b.qualitySource.Store(&providerBroadcastDecoder{})
				var r *broadcastRendition
				for range 2 {
					var err error
					r, _, err = b.attachRendition(t.Context(), "live", core.Decision{VideoCodec: "h264", MaxHeight: 1080, BitrateKbps: 12000}, core.ClientCaps{})
					if err != nil {
						t.Fatal(err)
					}
					defer b.releaseRendition("live", r, 0)
				}
				r.queue.mu.Lock()
				r.queue.repeating = true
				r.queue.mu.Unlock()
				time.Sleep(30 * time.Second)
				synctest.Wait()
				if h.running() != "7500" {
					t.Fatal("did not lower")
				}
				r.queue.mu.Lock()
				r.queue.repeating = false
				r.queue.mu.Unlock()
				if kind == "refused" {
					h.runner.mu.Lock()
					h.runner.fail = true
					start := h.runner.tries
					h.runner.mu.Unlock()
					time.Sleep(3 * time.Hour)
					synctest.Wait()
					h.runner.mu.Lock()
					tries := h.runner.tries - start
					h.runner.mu.Unlock()
					if tries != 5 {
						t.Fatalf("%d refused returns", tries)
					}
					return
				}
				time.Sleep(58 * time.Second)
				synctest.Wait()
				if kind == "cut" {
					h.runner.mu.Lock()
					h.runner.hold = true
					h.runner.mu.Unlock()
					time.Sleep(5 * time.Second)
					synctest.Wait()
					h.runner.mu.Lock()
					pending := len(h.runner.held)
					h.runner.mu.Unlock()
					b.qualitySource.Store(&providerBroadcastDecoder{})
					h.runner.release()
					synctest.Wait()
					if pending != 1 || h.running() != "7500" {
						t.Fatalf("source changed before cut with %d pending, now %s", pending, h.running())
					}
				} else if kind == "paced" {
					pacer := newReservePacer(b.format)
					defer pacer.reset(nil)
					frame, fresh, ok := pacer.next(&broadcastInput{}, 960, .965, func() (transcode.RawFrame, bool) {
						return transcode.RawFrame{Video: []byte{1}, PCM: make([]byte, 960*4), HeldPicture: true}, true
					})
					if !ok || !fresh || !pacer.active {
						t.Fatal("expected a newly paced pair")
					}
					b.mu.Lock()
					b.notePicture(fresh, frame)
					b.mu.Unlock()
					frame.ReleaseVideo()
				} else if kind == "standby" {
					p.mu.Lock()
					p.standby = &steadyStandby{}
					p.mu.Unlock()
				} else {
					b.mu.Lock()
					b.notePicture(kind == "hold", transcode.RawFrame{HeldPicture: kind == "hold"})
					b.mu.Unlock()
				}
				if kind != "cut" {
					time.Sleep(5 * time.Second)
					synctest.Wait()
				}
				p.mu.Lock()
				p.standby = nil
				p.mu.Unlock()
				if h.running() != "7500" {
					t.Fatal("raised during interruption")
				}
				if kind != "cut" {
					b.qualitySource.Store(&providerBroadcastDecoder{})
				}
				b.mu.Lock()
				b.notePicture(true, transcode.RawFrame{})
				b.mu.Unlock()
				time.Sleep(59 * time.Second)
				synctest.Wait()
				if h.running() != "7500" {
					t.Fatal("raised on backup before a healthy minute")
				}
				time.Sleep(3 * time.Second)
				synctest.Wait()
				if h.running() != "12000" {
					t.Fatal("did not recover on backup")
				}
			})
		})
	}
}
