package stream

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/usenet"
	"github.com/braedonsaunders/ether/internal/usenet/nntptest"
)

func TestLiveReaderJoinsRefusedCheck(t *testing.T) {
	for _, recovering := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			srv := nntptest.Start(t, nntptest.Options{Pipe: true, Username: "user", Password: "pass"})
			data := mkvBytes(9, 1024)
			post, err := srv.Post(map[string][]byte{"film.mkv": data}, 1024, nntptest.PostOptions{})
			if err != nil {
				t.Fatal(err)
			}
			srv.SetFault(func(cmd, arg string) nntptest.Fault {
				if cmd == "AUTHINFO" && arg == "PASS pass" {
					return nntptest.Fault{Code: 502, Text: "too many connections"}
				}
				return nntptest.Fault{}
			})
			news := usenet.New([]config.UsenetProvider{srv.Provider("news", 4)}, usenet.Options{MinIdle: -1, KeepAlive: -1, DialContext: srv.Dial})
			defer news.Close()
			e := New(news, nil, Options{Retries: -1}, nil)
			defer e.Close()
			rel, err := e.acquire(post.NZB)
			if err != nil {
				t.Fatal(err)
			}
			defer e.release(rel)
			blocked, resume := make(chan struct{}), make(chan struct{})
			pause := sync.OnceFunc(func() { close(blocked); <-resume })
			e.testHook = func(at hookPoint, p core.Priority) {
				if at == hookBeforePublish {
					pause()
				}
			}
			read := func(ctx context.Context) <-chan error {
				result := make(chan error, 1)
				go func() {
					seg, err := e.segment(ctx, rel, rel.files[0], 0, core.PriorityLive, fetchOpts{})
					if err == nil && !bytes.Equal(seg.data, data) {
						err = errors.New("wrong film")
					}
					result <- err
				}()
				return result
			}
			check := read(core.WithNewsCheck(t.Context()))
			<-blocked
			start := time.Now()
			live := read(withBackoffHold(t.Context(), start.Add(5*time.Second)))
			synctest.Wait()
			time.Sleep(time.Second)
			if recovering {
				srv.SetFault(nil)
			}
			close(resume)
			if err := <-check; !news.IsProviderBackoff(err) {
				t.Fatalf("check: %v", err)
			}
			var later <-chan error
			if !recovering {
				synctest.Wait()
				time.Sleep(3500 * time.Millisecond)
				later = read(withBackoffHold(t.Context(), time.Now().Add(5*time.Second)))
				synctest.Wait()
			}
			err = <-live
			took := time.Since(start)
			if later != nil {
				laterErr := <-later
				if elapsed := time.Since(start); !news.IsProviderBackoff(laterErr) || elapsed != 9500*time.Millisecond {
					t.Errorf("second viewer joined at 4.5s, got %v at %v, want 9.5s", laterErr, elapsed)
				}
			}
			if recovering && (err != nil || took != time.Second) || !recovering && (!news.IsProviderBackoff(err) || took != 5*time.Second) {
				t.Fatalf("recovery %t, viewer after %v: %v", recovering, took, err)
			}
		})
	}
}
