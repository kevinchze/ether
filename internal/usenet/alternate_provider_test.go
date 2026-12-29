package usenet

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/usenet/nntptest"
)

// Refuse at PASS, after the greeting and USER were accepted.
func fullAtLogin(conn net.Conn) {
	defer conn.Close()
	in := bufio.NewReader(conn)
	for _, reply := range []string{"200 ready", "381 password", "502 too many connections"} {
		time.Sleep(60 * time.Millisecond)
		if _, err := fmt.Fprintf(conn, "%s\r\n", reply); err != nil {
			return
		}
		if reply[0] == '5' {
			return
		}
		if _, err := in.ReadString('\n'); err != nil {
			return
		}
	}
}

func TestAnotherProviderStartsBothFilms(t *testing.T) {
	for _, state := range []string{"busy", "silent"} {
		for _, prior := range []string{"cold", "dropped", "closed"} {
			t.Run(fmt.Sprintf("%s/previous=%s", state, prior), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var ids []string
					for n := range 40 {
						ids = append(ids, fmt.Sprintf("article%d@x", n))
					}
					var providers []config.UsenetProvider
					var lines []*awayLine
					for i, name := range []string{"first", "next"} {
						srv := nntptest.Start(t, nntptest.Options{Pipe: true, Username: "viewer", Password: "test", Latency: 60 * time.Millisecond})
						for _, id := range ids {
							addSeg(t, srv, id, []byte("movie"))
						}
						cfg := srv.Provider(name, 10)
						cfg.Host, cfg.Priority = name+".invalid", i
						providers = append(providers, cfg)
						lines = append(lines, &awayLine{srv: srv})
					}
					if state == "busy" {
						lines[0].answer = "busy"
					}
					f := New(providers, Options{MinIdle: -1, KeepAlive: -1, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						host, _, _ := net.SplitHostPort(addr)
						if host == "first.invalid" {
							return lines[0].dial(ctx, network, addr)
						}
						return lines[1].dial(ctx, network, addr)
					}})
					defer f.Close()
					p := poolFor(t, f, "first")
					var opened []*Conn
					for prior != "cold" && len(opened) < 2 {
						c, err := p.get(t.Context(), core.PriorityLive)
						if err != nil {
							t.Fatal(err)
						}
						opened = append(opened, c)
					}
					for _, c := range opened {
						if prior == "closed" {
							p.discard(c)
							p.sem.Release(core.PriorityLive)
						} else {
							p.put(c, core.PriorityLive)
						}
					}
					pressed := time.Now()
					lines[0].until.Store(pressed.Add(35 * time.Second).UnixNano())
					var group sync.WaitGroup
					for i := range 2 {
						group.Go(func() {
							ctx, stop := context.WithTimeout(core.WithExplicitPlay(t.Context()), 18*time.Second)
							defer stop()
							sample := ids[i*20 : (i+1)*20]
							found, err := f.StatMany(ctx, sample)
							for _, id := range sample {
								if err == nil && !found[id] {
									t.Errorf("film %d: %s absent", i, id)
									return
								}
							}
							if err != nil || len(found) != len(sample) {
								t.Errorf("film %d: check after %v: %v, %d articles", i, time.Since(pressed), err, len(found))
								return
							}
							data, err := f.Body(ctx, sample[0], nil, core.PriorityLive)
							took := time.Since(pressed)
							bound := 2 * time.Second
							if state == "silent" {
								bound = 5 * time.Second
							}
							if err != nil || string(data) != "movie" || took > bound {
								t.Errorf("film %d: first bytes after %v: %q, %v", i, took, data, err)
							}
							t.Logf("film %d took %v", i, took)
						})
					}
					group.Wait()
					p.mu.Lock()
					ghosts := p.limit.ghosts
					p.mu.Unlock()
					t.Logf("dials %d, teardown refusals %d, ghosts %d", lines[0].dials.Load(), p.teardownRefusals.Load(), ghosts)
					if prior == "cold" && state == "busy" && ghosts != 0 {
						t.Errorf("a rejected sign-in left %d ghosts", ghosts)
					}
				})
			})
		}
	}
}

func TestSlowLoginCanStillJoinThePool(t *testing.T) {
	for _, delay := range []time.Duration{750 * time.Millisecond, 1200 * time.Millisecond} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first := nntptest.Start(t, nntptest.Options{Pipe: true})
				next := nntptest.Start(t, nntptest.Options{Pipe: true})
				for _, s := range []*nntptest.Server{first, next} {
					addSeg(t, s, "a@x", []byte("film"))
				}
				a, b := first.Provider("a", 1), next.Provider("b", 1)
				b.Priority = 1
				a.Host, b.Host = "first.test", "second.test"
				f := New([]config.UsenetProvider{a, b}, Options{KeepAlive: -1, MinIdle: -1, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					host, _, _ := net.SplitHostPort(addr)
					if host == a.Host {
						time.Sleep(delay)
						return first.Dial(ctx, network, addr)
					}
					return next.Dial(ctx, network, addr)
				}})
				defer f.Close()
				data, err := f.Body(core.WithExplicitPlay(t.Context()), "a@x", nil, core.PriorityLive)
				if err != nil || string(data) != "film" {
					t.Fatal(err)
				}
				time.Sleep(delay)
				if first.BodyRequests("a@x")+next.BodyRequests("a@x") != 1 {
					t.Errorf("duplicate BODY: first %+v, second %+v", first.Stats(), next.Stats())
				}
				if delay < loginHeadStart && next.Stats().Accepted != 0 {
					t.Error("went elsewhere before the head start ended")
				}
				if delay > loginHeadStart && next.BodyRequests("a@x") != 1 {
					t.Error("waited for a late first provider")
				}
				if p := poolFor(t, f, "a"); p.establishedCount() != 1 || p.brk.allow() != nil {
					t.Error("lost the first provider")
				}
			})
		})
	}
}

func TestOnlyProviderSlowLoginOnPlay(t *testing.T) {
	for _, delay := range []time.Duration{1500 * time.Millisecond, 3 * time.Second} {
		for _, stat := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/stat=%t", delay, stat), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					s := nntptest.Start(t, nntptest.Options{Pipe: true, Username: "u", Password: "p"})
					addSeg(t, s, "a@x", []byte("film"))
					s.SetFault(func(cmd, arg string) nntptest.Fault {
						if cmd == "AUTHINFO" && strings.HasPrefix(arg, "PASS") {
							return nntptest.Fault{Delay: delay}
						}
						return nntptest.Fault{}
					})
					f := New([]config.UsenetProvider{s.Provider("only", 4)}, Options{KeepAlive: -1, MinIdle: -1, DialContext: s.Dial})
					defer f.Close()
					ctx := core.WithExplicitPlay(t.Context())
					start := time.Now()
					if stat {
						found, err := f.StatMany(ctx, []string{"a@x"})
						if err != nil || !found["a@x"] {
							t.Fatalf("STAT after %v: %v, %v", time.Since(start), found, err)
						}
					}
					data, err := f.Body(ctx, "a@x", nil, core.PriorityLive)
					if err != nil || string(data) != "film" || time.Since(start) != delay || s.Stats().Accepted != 1 {
						t.Fatalf("BODY after %v: %q, %v, %d connections", time.Since(start), data, err, s.Stats().Accepted)
					}
				})
			})
		}
	}
}
