package resolver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/braedonsaunders/ether/internal/config"
	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/stream"
	"github.com/braedonsaunders/ether/internal/usenet"
	"github.com/braedonsaunders/ether/internal/usenet/nntptest"
)

// cutConn is a connection that breaks once its server is away.
type cutConn struct {
	net.Conn
	away func() bool
}

func (c cutConn) Read(p []byte) (int, error) {
	if c.away() {
		return 0, syscall.ECONNRESET
	}
	return c.Conn.Read(p)
}

// newsAndTorrent checks Usenet copies at the news providers. The torrent is ready.
type newsAndTorrent struct {
	engine *stream.Engine
	nzb    []byte
}

func (h newsAndTorrent) Check(ctx context.Context, doc []byte) (bool, error) {
	if !bytes.Equal(doc, h.nzb) {
		return true, nil
	}
	return h.engine.Check(ctx, doc)
}

func (h newsAndTorrent) FetchNZB(ctx context.Context, r core.Release) ([]byte, error) {
	if r.Protocol == core.ProtocolTorrent {
		return []byte("torrent"), nil
	}
	return h.nzb, nil
}

type newsIndexer struct {
	*fakeIndexer
	newsAndTorrent
}

func (x newsIndexer) FetchNZB(ctx context.Context, r core.Release) ([]byte, error) {
	return x.newsAndTorrent.FetchNZB(ctx, r)
}

// Usenet comes first and a torrent of the title is ready. Both news providers are away
// when somebody presses Play: the torrent plays soon, however the providers fail.
func TestAReadyTorrentPlaysWhileTheNewsProvidersAreAway(t *testing.T) {
	for _, away := range []string{"refused", "full", "silent", "silent alone"} {
		t.Run(away, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				payload := make([]byte, 2<<20)
				_, _ = rand.NewChaCha8([32]byte{1}).Read(payload)
				files := map[string][]byte{"The.Signal.1999.1080p.WEB-DL.mkv": payload}
				var out atomic.Int64
				gone := func() bool { return time.Now().UnixNano() < out.Load() }
				servers := map[string]*nntptest.Server{}
				var providers []config.UsenetProvider
				var nzb []byte
				names := []string{"one", "two"}
				if away == "silent alone" {
					names = names[:1]
				}
				for _, name := range names {
					srv := nntptest.Start(t, nntptest.Options{Pipe: true, Latency: 20 * time.Millisecond})
					post, err := srv.Post(files, 64<<10, nntptest.PostOptions{})
					if err != nil {
						t.Fatal(err)
					}
					nzb = post.NZB
					p := srv.Provider(name, 10)
					p.Host = name + ".test"
					servers[name], providers = srv, append(providers, p)
				}
				news := usenet.New(providers, usenet.Options{MinIdle: 2, KeepAlive: -1,
					DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
						host, _, _ := net.SplitHostPort(addr)
						if !gone() {
							c, err := servers[host[:3]].Dial(ctx, network, addr)
							if err != nil {
								return nil, err
							}
							return cutConn{c, gone}, nil
						}
						if away == "refused" {
							return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
						}
						near, far := net.Pipe()
						if away == "full" {
							go func() {
								_, _ = far.Write([]byte("502 too many connections\r\n"))
								_ = far.Close()
							}()
						}
						return near, nil
					}})
				defer news.Close()
				engine := stream.New(news, nothingCached{}, stream.Options{}, nil)
				defer engine.Close()
				both := newsAndTorrent{engine, nzb}

				cfg := testCfg()
				cfg.Resolver.SourcePreference = PreferUsenet
				releases := routingReleases("The.Signal.1999.1080p.WEB-DL.DDP5.1.H.264-TORRENT")
				s := New(newsIndexer{&fakeIndexer{releases: releases}, both}, both, nil, cfg, Options{Verifier: news})
				defer s.Close()
				s.SetSourceSignals(cachedSet{hashA: true})
				ctx := core.WithExplicitPlay(core.WithIndexerPurpose(t.Context(), core.IndexerPurposePlayback))
				req := core.ResolveRequest{Title: matrixTitle(), Client: webCaps()}
				if ok, err := engine.Check(t.Context(), nzb); err != nil || !ok { // opens connections
					t.Fatal(ok, err)
				}
				synctest.Wait()
				out.Store(time.Now().Add(35 * time.Second).UnixNano())
				time.Sleep(3 * time.Second)
				pressed := time.Now()
				res, err := s.Resolve(ctx, req)
				if err != nil {
					t.Fatalf("after %v: %v", time.Since(pressed), err)
				}
				if took := time.Since(pressed); res.Release.Protocol != core.ProtocolTorrent || took > 4*time.Second {
					t.Errorf("%s after %v", res.Release.ID, took)
				} else {
					t.Logf("%s after %v", res.Release.ID, took)
				}
			})
		})
	}
}

func TestFullAccountsOnPlay(t *testing.T) {
	for _, count := range []int{0, 1, 4, 10} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := nntptest.Start(t, nntptest.Options{Pipe: true, Username: "user", Password: "pass", Latency: 20 * time.Millisecond})
				payload := make([]byte, 2<<20)
				_, _ = rand.NewChaCha8([32]byte{2}).Read(payload)
				post, err := srv.Post(map[string][]byte{"The.Signal.1999.1080p.WEB-DL.mkv": payload}, 64<<10, nntptest.PostOptions{})
				if err != nil {
					t.Fatal(err)
				}
				var ready atomic.Bool
				srv.SetFault(func(cmd, arg string) nntptest.Fault {
					if cmd == "AUTHINFO" && arg == "PASS pass" && !ready.Load() {
						return nntptest.Fault{Code: 502, Text: "too many connections"}
					}
					return nntptest.Fault{}
				})
				p, q := srv.Provider("first", 10), srv.Provider("second", 10)
				p.Host, q.Host = "one.test", "two.test"
				news := usenet.New([]config.UsenetProvider{p, q}, usenet.Options{MinIdle: -1, KeepAlive: -1, DialContext: srv.Dial})
				defer news.Close()
				engine := stream.New(news, nothingCached{}, stream.Options{}, nil)
				defer engine.Close()
				both := newsAndTorrent{engine, post.NZB}
				cfg := testCfg()
				cfg.Resolver.SourcePreference = PreferUsenet
				cfg.Resolver.MaxCandidates = 12
				releases := routingReleases("The.Signal.1999.1080p.WEB-DL.DDP5.1.H.264-TORRENT")
				if count == 0 {
					releases = releases[:1]
				}
				for i := 1; i < count; i++ {
					r := rel(fmt.Sprintf("copy%d", i), fmt.Sprintf("The.Signal.1999.1080p.WEB-DL.DDP5.1.H.264-GRP%d", i), 8000+int64(i))
					r.NZBURL = r.ID
					releases = append(releases, r)
				}
				s := New(newsIndexer{&fakeIndexer{releases: releases}, both}, both, nil, cfg, Options{Verifier: news, UsenetServing: news.HasServingProvider})
				defer s.Close()
				s.SetSourceSignals(cachedSet{hashA: true})
				ctx := core.WithExplicitPlay(core.WithIndexerPurpose(t.Context(), core.IndexerPurposePlayback))
				req := core.ResolveRequest{Title: matrixTitle(), Client: webCaps()}
				if count == 0 {
					start := time.Now()
					if _, err := s.Resolve(ctx, req); !errors.Is(err, core.ErrSourceResting) || time.Since(start) > time.Second {
						t.Fatalf("cold news alone after %v: %v", time.Since(start), err)
					}
					return
				}
				for i := range 3 {
					want := core.ProtocolTorrent
					if i == 1 {
						only := append([]core.Release{releases[0]}, releases[2:]...)
						other := New(newsIndexer{&fakeIndexer{releases: only}, both}, both, nil, cfg, Options{Verifier: news, UsenetServing: news.HasServingProvider})
						defer other.Close()
						before := time.Now()
						if _, err := other.Resolve(ctx, req); !errors.Is(err, core.ErrSourceResting) || time.Since(before) != 0 {
							t.Errorf("only news after %v: %v", time.Since(before), err)
						}
						for _, r := range only {
							if s.recentlyFailedRelease(r) {
								t.Errorf("account refusal held against %s", r.ID)
							}
						}
					}
					if i == 2 {
						ready.Store(true)
						time.Sleep(3 * time.Minute)
						want = core.ProtocolUsenet
					}
					start := time.Now()
					res, err := s.Resolve(ctx, req)
					if err != nil {
						t.Fatalf("press %d after %v: %v", i, time.Since(start), err)
					}
					took := time.Since(start)
					t.Logf("press %d: %s after %v, %d connections", i, res.Release.ID, took, srv.Stats().Accepted)
					if res.Release.Protocol != want || took >= 3*time.Second || i == 1 && took != 0 {
						t.Errorf("want %s promptly", want)
					}
				}
			})
		})
	}
}
