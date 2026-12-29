package mediabrowser

import (
	"bytes"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/frontend/kit/clientnet"
)

var playlistURIAttribute = regexp.MustCompile(`([:,]URI=")([^"]*)"`)

// Keep the existing layout for clients already using scoped broker URLs.
func (i *instance) serveSessionMedia(w http.ResponseWriter, r *http.Request) {
	parts := strings.SplitN(r.URL.Path, "/", 6)
	if len(parts) != 6 {
		i.serveHLSPlaylist(w, r, nil)
		return
	}
	if path := i.introMediaPath(r, "", parts[3], parts[4], parts[5]); path != "" {
		r = r.Clone(r.Context())
		r.URL.Path, r.URL.RawPath = path, ""
		parts = strings.SplitN(path, "/", 6)
	}
	session, resource := parts[3], parts[5]
	// The address a player keeps for an episode it left names the retired
	// session. Its master read opens that episode again, as a
	// credential-less file's read does, and serves the new session.
	if r.Method == http.MethodGet && resource == "master.m3u8" && i.anon != nil {
		if entry, ok := i.anon.entryBySession(i.peerAddr(r), session); ok && entry.superseded && entry.plan != nil {
			if _, _, live := i.liveAnonymousSession(r, entry); !live {
				if mediaPath, opened := i.openDeferredHLS(r, i.peerAddr(r), entry.item, nil, frontend.Device{}); opened {
					forward := r.Clone(r.Context())
					forward.URL.Path, forward.URL.RawPath = mediaPath, ""
					i.serveSessionMedia(w, forward)
					return
				}
			}
		}
	}
	if r.Method == http.MethodGet && hlsMediaResource(resource) && i.anon != nil {
		tracked := &hlsReadWriter{ResponseWriter: w}
		w = tracked
		defer func() {
			if tracked.status >= 200 && tracked.status < 300 {
				i.anon.noteHLSRead(i.peerAddr(r), session)
			}
		}()
	}
	prefix := requestRedirectPrefix(r, i.host.Origin)
	base := url.URL{Path: clientnet.RedirectPath(prefix, "", r.URL.Path)}
	scope := clientnet.RedirectPath(prefix, "", strings.Join(parts[:5], "/")+"/")
	i.serveHLSPlaylist(w, r, func(body string) string {
		return rewritePlaylistURIs(body, func(raw string) string {
			if target := localPlaylistTarget(raw, &base, scope); target != nil {
				return target.String()
			}
			return raw
		})
	})
}

func (i *instance) serveHLSPlaylist(w http.ResponseWriter, r *http.Request, rewrite func(string) string) {
	if i.protocol == "emby" {
		i.embyMediaHeaders(w, r)
	}
	if rewrite == nil || !strings.HasSuffix(r.URL.Path, ".m3u8") {
		i.host.Sessions.ServeMedia(w, r)
		return
	}
	playlist := &sessionPlaylistResponse{ResponseWriter: w, status: http.StatusOK}
	i.host.Sessions.ServeMedia(playlist, r)
	if playlist.status == http.StatusOK {
		if r.Method == http.MethodHead && strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "mpegurl") {
			// The original length doesn't describe the rewritten GET body.
			w.Header().Del("Content-Length")
		} else if bytes.HasPrefix(playlist.body.Bytes(), []byte("#EXTM3U")) {
			body := rewrite(playlist.body.String())
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(playlist.status)
			_, _ = w.Write([]byte(body))
			return
		}
	}
	w.WriteHeader(playlist.status)
	_, _ = playlist.body.WriteTo(w)
}

func localPlaylistTarget(raw string, base *url.URL, scope string) *url.URL {
	ref, err := url.Parse(raw)
	if err != nil || ref.IsAbs() || ref.Host != "" || strings.HasPrefix(raw, "/") || ref.Path == "" {
		return nil
	}
	target := base.ResolveReference(ref)
	if !strings.HasPrefix(target.Path, scope) {
		return nil
	}
	return target
}

func rewritePlaylistURIs(body string, resolve func(string) string) string {
	lines := strings.Split(body, "\n")
	for n, line := range lines {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "#EXT-X-"):
			lines[n] = playlistURIAttribute.ReplaceAllStringFunc(line, func(attr string) string {
				start := len(`:URI="`)
				return attr[:start] + resolve(attr[start:len(attr)-1]) + `"`
			})
		case trimmed != "" && !strings.HasPrefix(trimmed, "#"):
			lines[n] = strings.Replace(line, trimmed, resolve(trimmed), 1)
		}
	}
	return strings.Join(lines, "\n")
}

type sessionPlaylistResponse struct {
	http.ResponseWriter
	body        bytes.Buffer
	status      int
	wroteHeader bool
}

func (w *sessionPlaylistResponse) WriteHeader(status int) {
	if status < 200 && status != http.StatusSwitchingProtocols {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if !w.wroteHeader {
		w.status = status
		w.wroteHeader = true
	}
}

func (w *sessionPlaylistResponse) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.body.Write(p)
}

func (w *sessionPlaylistResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
