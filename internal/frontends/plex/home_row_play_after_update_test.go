package plex

import (
	"context"
	"maps"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/braedonsaunders/ether/internal/core"
	"github.com/braedonsaunders/ether/internal/experience"
	"github.com/braedonsaunders/ether/internal/frontend"
	"github.com/braedonsaunders/ether/internal/store"
)

// D17: right after the update, playing or shuffling a whole row from
// Plex's Home fails until Home has been opened twice. The first Home
// after a restart is the stored one, under the old scope (here: the
// viewer's picture moved, as in the grey-tiles rows). Playing the row
// from that stored Home, before Home is opened again, must already
// work, with the row of whoever asks.
func TestStoredHomeRowPlaysBeforeSecondOpening(t *testing.T) {
	db, err := store.OpenPath(t.Context(), filepath.Join(t.TempDir(), "home.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	viewer := core.User{ID: 3, PlexID: 3003, Username: "kid", MaxContentRating: "PG"}
	viewer.Thumb = "https://plex.tv/users/3/avatar?c=1"
	kept := &keptPages{pages: map[string][]byte{}}
	users := map[string]core.User{"viewer": viewer}
	var changes atomic.Int64
	rows := &ownRowRecommender{changes: &changes}
	start := func() *fixture {
		f := newFixture(func(d *testServerDeps) {
			d.DB, d.DisableEnrichment = db, true
			d.Recommender = rows
			catalog := d.Catalog.(*fakeCatalog)
			for n := range int64(40) {
				film := rows.film(viewer.ID, n+1)
				catalog.titles[film.Key] = film
			}
			d.Catalog = batchCatalog{catalog, nil, nil, nil}
			setDepsAuth(d, &fakeAuth{users: maps.Clone(users)})
			d.HomeCache = &testHomeCache{Revision: func(context.Context, *core.User) (experience.HomeRevision, error) {
				n := changes.Load()
				return experience.HomeRevision{ScopedSectionHubs: true, Viewer: "1.1.1.1.1.1.1.0", Policy: n, MovieHubs: frontend.SectionHubRevision{Visibility: n}}, nil
			}}
		})
		f.srv.mutateHost(func(host *frontend.Host) {
			host.PersonalHomes = kept
			host.SavedPageInputs = func(context.Context, *frontend.Viewer) (string, string, error) { return "rights", "layout", nil }
		})
		return f
	}
	f := start()
	defer func() { f.srv.Close() }()

	var firstKey string
	w := f.get(t, "/hubs/promoted?count=12", "Accept", "application/json", "X-Plex-Token", "viewer")
	if w.Code != http.StatusOK {
		t.Fatalf("first Home: %d", w.Code)
	}
	for _, hub := range decodeShelfContainer(t, w.Body.Bytes()).Hub {
		if hub.HubIdentifier == "trending.week.movie" {
			firstKey = hub.Key
		}
	}
	if firstKey == "" {
		t.Fatal("the row is not on Home")
	}
	homeQuiet(f.srv)
	waitShelfWrites(t, f.srv)

	// The update: a changed rating, a new picture and a restart.
	changes.Add(1)
	viewer.Thumb = "https://plex.tv/users/3/avatar?c=2"
	users["viewer"] = viewer
	f.srv.Close()
	f = start()

	want := []string{}
	for n := range int64(40) {
		if film := rows.film(viewer.ID, n+1); film.ContentRating == "G" {
			want = append(want, film.Key.String())
		}
	}
	for _, extra := range []string{"", "&shuffle=1"} {
		w := f.request(t, http.MethodPost, "/playQueues?type=video"+extra+"&uri="+url.QueryEscape(firstKey),
			map[string]string{"Accept": "application/json", "X-Plex-Token": "viewer"})
		if w.Code != http.StatusOK {
			t.Fatalf("play the stored row%s before Home is opened again: %d %s", extra, w.Code, w.Body.String())
		}
		mc := decodeShelfContainer(t, w.Body.Bytes())
		got := []string{}
		for _, item := range mc.Metadata {
			got = append(got, item.RatingKey)
		}
		slices.Sort(got)
		sortedWant := append([]string(nil), want...)
		slices.Sort(sortedWant)
		if !slices.Equal(got, sortedWant) {
			t.Fatalf("play the stored row%s: got %v, want %v", extra, got, sortedWant)
		}
	}
}
