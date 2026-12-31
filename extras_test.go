package main

import (
	"encoding/json"
	"io"
	"log"
	"os"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

func TestHistoryStore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reloc-history.json")
	h := newHistoryStore(path)
	h.Add(121.0, 25.0, 25, 0)
	h.Add(121.0, 25.0, 25, 0) // dedupe same spot
	h.Add(121.1, 25.1, 10, 2)
	if got := h.List(); len(got) != 2 || got[0].Latitude != 25.1 {
		t.Fatalf("history list = %+v", got)
	}
	h2 := newHistoryStore(path) // reload from disk
	if got := h2.List(); len(got) != 2 {
		t.Fatalf("reloaded history = %+v", got)
	}
	if err := h2.Clear(); err != nil {
		t.Fatal(err)
	}
	if got := newHistoryStore(path).List(); len(got) != 0 {
		t.Fatalf("cleared history = %+v", got)
	}
}

func TestStateSaveTriggersCallback(t *testing.T) {
	dir := t.TempDir()
	st := newStateStore(filepath.Join(dir, "reloc-state.json"), nil)
	called := 0
	st.onSave = func(lon, lat float64, acc int, radius float64) {
		called++
		if lon != 121.5 || lat != 25.1 || acc != 25 || radius != 3 {
			t.Fatalf("callback args: %f %f %d %f", lon, lat, acc, radius)
		}
	}
	r := 3.0
	if err := st.Save(121.5, 25.1, 25, &r); err != nil {
		t.Fatal(err)
	}
	if called != 1 {
		t.Fatalf("callback called %d times", called)
	}
	// cleared state keeps an updatedAt timestamp for peer sync
	if err := st.Clear(); err != nil {
		t.Fatal(err)
	}
	snap := st.Snapshot()
	if snap.Latitude != nil || snap.UpdatedAt == "" {
		t.Fatalf("clear snapshot = %+v", snap)
	}
	if _, ok := st.Target(); ok {
		t.Fatal("cleared state should be passthrough")
	}
	// reload cleared state keeps updatedAt
	st2 := newStateStore(filepath.Join(dir, "reloc-state.json"), nil)
	if _, ok := st2.Target(); ok {
		t.Fatal("reloaded cleared state should be passthrough")
	}
	if st2.Snapshot().UpdatedAt == "" {
		t.Fatal("reloaded cleared state lost updatedAt")
	}
}

func TestFavoritesExportImport(t *testing.T) {
	dir := t.TempDir()
	fs := newFavoriteStore(filepath.Join(dir, "reloc-favorites.json"), nil)
	if _, err := fs.Add("A", 25.0, 121.0, 25, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Add("B", 14.6, 121.0, 25, 2); err != nil {
		t.Fatal(err)
	}
	exportReq := httptest.NewRequest(http.MethodGet, "/reloc-settings/favorites?action=export", nil)
	exportBody := fs.favoritesJSON(exportReq)
	var exp map[string]any
	if err := json.Unmarshal(exportBody, &exp); err != nil {
		t.Fatal(err)
	}
	items := exp["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("export items = %d", len(items))
	}
	// import into an empty store
	fs2 := newFavoriteStore(filepath.Join(dir, "reloc-favorites2.json"), nil)
	q := url.Values{}
	q.Set("action", "import")
	q.Set("data", string(exportBody))
	req := httptest.NewRequest(http.MethodGet, "/reloc-settings/favorites?"+q.Encode(), nil)
	var imp map[string]any
	if err := json.Unmarshal(fs2.favoritesJSON(req), &imp); err != nil {
		t.Fatal(err)
	}
	if imp["success"] != true || int(imp["imported"].(float64)) != 2 || len(fs2.List()) != 2 {
		t.Fatalf("import result = %v", imp)
	}
	// re-import must not duplicate
	req2 := httptest.NewRequest(http.MethodGet, "/reloc-settings/favorites?"+q.Encode(), nil)
	if err := json.Unmarshal(fs2.favoritesJSON(req2), &imp); err != nil {
		t.Fatal(err)
	}
	if int(imp["imported"].(float64)) != 0 {
		t.Fatalf("duplicate import added %v", imp["imported"])
	}
	// reload from disk (new object format)
	fs3 := newFavoriteStore(filepath.Join(dir, "reloc-favorites2.json"), nil)
	if len(fs3.List()) != 2 {
		t.Fatalf("reloaded favorites = %d", len(fs3.List()))
	}
	_, upd := fs3.Snapshot()
	if upd == "" {
		t.Fatal("favorites updatedAt missing after reload")
	}
}

func TestLegacyFavoritesArrayLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "reloc-favorites.json")
	legacy := `[{"id":"abc","name":"old","latitude":25,"longitude":121,"accuracy":25,"randomRadius":0}]`
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	fs := newFavoriteStore(path, nil)
	if items := fs.List(); len(items) != 1 || items[0].Name != "old" {
		t.Fatalf("legacy load = %+v", items)
	}
	if _, upd := fs.Snapshot(); upd == "" {
		t.Fatal("legacy favorites should get a migrated updatedAt")
	}
}

func TestPeerSyncStateAndFavorites(t *testing.T) {
	dir1, dir2 := t.TempDir(), t.TempDir()
	st1 := newStateStore(filepath.Join(dir1, "reloc-state.json"), nil)
	st2 := newStateStore(filepath.Join(dir2, "reloc-state.json"), nil)
	s1, err := newServer(serverConfig{logger: testLogger()}, st1)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := newServer(serverConfig{logger: testLogger()}, st2)
	if err != nil {
		t.Fatal(err)
	}
	// primary (s2) has newer data
	time.Sleep(1100 * time.Millisecond)
	if err := st2.Save(121.538, 25.059, 25, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.favs.Add("Taipei", 25.059, 121.538, 25, 0); err != nil {
		t.Fatal(err)
	}
	ts2 := httptest.NewServer(s2.uiHandler())
	defer ts2.Close()
	s1.setPeer(ts2.URL)
	s1.syncOnce()
	tgt, ok := st1.Target()
	if !ok || tgt.Latitude != 25.059 || tgt.Longitude != 121.538 {
		t.Fatalf("state not synced: %+v ok=%v", tgt, ok)
	}
	if favs := s1.favs.List(); len(favs) != 1 || favs[0].Name != "Taipei" {
		t.Fatalf("favorites not synced: %+v", favs)
	}
	// timestamps are preserved -> second sync is a no-op (no ping-pong)
	before, _ := s1.favs.Snapshot()
	_, t1 := s1.favs.Snapshot()
	time.Sleep(20 * time.Millisecond)
	s1.syncOnce()
	after, _ := s1.favs.Snapshot()
	_, t2 := s1.favs.Snapshot()
	if t1 != t2 || len(before) != len(after) {
		t.Fatalf("sync ping-pong detected: %s -> %s", t1, t2)
	}
	// newer clear on s1 propagates back to s2
	time.Sleep(1100 * time.Millisecond)
	if err := st1.Clear(); err != nil {
		t.Fatal(err)
	}
	ts1 := httptest.NewServer(s1.uiHandler())
	defer ts1.Close()
	s2.setPeer(ts1.URL)
	s2.syncOnce()
	if _, ok := st2.Target(); ok {
		t.Fatal("clear did not propagate to peer")
	}
}

func testLogger() *log.Logger { return log.New(io.Discard, "", 0) }
