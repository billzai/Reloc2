package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type peerState struct {
	Success      bool     `json:"success"`
	Latitude     *float64 `json:"latitude"`
	Longitude    *float64 `json:"longitude"`
	Accuracy     int      `json:"accuracy"`
	RandomRadius float64  `json:"randomRadius"`
	UpdatedAt    string   `json:"updatedAt"`
}

type peerFavorites struct {
	UpdatedAt string     `json:"updatedAt"`
	Items     []favorite `json:"items"`
}

// syncSnapshot is the single payload exchanged between primary and backup.
type syncSnapshot struct {
	Success   bool          `json:"success,omitempty"`
	State     peerState     `json:"state"`
	Favorites peerFavorites `json:"favorites"`
}

func parseISO(t string) time.Time {
	t = strings.TrimSpace(t)
	if t == "" {
		return time.Time{}
	}
	if v, err := time.Parse(time.RFC3339Nano, t); err == nil {
		return v
	}
	if v, err := time.Parse("2006-01-02T15:04:05.000-07:00", t); err == nil {
		return v
	}
	return time.Time{}
}

func (s *server) buildSnapshot() syncSnapshot {
	snap := syncSnapshot{Success: true}
	if s.store != nil {
		st := s.store.Snapshot()
		snap.State = peerState{
			Success:      st.Latitude != nil && st.Longitude != nil,
			Latitude:     st.Latitude,
			Longitude:    st.Longitude,
			Accuracy:     st.Accuracy,
			RandomRadius: st.RandomRadius,
			UpdatedAt:    st.UpdatedAt,
		}
	}
	if s.favs != nil {
		items, updatedAt := s.favs.Snapshot()
		snap.Favorites = peerFavorites{UpdatedAt: updatedAt, Items: items}
	}
	return snap
}

// applySnapshot adopts whichever side has the newer timestamp for state and
// favorites independently (last-writer-wins). Timestamps are preserved so the
// two servers converge without ping-pong.
func (s *server) applySnapshot(snap syncSnapshot, fromPush bool) {
	src := "对端"
	if fromPush {
		src = "对端推送"
	}
	if s.store != nil && snap.State.UpdatedAt != "" {
		local := s.store.Snapshot()
		if parseISO(snap.State.UpdatedAt).After(parseISO(local.UpdatedAt)) {
			var lon, lat *float64
			if snap.State.Success && snap.State.Latitude != nil && snap.State.Longitude != nil {
				lon, lat = snap.State.Longitude, snap.State.Latitude
			}
			if err := s.store.ApplyRemote(lon, lat, snap.State.Accuracy, snap.State.RandomRadius, snap.State.UpdatedAt); err == nil {
				if lon != nil && lat != nil {
					s.log.Printf("[RELOC] 已从%s同步坐标: lon=%.6f lat=%.6f (%s)", src, *lon, *lat, snap.State.UpdatedAt)
				} else {
					s.log.Printf("[RELOC] 已从%s同步为空坐标（透传） (%s)", src, snap.State.UpdatedAt)
				}
			}
		}
	}
	if s.favs != nil && snap.Favorites.UpdatedAt != "" {
		_, localTime := s.favs.Snapshot()
		if parseISO(snap.Favorites.UpdatedAt).After(parseISO(localTime)) {
			if err := s.favs.ApplyRemote(snap.Favorites.Items, snap.Favorites.UpdatedAt); err == nil {
				s.log.Printf("[RELOC] 已从%s同步收藏 %d 个 (%s)", src, len(snap.Favorites.Items), snap.Favorites.UpdatedAt)
			}
		}
	}
}

func (s *server) syncClient() *http.Client {
	if s.syncHTTP != nil {
		return s.syncHTTP
	}
	s.syncHTTP = &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConns:        2,
			MaxIdleConnsPerHost: 1,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}
	return s.syncHTTP
}

func (s *server) peerURL(path string) string {
	return strings.TrimRight(s.peer, "/") + path
}

// syncOnce pulls a single combined snapshot from the peer (reconciliation pass).
func (s *server) syncOnce() {
	if s.peer == "" || s.store == nil {
		return
	}
	resp, err := s.syncClient().Get(s.peerURL("/reloc-sync/snapshot"))
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return
	}
	var snap syncSnapshot
	if json.Unmarshal(data, &snap) == nil {
		s.applySnapshot(snap, false)
	}
}

// pushSnapshot immediately sends the local snapshot to the peer after a local
// change (save/clear/favorite add/delete), so the backup stays hot without
// constant polling.
func (s *server) pushSnapshot() {
	if s.peer == "" || s.store == nil {
		return
	}
	body, err := json.Marshal(s.buildSnapshot())
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, s.peerURL("/reloc-sync/apply"), bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.syncClient().Do(req)
	if err != nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
}

func (s *server) syncLoop(ctx context.Context) {
	if s.peer == "" {
		return
	}
	// Push-on-change keeps peers in sync in near real time; the periodic pull
	// is only a low-bandwidth reconciliation pass (every 5 minutes).
	ticker := time.NewTicker(300 * time.Second)
	defer ticker.Stop()
	s.syncOnce()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.syncOnce()
		}
	}
}

func (s *server) handleSyncSnapshotHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, _ := json.Marshal(s.buildSnapshot())
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Length", strconvItoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}

func (s *server) handleSyncApplyHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	_ = r.Body.Close()
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	var snap syncSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	s.applySnapshot(snap, true)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = io.WriteString(w, `{"success":true}`)
}

func strconvItoa(n int) string {
	return fmt.Sprintf("%d", n)
}
