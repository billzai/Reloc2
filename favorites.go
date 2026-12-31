package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// favorite is a saved point on the selection page.
type favorite struct {
	ID           string  `json:"id"`
	Name         string  `json:"name"`
	Latitude     float64 `json:"latitude"`
	Longitude    float64 `json:"longitude"`
	Accuracy     int     `json:"accuracy"`
	RandomRadius float64 `json:"randomRadius"`
	CreatedAt    string  `json:"createdAt,omitempty"`
}

type favoriteStore struct {
	mu        sync.RWMutex
	path      string
	items     []favorite
	updatedAt string
	logf      func(format string, args ...any)
	onChange  func()
}

type favoritesFile struct {
	UpdatedAt string     `json:"updatedAt,omitempty"`
	Items     []favorite `json:"items"`
}

func nowISO() string {
	return time.Now().In(utcPlus8).Format("2006-01-02T15:04:05.000-07:00")
}

// Snapshot returns a copy of all favorites and the list-level update time.
func (s *favoriteStore) Snapshot() ([]favorite, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]favorite, len(s.items))
	copy(out, s.items)
	return out, s.updatedAt
}

// ApplyRemote replaces the whole list with data synced from the peer server
// without changing its timestamp (prevents sync ping-pong).
func (s *favoriteStore) ApplyRemote(items []favorite, updatedAt string) error {
	if updatedAt == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = sanitizeFavorites(items)
	s.updatedAt = updatedAt
	return s.persistLocked()
}

func sanitizeFavorites(items []favorite) []favorite {
	out := make([]favorite, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, it := range items {
		if math.IsNaN(it.Latitude) || math.IsNaN(it.Longitude) || !validLatLon(it.Latitude, it.Longitude) {
			continue
		}
		if it.ID == "" {
			it.ID = newFavoriteID()
		}
		if seen[it.ID] {
			continue
		}
		if it.Name == "" {
			it.Name = "未命名地点"
		}
		if r := []rune(it.Name); len(r) > 60 {
			it.Name = string(r[:60])
		}
		if it.Accuracy <= 0 {
			it.Accuracy = 25
		}
		if it.RandomRadius < 0 || math.IsNaN(it.RandomRadius) || math.IsInf(it.RandomRadius, 0) {
			it.RandomRadius = 0
		}
		seen[it.ID] = true
		out = append(out, it)
	}
	return out
}

func newFavoriteStore(path string, logf func(string, ...any)) *favoriteStore {
	s := &favoriteStore{path: path, logf: logf}
	if s.logf == nil {
		s.logf = log.Printf
	}
	s.load()
	return s
}

func (s *favoriteStore) load() {
	if s.path == "" {
		return
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		if !os.IsNotExist(err) {
			s.logf("[RELOC] 读取收藏文件 %s 失败: %v", s.path, err)
		}
		return
	}
	trimmed := bytes.TrimSpace(data)
	var ff favoritesFile
	if len(trimmed) > 0 && trimmed[0] == '[' {
		// Legacy format: plain JSON array.
		if err := json.Unmarshal(trimmed, &ff.Items); err != nil {
			s.logf("[RELOC] 解析收藏文件 %s 失败: %v", s.path, err)
			return
		}
	} else if err := json.Unmarshal(trimmed, &ff); err != nil {
		s.logf("[RELOC] 解析收藏文件 %s 失败: %v", s.path, err)
		return
	}
	s.items = sanitizeFavorites(ff.Items)
	s.updatedAt = ff.UpdatedAt
	if s.updatedAt == "" && len(s.items) > 0 {
		// Legacy file (plain array) had no list-level timestamp. Use file mtime
		// so peer sync can tell which side is newer, then upgrade the format.
		if info, err := os.Stat(s.path); err == nil {
			s.updatedAt = info.ModTime().In(utcPlus8).Format("2006-01-02T15:04:05.000-07:00")
		} else {
			s.updatedAt = nowISO()
		}
		_ = s.persistLocked()
	}
	s.logf("[RELOC] 已加载收藏点 %d 个", len(s.items))
}

func (s *favoriteStore) List() []favorite {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]favorite, len(s.items))
	copy(out, s.items)
	return out
}

func newFavoriteID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 16)
}

func (s *favoriteStore) Add(name string, lat, lon float64, acc int, radius float64) (favorite, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		name = "未命名地点"
	}
	if r := []rune(name); len(r) > 60 {
		name = string(r[:60])
	}
	if math.IsNaN(lat) || math.IsNaN(lon) || math.IsInf(lat, 0) || math.IsInf(lon, 0) {
		return favorite{}, fmt.Errorf("坐标无效")
	}
	if lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return favorite{}, fmt.Errorf("坐标超出范围")
	}
	if acc <= 0 {
		acc = 25
	}
	if math.IsNaN(radius) || math.IsInf(radius, 0) || radius < 0 {
		radius = 0
	}
	it := favorite{
		ID:           newFavoriteID(),
		Name:         name,
		Latitude:     lat,
		Longitude:    lon,
		Accuracy:     acc,
		RandomRadius: radius,
		CreatedAt:    time.Now().In(utcPlus8).Format("2006-01-02T15:04:05.000-07:00"),
	}
	s.mu.Lock()
	if len(s.items) >= 200 {
		s.mu.Unlock()
		return favorite{}, fmt.Errorf("收藏已满（最多 200 个）")
	}
	oldTime := s.updatedAt
	s.items = append(s.items, it)
	s.updatedAt = nowISO()
	if err := s.persistLocked(); err != nil {
		s.items = s.items[:len(s.items)-1]
		s.updatedAt = oldTime
		s.mu.Unlock()
		return favorite{}, err
	}
	cb := s.onChange
	s.mu.Unlock()
	if cb != nil {
		cb()
	}
	return it, nil
}

func (s *favoriteStore) Delete(id string) (bool, error) {
	s.mu.Lock()
	for i, it := range s.items {
		if it.ID != id {
			continue
		}
		old := append([]favorite(nil), s.items...)
		oldTime := s.updatedAt
		s.items = append(s.items[:i:i], s.items[i+1:]...)
		s.updatedAt = nowISO()
		if err := s.persistLocked(); err != nil {
			s.items = old
			s.updatedAt = oldTime
			s.mu.Unlock()
			return false, err
		}
		cb := s.onChange
		s.mu.Unlock()
		if cb != nil {
			cb()
		}
		return true, nil
	}
	s.mu.Unlock()
	return false, nil
}

func (s *favoriteStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	ff := favoritesFile{UpdatedAt: s.updatedAt, Items: s.items}
	if ff.Items == nil {
		ff.Items = []favorite{}
	}
	data, err := json.MarshalIndent(ff, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(s.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".reloc-fav-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		os.Remove(tmpName)
		return err
	}
	return nil
}

// favoritesJSON implements the GET API used by the selection page:
//
//	?action=list (default)          list favorites
//	?action=add&name=&lat=&lon=&acc=&randomRadius=   add a favorite
//	?action=delete&id=              delete a favorite
func (s *favoriteStore) favoritesJSON(r *http.Request) []byte {
	q := r.URL.Query()
	action := q.Get("action")
	if action == "" {
		action = "list"
	}
	respond := func(m map[string]any) []byte {
		b, _ := json.Marshal(m)
		return b
	}
	switch action {
	case "list":
		items, updatedAt := s.Snapshot()
		m := map[string]any{"success": true, "items": items}
		if updatedAt != "" {
			m["updatedAt"] = updatedAt
		}
		return respond(m)
	case "export":
		items, updatedAt := s.Snapshot()
		return respond(map[string]any{
			"success":    true,
			"exportedAt": nowISO(),
			"updatedAt":  updatedAt,
			"items":      items,
		})
	case "import":
		data := q.Get("data")
		if data == "" && r.Body != nil && (r.Method == http.MethodPost || r.Method == http.MethodPut) {
			raw, err := io.ReadAll(io.LimitReader(r.Body, (512<<10)+1))
			_ = r.Body.Close()
			if err != nil {
				return respond(map[string]any{"success": false, "error": "读取导入内容失败"})
			}
			if len(raw) > 512<<10 {
				return respond(map[string]any{"success": false, "error": "导入文件过大（上限 512 KiB）"})
			}
			trimmed := bytes.TrimSpace(raw)
			var wrap struct {
				Data json.RawMessage `json:"data"`
			}
			if len(trimmed) > 0 && trimmed[0] == '{' && json.Unmarshal(trimmed, &wrap) == nil && len(wrap.Data) > 0 {
				var innerStr string
				if json.Unmarshal(wrap.Data, &innerStr) == nil {
					data = innerStr
				} else {
					data = string(wrap.Data)
				}
			} else {
				data = string(trimmed)
			}
		}
		return respond(s.importFavorites(data))
	case "add":
		lonStr := q.Get("lon")
		if lonStr == "" {
			lonStr = q.Get("longitude")
		}
		latStr := q.Get("lat")
		if latStr == "" {
			latStr = q.Get("latitude")
		}
		lon, okLon := parseQueryFloat(lonStr)
		lat, okLat := parseQueryFloat(latStr)
		if !okLon || !okLat || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
			return respond(map[string]any{"success": false, "error": "缺少 lon/lat 参数"})
		}
		acc := 25
		accStr := q.Get("acc")
		if accStr == "" {
			accStr = q.Get("accuracy")
		}
		if accStr != "" {
			if v, ok := parseQueryFloat(accStr); ok && v > 0 {
				acc = int(v)
				if acc <= 0 {
					acc = 25
				}
			}
		}
		radius := 0.0
		if rStr := q.Get("randomRadius"); rStr != "" {
			if v, ok := parseQueryFloat(rStr); ok && v >= 0 {
				radius = v
			}
		}
		it, err := s.Add(q.Get("name"), lat, lon, acc, radius)
		if err != nil {
			return respond(map[string]any{"success": false, "error": err.Error()})
		}
		s.logf("[RELOC] 已收藏地点: %s (lon=%.6f lat=%.6f)", it.Name, it.Longitude, it.Latitude)
		items, updatedAt := s.Snapshot()
		return respond(map[string]any{"success": true, "item": it, "items": items, "updatedAt": updatedAt})
	case "delete":
		id := strings.TrimSpace(q.Get("id"))
		if id == "" {
			return respond(map[string]any{"success": false, "error": "缺少 id 参数"})
		}
		ok, err := s.Delete(id)
		if err != nil {
			return respond(map[string]any{"success": false, "error": "删除失败: " + err.Error()})
		}
		if !ok {
			return respond(map[string]any{"success": false, "error": "收藏不存在"})
		}
		s.logf("[RELOC] 已删除收藏: %s", id)
		items, updatedAt := s.Snapshot()
		return respond(map[string]any{"success": true, "items": items, "updatedAt": updatedAt})
	default:
		return respond(map[string]any{"success": false, "error": "未知 action"})
	}
}

// importFavorites merges an exported favorites JSON payload (either
// {"items":[...]} or a bare array) into the store, skipping duplicates.
func (s *favoriteStore) importFavorites(data string) map[string]any {
	data = strings.TrimSpace(data)
	if data == "" {
		return map[string]any{"success": false, "error": "缺少 data 参数"}
	}
	var incoming []favorite
	trimmed := []byte(data)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &incoming); err != nil {
			return map[string]any{"success": false, "error": "JSON 格式不对: " + err.Error()}
		}
	} else {
		var ff favoritesFile
		if err := json.Unmarshal(trimmed, &ff); err != nil {
			return map[string]any{"success": false, "error": "JSON 格式不对: " + err.Error()}
		}
		incoming = ff.Items
	}
	if len(incoming) == 0 {
		return map[string]any{"success": false, "error": "文件里没有收藏数据"}
	}
	incoming = sanitizeFavorites(incoming)
	s.mu.Lock()
	oldItems := append([]favorite(nil), s.items...)
	oldTime := s.updatedAt
	haveID := make(map[string]bool, len(s.items))
	haveSpot := make(map[string]bool, len(s.items))
	spotKey := func(f favorite) string {
		return fmt.Sprintf("%.5f,%.5f,%s", f.Latitude, f.Longitude, strings.ToLower(strings.TrimSpace(f.Name)))
	}
	for _, it := range s.items {
		haveID[it.ID] = true
		haveSpot[spotKey(it)] = true
	}
	added := 0
	for _, it := range incoming {
		if len(s.items) >= 200 {
			break
		}
		if haveID[it.ID] || haveSpot[spotKey(it)] {
			continue
		}
		s.items = append(s.items, it)
		haveID[it.ID] = true
		haveSpot[spotKey(it)] = true
		added++
	}
	if added > 0 {
		s.updatedAt = nowISO()
		if err := s.persistLocked(); err != nil {
			s.items = oldItems
			s.updatedAt = oldTime
			s.mu.Unlock()
			return map[string]any{"success": false, "error": "保存失败: " + err.Error()}
		}
		s.logf("[RELOC] 导入收藏：文件内 %d 个，新增 %d 个", len(incoming), added)
	}
	cb := s.onChange
	out := make([]favorite, len(s.items))
	copy(out, s.items)
	updatedAt := s.updatedAt
	s.mu.Unlock()
	if added > 0 && cb != nil {
		cb()
	}
	return map[string]any{"success": true, "imported": added, "total": len(out), "items": out, "updatedAt": updatedAt}
}

func isFavoriteReadAction(r *http.Request) bool {
	if r.Method == http.MethodPost {
		return false
	}
	action := r.URL.Query().Get("action")
	return action == "" || action == "list" || action == "export"
}

func (s *server) favoritesResponse(req *http.Request) *http.Response {
	h := http.Header{}
	addSettingsHeaders(h)
	resp := &http.Response{
		Proto:      "HTTP/1.1",
		ProtoMajor: 1,
		ProtoMinor: 1,
		Header:     h,
		Request:    req,
	}
	if req.Method == http.MethodOptions {
		resp.Status = "204 No Content"
		resp.StatusCode = http.StatusNoContent
		resp.Body = http.NoBody
		return resp
	}
	if !isFavoriteReadAction(req) && !s.checkAPIToken(req) {
		body := []byte(`{"success":false,"error":"unauthorized"}`)
		resp.Status = "401 Unauthorized"
		resp.StatusCode = http.StatusUnauthorized
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		return resp
	}
	var body []byte
	if s.favs != nil {
		body = s.favs.favoritesJSON(req)
	} else {
		body = []byte(`{"success":false,"error":"收藏存储未初始化"}`)
	}
	resp.Status = "200 OK"
	resp.StatusCode = http.StatusOK
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleFavoritesHTTP(w http.ResponseWriter, r *http.Request) {
	addSettingsHeaders(w.Header())
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, HEAD, POST, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !isFavoriteReadAction(r) && !s.checkAPIToken(r) {
		writeUnauthorizedJSON(w)
		return
	}
	var body []byte
	if s.favs != nil {
		body = s.favs.favoritesJSON(r)
	} else {
		body = []byte(`{"success":false,"error":"收藏存储未初始化"}`)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}
