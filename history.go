package main

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type historyEntry struct {
	Latitude     float64 `json:"latitude"`
	Longitude    float64 `json:"longitude"`
	Accuracy     int     `json:"accuracy"`
	RandomRadius float64 `json:"randomRadius"`
	At           string  `json:"at"`
}

type historyStore struct {
	mu    sync.RWMutex
	path  string
	items []historyEntry
}

const historyLimit = 30

func newHistoryStore(path string) *historyStore {
	h := &historyStore{path: path}
	h.load()
	return h
}

func (h *historyStore) load() {
	if h.path == "" {
		return
	}
	data, err := os.ReadFile(h.path)
	if err != nil {
		return
	}
	var items []historyEntry
	if err := json.Unmarshal(data, &items); err != nil {
		return
	}
	valid := items[:0]
	for _, it := range items {
		if math.IsNaN(it.Latitude) || math.IsNaN(it.Longitude) || !validLatLon(it.Latitude, it.Longitude) {
			continue
		}
		if it.Accuracy <= 0 {
			it.Accuracy = 25
		}
		valid = append(valid, it)
	}
	h.items = valid
}

func (h *historyStore) Add(lon, lat float64, acc int, radius float64) {
	if !validLatLon(lat, lon) {
		return
	}
	if acc <= 0 {
		acc = 25
	}
	now := time.Now().In(utcPlus8).Format("2006-01-02T15:04:05.000-07:00")
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]historyEntry, 0, historyLimit)
	out = append(out, historyEntry{Latitude: lat, Longitude: lon, Accuracy: acc, RandomRadius: radius, At: now})
	for _, it := range h.items {
		if math.Abs(it.Latitude-lat) < 1e-5 && math.Abs(it.Longitude-lon) < 1e-5 {
			continue
		}
		if len(out) >= historyLimit {
			break
		}
		out = append(out, it)
	}
	h.items = out
	_ = h.persistLocked()
}

func (h *historyStore) List() []historyEntry {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]historyEntry, len(h.items))
	copy(out, h.items)
	return out
}

func (h *historyStore) Clear() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.items = nil
	return h.persistLocked()
}

func (h *historyStore) persistLocked() error {
	if h.path == "" {
		return nil
	}
	data, err := json.MarshalIndent(h.items, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	dir := filepath.Dir(h.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	tmp, err := os.CreateTemp(dir, ".reloc-hist-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(name)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(name)
		return err
	}
	if err := os.Rename(name, h.path); err != nil {
		os.Remove(name)
		return err
	}
	return nil
}

func (h *historyStore) historyJSON(r *http.Request) []byte {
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
		return respond(map[string]any{"success": true, "items": h.List()})
	case "clear":
		if err := h.Clear(); err != nil {
			return respond(map[string]any{"success": false, "error": "清除失败: " + err.Error()})
		}
		return respond(map[string]any{"success": true, "items": []historyEntry{}})
	default:
		return respond(map[string]any{"success": false, "error": "未知 action"})
	}
}

func (s *server) historyResponse(req *http.Request) *http.Response {
	h := http.Header{}
	addSettingsHeaders(h)
	resp := &http.Response{Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: h, Request: req}
	if req.Method == http.MethodOptions {
		resp.Status = "204 No Content"
		resp.StatusCode = http.StatusNoContent
		resp.Body = http.NoBody
		return resp
	}
	action := req.URL.Query().Get("action")
	if action == "clear" && !s.checkAPIToken(req) {
		body := []byte(`{"success":false,"error":"unauthorized"}`)
		resp.Status = "401 Unauthorized"
		resp.StatusCode = http.StatusUnauthorized
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		return resp
	}
	var body []byte
	if s.history != nil {
		body = s.history.historyJSON(req)
	} else {
		body = []byte(`{"success":false,"error":"历史存储未初始化"}`)
	}
	resp.Status = "200 OK"
	resp.StatusCode = http.StatusOK
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleHistoryHTTP(w http.ResponseWriter, r *http.Request) {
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
	action := r.URL.Query().Get("action")
	if action == "clear" && !s.checkAPIToken(r) {
		writeUnauthorizedJSON(w)
		return
	}
	var body []byte
	if s.history != nil {
		body = s.history.historyJSON(r)
	} else {
		body = []byte(`{"success":false,"error":"历史存储未初始化"}`)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}

var _ = strings.TrimSpace
