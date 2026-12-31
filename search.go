package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type searchResult struct {
	Name        string  `json:"name"`
	DisplayName string  `json:"display_name"`
	Latitude    float64 `json:"latitude"`
	Longitude   float64 `json:"longitude"`
}

type searchCacheEntry struct {
	at      time.Time
	results []searchResult
}

// searchProxy queries the public Photon geocoder from the server side.
// Nominatim is unreachable from mainland China hosts and slow/unreliable from
// mobile clients, while Photon (photon.komoot.io) is reachable from the VPS.
type searchProxy struct {
	client *http.Client
	mu     sync.Mutex
	cache  map[string]searchCacheEntry
}

const (
	searchCacheTTL = 5 * time.Minute
	searchCacheMax = 500
	searchTotalTO  = 12 * time.Second
)

func newSearchProxy() *searchProxy {
	return &searchProxy{
		client: &http.Client{
			Timeout: 6 * time.Second,
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConns:        8,
				MaxIdleConnsPerHost: 4,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		cache: make(map[string]searchCacheEntry),
	}
}

var houseNumberRe = regexp.MustCompile(`[0-9０-９]+\s*[號号].*$`)

// spaceCJKAddress inserts spaces after common Chinese address suffixes so the
// Photon tokenizer can match e.g. "臺北市中山區長春路90號" -> "臺北市 中山區 長春路 90號".
func spaceCJKAddress(s string) string {
	rs := []rune(s)
	var b strings.Builder
	for i, r := range rs {
		b.WriteRune(r)
		if r == ' ' {
			continue
		}
		switch r {
		case '市', '區', '縣', '鄉', '鎮', '村', '里', '路', '街', '巷', '弄', '段':
			if i+1 < len(rs) && rs[i+1] != ' ' {
				b.WriteRune(' ')
			}
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

func searchVariants(q string) []string {
	q = strings.TrimSpace(q)
	seen := make(map[string]bool)
	var out []string
	add := func(v string) {
		v = strings.Join(strings.Fields(v), " ")
		if v == "" || seen[v] {
			return
		}
		seen[v] = true
		out = append(out, v)
	}
	add(q)
	t := toTraditional(q)
	if t != q {
		add(t)
	}
	if !strings.ContainsAny(t, " \t") {
		add(spaceCJKAddress(t))
	}
	if t != q && !strings.ContainsAny(q, " \t") {
		add(spaceCJKAddress(q))
	}
	for _, base := range []string{t, spaceCJKAddress(t)} {
		if cut := houseNumberRe.ReplaceAllString(base, ""); strings.TrimSpace(cut) != base {
			add(cut)
		}
	}
	return out
}

func (sp *searchProxy) query(q string) ([]searchResult, error) {
	return sp.queryCtx(context.Background(), q)
}

func (sp *searchProxy) queryCtx(ctx context.Context, q string) ([]searchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	q = strings.TrimSpace(q)
	key := strings.ToLower(q)
	now := time.Now()
	sp.mu.Lock()
	if e, ok := sp.cache[key]; ok && now.Sub(e.at) < searchCacheTTL {
		sp.mu.Unlock()
		return e.results, nil
	}
	sp.mu.Unlock()

	qCtx, cancel := context.WithTimeout(ctx, searchTotalTO)
	defer cancel()

	var out []searchResult
	var lastErr error
	anyOK := false
	for _, variant := range searchVariants(q) {
		if qCtx.Err() != nil {
			if lastErr == nil {
				lastErr = qCtx.Err()
			}
			break
		}
		res, err := sp.photonQuery(qCtx, variant)
		if err != nil {
			lastErr = err
			continue
		}
		anyOK = true
		if len(res) > 0 {
			out = res
			break
		}
	}
	if len(out) == 0 && !anyOK && lastErr != nil {
		return nil, lastErr
	}
	sp.mu.Lock()
	sp.putCacheLocked(key, searchCacheEntry{at: time.Now(), results: out})
	sp.mu.Unlock()
	return out, nil
}

func (sp *searchProxy) putCacheLocked(key string, ent searchCacheEntry) {
	now := time.Now()
	if _, exists := sp.cache[key]; !exists && len(sp.cache) >= searchCacheMax {
		for k, e := range sp.cache {
			if now.Sub(e.at) >= searchCacheTTL {
				delete(sp.cache, k)
			}
		}
		if len(sp.cache) >= searchCacheMax {
			var oldestKey string
			var oldest time.Time
			for k, e := range sp.cache {
				if oldestKey == "" || e.at.Before(oldest) {
					oldestKey, oldest = k, e.at
				}
			}
			if oldestKey != "" {
				delete(sp.cache, oldestKey)
			}
		}
	}
	sp.cache[key] = ent
}

func (sp *searchProxy) photonQuery(ctx context.Context, q string) ([]searchResult, error) {
	u := "https://photon.komoot.io/api/?limit=6&q=" + url.QueryEscape(q)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "reloc-revived/1.0 (self-hosted selection page)")
	req.Header.Set("Accept", "application/json")
	resp, err := sp.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("photon status %d", resp.StatusCode)
	}

	var photon struct {
		Features []struct {
			Geometry struct {
				Coordinates []float64 `json:"coordinates"`
			} `json:"geometry"`
			Properties struct {
				Name        string `json:"name"`
				Street      string `json:"street"`
				Housenumber string `json:"housenumber"`
				District    string `json:"district"`
				City        string `json:"city"`
				County      string `json:"county"`
				State       string `json:"state"`
				Country     string `json:"country"`
			} `json:"properties"`
		} `json:"features"`
	}
	if err := json.Unmarshal(body, &photon); err != nil {
		return nil, err
	}
	out := make([]searchResult, 0, len(photon.Features))
	for _, f := range photon.Features {
		if len(f.Geometry.Coordinates) < 2 {
			continue
		}
		lon, lat := f.Geometry.Coordinates[0], f.Geometry.Coordinates[1]
		if math.IsNaN(lat) || math.IsNaN(lon) || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
			continue
		}
		pr := f.Properties
		name := pr.Name
		if name == "" {
			name = pr.Street
		}
		if name == "" {
			name = pr.City
		}
		if name == "" {
			name = q
		}
		var parts []string
		add := func(v string) {
			v = strings.TrimSpace(v)
			if v == "" {
				return
			}
			for _, x := range parts {
				if x == v {
					return
				}
			}
			parts = append(parts, v)
		}
		add(strings.TrimSpace(pr.Housenumber + " " + pr.Street))
		add(pr.District)
		add(pr.City)
		add(pr.County)
		add(pr.State)
		add(pr.Country)
		display := strings.Join(parts, ", ")
		if display == "" {
			display = name
		}
		out = append(out, searchResult{Name: name, DisplayName: display, Latitude: lat, Longitude: lon})
	}
	return out, nil
}

func (s *server) searchJSON(r *http.Request) []byte {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	respond := func(m map[string]any) []byte {
		b, _ := json.Marshal(m)
		return b
	}
	if q == "" {
		return respond(map[string]any{"success": false, "error": "缺少 q 参数"})
	}
	if rs := []rune(q); len(rs) > 120 {
		q = string(rs[:120])
	}
	if s.search == nil {
		return respond(map[string]any{"success": false, "error": "搜索未初始化"})
	}
	results, err := s.search.queryCtx(r.Context(), q)
	if err != nil {
		s.log.Printf("[RELOC] 搜索失败 %q: %v", q, err)
		return respond(map[string]any{"success": false, "error": "搜索服务暂不可用"})
	}
	return respond(map[string]any{"success": true, "items": results})
}

func (s *server) searchResponse(req *http.Request) *http.Response {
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
	body := s.searchJSON(req)
	resp.Status = "200 OK"
	resp.StatusCode = http.StatusOK
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleSearchHTTP(w http.ResponseWriter, r *http.Request) {
	addSettingsHeaders(w.Header())
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body := s.searchJSON(r)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}
