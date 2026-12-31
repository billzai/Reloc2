package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	geocodeCacheTTL = 24 * time.Hour
	geocodeCacheMax = 500
	geocodeTimeout  = 3 * time.Second
)

type geocodeCacheEntry struct {
	place string
	at    time.Time
}

type placeResolver struct {
	client     *http.Client
	bdcBaseURL string
	photonURL  string

	mu    sync.Mutex
	cache map[string]geocodeCacheEntry
}

func newPlaceResolver() *placeResolver {
	return &placeResolver{
		client: &http.Client{
			Timeout: geocodeTimeout,
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConns:        4,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		bdcBaseURL: "https://api.bigdatacloud.net/data/reverse-geocode-client",
		photonURL:  "https://photon.komoot.io/reverse",
		cache:      make(map[string]geocodeCacheEntry),
	}
}

func geocodeGridKey(lat, lon float64) string {
	// ~0.005° grid (~500m) avoids redundant lookups for tiny GPS jitter.
	glat := math.Round(lat*200) / 200
	glon := math.Round(lon*200) / 200
	return fmt.Sprintf("%.3f,%.3f", glat, glon)
}

func normalizeCountryName(s string) string {
	s = strings.TrimSpace(s)
	switch s {
	case "中华人民共和国", "People's Republic of China":
		return "中国"
	default:
		return s
	}
}

func joinPlaceParts(parts ...string) string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		dup := false
		for _, ex := range out {
			if strings.EqualFold(ex, p) || (len(ex) > 1 && strings.Contains(ex, p)) || (len(p) > 1 && strings.Contains(p, ex)) {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, p)
		}
	}
	return strings.Join(out, " · ")
}

func (pr *placeResolver) lookupCached(key string) (string, bool) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	e, ok := pr.cache[key]
	if !ok {
		return "", false
	}
	if time.Since(e.at) >= geocodeCacheTTL {
		delete(pr.cache, key)
		return "", false
	}
	return e.place, true
}

func (pr *placeResolver) storeCached(key, place string) {
	if place == "" {
		return
	}
	now := time.Now()
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if _, exists := pr.cache[key]; !exists && len(pr.cache) >= geocodeCacheMax {
		for k, e := range pr.cache {
			if now.Sub(e.at) >= geocodeCacheTTL {
				delete(pr.cache, k)
			}
		}
		if len(pr.cache) >= geocodeCacheMax {
			var oldestKey string
			var oldest time.Time
			for k, e := range pr.cache {
				if oldestKey == "" || e.at.Before(oldest) {
					oldestKey, oldest = k, e.at
				}
			}
			if oldestKey != "" {
				delete(pr.cache, oldestKey)
			}
		}
	}
	pr.cache[key] = geocodeCacheEntry{place: place, at: now}
}

// resolve returns a concise human-readable location like "中国 · 广东省 · 深圳市",
// or "" if reverse geocoding fails / times out.
func (pr *placeResolver) resolve(ctx context.Context, lat, lon float64) string {
	if pr == nil || !validLatLon(lat, lon) {
		return ""
	}
	key := geocodeGridKey(lat, lon)
	if cached, ok := pr.lookupCached(key); ok {
		return cached
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if place := pr.queryBigDataCloud(ctx, lat, lon); place != "" {
		pr.storeCached(key, place)
		return place
	}
	if place := pr.queryPhoton(ctx, lat, lon); place != "" {
		pr.storeCached(key, place)
		return place
	}
	return ""
}

func (pr *placeResolver) queryBigDataCloud(ctx context.Context, lat, lon float64) string {
	if pr.bdcBaseURL == "" {
		return ""
	}
	rCtx, cancel := context.WithTimeout(ctx, geocodeTimeout)
	defer cancel()
	u := fmt.Sprintf("%s?latitude=%.6f&longitude=%.6f&localityLanguage=zh", pr.bdcBaseURL, lat, lon)
	req, err := http.NewRequestWithContext(rCtx, http.MethodGet, u, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("User-Agent", "reloc-revived/1.0")
	resp, err := pr.client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 128<<10))
	if err != nil {
		return ""
	}
	var res struct {
		CountryName          string `json:"countryName"`
		PrincipalSubdivision string `json:"principalSubdivision"`
		City                 string `json:"city"`
		Locality             string `json:"locality"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return ""
	}
	country := normalizeCountryName(res.CountryName)
	return joinPlaceParts(country, res.PrincipalSubdivision, res.City)
}

func (pr *placeResolver) queryPhoton(ctx context.Context, lat, lon float64) string {
	if pr.photonURL == "" {
		return ""
	}
	rCtx, cancel := context.WithTimeout(ctx, geocodeTimeout)
	defer cancel()
	u := fmt.Sprintf("%s?lat=%.6f&lon=%.6f", pr.photonURL, lat, lon)
	req, err := http.NewRequestWithContext(rCtx, http.MethodGet, u, nil)
	if err != nil {
		return ""
	}
	req.Header.Set("User-Agent", "reloc-revived/1.0")
	resp, err := pr.client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 128<<10))
	if err != nil {
		return ""
	}
	var res struct {
		Features []struct {
			Properties struct {
				Country string `json:"country"`
				State   string `json:"state"`
				City    string `json:"city"`
			} `json:"properties"`
		} `json:"features"`
	}
	if err := json.Unmarshal(body, &res); err != nil || len(res.Features) == 0 {
		return ""
	}
	p := res.Features[0].Properties
	return joinPlaceParts(normalizeCountryName(p.Country), p.State, p.City)
}

// shortPlace reduces "中国 · 广东省 · 深圳市" to "中国·深圳市" for compact titles.
func shortPlace(place string) string {
	parts := strings.Split(place, " · ")
	if len(parts) <= 2 {
		return strings.Join(parts, "·")
	}
	return parts[0] + "·" + parts[len(parts)-1]
}

// describeCoord returns a friendly label combining optional saved favorite name
// and reverse-geocoded "Country · State/Province · City".
func (s *server) describeCoord(ctx context.Context, lat, lon float64) string {
	var favName string
	if s != nil && s.favs != nil {
		for _, f := range s.favs.List() {
			if geoDistanceMeters(lat, lon, f.Latitude, f.Longitude) <= 80 {
				favName = f.Name
				break
			}
		}
	}
	var geo string
	if s != nil && s.geocoder != nil {
		geo = s.geocoder.resolve(ctx, lat, lon)
	}
	if favName != "" && geo != "" {
		return fmt.Sprintf("⭐ %s（%s）", favName, geo)
	}
	if favName != "" {
		return "⭐ " + favName
	}
	return geo
}
