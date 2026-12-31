package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type parsedLocation struct {
	Latitude     float64 `json:"latitude"`
	Longitude    float64 `json:"longitude"`
	Name         string  `json:"name,omitempty"`
	Source       string  `json:"source,omitempty"`
	GCJConverted bool    `json:"gcjConverted,omitempty"`
}

var (
	coordTextRe = regexp.MustCompile(`^\s*(-?\d{1,3}(?:\.\d+)?)\s*[,，\s]\s*(-?\d{1,3}(?:\.\d+)?)\s*$`)
	urlInTextRe = regexp.MustCompile(`https?://[^\s"'<>，。！？；：、（）【】《》「」『』“”’]+`)

	appleCoordRe  = regexp.MustCompile(`(?i)(?:coordinate|ll|sll)=(-?\d{1,3}(?:\.\d+)?),(-?\d{1,3}(?:\.\d+)?)`)
	amapPosRe     = regexp.MustCompile(`(?i)[?&](?:position|center|location)=(-?\d{1,3}(?:\.\d+)?),(-?\d{1,3}(?:\.\d+)?)`)
	amapQTextRe   = regexp.MustCompile(`[?&]q=(-?\d{1,3}(?:\.\d+)?),(-?\d{1,3}(?:\.\d+)?)(?:,([^&#\s"'<>]+))?`)
	bodyLonLatRe  = regexp.MustCompile(`"lon"\s*:\s*"?(-?\d{1,3}(?:\.\d+)?)"?[^{}]{0,120}?"lat"\s*:\s*"?(-?\d{1,3}(?:\.\d+)?)"?`)
	bodyLatLonRe  = regexp.MustCompile(`"lat"\s*:\s*"?(-?\d{1,3}(?:\.\d+)?)"?[^{}]{0,120}?"lon"\s*:\s*"?(-?\d{1,3}(?:\.\d+)?)"?`)
	parseNameRe   = regexp.MustCompile(`(?i)[?&](?:name|title|q)=([^&#]+)`)
	parseHTMLName = regexp.MustCompile(`<title>([^<]+)</title>`)

	parseHTTPClient = &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			Proxy:               nil,
			MaxIdleConns:        8,
			MaxIdleConnsPerHost: 4,
			IdleConnTimeout:     60 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
)

func allowedParseHost(h string) bool {
	h = strings.ToLower(strings.TrimSpace(h))
	if h == "" {
		return false
	}
	if h == "amap.com" || strings.HasSuffix(h, ".amap.com") {
		return true
	}
	if h == "apple.com" || strings.HasSuffix(h, ".apple.com") {
		return true
	}
	return false
}

func isAmapHost(host string) bool {
	host = strings.ToLower(host)
	return host == "amap.com" || strings.HasSuffix(host, ".amap.com")
}

func validLatLon(lat, lon float64) bool {
	return lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180
}

func parseNum(s string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, false
	}
	return f, true
}

func extractName(u *url.URL) string {
	q := u.Query()
	for _, k := range []string{"name", "q", "title"} {
		if v := strings.TrimSpace(q.Get(k)); v != "" {
			return v
		}
	}
	if m := parseNameRe.FindStringSubmatch("?" + u.RawQuery); len(m) == 2 {
		if v, err := url.QueryUnescape(m[1]); err == nil && v != "" {
			return v
		}
	}
	return ""
}

// parseLocationText accepts a map share URL (Apple Maps / Amap, including
// short links), raw "lat,lon" text, or text containing such a URL.
func parseLocationText(raw string) (parsedLocation, error) {
	return parseLocationTextCtx(context.Background(), raw)
}

func parseLocationTextCtx(ctx context.Context, raw string) (parsedLocation, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return parsedLocation{}, fmt.Errorf("缺少要解析的内容")
	}
	if m := urlInTextRe.FindString(raw); m != "" {
		m = strings.TrimRight(m, ",.;:!?)")
		return parseLocationURLCtx(ctx, m)
	}
	if m := coordTextRe.FindStringSubmatch(raw); m != nil {
		lat, ok1 := parseNum(m[1])
		lon, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return parsedLocation{Latitude: lat, Longitude: lon, Source: "coords"}, nil
		}
	}
	return parsedLocation{}, fmt.Errorf("没识别出地图链接或坐标（支持苹果地图/高德分享链接或 \"纬度,经度\"）")
}

// withGCJConversion converts GCJ-02 coordinates back to WGS-84 when the point
// falls inside the China polygon (outside China the point is returned as-is).
func withGCJConversion(lat, lon float64, name, source string) parsedLocation {
	wlat, wlon := gcj02ToWGS84(lat, lon)
	return parsedLocation{
		Latitude:     wlat,
		Longitude:    wlon,
		Name:         name,
		Source:       source,
		GCJConverted: wlat != lat || wlon != lon,
	}
}

func parseAmapQueryParams(u *url.URL) (parsedLocation, bool) {
	// Amap formats:
	//   uri.amap.com/marker?position=lon,lat&name=...
	//   www.amap.com/?q=lat,lon[,name]  (newer share links)
	//   www.amap.com/?p=POIID,lat,lon[,name[,city]]
	raw := u.RawQuery
	decoded, err := url.QueryUnescape(raw)
	if err != nil {
		decoded = raw
	}
	if m := amapPosRe.FindStringSubmatch("?" + decoded); len(m) == 3 {
		lon, ok1 := parseNum(m[1])
		lat, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return withGCJConversion(lat, lon, extractName(u), "amap"), true
		}
	}
	for _, part := range strings.Split(decoded, "&") {
		key := part
		val := ""
		if i := strings.IndexByte(part, '='); i >= 0 {
			key, val = part[:i], part[i+1:]
		}
		switch key {
		case "q":
			fields := strings.Split(val, ",")
			if len(fields) >= 2 {
				lat, ok1 := parseNum(fields[0])
				lon, ok2 := parseNum(fields[1])
				if ok1 && ok2 && validLatLon(lat, lon) {
					name := extractName(u)
					if len(fields) >= 3 && strings.TrimSpace(fields[2]) != "" {
						name = strings.TrimSpace(fields[2])
					}
					return withGCJConversion(lat, lon, name, "amap"), true
				}
			}
		case "p":
			fields := strings.Split(val, ",")
			if len(fields) >= 3 {
				lat, ok1 := parseNum(fields[1])
				lon, ok2 := parseNum(fields[2])
				if ok1 && ok2 && validLatLon(lat, lon) {
					name := ""
					if len(fields) >= 4 {
						name = strings.TrimSpace(fields[3])
					}
					if name == "" {
						name = extractName(u)
					}
					return withGCJConversion(lat, lon, name, "amap"), true
				}
			}
		}
	}
	return parsedLocation{}, false
}

func locFromURLQuery(u *url.URL) (parsedLocation, bool) {
	host := u.Hostname()
	decodedQuery, err := url.QueryUnescape(u.RawQuery)
	if err != nil {
		decodedQuery = u.RawQuery
	}
	if isAmapHost(host) {
		if loc, ok := parseAmapQueryParams(u); ok {
			return loc, true
		}
		return parsedLocation{}, false
	}
	// Apple Maps: coordinate / ll / sll are "lat,lon". Inside mainland China the
	// shared link carries GCJ-02 coordinates, converted back to WGS-84.
	if m := appleCoordRe.FindStringSubmatch("?" + decodedQuery); len(m) == 3 {
		lat, ok1 := parseNum(m[1])
		lon, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return withGCJConversion(lat, lon, extractName(u), "apple"), true
		}
	}
	return parsedLocation{}, false
}

// extractFromText scans arbitrary text (e.g. an Amap HTML page containing a
// JS redirect) for coordinate patterns.
func extractFromText(text, name string) (parsedLocation, bool) {
	norm := strings.ReplaceAll(strings.ReplaceAll(text, "%2C", ","), "%2c", ",")
	if m := appleCoordRe.FindStringSubmatch(norm); len(m) == 3 {
		lat, ok1 := parseNum(m[1])
		lon, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			if name == "" {
				name = ""
			}
			return withGCJConversion(lat, lon, name, "apple"), true
		}
	}
	if m := amapPosRe.FindStringSubmatch(norm); len(m) == 3 {
		lon, ok1 := parseNum(m[1])
		lat, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return withGCJConversion(lat, lon, name, "amap"), true
		}
	}
	if m := amapQTextRe.FindStringSubmatch(norm); len(m) >= 3 {
		lat, ok1 := parseNum(m[1])
		lon, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			if name == "" && len(m) >= 4 {
				name = strings.TrimSpace(m[3])
			}
			return withGCJConversion(lat, lon, name, "amap"), true
		}
	}
	if m := bodyLonLatRe.FindStringSubmatch(text); len(m) == 3 {
		lon, ok1 := parseNum(m[1])
		lat, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return withGCJConversion(lat, lon, name, "page"), true
		}
	}
	if m := bodyLatLonRe.FindStringSubmatch(text); len(m) == 3 {
		lat, ok1 := parseNum(m[1])
		lon, ok2 := parseNum(m[2])
		if ok1 && ok2 && validLatLon(lat, lon) {
			return withGCJConversion(lat, lon, name, "page"), true
		}
	}
	return parsedLocation{}, false
}

func parseLocationURLCtx(ctx context.Context, raw string) (parsedLocation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cur := raw
	for depth := 0; depth < 6; depth++ {
		u, err := url.Parse(cur)
		if err != nil {
			return parsedLocation{}, fmt.Errorf("链接格式不对")
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return parsedLocation{}, fmt.Errorf("不支持的链接协议: %s", u.Scheme)
		}
		host := strings.ToLower(u.Hostname())
		if !allowedParseHost(host) {
			return parsedLocation{}, fmt.Errorf("不支持的链接域名: %s（只支持苹果地图 / 高德地图链接）", host)
		}
		if loc, ok := locFromURLQuery(u); ok {
			return loc, nil
		}
		// fall back to scanning the URL string itself for coordinate patterns
		if loc, ok := extractFromText(cur, extractName(u)); ok {
			return loc, nil
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, cur, nil)
		if err != nil {
			return parsedLocation{}, err
		}
		req.Header.Set("User-Agent", "Mozilla/5.0 (iPhone; CPU iPhone OS 27_2 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/27.0 Mobile/15E148 Safari/604.1")
		req.Header.Set("Accept-Language", "zh-CN,zh-Hans;q=0.9")
		resp, err := parseHTTPClient.Do(req)
		if err != nil {
			return parsedLocation{}, fmt.Errorf("请求链接失败: %v", err)
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if loc := resp.Header.Get("Location"); loc != "" {
			next, err := u.Parse(loc)
			if err != nil {
				return parsedLocation{}, fmt.Errorf("跳转地址非法")
			}
			if next.Scheme != "http" && next.Scheme != "https" {
				return parsedLocation{}, fmt.Errorf("不支持的跳转协议: %s", next.Scheme)
			}
			if !allowedParseHost(next.Hostname()) {
				return parsedLocation{}, fmt.Errorf("不支持的跳转域名: %s（只支持苹果地图 / 高德地图链接）", next.Hostname())
			}
			if l, ok := locFromURLQuery(next); ok {
				return l, nil
			}
			cur = next.String()
			continue
		}
		name := extractName(u)
		if name == "" {
			if m := parseHTMLName.FindSubmatch(body); len(m) == 2 {
				name = strings.TrimSpace(string(m[1]))
			}
		}
		if loc, ok := extractFromText(string(body), name); ok {
			return loc, nil
		}
		if loc, ok := extractFromText(cur, name); ok {
			return loc, nil
		}
		return parsedLocation{}, fmt.Errorf("链接里没找到坐标（可能不是选点分享链接）")
	}
	return parsedLocation{}, fmt.Errorf("跳转次数过多")
}

func (s *server) parseJSON(r *http.Request) []byte {
	q := r.URL.Query()
	jsonFields := map[string]any{}
	var rawBody string
	if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch {
		if r.Body != nil {
			if data, err := io.ReadAll(io.LimitReader(r.Body, 1<<16)); err == nil {
				raw := strings.TrimSpace(string(data))
				if strings.HasPrefix(raw, "{") {
					_ = json.Unmarshal([]byte(raw), &jsonFields)
				} else {
					rawBody = raw
				}
			}
			_ = r.Body.Close()
		}
	}
	param := func(k string) string {
		if v := strings.TrimSpace(q.Get(k)); v != "" {
			return v
		}
		if v, ok := jsonFields[k]; ok && v != nil {
			if f, ok := v.(float64); ok {
				return strconv.FormatFloat(f, 'f', -1, 64)
			}
			if b, ok := v.(bool); ok {
				if b {
					return "true"
				}
				return "false"
			}
			return strings.TrimSpace(fmt.Sprint(v))
		}
		return ""
	}
	input := param("url")
	if input == "" {
		input = param("text")
	}
	if input == "" {
		input = param("q")
	}
	if input == "" {
		input = rawBody
	}
	respond := func(m map[string]any) []byte {
		b, _ := json.Marshal(m)
		return b
	}
	if input == "" {
		return respond(map[string]any{"success": false, "error": "缺少 url 或 text 参数"})
	}
	save := param("save")
	wantSave := save == "1" || strings.EqualFold(save, "true")
	if wantSave && !s.checkAPIToken(r) {
		return respond(map[string]any{"success": false, "error": "unauthorized"})
	}
	loc, err := parseLocationTextCtx(r.Context(), input)
	if err != nil {
		return respond(map[string]any{"success": false, "error": err.Error()})
	}
	resp := map[string]any{
		"success":      true,
		"latitude":     loc.Latitude,
		"longitude":    loc.Longitude,
		"name":         loc.Name,
		"source":       loc.Source,
		"gcjConverted": loc.GCJConverted,
	}
	if wantSave {
		acc := 25
		if v, ok := parseQueryFloat(param("acc")); ok && v > 0 {
			acc = int(v)
		}
		var radius *float64
		if rs := param("randomRadius"); rs != "" {
			if v, ok := parseQueryFloat(rs); ok && v >= 0 {
				radius = &v
			}
		}
		if s.store == nil {
			return respond(map[string]any{"success": false, "error": "坐标存储未初始化"})
		}
		if err := s.store.Save(loc.Longitude, loc.Latitude, acc, radius); err != nil {
			return respond(map[string]any{"success": false, "error": err.Error()})
		}
		resp["saved"] = true
		s.log.Printf("[RELOC] 链接解析并保存坐标: %s lon=%.6f lat=%.6f（来源 %s）", loc.Name, loc.Longitude, loc.Latitude, loc.Source)
	}
	return respond(resp)
}

func (s *server) parseResponse(req *http.Request) *http.Response {
	h := http.Header{}
	addSettingsHeaders(h)
	resp := &http.Response{Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: h, Request: req}
	if req.Method == http.MethodOptions {
		resp.Status = "204 No Content"
		resp.StatusCode = http.StatusNoContent
		resp.Body = http.NoBody
		return resp
	}
	body := s.parseJSON(req)
	resp.Status = "200 OK"
	resp.StatusCode = http.StatusOK
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleParseHTTP(w http.ResponseWriter, r *http.Request) {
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
	body := s.parseJSON(r)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}
