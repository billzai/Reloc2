package main

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseLocationTextCoords(t *testing.T) {
	loc, err := parseLocationText("22.544577, 113.94114")
	if err != nil {
		t.Fatal(err)
	}
	if loc.Latitude != 22.544577 || loc.Longitude != 113.94114 || loc.Source != "coords" {
		t.Fatalf("unexpected: %+v", loc)
	}
}

func TestParseLocationTextAppleURL(t *testing.T) {
	// London: no GCJ conversion
	loc, err := parseLocationText("look at https://maps.apple.com/?ll=51.0375,-0.6382&q=London")
	if err != nil {
		t.Fatal(err)
	}
	if loc.Source != "apple" || math.Abs(loc.Latitude-51.0375) > 1e-9 || loc.GCJConverted {
		t.Fatalf("unexpected London: %+v", loc)
	}
	// Shanghai Apple link uses GCJ-02 -> converted to WGS-84
	loc, err = parseLocationText("https://maps.apple.com/?ll=31.230416,121.473701&name=SH")
	if err != nil {
		t.Fatal(err)
	}
	if !loc.GCJConverted || math.Abs(loc.Latitude-31.230416) < 0.001 {
		t.Fatalf("expected GCJ conversion: %+v", loc)
	}
}

func TestParseLocationTextAmapURL(t *testing.T) {
	// Amap position is lon,lat in GCJ-02
	loc, err := parseLocationText("https://uri.amap.com/marker?position=121.473701,31.230416&name=上海")
	if err != nil {
		t.Fatal(err)
	}
	if loc.Source != "amap" || !loc.GCJConverted || loc.Name != "上海" {
		t.Fatalf("unexpected amap: %+v", loc)
	}
	if math.Abs(loc.Latitude-31.230416) < 0.001 {
		t.Fatalf("amap lat should have been converted: %+v", loc)
	}
}

func TestParseLocationTextRejectsOtherHosts(t *testing.T) {
	if _, err := parseLocationText("https://evil.example.com/?ll=1,2"); err == nil {
		t.Fatal("expected non-map host to be rejected")
	}
}

func TestParseAmapNewFormats(t *testing.T) {
	// Newer Amap share links: ?q=lat,lon,name and ?p=POIID,lat,lon,name,city (GCJ-02)
	cases := []string{
		"https://www.amap.com/?q=31.230416,121.473701,外滩",
		"https://www.amap.com/?q=31.230416%2C121.473701%2C外滩",
		"https://www.amap.com/?p=B000A83M61,31.230416,121.473701,外滩,上海",
		"https://uri.amap.com/marker?position=121.473701,31.230416&name=外滩",
	}
	for _, u := range cases {
		loc, err := parseLocationText(u)
		if err != nil {
			t.Fatalf("%s: %v", u, err)
		}
		if !loc.GCJConverted || loc.Latitude < 31.22 || loc.Latitude > 31.24 || loc.Longitude < 121.46 || loc.Longitude > 121.48 {
			t.Fatalf("%s -> %+v", u, loc)
		}
	}
}

func TestParseJSONPostBody(t *testing.T) {
	// Simulate the Shortcuts "获取 URL 内容 POST JSON {text: 快捷指令输入}" call.
	body := `{"text":"https://maps.apple.com/place?coordinate=25.059065,121.538041&name=TestPlace"}`
	req := httptest.NewRequest(http.MethodPost, "/reloc-settings/parse?save=1", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	dir := t.TempDir()
	st := newStateStore(filepath.Join(dir, "reloc-state.json"), nil)
	srv := &server{store: st, log: testLogger()}
	var out map[string]any
	if err := json.Unmarshal(srv.parseJSON(req), &out); err != nil {
		t.Fatal(err)
	}
	if out["success"] != true || out["saved"] != true {
		t.Fatalf("unexpected: %v", out)
	}
	tgt, ok := st.Target()
	if !ok || tgt.Latitude < 25.05 || tgt.Latitude > 25.07 {
		t.Fatalf("target not saved: %+v ok=%v", tgt, ok)
	}
	// raw text body also accepted
	req2 := httptest.NewRequest(http.MethodPost, "/reloc-settings/parse", strings.NewReader("https://www.amap.com/?q=31.230416,121.473701,外滩"))
	srv2 := &server{log: testLogger()}
	var out2 map[string]any
	if err := json.Unmarshal(srv2.parseJSON(req2), &out2); err != nil {
		t.Fatal(err)
	}
	if out2["success"] != true || out2["source"] != "amap" {
		t.Fatalf("raw body unexpected: %v", out2)
	}
}
