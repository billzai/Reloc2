package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPlaceResolverBDCAndCache(t *testing.T) {
	var hits atomic.Int32
	bdc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.RawQuery, "latitude=51.") {
			_, _ = w.Write([]byte(`{"countryName":"英国","principalSubdivision":"英格兰","city":"伦敦"}`))
			return
		}
		_, _ = w.Write([]byte(`{"countryName":"中华人民共和国","principalSubdivision":"广东省","city":"深圳市"}`))
	}))
	defer bdc.Close()

	pr := newPlaceResolver()
	pr.bdcBaseURL = bdc.URL
	pr.photonURL = ""

	got := pr.resolve(context.Background(), 22.5445, 113.9411)
	if got != "中国 · 广东省 · 深圳市" {
		t.Fatalf("unexpected shenzhen place: %q", got)
	}
	// Nearby coordinate within ~500m grid hits cache
	got2 := pr.resolve(context.Background(), 22.5446, 113.9412)
	if got2 != got || hits.Load() != 1 {
		t.Fatalf("expected cache hit (hits=%d), got %q", hits.Load(), got2)
	}
	if sp := shortPlace(got); sp != "中国·深圳市" {
		t.Fatalf("unexpected shortPlace: %q", sp)
	}
	gotUK := pr.resolve(context.Background(), 51.5074, -0.1278)
	if gotUK != "英国 · 英格兰 · 伦敦" {
		t.Fatalf("unexpected london place: %q", gotUK)
	}
}

func TestPlaceResolverPhotonFallback(t *testing.T) {
	photon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"features":[{"properties":{"country":"Japan","state":"Tokyo","city":"Shibuya"}}]}`))
	}))
	defer photon.Close()

	pr := newPlaceResolver()
	pr.bdcBaseURL = "http://127.0.0.1:1"
	pr.photonURL = photon.URL

	got := pr.resolve(context.Background(), 35.6595, 139.7004)
	if got != "Japan · Tokyo · Shibuya" {
		t.Fatalf("unexpected photon fallback place: %q", got)
	}
}

func TestDescribeCoordWithFavoriteName(t *testing.T) {
	dir := t.TempDir()
	st := newStateStore(filepath.Join(dir, "state.json"), nil)
	srv, err := newServer(serverConfig{logger: testLogger()}, st)
	if err != nil {
		t.Fatal(err)
	}
	bdc := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"countryName":"中华人民共和国","principalSubdivision":"广东省","city":"深圳市"}`))
	}))
	defer bdc.Close()
	srv.geocoder.bdcBaseURL = bdc.URL
	srv.geocoder.photonURL = ""

	if _, err := srv.favs.Add("公司", 22.5445, 113.9411, 25, 0); err != nil {
		t.Fatal(err)
	}
	got := srv.describeCoord(context.Background(), 22.54455, 113.94112)
	if got != "⭐ 公司（中国 · 广东省 · 深圳市）" {
		t.Fatalf("unexpected describeCoord: %q", got)
	}
}
