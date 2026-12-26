package main

import (
	"math"
	"testing"
)

func TestInChinaRegion(t *testing.T) {
	cases := []struct {
		name     string
		lat, lon float64
		want     bool
	}{
		{"Shenzhen", 22.5446, 113.9411, true},
		{"HongKong", 22.3159, 114.165, true},
		{"Beijing", 39.9042, 116.4074, true},
		{"Manila", 14.5995, 120.9842, false},
		{"London", 51.0375, -0.638, false},
		{"Tokyo", 35.68, 139.69, false},
		{"Bangkok", 13.756, 100.502, false},
	}
	for _, c := range cases {
		if got := inChinaRegion(c.lat, c.lon); got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

func TestGCJ02RoundTrip(t *testing.T) {
	wlat, wlon := 39.9042, 116.4074 // Beijing WGS-84
	glat, glon := wgs84ToGCJ02(wlat, wlon)
	if math.Abs(glat-wlat) < 0.001 && math.Abs(glon-wlon) < 0.001 {
		t.Fatalf("expected GCJ offset for Beijing, got %f,%f", glat, glon)
	}
	backLat, backLon := gcj02ToWGS84(glat, glon)
	if math.Abs(backLat-wlat) > 1e-4 || math.Abs(backLon-wlon) > 1e-4 {
		t.Fatalf("round trip mismatch: %f,%f", backLat, backLon)
	}
	if lat, lon := gcj02ToWGS84(14.6155, 121.0114); lat != 14.6155 || lon != 121.0114 {
		t.Fatalf("Manila must not be converted: %f,%f", lat, lon)
	}
}
