package main

import (
	_ "embed"
	"encoding/json"
	"math"
	"sync"
)

// china_polys.json is the same simplified China province boundary polygon set
// embedded in web/index.html (DataV 100000_full, Douglas-Peucker 0.05°).
//
//go:embed china_polys.json
var chinaPolysJSON []byte

var (
	chinaPolysOnce sync.Once
	chinaPolys     [][][2]float64
)

func loadChinaPolys() {
	chinaPolysOnce.Do(func() {
		if err := json.Unmarshal(chinaPolysJSON, &chinaPolys); err != nil {
			chinaPolys = nil
		}
	})
}

func pointInRing(lon, lat float64, ring [][2]float64) bool {
	inside := false
	for i, j := 0, len(ring)-1; i < len(ring); j, i = i, i+1 {
		xi, yi := ring[i][0], ring[i][1]
		xj, yj := ring[j][0], ring[j][1]
		if (yi > lat) != (yj > lat) && lon < (xj-xi)*(lat-yi)/(yj-yi)+xi {
			inside = !inside
		}
	}
	return inside
}

// inChinaRegion reports whether (lat, lon) lies inside the simplified China
// province polygons (including HK/Macao/Taiwan).
func inChinaRegion(lat, lon float64) bool {
	if lon < 73 || lon > 135.2 || lat < 3.5 || lat > 53.6 {
		return false
	}
	loadChinaPolys()
	for _, ring := range chinaPolys {
		if pointInRing(lon, lat, ring) {
			return true
		}
	}
	return false
}

const (
	gcjPI   = math.Pi
	gcjAxis = 6378245.0
	gcjEE   = 0.00669342162296594323
)

func transformLat(x, y float64) float64 {
	ret := -100.0 + 2.0*x + 3.0*y + 0.2*y*y + 0.1*x*y + 0.2*math.Sqrt(math.Abs(x))
	ret += (20.0*math.Sin(6.0*x*gcjPI) + 20.0*math.Sin(2.0*x*gcjPI)) * 2.0 / 3.0
	ret += (20.0*math.Sin(y*gcjPI) + 40.0*math.Sin(y/3.0*gcjPI)) * 2.0 / 3.0
	ret += (160.0*math.Sin(y/12.0*gcjPI) + 320.0*math.Sin(y*gcjPI/30.0)) * 2.0 / 3.0
	return ret
}

func transformLon(x, y float64) float64 {
	ret := 300.0 + x + 2.0*y + 0.1*x*x + 0.1*x*y + 0.1*math.Sqrt(math.Abs(x))
	ret += (20.0*math.Sin(6.0*x*gcjPI) + 20.0*math.Sin(2.0*x*gcjPI)) * 2.0 / 3.0
	ret += (20.0*math.Sin(x*gcjPI) + 40.0*math.Sin(x/3.0*gcjPI)) * 2.0 / 3.0
	ret += (150.0*math.Sin(x/12.0*gcjPI) + 300.0*math.Sin(x/30.0*gcjPI)) * 2.0 / 3.0
	return ret
}

func wgs84ToGCJ02(lat, lon float64) (float64, float64) {
	if !inChinaRegion(lat, lon) {
		return lat, lon
	}
	dLat := transformLat(lon-105.0, lat-35.0)
	dLon := transformLon(lon-105.0, lat-35.0)
	radLat := lat / 180.0 * gcjPI
	magic := math.Sin(radLat)
	magic = 1 - gcjEE*magic*magic
	sqrtMagic := math.Sqrt(magic)
	dLat = (dLat * 180.0) / ((gcjAxis * (1 - gcjEE)) / (magic * sqrtMagic) * gcjPI)
	dLon = (dLon * 180.0) / (gcjAxis / sqrtMagic * math.Cos(radLat) * gcjPI)
	return lat + dLat, lon + dLon
}

func gcj02ToWGS84(lat, lon float64) (float64, float64) {
	if !inChinaRegion(lat, lon) {
		return lat, lon
	}
	// Fixed-point iteration (6 rounds) matches Amap's forward transform to
	// sub-meter accuracy instead of the single-step approximation (~1-2m error).
	wgsLat, wgsLon := lat, lon
	for i := 0; i < 6; i++ {
		glat, glon := wgs84ToGCJ02(wgsLat, wgsLon)
		errLat := glat - lat
		errLon := glon - lon
		if math.Abs(errLat) < 1e-9 && math.Abs(errLon) < 1e-9 {
			break
		}
		wgsLat -= errLat
		wgsLon -= errLon
	}
	return wgsLat, wgsLon
}
