package main

import (
	"bytes"
	"testing"
)

func buildTestARPC(payload []byte) []byte {
	var out []byte
	out = append(out, 0, 2)
	for _, s := range []string{"zh_CN", "com.apple.locationd", "27.3"} {
		out = append(out, byte(len(s)>>8), byte(len(s)))
		out = append(out, []byte(s)...)
	}
	out = append(out, 0, 0, 0, 1)
	out = append(out, byte(len(payload)>>24), byte(len(payload)>>16), byte(len(payload)>>8), byte(len(payload)))
	out = append(out, payload...)
	return out
}

func buildSampleRequestModel() []byte {
	oldLoc := appendVarintField(nil, 1, 2254457700)
	oldLoc = appendVarintField(oldLoc, 2, 11394114000)
	wifi := appendBytesField(nil, 1, 2, []byte("aa:bb:cc:dd:ee:ff"))
	wifi = appendBytesField(wifi, 2, 2, oldLoc)
	wifi2 := appendBytesField(nil, 1, 2, []byte("11:22:33:44:55:66"))
	var model []byte
	model = append(model, appendBytesField(nil, 2, 2, wifi)...)
	model = append(model, appendBytesField(nil, 2, 2, wifi2)...)
	model = append(model, appendVarintField(nil, 3, 1)...)
	model = append(model, appendVarintField(nil, 4, 2)...)
	model = append(model, appendBytesField(nil, 5, 2, []byte("com.apple.locationd"))...)
	model = append(model, appendBytesField(nil, 33, 2, appendBytesField(nil, 1, 2, []byte("iOS")))...)
	return model
}

func TestBuildSyntheticWLocResponse(t *testing.T) {
	req := buildTestARPC(buildSampleRequestModel())
	tgt := target{Latitude: 37.3349, Longitude: -122.009, Accuracy: 4}
	resp, err := buildSyntheticWLocResponse(req, tgt)
	if err != nil {
		t.Fatalf("buildSyntheticWLocResponse: %v", err)
	}
	if !bytes.HasPrefix(resp, syntheticResponsePrefix) {
		t.Fatalf("bad prefix: %x", resp[:8])
	}
	n := int(resp[8])<<8 | int(resp[9])
	if n != len(resp)-10 {
		t.Fatalf("declared length %d != actual %d", n, len(resp)-10)
	}
	fields, err := parseProtobuf(resp[10:])
	if err != nil {
		t.Fatalf("parse response model: %v", err)
	}
	wifiCount := 0
	for _, f := range fields {
		if f.fieldNo == 3 || f.fieldNo == 4 || f.fieldNo == 33 {
			t.Fatalf("field %d should have been dropped", f.fieldNo)
		}
		if f.fieldNo == 2 && f.wireType == 2 {
			wifiCount++
			wf, err := parseProtobuf(f.value)
			if err != nil {
				t.Fatalf("parse wifi: %v", err)
			}
			var loc []byte
			hasBssid := false
			for _, x := range wf {
				if x.fieldNo == 1 {
					hasBssid = true
				}
				if x.fieldNo == 2 && x.wireType == 2 {
					loc = x.value
				}
			}
			if !hasBssid || loc == nil {
				t.Fatalf("wifi device missing bssid or location: %+v", wf)
			}
			lf, err := parseProtobuf(loc)
			if err != nil {
				t.Fatalf("parse location: %v", err)
			}
			var lat, lon int64
			for _, x := range lf {
				if x.fieldNo == 1 && x.wireType == 0 {
					lat = int64(x.num)
				}
				if x.fieldNo == 2 && x.wireType == 0 {
					lon = int64(x.num)
				}
			}
			if lat != 3733490000 {
				t.Fatalf("lat = %d", lat)
			}
			if lon != -12200900000 {
				t.Fatalf("lon = %d", lon)
			}
		}
	}
	if wifiCount != 2 {
		t.Fatalf("wifiCount = %d, want 2", wifiCount)
	}
}

func TestBuildSyntheticWLocResponseNoWifi(t *testing.T) {
	// Cell-only request (no field 2 wifi devices) must fail so the caller
	// falls back to the upstream rewrite path.
	model := appendVarintField(nil, 3, 121)
	req := buildTestARPC(model)
	if _, err := buildSyntheticWLocResponse(req, target{Latitude: 25, Longitude: 121, Accuracy: 25}); err == nil {
		t.Fatal("expected error for request without WiFi devices")
	}
}

func TestBuildSyntheticWLocResponseCell(t *testing.T) {
	// cell-only request: field 22 & 24 cell entries without location, counts 3/4, deviceType 33
	cellA := appendVarintField(nil, 1, 460)
	cellA = appendVarintField(cellA, 2, 31)
	cellA = appendVarintField(cellA, 3, 12345)
	cellB := appendVarintField(nil, 1, 46001)
	cellB = appendVarintField(cellB, 2, 8888)
	var model []byte
	model = append(model, appendBytesField(nil, 22, 2, cellA)...)
	model = append(model, appendBytesField(nil, 24, 2, cellB)...)
	model = append(model, appendVarintField(nil, 3, 2)...)
	model = append(model, appendVarintField(nil, 4, 0)...)
	model = append(model, appendBytesField(nil, 33, 2, []byte("iOS"))...)
	req := buildTestARPC(model)
	tgt := target{Latitude: 14.549445, Longitude: 121.104428, Accuracy: 25}
	resp, err := buildSyntheticWLocResponseCell(req, tgt)
	if err != nil {
		t.Fatalf("buildSyntheticWLocResponseCell: %v", err)
	}
	if !bytes.HasPrefix(resp, syntheticResponsePrefix) {
		t.Fatalf("bad prefix: %x", resp[:8])
	}
	fields, err := parseProtobuf(resp[10:])
	if err != nil {
		t.Fatal(err)
	}
	cells := 0
	for _, f := range fields {
		if f.fieldNo == 3 || f.fieldNo == 4 || f.fieldNo == 33 {
			t.Fatalf("field %d should be dropped", f.fieldNo)
		}
		if (f.fieldNo == 22 || f.fieldNo == 24) && f.wireType == 2 {
			cells++
			sub, err := parseProtobuf(f.value)
			if err != nil {
				t.Fatal(err)
			}
			var loc []byte
			for _, x := range sub {
				if x.fieldNo == 5 && x.wireType == 2 {
					loc = x.value
				}
			}
			if loc == nil {
				t.Fatalf("cell entry missing field5 location: %+v", sub)
			}
			lf, err := parseProtobuf(loc)
			if err != nil {
				t.Fatal(err)
			}
			var lat, lon int64
			for _, x := range lf {
				if x.fieldNo == 1 {
					lat = int64(x.num)
				}
				if x.fieldNo == 2 {
					lon = int64(x.num)
				}
			}
			if lat != 1454944500 || lon != 12110442800 {
				t.Fatalf("cell location = %d,%d", lat, lon)
			}
		}
	}
	if cells != 2 {
		t.Fatalf("cells = %d, want 2", cells)
	}
}
