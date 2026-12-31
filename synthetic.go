package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
)

// Synthetic gs-loc response generation.
//
// Instead of always forwarding /clls/wloc to Apple and rewriting the reply, we
// can echo the client's own WLoc request model back with every WiFi device's
// location replaced by the target coordinate. This mirrors the approach used
// by CatLoc / MLoc's WLocMitmGo and removes the upstream round trip entirely:
// no dependence on Apple returning location records (empty 10-byte frames),
// no upstream latency or 502s, and the device always receives a consistent
// answer. Requests without WiFi devices (cell-only) fall back to the upstream
// response rewrite path.

var syntheticResponsePrefix = []byte{0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00}

func parseARPCPayload(data []byte) ([]byte, error) {
	if len(data) < 2 {
		return nil, errors.New("ARPC truncated (version)")
	}
	off := 2 // version uint16 BE
	for i := 0; i < 3; i++ {
		if off+2 > len(data) {
			return nil, errors.New("ARPC truncated (string length)")
		}
		n := int(binary.BigEndian.Uint16(data[off:]))
		off += 2
		if n < 0 || off+n > len(data) {
			return nil, errors.New("ARPC truncated (string)")
		}
		off += n
	}
	if off+8 > len(data) {
		return nil, errors.New("ARPC truncated (function/payload length)")
	}
	off += 4 // functionID
	payloadLen := int(binary.BigEndian.Uint32(data[off:]))
	off += 4
	if payloadLen < 0 || off+payloadLen > len(data) {
		return nil, fmt.Errorf("ARPC invalid payload length %d (remaining %d)", payloadLen, len(data)-off)
	}
	return data[off : off+payloadLen], nil
}

// buildSyntheticLocation builds the WLOC location message with fixed flags
// matching what Apple's gs-loc normally returns.
func buildSyntheticLocation(t target) []byte {
	var b []byte
	lat := int64(math.Floor(1e8*t.Latitude + 0.5))
	lon := int64(math.Floor(1e8*t.Longitude + 0.5))
	acc := int64(t.Accuracy)
	if acc < 0 {
		acc = 0
	}
	b = appendVarintField(b, 1, uint64(lat))
	b = appendVarintField(b, 2, uint64(lon))
	b = appendVarintField(b, 3, uint64(acc))
	b = appendVarintField(b, 4, 3)
	b = appendVarintField(b, 5, 480) // altitude (same default as MLoc/wloc)
	b = appendVarintField(b, 6, 10)  // verticalAccuracy must be > 0
	b = appendVarintField(b, 11, 63)
	b = appendVarintField(b, 12, 467)
	return b
}

// patchWifiDevice rebuilds a WifiDevice message with field 2 (location) replaced.
func patchWifiDevice(raw []byte, loc []byte) ([]byte, error) {
	fields, err := parseProtobuf(raw)
	if err != nil {
		return nil, err
	}
	var out []byte
	replaced := false
	for _, f := range fields {
		if f.fieldNo == 2 && f.wireType == 2 {
			if replaced {
				continue
			}
			out = appendBytesField(out, 2, 2, loc)
			replaced = true
			continue
		}
		out = append(out, f.raw...)
	}
	if !replaced {
		out = appendBytesField(out, 2, 2, loc)
	}
	return out, nil
}

// patchWLocModelSynthetic rewrites the client's WLoc request model so that it
// can be returned as a response:
//   - every field 2 (wifi device) gets its location replaced
//   - fields 3 (numCellResults), 4 (numWifiResults), 33 (deviceType) are dropped
//   - all other fields (5 appBundleID, 22/25 cell tower, unknown) are preserved
func patchWLocModelSynthetic(payload []byte, t target) ([]byte, error) {
	fields, err := parseProtobuf(payload)
	if err != nil {
		return nil, err
	}
	loc := buildSyntheticLocation(t)
	var out []byte
	wifiCount := 0
	for _, f := range fields {
		switch {
		case f.fieldNo == 3 || f.fieldNo == 4 || f.fieldNo == 33:
			continue
		case f.fieldNo == 2 && f.wireType == 2 && isWifiRequestEntry(f.value):
			device, err := patchWifiDevice(f.value, loc)
			if err != nil {
				return nil, err
			}
			wifiCount++
			out = appendBytesField(out, 2, 2, device)
		default:
			out = append(out, f.raw...)
		}
	}
	if wifiCount == 0 {
		return nil, errors.New("request payload has no WiFi devices")
	}
	return out, nil
}

func isWifiRequestEntry(raw []byte) bool {
	fields, err := parseProtobuf(raw)
	if err != nil {
		return false
	}
	for _, f := range fields {
		if f.fieldNo == 1 && f.wireType == 2 {
			return wifiMACPattern.Match(f.value)
		}
	}
	return false
}

func buildSyntheticWLocResponse(requestBody []byte, t target) ([]byte, error) {
	if len(requestBody) == 0 {
		return nil, errors.New("empty request body")
	}
	payload, err := parseARPCPayload(requestBody)
	if err != nil {
		return nil, err
	}
	patched, err := patchWLocModelSynthetic(payload, t)
	if err != nil {
		return nil, err
	}
	if len(patched) > 65535 {
		return nil, fmt.Errorf("response payload too large: %d", len(patched))
	}
	out := make([]byte, 0, len(syntheticResponsePrefix)+2+len(patched))
	out = append(out, syntheticResponsePrefix...)
	out = append(out, byte(len(patched)>>8), byte(len(patched)))
	out = append(out, patched...)
	return out, nil
}

// ---------------------------------------------------------------------------
// Cell-only synthetic response (P0-2).
//
// When a /clls/wloc request carries no WiFi devices it is usually a
// cellular/coarse location query. Normally it is forwarded upstream and the
// cell entries' field 5 (location) are rewritten from Apple's reply. If the
// origin returns an empty 10-byte frame for such a request (observed with
// gs-loc.apple.com), there is nothing to rewrite and the device falls back to
// the real location. As a last-resort safety net we echo the request's own
// cell entries back with field 5 set to the target location.

func patchCellEntrySynthetic(raw, loc []byte) ([]byte, error) {
	fields, err := parseProtobuf(raw)
	if err != nil {
		return nil, err
	}
	var out []byte
	replaced := false
	for _, f := range fields {
		if f.fieldNo == 5 && f.wireType == 2 {
			if replaced {
				continue
			}
			out = appendBytesField(out, 5, 2, loc)
			replaced = true
			continue
		}
		out = append(out, f.raw...)
	}
	if !replaced {
		out = appendBytesField(out, 5, 2, loc)
	}
	return out, nil
}

func patchWLocModelCellSynthetic(payload []byte, t target) ([]byte, error) {
	fields, err := parseProtobuf(payload)
	if err != nil {
		return nil, err
	}
	loc := buildSyntheticLocation(t)
	var out []byte
	cellCount := 0
	for _, f := range fields {
		switch {
		case f.fieldNo == 3 || f.fieldNo == 4 || f.fieldNo == 33:
			continue
		case (f.fieldNo == 22 || f.fieldNo == 24 || f.fieldNo == 25) && f.wireType == 2:
			entry, err := patchCellEntrySynthetic(f.value, loc)
			if err != nil {
				return nil, err
			}
			cellCount++
			out = appendBytesField(out, f.fieldNo, 2, entry)
		default:
			out = append(out, f.raw...)
		}
	}
	if cellCount == 0 {
		return nil, errors.New("request payload has no cell entries")
	}
	return out, nil
}

func buildSyntheticWLocResponseCell(requestBody []byte, t target) ([]byte, error) {
	if len(requestBody) == 0 {
		return nil, errors.New("empty request body")
	}
	payload, err := parseARPCPayload(requestBody)
	if err != nil {
		return nil, err
	}
	patched, err := patchWLocModelCellSynthetic(payload, t)
	if err != nil {
		return nil, err
	}
	if len(patched) > 65535 {
		return nil, fmt.Errorf("response payload too large: %d", len(patched))
	}
	out := make([]byte, 0, len(syntheticResponsePrefix)+2+len(patched))
	out = append(out, syntheticResponsePrefix...)
	out = append(out, byte(len(patched)>>8), byte(len(patched)))
	out = append(out, patched...)
	return out, nil
}
