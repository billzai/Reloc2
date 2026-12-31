package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"
)

// statusJSON reports server-side activity used by the selection page's
// refresh wizard to verify that location rewrite actually happened.
func (s *server) statusJSON() []byte {
	m := map[string]any{
		"success":       true,
		"lastRewrite":   s.lastRewrite.Load(),
		"serverTime":    time.Now().UnixNano(),
		"notifyEnabled": s.notifier.enabled(),
	}
	if ch := s.notifier.channels(); len(ch) > 0 {
		m["notifyChannels"] = ch
	}
	if rep := s.notifier.latestReport(); rep != nil {
		m["lastReport"] = rep
	}
	b, _ := json.Marshal(m)
	return b
}

func (s *server) statusResponse(req *http.Request) *http.Response {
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
	body := s.statusJSON()
	resp.Status = "200 OK"
	resp.StatusCode = http.StatusOK
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleStatusHTTP(w http.ResponseWriter, r *http.Request) {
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
	body := s.statusJSON()
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_, _ = w.Write(body)
}
