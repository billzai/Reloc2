package main

import (
	"bytes"
	_ "embed"
	"io"
	"net/http"
	"strconv"
)

//go:embed web/index.html
var pageHTML []byte

//go:embed web/leaflet.css
var leafletCSS []byte

//go:embed web/leaflet.js
var leafletJS []byte

func (s *server) pageResponse(req *http.Request) *http.Response {
	h := http.Header{}
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	resp := &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        h,
		Request:       req,
		ContentLength: int64(len(pageHTML)),
	}
	if req.Method == http.MethodHead {
		resp.Body = http.NoBody
		return resp
	}
	resp.Body = io.NopCloser(bytes.NewReader(pageHTML))
	return resp
}

func assetResponse(req *http.Request, contentType string, data []byte) *http.Response {
	h := http.Header{}
	h.Set("Content-Type", contentType)
	h.Set("Cache-Control", "public, max-age=86400")
	h.Set("Content-Length", strconv.Itoa(len(data)))
	resp := &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        h,
		Request:       req,
		ContentLength: int64(len(data)),
	}
	if req.Method == http.MethodHead {
		resp.Body = http.NoBody
		return resp
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return resp
}

func textResponse(req *http.Request, contentType string, data []byte) *http.Response {
	h := http.Header{}
	h.Set("Content-Type", contentType)
	h.Set("Cache-Control", "no-store")
	h.Set("Content-Length", strconv.Itoa(len(data)))
	resp := &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        h,
		Request:       req,
		ContentLength: int64(len(data)),
	}
	if req.Method == http.MethodHead {
		resp.Body = http.NoBody
		return resp
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	return resp
}

func (s *server) uiHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/reloc-settings/save", s.handleSettingsHTTP)
	mux.HandleFunc("/reloc-settings/favorites", s.handleFavoritesHTTP)
	mux.HandleFunc("/reloc-settings/status", s.handleStatusHTTP)
	mux.HandleFunc("/reloc-sync/snapshot", s.handleSyncSnapshotHTTP)
	mux.HandleFunc("/reloc-sync/apply", s.handleSyncApplyHTTP)
	mux.HandleFunc("/reloc-settings/search", s.handleSearchHTTP)
	mux.HandleFunc("/reloc-settings/parse", s.handleParseHTTP)
	mux.HandleFunc("/reloc-settings/history", s.handleHistoryHTTP)
	serveAsset := func(contentType string, data []byte) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				w.Header().Set("Allow", "GET, HEAD")
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Type", contentType)
			w.Header().Set("Cache-Control", "public, max-age=86400")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodHead {
				return
			}
			_, _ = w.Write(data)
		}
	}
	mux.HandleFunc("/leaflet.css", serveAsset("text/css; charset=utf-8", leafletCSS))
	mux.HandleFunc("/leaflet.js", serveAsset("application/javascript; charset=utf-8", leafletJS))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Length", strconv.Itoa(len(pageHTML)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(pageHTML)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.log.Printf("UI 请求 %s %s（来自 %s）", r.Method, r.URL.RequestURI(), r.RemoteAddr)
		mux.ServeHTTP(w, r)
	})
}
