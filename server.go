package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var defaultInterceptHosts = []string{
	"gs-loc.apple.com",
	"gs-loc-cn.apple.com",
	"gsp-ssl.ls.apple.com",
	"bluedot.is.autonavi.com",
	"bluedot.is.autonavi.com.gds.alibabadns.com",
}

const maxUpstreamBodyBytes = 16 << 20 // 16 MiB

type serverConfig struct {
	transparent      bool
	control          bool
	apiToken         string
	strictHosts      bool
	blockPrivateDial bool
	notify           notifyConfig
	hosts            []string
	dial             func(ctx context.Context, network, addr string) (net.Conn, error)
	rootCAs          *x509.CertPool
	logger           *log.Logger
}

type server struct {
	cfg         serverConfig
	attacker    tls.Certificate
	intercept   map[string]bool
	chains      *chainCache
	transport   *http.Transport
	store       *stateStore
	favs        *favoriteStore
	search      *searchProxy
	history     *historyStore
	notifier    *notifier
	peerMu      sync.RWMutex
	peer        string
	pushCh      chan struct{}
	syncHTTP    *http.Client
	lanIP       string
	lastRewrite atomic.Int64 // 最近一次成功改写 /clls/wloc 的 UnixNano 时间
	log         *log.Logger
}

func isBlockedUpstreamIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
	}
	return ip.IsLoopback() || ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast()
}

func wrapSafeDialer(base func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("blocked invalid address %q: %w", addr, err)
		}
		if ip := net.ParseIP(host); ip != nil {
			if isBlockedUpstreamIP(ip) {
				return nil, fmt.Errorf("blocked upstream address: %s", ip)
			}
			return base(ctx, network, net.JoinHostPort(ip.String(), port))
		}
		addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		if len(addrs) == 0 {
			return nil, fmt.Errorf("no IP addresses for host %q", host)
		}
		for _, a := range addrs {
			if isBlockedUpstreamIP(a.IP) {
				return nil, fmt.Errorf("blocked upstream address %s for host %s", a.IP, host)
			}
		}
		return base(ctx, network, net.JoinHostPort(addrs[0].IP.String(), port))
	}
}

func (s *server) checkAPIToken(r *http.Request) bool {
	want := s.cfg.apiToken
	if want == "" {
		return true
	}
	got := strings.TrimSpace(r.Header.Get("X-Reloc-Token"))
	if got == "" {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			got = strings.TrimSpace(auth[7:])
		}
	}
	if got == "" {
		got = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if len(got) != len(want) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func writeUnauthorizedJSON(w http.ResponseWriter) {
	body := []byte(`{"success":false,"error":"unauthorized"}`)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write(body)
}

func newServer(cfg serverConfig, store *stateStore) (*server, error) {
	if cfg.dial == nil {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		cfg.dial = d.DialContext
	}
	if cfg.blockPrivateDial {
		cfg.dial = wrapSafeDialer(cfg.dial)
	}
	if cfg.logger == nil {
		cfg.logger = log.Default()
	}
	attacker, err := generateAttacker(cfg.control)
	if err != nil {
		return nil, fmt.Errorf("generate attacker certificate: %w", err)
	}
	hosts := cfg.hosts
	if len(hosts) == 0 {
		hosts = defaultInterceptHosts
	}
	s := &server{
		cfg:       cfg,
		attacker:  attacker,
		intercept: make(map[string]bool, len(hosts)),
		store:     store,
		pushCh:    make(chan struct{}, 1),
		syncHTTP:  newSyncHTTPClient(),
		log:       cfg.logger,
	}
	favPath := ""
	histPath := ""
	if store != nil && store.path != "" {
		stateDir := filepath.Dir(store.path)
		favPath = filepath.Join(stateDir, "reloc-favorites.json")
		histPath = filepath.Join(stateDir, "reloc-history.json")
	}
	s.favs = newFavoriteStore(favPath, func(format string, args ...any) { s.log.Printf(format, args...) })
	s.search = newSearchProxy()
	s.history = newHistoryStore(histPath)
	s.notifier = newNotifier(cfg.notify, func(format string, args ...any) { s.log.Printf(format, args...) })
	if store != nil {
		store.onSave = func(lon, lat float64, acc int, radius float64) {
			if s.history != nil {
				s.history.Add(lon, lat, acc, radius)
			}
			s.notifier.onTargetSaved()
		}
		store.onClear = func() {
			s.notifier.onTargetCleared()
		}
		store.onChange = s.triggerPush
	}
	s.favs.onChange = s.triggerPush
	for _, h := range hosts {
		if n := normalizeHost(h); n != "" {
			s.intercept[n] = true
		}
	}
	s.lanIP = detectLANIP()
	s.chains = newChainCache(s.fetchChain, time.Hour)
	// Origin connections are deliberately not pooled: Apple's edge closes idle
	// TLS connections within seconds, and a reused-but-dead connection turns a
	// POST /clls/wloc into a one-off 502 (Go does not retry non-idempotent
	// requests). Opening a fresh connection per forwarded request is cheap
	// compared to a failed location refresh.
	s.transport = &http.Transport{
		Proxy:                 nil,
		DialContext:           cfg.dial,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: cfg.rootCAs},
		ForceAttemptHTTP2:     false,
		DisableCompression:    true,
		DisableKeepAlives:     true,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 2 * time.Second,
	}
	return s, nil
}

func normalizeHost(h string) string {
	h = strings.TrimSpace(strings.ToLower(h))
	h = strings.TrimSuffix(h, ".")
	return h
}

// hostOnly strips an optional port and brackets from a hostport string.
func hostOnly(hostport string) string {
	hostport = strings.TrimSpace(hostport)
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return normalizeHost(h)
	}
	return normalizeHost(strings.Trim(hostport, "[]"))
}

func (s *server) isInterceptHost(host string) bool {
	return s.intercept[normalizeHost(host)]
}

func isSettingsHost(host string) bool {
	h := normalizeHost(host)
	return h == "gs-loc.apple.com" || h == "gs-loc-cn.apple.com"
}

func (s *server) isRelocRequest(host, path string) bool {
	return s.isInterceptHost(host) && strings.HasPrefix(path, "/clls/wloc")
}

func (s *server) isPageHost(host string) bool {
	h := normalizeHost(host)
	switch h {
	case "reloc.setup", "reloc.local", "reloc", "localhost", "127.0.0.1", "::1":
		return true
	}
	return s.lanIP != "" && h == normalizeHost(s.lanIP)
}

// ---------------------------------------------------------------------------
// Certificate chain cache
// ---------------------------------------------------------------------------

type chainEntry struct {
	chain   [][]byte
	expires time.Time
}

type chainCache struct {
	mu      sync.Mutex
	entries map[string]chainEntry
	ttl     time.Duration
	fetch   func(host, port string) ([][]byte, error)
}

func newChainCache(fetch func(host, port string) ([][]byte, error), ttl time.Duration) *chainCache {
	if ttl <= 0 {
		ttl = time.Hour
	}
	return &chainCache{entries: make(map[string]chainEntry), ttl: ttl, fetch: fetch}
}

func (c *chainCache) get(host, port string) ([][]byte, error) {
	key := net.JoinHostPort(host, port)
	c.mu.Lock()
	e, ok := c.entries[key]
	c.mu.Unlock()
	if ok && time.Now().Before(e.expires) {
		return e.chain, nil
	}
	chain, err := c.fetch(host, port)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if existing, ok := c.entries[key]; ok && time.Now().Before(existing.expires) {
		c.mu.Unlock()
		return existing.chain, nil
	}
	c.entries[key] = chainEntry{chain: chain, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
	return chain, nil
}

func (s *server) fetchChain(host, port string) ([][]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	raw, err := s.cfg.dial(ctx, "tcp", net.JoinHostPort(host, port))
	if err != nil {
		return nil, err
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(15 * time.Second))
	tc := tls.Client(raw, &tls.Config{
		ServerName:         host,
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS12,
		NextProtos:         []string{"http/1.1"},
	})
	if err := tc.Handshake(); err != nil {
		return nil, err
	}
	peers := tc.ConnectionState().PeerCertificates
	if len(peers) == 0 {
		return nil, errors.New("origin sent no certificates")
	}
	chain := make([][]byte, len(peers))
	for i, cert := range peers {
		chain[i] = append([]byte(nil), cert.Raw...)
	}
	return chain, nil
}

// ---------------------------------------------------------------------------
// HTTP CONNECT / plain HTTP proxy listener
// ---------------------------------------------------------------------------

func (s *server) handleProxyConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(60 * time.Second))

	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}

	if req.Method == http.MethodConnect {
		host, port, err := splitTarget(req.RequestURI)
		if err != nil {
			writeHTTPError(conn, http.StatusBadRequest, "Bad Request")
			return
		}
		normHost := normalizeHost(host)
		if s.isInterceptHost(normHost) && port == "443" {
			chain, err := s.chains.get(normHost, port)
			if err != nil {
				s.log.Printf("CONNECT %s: 获取源站证书链失败: %v", req.RequestURI, err)
				writeHTTPError(conn, http.StatusBadGateway, "Bad Gateway")
				return
			}
			if s.cfg.strictHosts {
			s.log.Printf("CONNECT %s: strict-hosts 拦截非白名单域名", req.RequestURI)
			writeHTTPError(conn, http.StatusForbidden, "Forbidden")
			return
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
				return
			}
			raw := net.Conn(conn)
			if br.Buffered() > 0 {
				prefix := make([]byte, br.Buffered())
				if _, err := io.ReadFull(br, prefix); err != nil {
					return
				}
				raw = &prefixConn{Conn: conn, prefix: prefix}
			}
			_ = conn.SetDeadline(time.Time{})
			mode := "畸形证书"
			if s.cfg.control {
				mode = "对照组自签名证书"
			}
			s.log.Printf("CONNECT %s: 使用%s MITM（真实证书链 %d 张）", req.RequestURI, mode, len(chain))
			s.serveMITM(raw, normHost, chain)
			return
		}
		if s.cfg.strictHosts {
			s.log.Printf("CONNECT %s: strict-hosts 拦截非白名单域名", req.RequestURI)
			writeHTTPError(conn, http.StatusForbidden, "Forbidden")
			return
		}
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return
		}
		raw := net.Conn(conn)
		if br.Buffered() > 0 {
			prefix := make([]byte, br.Buffered())
			if _, err := io.ReadFull(br, prefix); err != nil {
				return
			}
			raw = &prefixConn{Conn: conn, prefix: prefix}
		}
		_ = conn.SetDeadline(time.Time{})
		s.tunnel(raw, host, port)
		return
	}

	s.handlePlainHTTP(conn, br, req)
}

func (s *server) handlePlainHTTP(conn net.Conn, br *bufio.Reader, req *http.Request) {
	defer conn.Close()
	authority := req.URL.Host
	if authority == "" {
		authority = req.Host
	}
	if authority == "" {
		writeHTTPError(conn, http.StatusBadRequest, "Bad Request")
		return
	}
	host := hostOnly(authority)
	if s.isPageHost(host) {
		defer req.Body.Close()
		var resp *http.Response
		switch req.URL.Path {
		case "/reloc-settings/save":
			resp = s.settingsResponse(req)
		case "/reloc-settings/favorites":
			resp = s.favoritesResponse(req)
		case "/reloc-settings/status":
			resp = s.statusResponse(req)
		case "/reloc-settings/search":
			resp = s.searchResponse(req)
		case "/reloc-settings/parse":
			resp = s.parseResponse(req)
		case "/reloc-settings/history":
			resp = s.historyResponse(req)
		case "/reloc-monitor/report":
			resp = s.monitorReportResponse(req)
		case "/", "/index.html":
			resp = s.pageResponse(req)
		case "/leaflet.css":
			resp = assetResponse(req, "text/css; charset=utf-8", leafletCSS)
		case "/leaflet.js":
			resp = assetResponse(req, "application/javascript; charset=utf-8", leafletJS)
		case "/healthz":
			resp = textResponse(req, "text/plain; charset=utf-8", []byte("ok\n"))
		case "/favicon.ico":
			writeHTTPError(conn, http.StatusNoContent, "No Content")
			return
		default:
			writeHTTPError(conn, http.StatusNotFound, "Not Found")
			return
		}
		resp.Close = true
		_ = resp.Write(conn)
		return
	}

	if s.cfg.strictHosts && !s.isInterceptHost(host) {
		s.log.Printf("HTTP %s %s: strict-hosts 拦截非白名单域名", req.Method, req.URL.String())
		writeHTTPError(conn, http.StatusForbidden, "Forbidden")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if strings.EqualFold(strings.TrimSpace(req.Header.Get("Expect")), "100-continue") {
		_, _ = io.WriteString(conn, "HTTP/1.1 100 Continue\r\n\r\n")
	}
	out := cloneRequestForOrigin(req, authority, "http").WithContext(ctx)
	resp, err := s.transport.RoundTrip(out)
	if err != nil {
		s.log.Printf("HTTP %s %s: 转发失败: %v", req.Method, req.URL.String(), err)
		writeHTTPError(conn, http.StatusBadGateway, "Bad Gateway")
		return
	}
	body, err := readBodyLimited(resp.Body, maxUpstreamBodyBytes)
	resp.Body.Close()
	if err != nil {
		writeHTTPError(conn, http.StatusBadGateway, "Bad Gateway")
		return
	}
	finalizeResponse(resp, req, body)
	resp.Request = req
	resp.Close = true
	_ = resp.Write(conn)
}

func readBodyLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response body exceeds %d bytes", limit)
	}
	return data, nil
}

func (s *server) serveMITM(raw net.Conn, host string, chain [][]byte) {
	certs := make([][]byte, 0, 1+len(chain))
	certs = append(certs, s.attacker.Certificate[0])
	certs = append(certs, chain...)
	tlsConn := tls.Server(raw, &tls.Config{
		Certificates: []tls.Certificate{{
			Certificate: certs,
			PrivateKey:  s.attacker.PrivateKey,
		}},
		MinVersion: tls.VersionTLS12,
		// NextProtos intentionally left empty: HTTP/1.1 keeps the MITM
		// response loop simple and Apple's TLS stack falls back to it.
	})
	_ = tlsConn.SetDeadline(time.Now().Add(20 * time.Second))
	if err := tlsConn.Handshake(); err != nil {
		s.log.Printf("MITM %s: TLS 握手失败: %v", host, err)
		s.notifier.notifyTLSFailure(host, err)
		return
	}
	st := tlsConn.ConnectionState()
	s.log.Printf("MITM %s: 握手成功 %s / %s（SNI %q）", host, tls.VersionName(st.Version), tls.CipherSuiteName(st.CipherSuite), st.ServerName)
	_ = tlsConn.SetDeadline(time.Time{})
	defer tlsConn.Close()
	s.serveMITMHTTP(tlsConn, host)
}

func (s *server) serveMITMHTTP(conn net.Conn, host string) {
	br := bufio.NewReader(conn)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(120 * time.Second))
		req, err := http.ReadRequest(br)
		if err != nil {
			if !errors.Is(err, io.EOF) && !isClosedError(err) {
				s.log.Printf("MITM %s: 读取请求失败: %v", host, err)
			}
			return
		}
		if strings.EqualFold(strings.TrimSpace(req.Header.Get("Expect")), "100-continue") {
			_, _ = io.WriteString(conn, "HTTP/1.1 100 Continue\r\n\r\n")
		}
		s.log.Printf("MITM %s %s %s", host, req.Method, req.URL.RequestURI())

		if isSettingsHost(host) && (req.URL.Path == "/reloc-settings/save" || req.URL.Path == "/reloc-settings/favorites" || req.URL.Path == "/reloc-settings/status" || req.URL.Path == "/reloc-settings/search" || req.URL.Path == "/reloc-settings/parse" || req.URL.Path == "/reloc-settings/history") {
			var resp *http.Response
			switch req.URL.Path {
			case "/reloc-settings/favorites":
				resp = s.favoritesResponse(req)
			case "/reloc-settings/status":
				resp = s.statusResponse(req)
			case "/reloc-settings/search":
				resp = s.searchResponse(req)
			case "/reloc-settings/parse":
				resp = s.parseResponse(req)
			case "/reloc-settings/history":
				resp = s.historyResponse(req)
			default:
				resp = s.settingsResponse(req)
			}
			resp.Request = req
			resp.Close = req.Close
			_ = conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
			if err := resp.Write(conn); err != nil {
				return
			}
			if req.Close {
				return
			}
			continue
		}

		resp, err := s.forwardAndPatch(req, host)
		if err != nil {
			s.log.Printf("MITM %s %s %s: 转发失败: %v", host, req.Method, req.URL.RequestURI(), err)
			writeHTTPError(conn, http.StatusBadGateway, "Bad Gateway")
			return
		}
		resp.Request = req
		resp.Close = req.Close
		_ = conn.SetWriteDeadline(time.Now().Add(60 * time.Second))
		if err := resp.Write(conn); err != nil {
			s.log.Printf("MITM %s: 写响应失败: %v", host, err)
			return
		}
		if req.Close {
			return
		}
	}
}

func (s *server) forwardAndPatch(req *http.Request, host string) (*http.Response, error) {
	var reqBody []byte
	if s.isRelocRequest(host, req.URL.Path) && strings.EqualFold(req.Method, http.MethodPost) && req.Body != nil {
		body, err := io.ReadAll(io.LimitReader(req.Body, 8<<20))
		_ = req.Body.Close()
		if err == nil {
			reqBody = body
			req.Body = io.NopCloser(bytes.NewReader(reqBody))
			if t, ok := s.store.Target(); ok {
				jittered, dist := jitterTarget(t)
				if synth, synthErr := buildSyntheticWLocResponse(reqBody, jittered); synthErr == nil {
					s.lastRewrite.Store(time.Now().UnixNano())
					s.notifier.onRewriteSuccess(host, jittered)
					s.log.Printf("RELOC 合成响应 %s%s: 目标 lon=%.6f lat=%.6f acc=%dm 扰动=%.1fm req=%d resp=%d",
						host, req.URL.Path, jittered.Longitude, jittered.Latitude, jittered.Accuracy, dist, len(reqBody), len(synth))
					h := http.Header{}
					h.Set("Content-Type", "application/x-www-form-urlencoded")
					h.Set("Content-Length", strconv.Itoa(len(synth)))
					return &http.Response{
						Status:        "200 OK",
						StatusCode:    http.StatusOK,
						Proto:         "HTTP/1.1",
						ProtoMajor:    1,
						ProtoMinor:    1,
						Header:        h,
						Body:          io.NopCloser(bytes.NewReader(synth)),
						ContentLength: int64(len(synth)),
						Request:       req,
					}, nil
				}
			}
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out := cloneRequestForOrigin(req, host, "https").WithContext(ctx)
	resp, err := s.transport.RoundTrip(out)
	if err != nil {
		return nil, err
	}
	body, err := readBodyLimited(resp.Body, maxUpstreamBodyBytes)
	resp.Body.Close()
	if err != nil {
		return nil, err
	}

	finalBody := body
	if s.isRelocRequest(host, req.URL.Path) {
		// Only HTTP 200 responses carry the location frame; error responses
		// (e.g. 400 Bad Request for a malformed query) are passed through
		// untouched.
		if t, ok := s.store.Target(); ok && resp.StatusCode == http.StatusOK {
			jittered, dist := jitterTarget(t)
			patched, stats, wasGzip, patchErr := patchRelocResponse(body, jittered)
			if patchErr != nil && len(reqBody) > 0 {
				// Upstream returned an unusable/empty frame (seen with cell-only
				// requests to gs-loc.apple.com). Fall back to echoing the client's
				// own cell entries back with the target location attached.
				if cellSynth, cellErr := buildSyntheticWLocResponseCell(reqBody, jittered); cellErr == nil {
					s.lastRewrite.Store(time.Now().UnixNano())
					s.notifier.onRewriteSuccess(host, jittered)
					s.log.Printf("RELOC 合成响应(基站回退) %s%s: 目标 lon=%.6f lat=%.6f acc=%dm 扰动=%.1fm req=%d resp=%d (上游改写失败: %v)",
						host, req.URL.Path, jittered.Longitude, jittered.Latitude, jittered.Accuracy, dist, len(reqBody), len(cellSynth), patchErr)
					finalBody = cellSynth
					resp.StatusCode = http.StatusOK
					resp.Status = "200 OK"
					resp.Header.Del("Content-Encoding")
					resp.Header.Del("content-encoding")
					finalizeResponse(resp, req, finalBody)
					return resp, nil
				}
			}
			if patchErr != nil {
				s.notifier.notifyPatchFailure(host, patchErr)
				dump := body
				if len(dump) > 96 {
					dump = dump[:96]
				}
				ct := resp.Header.Get("Content-Encoding")
				ctype := resp.Header.Get("Content-Type")
				s.log.Printf("RELOC 改写失败（保持原响应）%s%s: %v [debug status=%d bodyLen=%d enc=%q ctype=%q reqLen=%d ua=%q bodyHex=%x]",
					host, req.URL.Path, patchErr, resp.StatusCode, len(body), ct, ctype, req.ContentLength, req.Header.Get("User-Agent"), dump)
			} else {
				s.lastRewrite.Store(time.Now().UnixNano())
				s.notifier.onRewriteSuccess(host, jittered)
				finalBody = patched
				if wasGzip {
					resp.Header.Del("Content-Encoding")
					resp.Header.Del("content-encoding")
				}
				s.log.Printf("RELOC 已改写 %s%s: 目标 lon=%.6f lat=%.6f acc=%dm 扰动=%.1fm %s",
					host, req.URL.Path, jittered.Longitude, jittered.Latitude, jittered.Accuracy, dist, stats.String())
			}
		} else if !ok {
			s.log.Printf("RELOC 透传（未设置坐标）%s%s", host, req.URL.Path)
		} else {
			s.log.Printf("RELOC 透传（源站状态 %d）%s%s", resp.StatusCode, host, req.URL.Path)
		}
	}

	finalizeResponse(resp, req, finalBody)
	return resp, nil
}

func finalizeResponse(resp *http.Response, req *http.Request, finalBody []byte) {
	origCL := resp.ContentLength
	h := resp.Header
	h.Del("Transfer-Encoding")
	h.Del("Content-Length")
	h.Del("Connection")
	resp.TransferEncoding = nil
	resp.Proto = "HTTP/1.1"
	resp.ProtoMajor = 1
	resp.ProtoMinor = 1

	switch {
	case req.Method == http.MethodHead:
		resp.Body = http.NoBody
		if origCL >= 0 {
			resp.ContentLength = origCL
		} else {
			resp.ContentLength = 0
		}
	case resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotModified ||
		(resp.StatusCode >= 100 && resp.StatusCode < 200):
		resp.Body = http.NoBody
		resp.ContentLength = 0
	default:
		resp.Body = io.NopCloser(bytes.NewReader(finalBody))
		resp.ContentLength = int64(len(finalBody))
	}
}

func cloneRequestForOrigin(req *http.Request, authority, scheme string) *http.Request {
	out := new(http.Request)
	*out = *req
	if req.URL != nil {
		u := *req.URL
		out.URL = &u
	} else {
		out.URL = &url.URL{}
	}
	out.Header = req.Header.Clone()
	out.RequestURI = ""
	out.URL.Scheme = scheme
	out.URL.Host = authority
	if out.Host == "" {
		out.Host = authority
	}
	for _, value := range out.Header.Values("Connection") {
		for _, name := range strings.Split(value, ",") {
			if name = strings.TrimSpace(name); name != "" {
				out.Header.Del(name)
			}
		}
	}
	out.Header.Del("Connection")
	out.Header.Del("Proxy-Connection")
	out.Header.Del("Proxy-Authorization")
	out.Header.Del("Proxy-Authenticate")
	out.Header.Del("Keep-Alive")
	out.Header.Del("Te")
	out.Header.Del("Trailer")
	out.Header.Del("Upgrade")
	out.Close = false
	return out
}

// ---------------------------------------------------------------------------
// Transparent / ARP-spoof mode
// ---------------------------------------------------------------------------

func (s *server) handleTransparentConn(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	raw, sni, err := readClientHello(conn)
	if err != nil {
		s.log.Printf("透明模式: 读取 ClientHello 失败: %v", err)
		return
	}
	_ = conn.SetDeadline(time.Time{})
	host := normalizeHost(sni)
	if host == "" {
		s.log.Printf("透明模式: ClientHello 没有 SNI，无法路由，关闭连接")
		return
	}

	client := net.Conn(conn)
	if len(raw) > 0 {
		client = &prefixConn{Conn: conn, prefix: raw}
	}
	if s.isInterceptHost(host) {
		chain, err := s.chains.get(host, "443")
		if err != nil {
			s.log.Printf("透明模式 %s: 获取源站证书链失败: %v", host, err)
			return
		}
		mode := "畸形证书"
		if s.cfg.control {
			mode = "对照组自签名证书"
		}
		s.log.Printf("透明模式 %s: 使用%s MITM（真实证书链 %d 张）", host, mode, len(chain))
		s.serveMITM(client, host, chain)
		return
	}

	if s.cfg.strictHosts {
		s.log.Printf("透明模式 %s: strict-hosts 拦截非白名单域名", host)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	dst, err := s.cfg.dial(ctx, "tcp", net.JoinHostPort(host, "443"))
	cancel()
	if err != nil {
		s.log.Printf("透明模式 %s: 直连源站失败: %v", host, err)
		return
	}
	defer dst.Close()
	if _, err := dst.Write(raw); err != nil {
		return
	}
	tunnelConns(conn, dst)
}

// ---------------------------------------------------------------------------
// Tunnels and helpers
// ---------------------------------------------------------------------------

func (s *server) tunnel(client net.Conn, host, port string) {
	if s.cfg.strictHosts {
		s.log.Printf("透明模式 %s: strict-hosts 拦截非白名单域名", host)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	dst, err := s.cfg.dial(ctx, "tcp", net.JoinHostPort(host, port))
	cancel()
	if err != nil {
		s.log.Printf("代理 %s:%s: 连接目标失败: %v", host, port, err)
		return
	}
	defer dst.Close()
	s.log.Printf("代理 %s:%s: 直通隧道", host, port)
	tunnelConns(client, dst)
}

func tunnelConns(a, b net.Conn) {
	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(b, a)
		closeWrite(b)
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(a, b)
		closeWrite(a)
		done <- struct{}{}
	}()
	<-done
	<-done
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(p []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(p)
}

func (c *prefixConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func splitTarget(target string) (string, string, error) {
	host, port, err := net.SplitHostPort(target)
	if err == nil {
		if host == "" {
			return "", "", errors.New("empty host")
		}
		if port == "" {
			port = "443"
		}
		return host, port, nil
	}
	host = strings.Trim(target, "[]")
	if host == "" {
		return "", "", errors.New("empty host")
	}
	return host, "443", nil
}

func writeHTTPError(w io.Writer, code int, text string) {
	_, _ = fmt.Fprintf(w, "HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", code, text)
}

func isClosedError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe) {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "use of closed network connection") || strings.Contains(s, "connection reset by peer")
}

func detectLANIP() string {
	// Prefer a real LAN interface (Wi-Fi / Ethernet) over VPN or virtual
	// tunnels; otherwise a Clash/Mihomo TUN route would yield 198.18.0.x.
	ifaces, err := net.Interfaces()
	if err == nil {
		bestScore := -1 << 30
		bestIP := ""
		for _, iface := range ifaces {
			if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
				continue
			}
			name := iface.Name
			if isVirtualInterface(name) {
				continue
			}
			addrs, err := iface.Addrs()
			if err != nil {
				continue
			}
			physical := strings.HasPrefix(name, "en") || strings.HasPrefix(name, "eth") ||
				strings.HasPrefix(name, "wl")
			for _, addr := range addrs {
				ipnet, ok := addr.(*net.IPNet)
				if !ok {
					continue
				}
				ip4 := ipnet.IP.To4()
				if ip4 == nil || ip4.IsLoopback() || ip4.IsLinkLocalUnicast() {
					continue
				}
				score := 0
				if physical {
					score += 10
				}
				switch {
				case ip4[0] == 192 && ip4[1] == 168:
					score += 5
				case ip4[0] == 10:
					score += 4
				case ip4[0] == 172 && ip4[1] >= 16 && ip4[1] <= 31:
					score += 3
				case ip4.IsPrivate():
					score += 1
				default:
					score -= 2
				}
				if score > bestScore {
					bestScore = score
					bestIP = ip4.String()
				}
			}
		}
		if bestIP != "" {
			return bestIP
		}
	}
	if conn, err := net.DialTimeout("udp4", "1.1.1.1:80", time.Second); err == nil {
		defer conn.Close()
		if local, ok := conn.LocalAddr().(*net.UDPAddr); ok && !local.IP.IsLoopback() {
			return local.IP.String()
		}
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, addr := range addrs {
		ipnet, ok := addr.(*net.IPNet)
		if ok && !ipnet.IP.IsLoopback() && ipnet.IP.To4() != nil {
			return ipnet.IP.String()
		}
	}
	return ""
}

func isVirtualInterface(name string) bool {
	for _, prefix := range []string{
		"utun", "tun", "tap", "wg", "ipsec", "ppp", "gif", "stf",
		"docker", "br-", "veth", "virbr", "vmnet", "vmenet", "bridge",
		"awdl", "llw", "anpi", "ap", "nan",
	} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}
