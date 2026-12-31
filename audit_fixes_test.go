package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBlockPrivateAndMetadataDial(t *testing.T) {
	called := false
	base := func(ctx context.Context, network, addr string) (net.Conn, error) {
		called = true
		return nil, net.ErrClosed
	}
	safe := wrapSafeDialer(base)
	blocked := []string{
		"127.0.0.1:8080",
		"169.254.169.254:80",
		"[::1]:8464",
		"0.0.0.0:80",
		"localhost:3001",
	}
	for _, addr := range blocked {
		called = false
		if _, err := safe(context.Background(), "tcp", addr); err == nil {
			t.Fatalf("expected %s to be blocked", addr)
		}
		if called {
			t.Fatalf("base dialer should not have been called for %s", addr)
		}
	}
	if !isBlockedUpstreamIP(net.ParseIP("169.254.169.254")) {
		t.Fatal("expected IMDS IP to be blocked")
	}
	if isBlockedUpstreamIP(net.ParseIP("1.1.1.1")) {
		t.Fatal("expected public IP not to be blocked")
	}
}

func TestStrictHostsBlocksNonIntercept(t *testing.T) {
	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{
		strictHosts: true,
		logger:      testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	c1, c2 := net.Pipe()
	defer c2.Close()
	go srv.handleProxyConn(c1)

	if _, err := io.WriteString(c2, "CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c2), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden, got %d", resp.StatusCode)
	}
}

func TestAPITokenAuth(t *testing.T) {
	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{
		apiToken: "s3cr3t-token",
		logger:   testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.uiHandler())
	defer ts.Close()

	// Write without token -> 401
	resp, err := http.Get(ts.URL + "/reloc-settings/save?lon=113.9&lat=22.5")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on save without token, got %d", resp.StatusCode)
	}

	// Write with X-Reloc-Token -> 200
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/reloc-settings/save?lon=113.9&lat=22.5", nil)
	req.Header.Set("X-Reloc-Token", "s3cr3t-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	d := decodeJSONBody(t, resp)
	if resp.StatusCode != http.StatusOK || d["success"] != true {
		t.Fatalf("expected 200 save with token, got status=%d body=%v", resp.StatusCode, d)
	}

	// Query without token remains accessible for read-only diagnostics
	resp, err = http.Get(ts.URL + "/reloc-settings/save?action=query")
	if err != nil {
		t.Fatal(err)
	}
	d = decodeJSONBody(t, resp)
	if resp.StatusCode != http.StatusOK || d["success"] != true {
		t.Fatalf("expected 200 query without token, got status=%d body=%v", resp.StatusCode, d)
	}

	// Sync snapshot without token -> 401; with Bearer token -> 200
	resp, err = http.Get(ts.URL + "/reloc-sync/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on sync snapshot without token, got %d", resp.StatusCode)
	}
	req2, _ := http.NewRequest(http.MethodGet, ts.URL+"/reloc-sync/snapshot", nil)
	req2.Header.Set("Authorization", "Bearer s3cr3t-token")
	resp, err = http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on sync snapshot with Bearer token, got %d", resp.StatusCode)
	}
}

func TestFavoritesImportPostBody(t *testing.T) {
	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{logger: testLogger()}, st)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.uiHandler())
	defer ts.Close()

	payload := `{"data":"{\"items\":[{\"name\":\"A\",\"latitude\":22.5,\"longitude\":113.9,\"accuracy\":25}]}"}`
	resp, err := http.Post(ts.URL+"/reloc-settings/favorites?action=import", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	d := decodeJSONBody(t, resp)
	if d["success"] != true || d["imported"] != float64(1) {
		t.Fatalf("unexpected import result: %v", d)
	}
	// Duplicate import should skip
	resp, err = http.Post(ts.URL+"/reloc-settings/favorites?action=import", "application/json", strings.NewReader(`[{"name":"A","latitude":22.5,"longitude":113.9,"accuracy":25}]`))
	if err != nil {
		t.Fatal(err)
	}
	d = decodeJSONBody(t, resp)
	if d["success"] != true || d["imported"] != float64(0) {
		t.Fatalf("expected duplicate skip, got: %v", d)
	}
}

func TestRelocSetupPlainHTTPPostParse(t *testing.T) {
	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{logger: testLogger()}, st)
	if err != nil {
		t.Fatal(err)
	}
	c1, c2 := net.Pipe()
	defer c2.Close()
	go srv.handleProxyConn(c1)

	body := `{"text":"https://maps.apple.com/?ll=51.0375,-0.6382&name=London"}`
	rawReq := "POST http://reloc.setup/reloc-settings/parse?save=1 HTTP/1.1\r\n" +
		"Host: reloc.setup\r\n" +
		"Content-Type: application/json\r\n" +
		"Content-Length: " + strconvItoa(len(body)) + "\r\n\r\n" + body
	if _, err := io.WriteString(c2, rawReq); err != nil {
		t.Fatal(err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c2), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out["success"] != true || out["saved"] != true {
		t.Fatalf("expected POST parse via reloc.setup to succeed, got: %v", out)
	}
}

func TestParseURLTrailingChinesePunctuation(t *testing.T) {
	loc, err := parseLocationText("看看这里https://maps.apple.com/?ll=51.0375,-0.6382&name=London。")
	if err != nil {
		t.Fatalf("unexpected error with trailing Chinese punctuation: %v", err)
	}
	if loc.Source != "apple" || loc.Name != "London" {
		t.Fatalf("unexpected parsed result: %+v", loc)
	}
}

func TestSearchCacheEviction(t *testing.T) {
	sp := newSearchProxy()
	for i := 0; i < searchCacheMax+20; i++ {
		sp.mu.Lock()
		sp.putCacheLocked("k"+strconvItoa(i), searchCacheEntry{at: time.Now()})
		sp.mu.Unlock()
	}
	sp.mu.Lock()
	n := len(sp.cache)
	sp.mu.Unlock()
	if n > searchCacheMax {
		t.Fatalf("cache exceeded max %d: got %d", searchCacheMax, n)
	}
}

func TestCellSyntheticFallbackBodyNotEmpty(t *testing.T) {
	// Upstream returns 200 OK with an unusable 10-byte empty frame.
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-www-form-urlencoded")
		_, _ = w.Write([]byte{0, 1, 0, 0, 0, 1, 0, 0, 0, 0})
	}))
	defer upstream.Close()

	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	if err := st.Save(113.94, 22.54, 25, nil); err != nil {
		t.Fatal(err)
	}
	srv, err := newServer(serverConfig{
		rootCAs: upstream.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs,
		dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, upstream.Listener.Addr().String())
		},
		logger: testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	srv.transport.TLSClientConfig.InsecureSkipVerify = true

	// Build minimal ARPC request with cell field 22.
	cellEntry := appendVarintField(nil, 1, 460)
	arcp := buildTestARPC(appendBytesField(nil, 22, 2, cellEntry))
	req := httptest.NewRequest(http.MethodPost, "https://gs-loc.apple.com/clls/wloc", strings.NewReader(string(arcp)))
	resp, err := srv.forwardAndPatch(req, "gs-loc.apple.com")
	if err != nil {
		t.Fatalf("forwardAndPatch: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading cell fallback body failed: %v", err)
	}
	if len(body) <= 10 {
		t.Fatalf("expected non-empty synthesized cell response, got %d bytes", len(body))
	}
}

func TestSyncPushCoalescedSerial(t *testing.T) {
	st1 := newStateStore(filepath.Join(t.TempDir(), "s1.json"), nil)
	st2 := newStateStore(filepath.Join(t.TempDir(), "s2.json"), nil)
	s1, err := newServer(serverConfig{apiToken: "tok", logger: testLogger()}, st1)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := newServer(serverConfig{apiToken: "tok", logger: testLogger()}, st2)
	if err != nil {
		t.Fatal(err)
	}
	ts2 := httptest.NewServer(s2.uiHandler())
	defer ts2.Close()

	s1.setPeer(ts2.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s1.syncLoop(ctx)

	if err := st1.Save(113.9, 22.5, 25, nil); err != nil {
		t.Fatal(err)
	}
	if err := st1.Save(114.0, 22.6, 30, nil); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if tgt, ok := st2.Target(); ok && tgt.Longitude == 114.0 && tgt.Latitude == 22.6 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	tgt, ok := st2.Target()
	t.Fatalf("expected pushed state (114.0, 22.6), got %+v ok=%v", tgt, ok)
}
