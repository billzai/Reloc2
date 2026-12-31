package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type feishuCapture struct {
	mu       sync.Mutex
	payloads []map[string]any
}

func (c *feishuCapture) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	c.mu.Lock()
	c.payloads = append(c.payloads, m)
	c.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"code":0,"msg":"success"}`)
}

func (c *feishuCapture) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.payloads)
}

func (c *feishuCapture) waitFor(t *testing.T, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c.count() >= want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d feishu messages, got %d", want, c.count())
}

func TestFeishuDriftAlertAndRecoveryViaOwnTracks(t *testing.T) {
	cap := &feishuCapture{}
	feishuSrv := httptest.NewServer(http.HandlerFunc(cap.handler))
	defer feishuSrv.Close()

	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{
		apiToken: "tok123",
		notify: notifyConfig{
			feishuWebhook:  feishuSrv.URL,
			feishuSecret:   "my-secret",
			nodeName:       "huawei-test",
			silentAfter:    0,
			cooldown:       time.Hour,
			driftThreshold: 500,
		},
		logger: testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.notifier.start(ctx, srv)

	// Set target to London
	if err := st.Save(-0.1278, 51.5074, 25, nil); err != nil {
		t.Fatal(err)
	}
	// Avoid hitting public geocoding APIs inside unit tests.
	srv.geocoder.bdcBaseURL = ""
	srv.geocoder.photonURL = ""

	ui := httptest.NewServer(srv.uiHandler())
	defer ui.Close()

	// 1. Unauthorized report should be rejected
	resp, err := http.Post(ui.URL+"/reloc-monitor/report", "application/json", strings.NewReader(`{"_type":"location","lat":22.54,"lon":113.94}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", resp.StatusCode)
	}

	// 2. OwnTracks non-location event returns [] and does not alert
	req, _ := http.NewRequest(http.MethodPost, ui.URL+"/reloc-monitor/report?token=tok123", strings.NewReader(`{"_type":"lwt"}`))
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || strings.TrimSpace(string(raw)) != "[]" {
		t.Fatalf("unexpected non-location response: status=%d body=%q", resp.StatusCode, string(raw))
	}

	// 3. OwnTracks reports Shenzhen -> far from London -> triggers drift alert!
	req, _ = http.NewRequest(http.MethodPost, ui.URL+"/reloc-monitor/report", strings.NewReader(`{"_type":"location","lat":22.5445,"lon":113.9411,"acc":15}`))
	req.Header.Set("X-Reloc-Token", "tok123")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || strings.TrimSpace(string(raw)) != "[]" {
		t.Fatalf("unexpected OwnTracks location response: status=%d body=%q", resp.StatusCode, string(raw))
	}
	cap.waitFor(t, 1)

	// Verify Feishu signature fields and card content
	cap.mu.Lock()
	p0 := cap.payloads[0]
	cap.mu.Unlock()
	if p0["msg_type"] != "interactive" || p0["timestamp"] == nil || p0["sign"] == nil {
		t.Fatalf("missing interactive card or signature fields: %v", p0)
	}

	// 4. Repeat drifted report inside cooldown -> should NOT spam second alert
	req, _ = http.NewRequest(http.MethodPost, ui.URL+"/reloc-monitor/report?token=tok123&lat=22.5445&lon=113.9411&source=shortcut", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	d := decodeJSONBody(t, resp)
	if d["drifted"] != true {
		t.Fatalf("expected drifted=true, got %v", d)
	}
	time.Sleep(80 * time.Millisecond)
	if cap.count() != 1 {
		t.Fatalf("expected cooldown to suppress duplicate drift alert, got %d messages", cap.count())
	}

	// 5. Phone reports back inside London target -> triggers recovery message!
	req, _ = http.NewRequest(http.MethodPost, ui.URL+"/reloc-monitor/report", strings.NewReader(`{"lat":51.5075,"lon":-0.1279,"source":"shortcut"}`))
	req.Header.Set("X-Reloc-Token", "tok123")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	d = decodeJSONBody(t, resp)
	if d["drifted"] != false {
		t.Fatalf("expected drifted=false on recovery, got %v", d)
	}
	cap.waitFor(t, 2)

	// 6. Status endpoint exposes notifyEnabled and lastReport (never webhook URL)
	resp, err = http.Get(ui.URL + "/reloc-settings/status")
	if err != nil {
		t.Fatal(err)
	}
	statusBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if strings.Contains(string(statusBody), feishuSrv.URL) {
		t.Fatal("status endpoint leaked webhook URL")
	}
	var stJSON map[string]any
	if err := json.Unmarshal(statusBody, &stJSON); err != nil {
		t.Fatal(err)
	}
	if stJSON["notifyEnabled"] != true || stJSON["lastReport"] == nil {
		t.Fatalf("unexpected status JSON: %v", stJSON)
	}

	// 7. /reloc-monitor/test sends test card synchronously
	req, _ = http.NewRequest(http.MethodPost, ui.URL+"/reloc-monitor/test", nil)
	req.Header.Set("X-Reloc-Token", "tok123")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	d = decodeJSONBody(t, resp)
	if d["success"] != true {
		t.Fatalf("expected test notification success, got %v", d)
	}
	if cap.count() != 3 {
		t.Fatalf("expected 3 total feishu notifications, got %d", cap.count())
	}
}

func TestFeishuSilentTimeoutAndRecovery(t *testing.T) {
	cap := &feishuCapture{}
	feishuSrv := httptest.NewServer(http.HandlerFunc(cap.handler))
	defer feishuSrv.Close()

	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{
		notify: notifyConfig{
			feishuWebhook: feishuSrv.URL,
			nodeName:      "silent-test",
			silentAfter:   10 * time.Millisecond,
			cooldown:      time.Hour,
		},
		logger: testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.notifier.start(ctx, srv)

	if err := st.Save(113.94, 22.54, 25, nil); err != nil {
		t.Fatal(err)
	}
	srv.geocoder.bdcBaseURL = ""
	srv.geocoder.photonURL = ""
	time.Sleep(25 * time.Millisecond)
	srv.notifier.checkSilentTimeout(srv)
	cap.waitFor(t, 1)

	// Rewrite resumes -> triggers recovery alert
	srv.lastRewrite.Store(time.Now().UnixNano())
	srv.notifier.onRewriteSuccess("gs-loc-cn.apple.com", target{Latitude: 22.54, Longitude: 113.94, Accuracy: 25})
	cap.waitFor(t, 2)
}

func TestFeishuErrorRedactsWebhookURL(t *testing.T) {
	n := newNotifier(notifyConfig{
		feishuWebhook: "http://127.0.0.1:1/secret-hook-token-xyz",
	}, nil)
	err := n.sendTest(context.Background())
	if err == nil {
		t.Fatal("expected error for unreachable webhook")
	}
	if strings.Contains(err.Error(), "secret-hook-token-xyz") {
		t.Fatalf("error message leaked webhook token: %v", err)
	}
}

func TestBarkPushAndOwnTracksTst(t *testing.T) {
	var mu sync.Mutex
	var gotPath string
	var gotPayload map[string]any
	barkSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(body, &m)
		mu.Lock()
		gotPath = r.URL.Path
		gotPayload = m
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":200,"message":"success"}`)
	}))
	defer barkSrv.Close()

	st := newStateStore(filepath.Join(t.TempDir(), "state.json"), nil)
	srv, err := newServer(serverConfig{
		notify: notifyConfig{
			barkURL:        barkSrv.URL + "/myBarkKey123",
			nodeName:       "bark-test",
			uiURL:          "https://huawei-reloc.example/",
			cooldown:       time.Hour,
			driftThreshold: 500,
		},
		logger: testLogger(),
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	srv.geocoder.bdcBaseURL = ""
	srv.geocoder.photonURL = ""
	if err := st.Save(-0.1278, 51.5074, 25, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.notifier.start(ctx, srv)

	// Simulate OwnTracks offline replay from 10 minutes ago.
	oldTst := time.Now().Add(-10 * time.Minute).Unix()
	ui := httptest.NewServer(srv.uiHandler())
	defer ui.Close()
	body := `{"_type":"location","lat":22.5445,"lon":113.9411,"acc":15,"tst":` + strconvItoa(int(oldTst)) + `}`
	resp, err := http.Post(ui.URL+"/reloc-monitor/report", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := gotPayload != nil
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotPath != "/push" || gotPayload == nil {
		t.Fatalf("expected POST /push, got path=%q payload=%v", gotPath, gotPayload)
	}
	if gotPayload["device_key"] != "myBarkKey123" || gotPayload["level"] != "timeSensitive" || gotPayload["sound"] != "alarm" {
		t.Fatalf("unexpected bark payload: %v", gotPayload)
	}
	if !strings.Contains(gotPayload["body"].(string), "离线补传") {
		t.Fatalf("expected offline replay timestamp label in bark body: %q", gotPayload["body"])
	}
}
