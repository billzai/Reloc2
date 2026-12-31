package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultNotifySilent   = 20 * time.Minute
	defaultNotifyCooldown = 15 * time.Minute
	defaultDriftThreshold = 500.0 // meters
)

type notifyConfig struct {
	feishuWebhook  string
	feishuSecret   string
	barkURL        string
	nodeName       string
	uiURL          string
	silentAfter    time.Duration
	cooldown       time.Duration
	driftThreshold float64
	httpClient     *http.Client
}

type clientReport struct {
	Latitude    float64 `json:"latitude"`
	Longitude   float64 `json:"longitude"`
	Accuracy    float64 `json:"accuracy,omitempty"`
	Source      string  `json:"source,omitempty"`
	Place       string  `json:"place,omitempty"`
	DriftMeters float64 `json:"driftMeters"`
	Drifted     bool    `json:"drifted"`
	ReportedAt  int64   `json:"reportedAt"`        // UnixNano (received time)
	EventAt     int64   `json:"eventAt,omitempty"` // UnixNano (device tst if provided)
}

type notifier struct {
	cfg notifyConfig

	mu             sync.Mutex
	lastSent       map[string]time.Time
	inSilentAlert  bool
	inDriftAlert   bool
	targetSetAt    time.Time
	lastReport     *clientReport
	srv            *server
	sendCh         chan feishuCardMsg
	logf           func(format string, args ...any)
}

type feishuCardMsg struct {
	title    string
	template string // "red" | "orange" | "green" | "blue"
	lines    []string
}

func newNotifier(cfg notifyConfig, logf func(string, ...any)) *notifier {
	if cfg.cooldown <= 0 {
		cfg.cooldown = defaultNotifyCooldown
	}
	if cfg.driftThreshold <= 0 {
		cfg.driftThreshold = defaultDriftThreshold
	}
	if cfg.nodeName == "" {
		cfg.nodeName = "reloc2"
	}
	if cfg.httpClient == nil {
		cfg.httpClient = &http.Client{
			Timeout: 8 * time.Second,
			Transport: &http.Transport{
				Proxy:               http.ProxyFromEnvironment,
				MaxIdleConns:        4,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &notifier{
		cfg:      cfg,
		lastSent: make(map[string]time.Time),
		sendCh:   make(chan feishuCardMsg, 16),
		logf:     logf,
	}
}

func (n *notifier) feishuEnabled() bool {
	return n != nil && strings.TrimSpace(n.cfg.feishuWebhook) != ""
}

func (n *notifier) barkEnabled() bool {
	return n != nil && strings.TrimSpace(n.cfg.barkURL) != ""
}

func (n *notifier) enabled() bool {
	return n.feishuEnabled() || n.barkEnabled()
}

func (n *notifier) channels() []string {
	var out []string
	if n.feishuEnabled() {
		out = append(out, "feishu")
	}
	if n.barkEnabled() {
		out = append(out, "bark")
	}
	return out
}

func (n *notifier) formatCoordLine(ctx context.Context, lat, lon float64) string {
	place := ""
	if n != nil && n.srv != nil {
		place = n.srv.describeCoord(ctx, lat, lon)
	}
	if place != "" {
		return fmt.Sprintf("%s（`%.6f, %.6f`）", place, lat, lon)
	}
	return fmt.Sprintf("`%.6f, %.6f`", lat, lon)
}

func (n *notifier) quickLinksLine(lat, lon float64) string {
	links := []string{fmt.Sprintf("[在苹果地图查看](https://maps.apple.com/?ll=%.6f,%.6f)", lat, lon)}
	if u := strings.TrimSpace(n.cfg.uiURL); u != "" {
		links = append(links, fmt.Sprintf("[打开选点页重定位](%s)", u))
	}
	return strings.Join(links, " · ")
}

func (n *notifier) start(ctx context.Context, s *server) {
	if n == nil {
		return
	}
	n.mu.Lock()
	n.srv = s
	n.mu.Unlock()
	// Async sender goroutine (never blocks proxy hot path).
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-n.sendCh:
				if n.feishuEnabled() {
					if err := n.sendFeishuCard(ctx, msg); err != nil {
						n.logf("[RELOC] 飞书通知发送失败: %v", err)
					}
				}
				if n.barkEnabled() {
					if err := n.sendBarkPush(ctx, msg); err != nil {
						n.logf("[RELOC] Bark 通知发送失败: %v", err)
					}
				}
			}
		}
	}()

	if !n.enabled() || n.cfg.silentAfter <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n.checkSilentTimeout(s)
			}
		}
	}()
}

func (n *notifier) enqueue(msg feishuCardMsg) {
	if !n.enabled() {
		return
	}
	select {
	case n.sendCh <- msg:
	default:
		n.logf("[RELOC] 飞书通知队列已满，丢弃消息: %s", msg.title)
	}
}

func (n *notifier) allowCooldownLocked(kind string, now time.Time) bool {
	if prev, ok := n.lastSent[kind]; ok && now.Sub(prev) < n.cfg.cooldown {
		return false
	}
	n.lastSent[kind] = now
	return true
}

func (n *notifier) onTargetSaved() {
	if n == nil {
		return
	}
	n.mu.Lock()
	n.targetSetAt = time.Now()
	n.inSilentAlert = false
	n.inDriftAlert = false
	n.mu.Unlock()
}

func (n *notifier) onTargetCleared() {
	if n == nil {
		return
	}
	n.mu.Lock()
	n.targetSetAt = time.Time{}
	n.inSilentAlert = false
	n.inDriftAlert = false
	n.lastReport = nil
	n.mu.Unlock()
}

func (n *notifier) onRewriteSuccess(host string, t target) {
	if n == nil {
		return
	}
	n.mu.Lock()
	wasSilent := n.inSilentAlert
	n.inSilentAlert = false
	n.mu.Unlock()

	if wasSilent && n.enabled() {
		ctx := context.Background()
		n.enqueue(feishuCardMsg{
			title:    fmt.Sprintf("[Reloc2 恢复] 定位改写已恢复（%s）", n.cfg.nodeName),
			template: "green",
			lines: []string{
				fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
				fmt.Sprintf("**命中域名**：%s", host),
				fmt.Sprintf("**目标地点**：%s（精度 %dm）", n.formatCoordLine(ctx, t.Latitude, t.Longitude), t.Accuracy),
				fmt.Sprintf("**时间**：%s", nowISO()),
			},
		})
	}
}

func (n *notifier) notifyTLSFailure(host string, err error) {
	if !n.enabled() {
		return
	}
	now := time.Now()
	n.mu.Lock()
	ok := n.allowCooldownLocked("tls_fail", now)
	n.mu.Unlock()
	if !ok {
		return
	}
	n.enqueue(feishuCardMsg{
		title:    fmt.Sprintf("[Reloc2 告警] TLS 握手失败（%s）", n.cfg.nodeName),
		template: "orange",
		lines: []string{
			fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
			fmt.Sprintf("**域名**：%s", host),
			fmt.Sprintf("**错误**：`%v`", err),
			"**建议排查**：确认设备系统未升级至已修复版本，且代理未对 `gs-loc*` 开启重复 MITM。",
			fmt.Sprintf("**时间**：%s", nowISO()),
		},
	})
}

func (n *notifier) notifyPatchFailure(host string, err error) {
	if !n.enabled() {
		return
	}
	now := time.Now()
	n.mu.Lock()
	ok := n.allowCooldownLocked("patch_fail", now)
	n.mu.Unlock()
	if !ok {
		return
	}
	n.enqueue(feishuCardMsg{
		title:    fmt.Sprintf("[Reloc2 告警] 定位响应改写失败（%s）", n.cfg.nodeName),
		template: "orange",
		lines: []string{
			fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
			fmt.Sprintf("**域名**：%s", host),
			fmt.Sprintf("**原因**：`%v`", err),
			"**说明**：上游响应无法改写且本地合成兜底未命中，已原样透传，定位可能发生回弹。",
			fmt.Sprintf("**时间**：%s", nowISO()),
		},
	})
}

func (n *notifier) checkSilentTimeout(s *server) {
	if !n.enabled() || s == nil || s.store == nil || n.cfg.silentAfter <= 0 {
		return
	}
	t, hasTarget := s.store.Target()
	if !hasTarget {
		return
	}
	now := time.Now()
	lastRW := s.lastRewrite.Load()

	n.mu.Lock()
	refTime := n.targetSetAt
	if lastRW > 0 {
		rwTime := time.Unix(0, lastRW)
		if rwTime.After(refTime) {
			refTime = rwTime
		}
	}
	if refTime.IsZero() {
		// Server restarted with a persisted target: start counting from now.
		n.targetSetAt = now
		n.mu.Unlock()
		return
	}
	idle := now.Sub(refTime)
	if idle < n.cfg.silentAfter {
		n.mu.Unlock()
		return
	}
	shouldSend := !n.inSilentAlert || n.allowCooldownLocked("silent", now)
	if shouldSend {
		n.inSilentAlert = true
		n.lastSent["silent"] = now
	}
	n.mu.Unlock()

	if !shouldSend {
		return
	}
	tgtPlace := n.formatCoordLine(context.Background(), t.Latitude, t.Longitude)
	lines := []string{
		fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
		fmt.Sprintf("**空闲时长**：约 %d 分钟（阈值 %d 分钟）", int(idle.Minutes()), int(n.cfg.silentAfter.Minutes())),
		fmt.Sprintf("**当前目标**：%s", tgtPlace),
		"**可能原因**：Shadowrocket/Tailscale 休眠断开，或手机在室外已切回 GPS 定位。",
		fmt.Sprintf("**时间**：%s", nowISO()),
	}
	if u := strings.TrimSpace(n.cfg.uiURL); u != "" {
		lines = append(lines, fmt.Sprintf("[打开选点页检查](%s)", u))
	}
	n.enqueue(feishuCardMsg{
		title:    fmt.Sprintf("[Reloc2 告警] 已 %d 分钟未收到定位改写（%s）", int(idle.Minutes()), n.cfg.nodeName),
		template: "orange",
		lines:    lines,
	})
}

func (n *notifier) recordClientReport(lat, lon, acc float64, source string, eventAt time.Time, s *server) clientReport {
	now := time.Now()
	rep := clientReport{
		Latitude:   lat,
		Longitude:  lon,
		Accuracy:   acc,
		Source:     source,
		ReportedAt: now.UnixNano(),
	}
	if !eventAt.IsZero() {
		rep.EventAt = eventAt.UnixNano()
	}
	var tgt target
	var hasTarget bool
	if s != nil && s.store != nil {
		tgt, hasTarget = s.store.Target()
	}
	if hasTarget {
		dist := geoDistanceMeters(tgt.Latitude, tgt.Longitude, lat, lon)
		rep.DriftMeters = math.Round(dist*10) / 10
		rep.Drifted = dist > n.cfg.driftThreshold
	}

	var sendKind string
	if n != nil {
		n.mu.Lock()
		cp := rep
		n.lastReport = &cp
		if hasTarget {
			if rep.Drifted {
				if !n.inDriftAlert || n.allowCooldownLocked("drift", now) {
					n.inDriftAlert = true
					n.lastSent["drift"] = now
					sendKind = "drift"
				}
			} else if n.inDriftAlert {
				n.inDriftAlert = false
				sendKind = "recover"
			}
		}
		n.mu.Unlock()
	}

	if sendKind != "" && n.enabled() {
		// Reverse-geocode asynchronously so OwnTracks / Shortcuts HTTP request returns immediately.
		go n.sendDriftCard(s, sendKind, tgt, rep)
	}
	return rep
}

func (n *notifier) sendDriftCard(s *server, kind string, tgt target, rep clientReport) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	var curGeo, tgtGeo string
	if s != nil {
		curGeo = s.describeCoord(ctx, rep.Latitude, rep.Longitude)
		tgtGeo = s.describeCoord(ctx, tgt.Latitude, tgt.Longitude)
	}
	if curGeo != "" {
		n.mu.Lock()
		if n.lastReport != nil && n.lastReport.ReportedAt == rep.ReportedAt {
			n.lastReport.Place = curGeo
		}
		n.mu.Unlock()
	}

	fmtLine := func(geo string, lat, lon float64) string {
		if geo != "" {
			return fmt.Sprintf("%s（`%.6f, %.6f`）", geo, lat, lon)
		}
		return fmt.Sprintf("`%.6f, %.6f`", lat, lon)
	}

	timeNote := nowISO()
	if rep.EventAt > 0 {
		evTime := time.Unix(0, rep.EventAt).In(utcPlus8)
		recvTime := time.Unix(0, rep.ReportedAt).In(utcPlus8)
		if recvTime.Sub(evTime) > 60*time.Second {
			timeNote = fmt.Sprintf("%s（离线补传，实际发生于 %s）", nowISO(), evTime.Format("01-02 15:04:05"))
		} else {
			timeNote = evTime.Format("2006-01-02T15:04:05.000-07:00")
		}
	}

	if kind == "drift" {
		title := fmt.Sprintf("[Reloc2 严重告警] 定位已回弹！偏离 %s（%s）", formatMeters(rep.DriftMeters), n.cfg.nodeName)
		if curGeo != "" && tgtGeo != "" {
			title = fmt.Sprintf("[Reloc2 回弹] %s → %s（偏离 %s）", shortPlace(tgtGeo), shortPlace(curGeo), formatMeters(rep.DriftMeters))
		} else if curGeo != "" {
			title = fmt.Sprintf("[Reloc2 回弹] 已跳回 %s（偏离 %s）", shortPlace(curGeo), formatMeters(rep.DriftMeters))
		}
		n.enqueue(feishuCardMsg{
			title:    title,
			template: "red",
			lines: []string{
				fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
				fmt.Sprintf("**偏离距离**：%s（告警阈值 %s）", formatMeters(rep.DriftMeters), formatMeters(n.cfg.driftThreshold)),
				fmt.Sprintf("**目标地点**：%s", fmtLine(tgtGeo, tgt.Latitude, tgt.Longitude)),
				fmt.Sprintf("**手机当前**：%s（来源：%s）", fmtLine(curGeo, rep.Latitude, rep.Longitude), sourceLabel(rep.Source)),
				"**建议操作**：检查 Shadowrocket/Tailscale 连接并执行飞行模式刷新定位。",
				"**快捷操作**：" + n.quickLinksLine(rep.Latitude, rep.Longitude),
				fmt.Sprintf("**时间**：%s", timeNote),
			},
		})
		return
	}

	title := fmt.Sprintf("[Reloc2 恢复] 手机定位已回到目标区域（%s）", n.cfg.nodeName)
	if curGeo != "" {
		title = fmt.Sprintf("[Reloc2 恢复] 已回到 %s（偏离 %s）", shortPlace(curGeo), formatMeters(rep.DriftMeters))
	}
	n.enqueue(feishuCardMsg{
		title:    title,
		template: "green",
		lines: []string{
			fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
			fmt.Sprintf("**当前偏离**：%s", formatMeters(rep.DriftMeters)),
			fmt.Sprintf("**目标地点**：%s", fmtLine(tgtGeo, tgt.Latitude, tgt.Longitude)),
			fmt.Sprintf("**手机当前**：%s", fmtLine(curGeo, rep.Latitude, rep.Longitude)),
			fmt.Sprintf("**时间**：%s", timeNote),
		},
	})
}

func (n *notifier) latestReport() *clientReport {
	if n == nil {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.lastReport == nil {
		return nil
	}
	cp := *n.lastReport
	return &cp
}

func (n *notifier) sendTest(ctx context.Context) error {
	if !n.enabled() {
		return errors.New("未配置任何告警通道（-feishu-webhook / -bark-url）")
	}
	msg := feishuCardMsg{
		title:    fmt.Sprintf("[Reloc2 测试] 告警通道正常（%s）", n.cfg.nodeName),
		template: "blue",
		lines: []string{
			fmt.Sprintf("**节点**：%s", n.cfg.nodeName),
			fmt.Sprintf("**已启用通道**：%s", strings.Join(n.channels(), ", ")),
			fmt.Sprintf("**静音告警阈值**：%s", n.cfg.silentAfter),
			fmt.Sprintf("**回弹偏移阈值**：%s", formatMeters(n.cfg.driftThreshold)),
			fmt.Sprintf("**发送时间**：%s", nowISO()),
		},
	}
	var errs []string
	if n.feishuEnabled() {
		if err := n.sendFeishuCard(ctx, msg); err != nil {
			errs = append(errs, "feishu: "+err.Error())
		}
	}
	if n.barkEnabled() {
		if err := n.sendBarkPush(ctx, msg); err != nil {
			errs = append(errs, "bark: "+err.Error())
		}
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func parseBarkEndpoint(raw string) (endpoint, deviceKey string, err error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", "", errors.New("invalid bark URL")
	}
	key := strings.Trim(u.Path, "/")
	if idx := strings.IndexByte(key, '/'); idx >= 0 {
		key = key[:idx]
	}
	if key == "" {
		return "", "", errors.New("bark URL missing device key")
	}
	endpoint = u.Scheme + "://" + u.Host + "/push"
	return endpoint, key, nil
}

func stripMarkdownForBark(lines []string) string {
	var out []string
	for _, ln := range lines {
		ln = strings.ReplaceAll(ln, "**", "")
		ln = strings.ReplaceAll(ln, "`", "")
		// Hide raw markdown link URLs from compact iOS push banner.
		if strings.HasPrefix(ln, "快捷操作：") || strings.HasPrefix(ln, "[打开选点页") {
			continue
		}
		out = append(out, ln)
	}
	return strings.Join(out, "\n")
}

func (n *notifier) sendBarkPush(ctx context.Context, msg feishuCardMsg) error {
	if !n.barkEnabled() {
		return nil
	}
	endpoint, deviceKey, err := parseBarkEndpoint(n.cfg.barkURL)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sendCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	level := "active"
	sound := "bell"
	switch msg.template {
	case "red":
		level = "timeSensitive"
		sound = "alarm"
	case "orange":
		level = "timeSensitive"
		sound = "anticipate"
	case "green":
		level = "active"
		sound = "minuet"
	}

	payload := map[string]any{
		"device_key": deviceKey,
		"title":      msg.title,
		"body":       stripMarkdownForBark(msg.lines),
		"group":      "Reloc2",
		"level":      level,
		"sound":      sound,
	}
	if u := strings.TrimSpace(n.cfg.uiURL); u != "" {
		payload["url"] = u
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("bark request build failed")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	resp, err := n.cfg.httpClient.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return fmt.Errorf("bark request failed: %v", ue.Err)
		}
		return fmt.Errorf("bark request failed: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("bark HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res struct {
		Code int    `json:"code"`
		Msg  string `json:"message"`
	}
	if err := json.Unmarshal(body, &res); err == nil && res.Code != 0 && res.Code != 200 {
		return fmt.Errorf("bark error code=%d msg=%s", res.Code, res.Msg)
	}
	return nil
}

func feishuSign(secret string, ts int64) (string, error) {
	strToSign := fmt.Sprintf("%d\n%s", ts, secret)
	mac := hmac.New(sha256.New, []byte(strToSign))
	if _, err := mac.Write(nil); err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(mac.Sum(nil)), nil
}

func (n *notifier) sendFeishuCard(ctx context.Context, msg feishuCardMsg) error {
	if !n.enabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sendCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	template := msg.template
	if template == "" {
		template = "blue"
	}
	payload := map[string]any{
		"msg_type": "interactive",
		"card": map[string]any{
			"header": map[string]any{
				"title": map[string]any{
					"tag":     "plain_text",
					"content": msg.title,
				},
				"template": template,
			},
			"elements": []any{
				map[string]any{
					"tag": "div",
					"text": map[string]any{
						"tag":     "lark_md",
						"content": strings.Join(msg.lines, "\n"),
					},
				},
			},
		},
	}
	if secret := strings.TrimSpace(n.cfg.feishuSecret); secret != "" {
		ts := time.Now().Unix()
		sig, err := feishuSign(secret, ts)
		if err != nil {
			return err
		}
		payload["timestamp"] = strconv.FormatInt(ts, 10)
		payload["sign"] = sig
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, strings.TrimSpace(n.cfg.feishuWebhook), bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	resp, err := n.cfg.httpClient.Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return fmt.Errorf("feishu request failed: %v", ue.Err)
		}
		return fmt.Errorf("feishu request failed: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("feishu HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res struct {
		Code       int    `json:"code"`
		Msg        string `json:"msg"`
		StatusCode int    `json:"StatusCode"`
		StatusMsg  string `json:"StatusMessage"`
	}
	if err := json.Unmarshal(body, &res); err == nil {
		if res.Code != 0 {
			return fmt.Errorf("feishu error code=%d msg=%s", res.Code, res.Msg)
		}
		if res.StatusCode != 0 {
			return fmt.Errorf("feishu status=%d msg=%s", res.StatusCode, res.StatusMsg)
		}
	}
	return nil
}

func geoDistanceMeters(lat1, lon1, lat2, lon2 float64) float64 {
	const earthR = 6371000.0
	rad := math.Pi / 180.0
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthR * c
}

func formatMeters(m float64) string {
	if m >= 1000 {
		return fmt.Sprintf("%.2f km", m/1000.0)
	}
	return fmt.Sprintf("%.0f m", m)
}

func sourceLabel(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "client"
	}
	return s
}

// ---------------------------------------------------------------------------
// HTTP handlers: /reloc-monitor/report (OwnTracks / Shortcuts) & /reloc-monitor/test
// ---------------------------------------------------------------------------

func (s *server) monitorReportJSON(r *http.Request) ([]byte, int) {
	respond := func(code int, m map[string]any) ([]byte, int) {
		b, _ := json.Marshal(m)
		return b, code
	}
	q := r.URL.Query()
	var (
		lat, lon, acc float64
		hasLat, hasLon bool
		eventAt       time.Time
		source        string
		isOwnTracks   bool
	)

	if r.Method == http.MethodPost || r.Method == http.MethodPut {
		if r.Body != nil {
			raw, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			_ = r.Body.Close()
			if err != nil {
				return respond(http.StatusBadRequest, map[string]any{"success": false, "error": "读取请求体失败"})
			}
			trimmed := bytes.TrimSpace(raw)
			if len(trimmed) > 0 && trimmed[0] == '{' {
				var obj map[string]any
				if err := json.Unmarshal(trimmed, &obj); err != nil {
					return respond(http.StatusBadRequest, map[string]any{"success": false, "error": "JSON 格式不对"})
				}
				if typ, ok := obj["_type"].(string); ok && typ != "" {
					isOwnTracks = true
					source = "owntracks"
					if typ != "location" {
						// OwnTracks expects a JSON array response for non-location events.
						return []byte("[]"), http.StatusOK
					}
				}
				if v, ok := jsonFloat(obj, "lat", "latitude"); ok {
					lat, hasLat = v, true
				}
				if v, ok := jsonFloat(obj, "lon", "longitude"); ok {
					lon, hasLon = v, true
				}
				if v, ok := jsonFloat(obj, "acc", "accuracy"); ok && v >= 0 {
					acc = v
				}
				if ts, ok := jsonFloat(obj, "tst", "timestamp"); ok && ts > 1_000_000_000 {
					ev := time.Unix(int64(ts), 0)
					now := time.Now()
					if ev.After(now.Add(-30*24*time.Hour)) && ev.Before(now.Add(5*time.Minute)) {
						eventAt = ev
					}
				}
				if src, ok := obj["source"].(string); ok && strings.TrimSpace(src) != "" {
					source = strings.TrimSpace(src)
				}
			}
		}
	}

	if !hasLat {
		sLat := q.Get("lat")
		if sLat == "" {
			sLat = q.Get("latitude")
		}
		if v, ok := parseQueryFloat(sLat); ok {
			lat, hasLat = v, true
		}
	}
	if !hasLon {
		sLon := q.Get("lon")
		if sLon == "" {
			sLon = q.Get("longitude")
		}
		if v, ok := parseQueryFloat(sLon); ok {
			lon, hasLon = v, true
		}
	}
	if acc == 0 {
		if v, ok := parseQueryFloat(q.Get("acc")); ok && v >= 0 {
			acc = v
		}
	}
	if source == "" {
		source = strings.TrimSpace(q.Get("source"))
	}
	if !hasLat || !hasLon || !validLatLon(lat, lon) {
		return respond(http.StatusBadRequest, map[string]any{"success": false, "error": "缺少有效 lat/lon 参数"})
	}

	rep := s.notifier.recordClientReport(lat, lon, acc, source, eventAt, s)
	if rep.Drifted {
		s.log.Printf("[RELOC] 监控上报检测到定位回弹: 当前(%.6f, %.6f) 偏离 %s（来源 %s）",
			lat, lon, formatMeters(rep.DriftMeters), sourceLabel(source))
	}
	if isOwnTracks {
		// OwnTracks HTTP mode expects an empty JSON array on success.
		return []byte("[]"), http.StatusOK
	}
	return respond(http.StatusOK, map[string]any{
		"success":     true,
		"driftMeters": rep.DriftMeters,
		"drifted":     rep.Drifted,
		"threshold":   s.notifier.cfg.driftThreshold,
	})
}

func jsonFloat(obj map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		v, ok := obj[k]
		if !ok || v == nil {
			continue
		}
		switch x := v.(type) {
		case float64:
			if !math.IsNaN(x) && !math.IsInf(x, 0) {
				return x, true
			}
		case string:
			if f, ok := parseQueryFloat(x); ok {
				return f, true
			}
		}
	}
	return 0, false
}

func (s *server) monitorReportResponse(req *http.Request) *http.Response {
	h := http.Header{}
	addSettingsHeaders(h)
	resp := &http.Response{Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1, Header: h, Request: req}
	if req.Method == http.MethodOptions {
		resp.Status = "204 No Content"
		resp.StatusCode = http.StatusNoContent
		resp.Body = http.NoBody
		return resp
	}
	if !s.checkAPIToken(req) {
		body := []byte(`{"success":false,"error":"unauthorized"}`)
		resp.Status = "401 Unauthorized"
		resp.StatusCode = http.StatusUnauthorized
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		return resp
	}
	body, code := s.monitorReportJSON(req)
	resp.Status = fmt.Sprintf("%d %s", code, http.StatusText(code))
	resp.StatusCode = code
	resp.Body = io.NopCloser(bytes.NewReader(body))
	resp.ContentLength = int64(len(body))
	return resp
}

func (s *server) handleMonitorReportHTTP(w http.ResponseWriter, r *http.Request) {
	addSettingsHeaders(w.Header())
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodGet && r.Method != http.MethodPut {
		w.Header().Set("Allow", "GET, POST, PUT, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.checkAPIToken(r) {
		writeUnauthorizedJSON(w)
		return
	}
	body, code := s.monitorReportJSON(r)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

func (s *server) handleMonitorTestHTTP(w http.ResponseWriter, r *http.Request) {
	addSettingsHeaders(w.Header())
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST, OPTIONS")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if !s.checkAPIToken(r) {
		writeUnauthorizedJSON(w)
		return
	}
	var body []byte
	if err := s.notifier.sendTest(r.Context()); err != nil {
		body, _ = json.Marshal(map[string]any{"success": false, "error": err.Error()})
	} else {
		body = []byte(`{"success":true}`)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}
