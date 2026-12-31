package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", "0.0.0.0:8463", "监听地址（HTTP 代理 / 透明模式）")
	uiAddr := flag.String("ui", "0.0.0.0:8464", "选点页面与设置 API 监听地址（留空关闭独立 UI 端口）")
	statePath := flag.String("state", "reloc-state.json", "目标坐标状态文件路径")
	transparent := flag.Bool("transparent", false, "透明模式：直接接受被重定向的 TLS 连接，按 SNI 选择目标")
	control := flag.Bool("control", false, "调试：使用可解析的自签名叶证书而不是畸形叶证书")
	lanIP := flag.String("lan-ip", "", "覆盖自动检测并打印的局域网 IP")
	peer := flag.String("peer", "", "对端服务器地址（主备同步，例如 http://<对端 Tailscale IP>:8464）")
	apiToken := flag.String("api-token", "", "可选 API 访问令牌（保护写接口及主备同步；空表示不校验）")
	strictHosts := flag.Bool("strict-hosts", false, "严格模式：代理端口仅允许转发拦截白名单域名")
	allowPrivate := flag.Bool("allow-private-upstream", false, "允许代理出站访问回环/链路本地/云元数据地址（默认禁止以防 SSRF）")
	feishuWebhook := flag.String("feishu-webhook", os.Getenv("RELOC_FEISHU_WEBHOOK"), "飞书自定义机器人 Webhook 地址（也可通过 RELOC_FEISHU_WEBHOOK 环境变量传入）")
	feishuSecret := flag.String("feishu-secret", os.Getenv("RELOC_FEISHU_SECRET"), "飞书机器人签名密钥（可选，也可通过 RELOC_FEISHU_SECRET 环境变量传入）")
	barkURL := flag.String("bark-url", os.Getenv("RELOC_BARK_URL"), "Bark 推送 URL（例如 https://api.day.app/<key>，也可通过 RELOC_BARK_URL 环境变量传入）")
	notifySilent := flag.Duration("notify-silent", defaultNotifySilent, "设置了目标坐标后超过该时长未收到改写请求则发静音告警（0=关闭）")
	notifyCooldown := flag.Duration("notify-cooldown", defaultNotifyCooldown, "同类告警通知冷却时间")
	driftThreshold := flag.Float64("drift-threshold", defaultDriftThreshold, "手机上报实际坐标与目标点的回弹告警阈值（米）")
	nodeName := flag.String("node-name", "", "本节点标识（用于告警卡片区分主备，默认取主机名）")
	uiURL := flag.String("ui-url", "", "可选选点页完整 URL（用于在告警卡片里生成一键重定位链接）")
	flag.Parse()

	hostLabel := *nodeName
	if hostLabel == "" {
		if hn, err := os.Hostname(); err == nil && hn != "" {
			hostLabel = hn
		}
	}

	log.SetFlags(log.LstdFlags)
	store := newStateStore(*statePath, log.Printf)
	srv, err := newServer(serverConfig{
		transparent:      *transparent,
		control:          *control,
		apiToken:         *apiToken,
		strictHosts:      *strictHosts,
		blockPrivateDial: !*allowPrivate,
		notify: notifyConfig{
			feishuWebhook:  *feishuWebhook,
			feishuSecret:   *feishuSecret,
			barkURL:        *barkURL,
			nodeName:       hostLabel,
			uiURL:          *uiURL,
			silentAfter:    *notifySilent,
			cooldown:       *notifyCooldown,
			driftThreshold: *driftThreshold,
		},
		logger: log.Default(),
	}, store)
	if err != nil {
		log.Fatalf("初始化失败: %v", err)
	}
	if *lanIP != "" {
		srv.lanIP = *lanIP
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if srv.notifier.enabled() {
		log.Printf("告警通知已启用（通道=%v，节点=%s，静音阈值=%s，回弹阈值=%.0fm，冷却=%s）",
			srv.notifier.channels(), srv.notifier.cfg.nodeName, srv.notifier.cfg.silentAfter, srv.notifier.cfg.driftThreshold, srv.notifier.cfg.cooldown)
	}
	srv.notifier.start(ctx, srv)

	srv.setPeer(*peer)
	if srv.getPeer() != "" {
		log.Printf("主备同步已启用，对端: %s", srv.getPeer())
		go srv.syncLoop(ctx)
	}

	var uiLn net.Listener
	var uiSrv *http.Server
	if *uiAddr != "" {
		uiLn, err = net.Listen("tcp", *uiAddr)
		if err != nil {
			log.Fatalf("选点页面监听 %s 失败: %v", *uiAddr, err)
		}
		uiSrv = &http.Server{
			Handler:           srv.uiHandler(),
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		go func() {
			if err := uiSrv.Serve(uiLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("选点页面服务退出: %v", err)
			}
		}()
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("代理监听 %s 失败: %v", *addr, err)
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if *transparent {
				go srv.handleTransparentConn(conn)
			} else {
				go srv.handleProxyConn(conn)
			}
		}
	}()

	proxyPort := portOf(ln.Addr().String())
	uiPort := ""
	if uiLn != nil {
		uiPort = portOf(uiLn.Addr().String())
	} else {
		uiPort = portOf(*uiAddr)
	}
	log.Printf("RELOC 复活代理已启动：%s 模式，代理端口 %s，选点页面端口 %s",
		map[bool]string{true: "透明", false: "HTTP 代理"}[*transparent], proxyPort, uiPort)
	printInstructions(srv.lanIP, proxyPort, uiPort, *transparent, *control)

	<-ctx.Done()
	log.Printf("收到退出信号，正在关闭...")
	_ = ln.Close()
	if uiSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = uiSrv.Shutdown(shutdownCtx)
	} else if uiLn != nil {
		_ = uiLn.Close()
	}
}

func portOf(addr string) string {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return port
}

func printInstructions(ip, proxyPort, uiPort string, transparent, control bool) {
	if ip == "" {
		ip = "127.0.0.1"
	}
	fmt.Fprintf(os.Stderr, "\n============================================================\n")
	fmt.Fprintf(os.Stderr, " RELOC 复活版（CVE-2026-114015 + Apple 网络定位改写）\n")
	fmt.Fprintf(os.Stderr, "============================================================\n")
	fmt.Fprintf(os.Stderr, " 仅适用于尚未修复 CVE-2026-114015 的 iPhone / iPad。\n")
	fmt.Fprintf(os.Stderr, " iOS/iPadOS 27.3.1、18.7.13、17.7.12 起已修复，无法使用。\n\n")
	if control {
		fmt.Fprintf(os.Stderr, " [调试] 当前发送的是可解析的自签名叶证书（对照组），\n")
		fmt.Fprintf(os.Stderr, " 正常客户端会直接拒绝，无法完成绕过。\n\n")
	}
	if transparent {
		fmt.Fprintf(os.Stderr, " 透明模式：监听 %s，按 TLS SNI 仅对 RELOC 域名做 MITM，\n", proxyPort)
		fmt.Fprintf(os.Stderr, " 其余 TLS 连接按 SNI 直通源站。\n")
		fmt.Fprintf(os.Stderr, " 可配合 CVE-2026-114015 的 arpspoof 助手使用：把本程序\n")
		fmt.Fprintf(os.Stderr, " 链接或复制为 google_server，并保持 -transparent 参数。\n")
	} else {
		fmt.Fprintf(os.Stderr, " 1. iPhone 与本机连接同一 Wi-Fi（关闭 VPN / iCloud 专用代理）\n")
		fmt.Fprintf(os.Stderr, " 2. iPhone：设置 → Wi-Fi → (i) → 配置代理 → 手动\n")
		fmt.Fprintf(os.Stderr, "      服务器：%s    端口：%s    认证：关闭\n", ip, proxyPort)
		fmt.Fprintf(os.Stderr, " 3. iPhone Safari 打开选点页面：http://%s:%s/\n", ip, uiPort)
		fmt.Fprintf(os.Stderr, "    （也可打开 http://reloc.setup/，务必使用 http://）\n")
		fmt.Fprintf(os.Stderr, " 4. 在地图上选点，点击「储存到设备」\n")
		fmt.Fprintf(os.Stderr, " 5. 刷新定位：关闭「定位服务」→ 飞行模式（确认 Wi-Fi、蓝牙关闭）\n")
		fmt.Fprintf(os.Stderr, "    → 等 10 秒 → 关闭飞行模式 → 等代理恢复 → 重新打开「定位服务」\n")
		fmt.Fprintf(os.Stderr, " 6. 验证完成后把「配置代理」改回关闭\n")
	}
	if uiPort != "" {
		fmt.Fprintf(os.Stderr, "\n 选点页面（本机）：http://127.0.0.1:%s/\n", uiPort)
	}
	fmt.Fprintf(os.Stderr, " 设置 API 路径：/reloc-settings/save（支持 save / query / clear）\n")
	fmt.Fprintf(os.Stderr, " 按 Ctrl-C 退出\n\n")
}
