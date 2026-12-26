# 本分支相对上游 Reukix/Reloc2 的增强

本仓库是 `Reukix/Reloc2` 的个人增强分支（基于上游 `362eb2b`）。以下为相对原版新增/修改的功能。

## 1. 合成响应（无需依赖 Apple 上游）

- `POST /clls/wloc` 请求里包含 WiFi 设备时，直接解析客户端 ARPC 请求并**本地合成响应**：把每个 WiFi 设备的位置换成目标坐标、删除计数字段 3/4/33，加 8 字节响应前缀 + 2 字节长度返回（思路参考 CatLoc/MLoc 的 WLocMitmGo）。
- 好处：没有上游往返延迟，也不受 Apple 源站返回 10 字节空帧、502、超时影响。
- 未包含 WiFi 设备的基站（cell-only）请求仍转发上游并改写响应（原有路径）；若上游返回空帧导致改写失败，回退到基站合成响应（`field 22/24/25` 的 cell 条目追加 `field 5` 目标位置）。
- 日志会区分 `RELOC 合成响应` / `RELOC 合成响应(基站回退)` / `RELOC 已改写`。

## 2. 选点页面增强（`web/index.html` + `page.go`）

- **内嵌 Leaflet 1.9.4**（`web/leaflet.js`、`web/leaflet.css`，BSD-2-Clause），不再依赖 unpkg CDN。
- **双地图源 + 精确纠偏**：
  - 国内（基于 `china_polys.json` 中国省级多边形判断，含港澳台）使用高德瓦片（GCJ-02），页面与保存坐标之间做 GCJ-02 ↔ WGS-84 双向转换（反算使用 6 次迭代，亚米级）；
  - 国外使用 **Esri World Street Map**（WGS-84）；
  - 边界不再使用粗糙包围盒，马尼拉/东京/曼谷等东南亚/东亚地点不会误判为中国。
- **卫星图**：默认显示卫星图，可一键切换「标准地图」；国内为高德卫星影像 + 高德路网注记叠加，国外为 Esri World Imagery + 地名注记；选择记忆在 localStorage。
- **红色 SVG 定位针**：内联 SVG 红色水滴标记（替代原先的 emoji，iOS Safari 显示稳定）。
- **服务器端地点搜索**：`/reloc-settings/search` 代理 Photon（Nominatim 在部分国内主机不可达）。带：
  - 简体→繁体单字映射（`zhconv.go`，OpenCC `STCharacters` 3881 字，Apache-2.0）
  - 中文地址自动分词（市/區/縣/鄉/鎮/村/里/路/街/巷/弄/段后补空格）
  - 去门牌号重试、5 分钟结果缓存
- **地图分享链接 / 坐标解析**：`GET|POST /reloc-settings/parse`
  - 支持苹果地图 `coordinate=/ll=/sll=`、高德 `position/center/location=`（`经度,纬度`）、高德新版 `q=纬度,经度,名称` 与 `p=POIID,纬度,经度,名称,城市`，以及同时带 URL 文本的分享内容；
  - 短链跟随重定向（最多 6 次，仅允许 `amap.com` / `apple.com` 域名，防 SSRF）；
  - 中国境内坐标按 GCJ-02→WGS-84 转换；境外不转；
  - 支持 `GET ?text=/?url=`、`POST JSON {"text":...}`、`POST` 原始文本；`save=1` 可直接保存（同时记入历史）；
  - 选点页搜索框可直接粘贴地图链接或 `纬度,经度`。
- **收藏夹**（服务端持久化 `reloc-favorites.json`）：收藏当前点、命名、删除；点击收藏 = 填坐标 + 地图定位 + 保存到设备 + 弹出刷新向导；支持**导出/导入 JSON**（按 id + 坐标/名称去重合并，兼容旧数组格式）。
- **最近使用历史**（`reloc-history.json`，最多 30 条）：每次保存自动记录，页面显示最近 8 条，点一下填入坐标；`/reloc-settings/history` 查询/清空。
- **刷新定位向导**：点击「储存到设备」或收藏切换后自动弹出三步向导
  1. 关闭定位服务（尝试 `prefs:root=Privacy&path=LOCATION/LOCATION_SERVICES`，并可通过 `shortcuts://run-shortcut?name=…` 联动快捷指令）
  2. 开启飞行模式 / 关 Wi-Fi / 关代理，倒计时可选 **7 / 15 / 30 秒**（默认 7 秒）
  3. 恢复网络与定位：轮询 `/reloc-settings/status` 检测网络恢复与定位改写生效
- **定位生效状态条**：页面顶部每 8 秒轮询 `/reloc-settings/status`，显示「最后改写 X 秒前 / 已 X 分钟无改写，可能已回弹 / 连不上服务器」。
- `reloc.setup` 明文代理通道补齐了静态资源（`/leaflet.js`、`/leaflet.css`）、`/healthz` 以及全部 `/reloc-settings/*`、`/reloc-sync/*` 路由。

## 3. 服务端 / 运维

- **主备双机同步**：`-peer http://<对端>:8464`
  - 本地状态（保存/清除/收藏增删改/导入）变化后立即推送完整快照到对端（`POST /reloc-sync/apply`）；
  - 每 5 分钟做一次单请求快照对账（`GET /reloc-sync/snapshot`，长连接复用，空闲流量很小）；
  - 按 `updatedAt` last-writer-wins，清除坐标也带时间戳；时间戳原样保留避免 ping-pong。
- 新增接口：`/reloc-settings/status`（含 `lastRewrite`、`serverTime`）、`/reloc-settings/parse`、`/reloc-settings/history`、`/reloc-sync/snapshot`、`/reloc-sync/apply`。
- 页面端口请求日志（`UI 请求 ...`），便于排查手机是否真正连上服务器。
- 去掉了调试用「RELOC 请求头调试」逐请求刷屏日志。

## 4. 测试

新增单元测试：`china_polygon_test.go`、`parse_test.go`、`search_test.go`、`synthetic_test.go`、`extras_test.go`（历史、收藏导出导入、旧格式兼容、主备同步、回调），`go test ./...` / `go vet ./...` 全部通过。

## 许可

本仓库沿用上游 AGPL-3.0。内嵌的 Leaflet 1.9.4 为 BSD-2-Clause；`zhconv.go` 的简繁映射表来自 OpenCC（Apache-2.0）。
