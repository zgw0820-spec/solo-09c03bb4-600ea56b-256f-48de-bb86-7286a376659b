# 票据预览值班页 · 渲染进程平滑换代 + V8 堆快照

用于排查票据预览服务疑似内存泄漏的值班工具。Node.js 单仓零依赖实现：

- 主进程（编排器 + 值班页 + REST API）看护 **两个工位（worker-a / worker-b）** 的渲染进程，
  每个实例都是独立 V8 进程、可并发处理快/慢预览；
- **渲染进程存活名额** `MAX_ALIVE_RENDERERS`（仅允许 **2 或 3**）：启动中、服务中、退出中的进程
  都占名额，fork 前占、`exit` 后还；FIFO 信号量保证并发重启也不超限；
- **平滑换代（重启）两条路径**：
  - 有名额空缺（上限 3 且只用了 2）→ **替身先行**：先 fork 替身，原实例继续接单直到替身就绪，
    同一 tick 交接，新单只发给替身；停收窗口为 0；
  - 无空缺（上限 2）→ **先停后排空**：原实例立即停收（新单 503），跑完已接的慢预览后退出释放名额，
    再 fork 替身；排空有硬上限，持续来单不会造成无限等待；
- **已转发的预览由渲染进程跑完**：主进程转发后不再依赖浏览器连接，客户端断开慢预览照样完成；
- **实例代际隔离**：每次 fork 都是带独立 IPC 监听的实例对象，旧实例迟到的 `exit`/统计消息
  不会碰到替身；交接或原实例退出时旧快照立即失效；
- **替身启动失败**：原实例还在 → 原实例继续服务且保留快照；原实例已退出 → 工位标离线、
  预览返回 503，可再次调用重启恢复；
- 值班页可发**快速 / 慢速**预览、发起**平滑换代**，并展示每次换代的
  **替身接手前等待时间、停收时长、实际存活进程数峰值**；
- 保留 V8 堆快照基线/复查能力：同一时间最多一个进程暂停采集，基线/复查必须同实例配对，
  换代后旧基线自动失效。

## 目录结构

```
src/main.js       编排器：名额信号量、工位/实例模型、平滑换代状态机、采集互斥、HTTP API
src/renderer.js   渲染进程：HTTP 预览（快/慢、并发）、排空式优雅退出、V8 Inspector 堆快照
public/index.html 值班页（原生 HTML/JS，无构建）
test/selftest.js  端到端自测（54 项断言，自动拉起两档上限的服务）
Dockerfile / docker-compose.yml
```

## Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

通过环境变量切换存活上限（`docker-compose.yml` 内）：

```yaml
environment:
  MAX_ALIVE_RENDERERS: "2"   # 仅允许 "2" 或 "3"，非法值回退为 2
  DRAIN_TIMEOUT_MS: "120000" # 旧实例排空硬上限
  READY_TIMEOUT_MS: "10000"  # 替身就绪等待上限
```

快照持久化在宿主机 `./data/snapshots/`（容器内 `/data/snapshots`），可直接取走用
Chrome 浏览器 `DevTools → Memory → Load` 加载两份 `.heapsnapshot` 做对比。

## 本地直接运行（无需 Docker）

```bash
MAX_ALIVE_RENDERERS=3 npm start        # 替身先行模式
MAX_ALIVE_RENDERERS=2 npm start        # 先停后排空模式（默认）
node test/selftest.js                  # 端到端自测（自动拉起/关闭两档服务）
```

要求 Node.js >= 20（开发与自测环境为 Node 22）。无第三方 npm 依赖。

## 平滑换代的关键行为约定

| 场景 | 行为 |
| --- | --- |
| 名额语义 | `slots.used == 已 fork 且未 exit 的进程数`；启动中/退出中都占名额，`exit` 事件才释放 |
| 上限 2 换代 | 原实例立即停收（新单 503）→ 排空已接预览（慢单照跑）→ 退出 → fork 替身 |
| 上限 3 换代 | fork 替身（峰值 3）→ 替身就绪后同 tick 交接 → 旧实例后台排空退出，全程不停收 |
| 换代期间另一工位 | 不受影响，照常出预览 |
| 浏览器断开 | 已转发预览由渲染进程跑完；主进程仅记录一条断开日志 |
| 替身失败、原实例在 | 返回 502；原实例保留为 active、快照保留、继续接单 |
| 替身失败、原实例已退 | 返回 502；工位离线、预览 503、名额释放，可再次重启 |
| 旧实例迟到 exit | 按实例身份匹配，非当前 active/standby 的消息直接忽略 |
| 换代与采集 | 采集进行中禁止该工位换代（409）；换代后采集会话重置，需重抓基线 |

## REST API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET  | `/healthz` | 健康检查，含 `capacity {max, alive, peak}` |
| GET  | `/api/status` | 工位/实例状态、名额、采集状态、最近换代指标 |
| POST | `/api/workers/:id/preview` | 发预览，body `{"mode":"fast"\|"slow"}`；离线/暂停返回 503 |
| POST | `/api/workers/:id/restart` | 平滑换代；body 可带 `{"failMode":"exit"\|"timeout"}`（自测注入用） |
| POST | `/api/workers/:id/collect/baseline` | 抓基线，body `{"idleTimeoutMs":10000}`（1000~120000，越界钳制） |
| POST | `/api/workers/:id/collect/review` | 抓复查；同实例无基线时 409 |
| GET  | `/api/workers/:id/snapshot/:file` | 下载当前会话配对内的快照（其他文件 404） |

换代响应指标：

```json
{
  "mode": "standby-first | stop-first",
  "metrics": {
    "waitMs": 94,              // 替身接手前的等待时间（整体换代耗时）
    "intakeStoppedMs": null,   // 停收时长；替身先行不停收为 null
    "peakAlive": 3,            // 换代期间实际存活进程数峰值
    "capacityMax": 3,
    "oldGeneration": 1, "newGeneration": 2
  }
}
```

## 自测结果

`node test/selftest.js`，**54/54 通过**。脚本分别拉起 `MAX_ALIVE_RENDERERS=2`（端口 8091）
与 `=3`（端口 8092）两个服务，覆盖：

**上限 2（stop-first，33 项）**

- 双工位启动、名额初始即 2；快/慢预览同进程并发（两个 1.2s 慢请求并行 ~1.23s）；
- 真实 V8 堆快照基线/复查同实例配对、会话外 404；采集互斥（409）、暂停 503、另一工位 200；
- 慢预览在途换代：两张慢单均由旧实例跑完（响应 token 为旧实例），换代 1.09s 有界、峰值 2；
- 换代后旧快照下载 404、复查 409；指标含等待/停收/峰值；
- 客户端 Abort 断开后慢单仍跑完（stats.total +1、inflight 归零）；
- 8 轮持续慢单压力下换代 0.9s 完成、另一工位 200、新单只出现 200/503 无挂死；
- 4 个并发重启（含同工位重复）：重复触发 409、采样峰值始终 ≤ 2；
- `failMode=exit/timeout`：工位离线、名额释放、预览 503，再次重启恢复在线。

**上限 3（standby-first，21 项）**

- 换代走替身先行、停收窗口 `null`、峰值 3、全程采样 ≤ 3；
- 替身 exit/ready 超时两种失败均返回 502，原实例 token 不变、继续服务、基线快照仍可下载、
  复查仍可配对，失败后名额回收到 2；
- 慢单在途时换代 97ms 完成（不等慢单），慢单由旧实例跑完；交接后新单只进替身；
  旧实例排空退出后替身仍在线、无错误状态（迟到 exit 隔离）；
- 两工位并发重启峰值 ≤ 3，收尾两工位在线、存活 2。

## 已知限制 / 待完成项

- 本开发环境没有 Docker 守护进程（`docker` 命令不存在），**无法实际执行
  `docker compose build/up`**；compose 文件已做字段与缩进核对，容器内行为与本地自测一致，
  待有 Docker 的环境补一次容器内验证；
- `failMode` 注入接口仅供自测，生产部署若需关闭可在反向代理层限制 `/restart` 的请求体；
- 样例渲染是内存中的模拟服务（固定假数据 + 模拟泄漏），未对接真实票据排版引擎；
  接入真实服务时替换 `renderer.js` 的 `/preview` 处理逻辑即可，换代编排无需改动；
- 快照文件只保留当前实例的基线/复查配对，历史文件仍在磁盘 `data/snapshots` 但 API 不提供下载；
- 没有鉴权/TLS，定位为内网值班工具；暴露到集群外应加反向代理与访问控制。
