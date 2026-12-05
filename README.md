# 票据预览值班页 · V8 堆快照基线/复查

用于排查票据预览服务疑似内存泄漏的值班工具。Node.js 单仓零依赖实现：

- 主进程（编排器 + 值班页 + REST API）fork 出 **两个独立的样例渲染进程**，每个进程都能并发处理预览请求；
- 网页可向指定进程发**快速 / 慢速**请求、实时查看进程状态（在途数、堆占用、泄漏占位等）；
- 对选定进程先抓**基线**、试跑后再抓**复查**，只提供**同一进程实例**的两份真实 V8 堆快照（`.heapsnapshot`）下载，可用 Chrome DevTools Memory 面板直接对比；
- 每次采集可设置**等待空闲的时限**：进程做完已接请求（inflight=0）后才开始抓取；
- 同一时间**最多一个进程**因采集暂停接单（新预览返回 503），另一个照常生成预览；
- 抓取完成、等待空闲超时、采集失败，都会让本次暂停且仍在线的进程**恢复接单**；
- 网页可**重启**样例进程；重启后实例 token 变化，旧基线自动失效，必须**重新抓基线**才能抓复查；
- 用 **Docker Compose** 一键启动。

## 目录结构

```
src/main.js       编排器：进程看护、采集互斥/空闲等待/会话配对、HTTP API、值班页托管
src/renderer.js   样例渲染进程：HTTP 预览服务（快/慢、并发）+ V8 Inspector 真实堆快照 + 模拟泄漏
public/index.html 值班页（原生 HTML/JS，无构建）
test/selftest.js  端到端自测（31 项断言）
Dockerfile / docker-compose.yml
```

## Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

快照持久化在宿主机 `./data/snapshots/`（容器内 `/data/snapshots`），可直接取走用
Chrome 浏览器 `DevTools → Memory → Load` 加载两份 `.heapsnapshot` 做对比。

## 本地直接运行（无需 Docker）

```bash
npm start                 # 默认 http://localhost:8080
PORT=9000 npm start       # 自定义端口
node test/selftest.js --spawn   # 端到端自测（自动拉起/关闭服务）
```

要求 Node.js >= 20（开发与自测环境为 Node 22）。无第三方 npm 依赖。

## 操作流程（排查泄漏）

1. 值班页选中一个进程（如 worker-a），点 **① 抓基线**，可先设置“等待空闲时限”；
2. 用“发快速/慢速请求”按钮（或 API）对该进程压一轮流量，制造堆增长；
3. 点 **② 抓复查**；两份快照属于同一进程实例时均可下载；
4. 下载两份 `.heapsnapshot`，在 Chrome DevTools Memory 中 Load 后对比，定位泄漏对象
   （样例进程的泄漏点是模块级 `leakStore` 数组，每次预览永久保留票据对象）；
5. 若中途点过“重启进程”，会话自动重置，复查按钮禁用，需重新抓基线。

## REST API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET  | `/healthz` | 健康检查 |
| GET  | `/api/status` | 两个进程状态 + 全局采集状态 + 当前快照会话 |
| POST | `/api/workers/:id/preview` | 发预览，body `{"mode":"fast"\|"slow"}`；采集暂停中返回 503 |
| POST | `/api/workers/:id/collect/baseline` | 抓基线，body `{"idleTimeoutMs":10000}`（1000~120000，越界自动钳制） |
| POST | `/api/workers/:id/collect/review` | 抓复查；同实例无基线时返回 409 |
| POST | `/api/workers/:id/restart` | 重启进程，实例换代、旧会话失效 |
| GET  | `/api/workers/:id/snapshot/:file` | 下载当前会话配对内的快照（其他文件 404） |

### 关键行为约定

- **真实快照**：渲染进程内通过 `node:inspector` 的 `HeapProfiler.takeHeapSnapshot` 生成标准
  V8 堆快照（含 `snapshot.meta.node_fields/node_types`、`nodes/edges/strings`），不是伪造 JSON。
- **空闲才抓**：采集开始即把进程标记为暂停接单，轮询真实 inflight 计数；为 0 才抓取，
  超过 `idleTimeoutMs` 返回 504 并恢复接单。
- **全局互斥**：采集锁保证同一时间只有一个进程处于采集流程，第二个采集请求返回 409。
- **实例配对**：每个进程记录 `instanceToken`（启动时随机生成）。基线/复查必须同 token；
  重启后 token 变化，旧基线不可下载、复查被拒绝。
- **失败兜底**：采集 `finally` 中恢复暂停状态；进程中途退出则由 `exit` 事件清状态，不会卡死。

## 自测结果

`node test/selftest.js --spawn`，31/31 通过，覆盖：

- 双进程启动、独立实例、快慢请求与同进程并发（两个 2.5s 慢请求并行 ~2.5s 完成，而非 5s）；
- 基线/复查均为真实 V8 堆快照、抓取时 inflight=0、同实例配对、下载隔离与会话外 404；
- 等待空闲超时按设定时限返回 504（实测 ~1005ms / 设定 1000ms）且之后恢复接单；
- 采集期间暂停接单（503）、另一进程正常出预览、并发第二采集被 409 拒绝；
- 重启后 token 变化、复查被拒、旧快照 404、重抓基线后可完成新配对；
- 实测泄漏可观测：25 次慢请求试跑后，复查相对基线 node_count 87,746→101,287、
  edge_count 386,791→429,982、快照 8.06MB→8.99MB，并出现基线中不存在的泄漏票据字符串。

## 已知限制 / 未完成项

- 本开发环境没有 Docker 守护进程且无 root/网络，**无法在此实际执行 `docker compose build/up`**；
  Compose 文件已按规范提供并做了字段级校验，容器路径与本地自测路径行为一致。
- 样例渲染是内存中的模拟服务（固定假数据 + 模拟泄漏），未对接真实票据排版引擎；
  接入真实服务时只需替换 `renderer.js` 的 `/preview` 处理逻辑，采集编排无需改动。
- 快照文件只保留当前实例的基线/复查配对（刻意保证“只提供同实例两份真实快照”），
  历史文件仍在磁盘 `data/snapshots` 中，但 API 不提供下载。
- 没有鉴权/ TLS，定位为内网值班工具；如需暴露到集群外应加反向代理与访问控制。
