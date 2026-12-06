// renderer.js —— 样例票据预览渲染进程
// 职责：
//   1. 在独立 V8 实例中并发处理票据预览请求（快/慢两种）；
//   2. 通过 IPC 响应值班主进程的 ping / 堆快照 / 关闭指令；
//   3. 内置一段“疑似内存泄漏”逻辑，便于在两份堆快照之间看出增长。
import http from 'node:http';
import inspector from 'node:inspector';
import fs from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

const WORKER_ID = process.env.WORKER_ID || 'unknown';
const SNAPSHOT_DIR = process.env.SNAPSHOT_DIR || '/tmp/snapshots';
const FAST_MS = Number(process.env.FAST_MS || 150);
const SLOW_MS = Number(process.env.SLOW_MS || 2500);
// 优雅退出的排空上限：已接单的预览（含慢请求）必须跑完，超过该上限才强制退出。
const DRAIN_TIMEOUT_MS = Number(process.env.DRAIN_TIMEOUT_MS || 120_000) || 120_000;
// 测试注入：exit = 启动后立即退出（不发 ready）；timeout = 启动后永不发 ready（等主进程超时强杀）。
const FAIL_MODE = process.env.RENDERER_FAIL_MODE || '';

const instanceToken = randomUUID();
let inflight = 0;
const stats = { total: 0, ok: 0, failed: 0, fast: 0, slow: 0, bytesRetained: 0 };

// 疑似泄漏点：进程级数组，每次预览都保留一块对象且永不释放。
const leakStore = [];

function publicStats() {
  return {
    workerId: WORKER_ID,
    instanceToken,
    pid: process.pid,
    inflight,
    stats: { ...stats },
    mem: process.memoryUsage(),
    leakStoreLength: leakStore.length,
    uptimeSec: Math.round(process.uptime()),
  };
}

// 通过 V8 Inspector 抓取真实堆快照，写入 Chrome DevTools 格式的 .heapsnapshot JSON。
async function takeHeapSnapshot(filePath) {
  const session = new inspector.Session();
  session.connect();
  try {
    const post = (method, params = {}) =>
      new Promise((resolve, reject) => {
        session.post(method, params, (err, result) => (err ? reject(err) : resolve(result)));
      });
    await post('HeapProfiler.enable');
    const chunks = [];
    session.on('HeapProfiler.addHeapSnapshotChunk', (msg) => {
      chunks.push(msg.params.chunk);
    });
    await post('HeapProfiler.takeHeapSnapshot', { reportProgress: false, captureNumericValue: false });
    const content = chunks.join('');
    await fs.mkdir(path.dirname(filePath), { recursive: true });
    await fs.writeFile(filePath, content, 'utf8');
    const st = await fs.stat(filePath);
    return { bytes: st.size };
  } finally {
    session.disconnect();
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://127.0.0.1');
  if (req.method === 'GET' && url.pathname === '/healthz') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, workerId: WORKER_ID, instanceToken }));
    return;
  }
  if (req.method === 'POST' && url.pathname === '/preview') {
    // 进入优雅退出后立即停收：已接单的继续跑完，新单直接 503（含 keep-alive 连接上的后续请求）。
    if (shuttingDown) {
      res.writeHead(503, { 'content-type': 'application/json', connection: 'close' });
      res.end(JSON.stringify({ ok: false, error: 'renderer is shutting down' }));
      return;
    }
    const mode = url.searchParams.get('mode') === 'slow' ? 'slow' : 'fast';
    inflight++;
    stats.total++;
    stats[mode]++;
    const workMs = mode === 'slow' ? SLOW_MS : FAST_MS;
    const seq = stats.total;
    Promise.resolve()
      .then(async () => {
        // 模拟渲染耗时；事件循环不阻塞，多个请求可真正并发。
        await new Promise((r) => setTimeout(r, workMs));
        // 模拟泄漏：保留一块与票据相关的对象，慢请求保留更多。
        const block = Array.from({ length: mode === 'slow' ? 48 : 12 }, (_, i) => ({
          ticketId: `w${WORKER_ID}-${seq}-${i}-${Math.random().toString(36).slice(2, 10)}`,
          payload: Buffer.alloc(256, (seq + i) & 0xff).toString('base64'),
          at: new Date().toISOString(),
        }));
        leakStore.push({ mode, seq, block, retainedAt: Date.now() });
        stats.bytesRetained += block.length * 256;
        stats.ok++;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({
            ok: true,
            workerId: WORKER_ID,
            instanceToken,
            seq,
            mode,
            workMs,
            inflight,
            heapUsed: process.memoryUsage().heapUsed,
          }),
        );
      })
      .catch((err) => {
        stats.failed++;
        if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: false, error: String(err && err.message) }));
      })
      .finally(() => {
        inflight--;
      });
    return;
  }
  res.writeHead(404, { 'content-type': 'application/json' });
  res.end(JSON.stringify({ error: 'not found' }));
});

server.listen(0, '127.0.0.1', () => {
  const port = server.address().port;
  // 测试注入：模拟“启动失败”。fail 模式只生效一次，由主进程在该实例上注入，
  // 后续重试的新进程读不到该环境变量，可正常启动。
  if (FAIL_MODE === 'exit') {
    console.error(`[renderer:${WORKER_ID}] 注入失败：启动后立即退出（不发 ready）`);
    process.exit(1);
  }
  if (FAIL_MODE === 'timeout') {
    console.error(`[renderer:${WORKER_ID}] 注入失败：故意不发 ready，等待主进程超时`);
    return;
  }
  process.send({ type: 'ready', port, instanceToken, pid: process.pid, workerId: WORKER_ID });
});

let shuttingDown = false;
// 跟踪 keep-alive 连接：排空后立即销毁空闲连接，避免 server.close() 等长连接超时。
const sockets = new Set();
server.on('connection', (socket) => {
  sockets.add(socket);
  socket.on('close', () => sockets.delete(socket));
});
async function gracefulShutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  // 停收新连接，等待所有已接单的预览（含慢预览）跑完。
  const startedAt = Date.now();
  while (inflight > 0 && Date.now() - startedAt < DRAIN_TIMEOUT_MS) {
    await new Promise((r) => setTimeout(r, 100));
  }
  if (inflight > 0) {
    console.error(`[renderer:${WORKER_ID}] 排空超时（${DRAIN_TIMEOUT_MS}ms），仍有 ${inflight} 个在途，强制退出`);
  }
  try {
    process.send({ type: 'final-stats', ...publicStats() });
  } catch {}
  // 销毁空闲 keep-alive 连接，让 server.close 立即完成；排空超时仍在传输的连接由兜底强退收尾。
  for (const socket of sockets) socket.destroy();
  server.close(() => process.exit(0));
  // 兜底：连接收尾再给 2s，之后强制退出。
  setTimeout(() => process.exit(0), 2000).unref();
}

process.on('message', async (msg) => {
  if (!msg || !msg.type) return;
  try {
    if (msg.type === 'ping') {
      process.send({ type: 'pong', id: msg.id, ...publicStats() });
    } else if (msg.type === 'heap-snapshot') {
      const info = await takeHeapSnapshot(msg.filePath);
      process.send({
        type: 'heap-snapshot-result',
        id: msg.id,
        ok: true,
        filePath: msg.filePath,
        bytes: info.bytes,
        ...publicStats(),
      });
    } else if (msg.type === 'shutdown') {
      process.send({ type: 'shutdown-ack', id: msg.id });
      await gracefulShutdown();
    }
  } catch (err) {
    if (msg.type === 'heap-snapshot') {
      process.send({
        type: 'heap-snapshot-result',
        id: msg.id,
        ok: false,
        error: String(err && err.stack || err),
        ...publicStats(),
      });
    }
  }
});

process.on('SIGTERM', gracefulShutdown);
process.on('SIGINT', gracefulShutdown);

await fs.mkdir(SNAPSHOT_DIR, { recursive: true }).catch(() => {});
