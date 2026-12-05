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
  process.send({ type: 'ready', port, instanceToken, pid: process.pid, workerId: WORKER_ID });
});

let shuttingDown = false;
async function gracefulShutdown() {
  if (shuttingDown) return;
  shuttingDown = true;
  server.close(() => process.exit(0));
  // 兜底：若还有长连接，1.5s 后强制退出，由主进程再保险。
  setTimeout(() => process.exit(0), 1500).unref();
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
