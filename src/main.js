// main.js —— 票据预览值班页主进程（编排器）
// 职责：
//   - fork 并看护两个样例渲染进程（各自独立 V8 实例、可并发处理预览）；
//   - 提供值班页与 REST API：发快/慢请求、查看进程、重启进程；
//   - V8 堆快照采集编排：全局同时最多一个进程暂停接单、等待在途请求变空闲、
//     基线/复查配对（同一进程实例）、超时/失败/完成后一律恢复接单；
//     重启过的实例必须重新抓基线。
import { fork } from 'node:child_process';
import http from 'node:http';
import path from 'node:path';
import fs from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const SNAPSHOT_DIR = process.env.SNAPSHOT_DIR || path.join(ROOT, 'data', 'snapshots');
const PORT = Number(process.env.PORT || 8080);
const WORKER_IDS = ['worker-a', 'worker-b'];
const IDLE_POLL_MS = 100;
const IDLE_LIMIT_MIN = 1000;
const IDLE_LIMIT_MAX = 120_000;
const SNAPSHOT_RPC_TIMEOUT_MS = 45_000;
const STATS_POLL_MS = 1000;

await fs.mkdir(SNAPSHOT_DIR, { recursive: true });

// ---------- 渲染进程句柄 ----------
class RendererHandle {
  constructor(workerId) {
    this.workerId = workerId;
    this.generation = 0; // 每次重启 +1，随状态返回，便于前端判断实例是否变化
    this.child = null;
    this.port = null;
    this.instanceToken = null;
    this.online = false;
    this.paused = false; // 为采集暂停接单时为 true
    this.lastStats = null;
    this.rpcs = new Map();
    this.lastError = null;
    // 快照会话：仅保留“当前实例”的基线/复查配对信息
    this.session = {
      instanceToken: null,
      baseline: null, // { fileName, bytes, at, inflightAtCapture }
      review: null,
    };
  }

  start() {
    this.generation += 1;
    this.online = false;
    this.paused = false;
    this.lastError = null;
    const child = fork(path.join(__dirname, 'renderer.js'), [], {
      env: { ...process.env, WORKER_ID: this.workerId, SNAPSHOT_DIR },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    });
    this.child = child;
    child.stdout.on('data', (d) => process.stdout.write(`[${this.workerId}] ${d}`));
    child.stderr.on('data', (d) => process.stderr.write(`[${this.workerId}] ${d}`));

    child.on('message', (msg) => {
      if (!msg || typeof msg !== 'object') return;
      if (msg.type === 'ready') {
        this.port = msg.port;
        this.instanceToken = msg.instanceToken;
        this.online = true;
        // 新实例：旧会话作废，必须重新抓基线
        this.session = { instanceToken: msg.instanceToken, baseline: null, review: null };
        return;
      }
      if (msg.type === 'pong') {
        this.lastStats = {
          inflight: msg.inflight,
          stats: msg.stats,
          mem: msg.mem,
          leakStoreLength: msg.leakStoreLength,
          uptimeSec: msg.uptimeSec,
          pid: msg.pid,
        };
      }
      if (typeof msg.id !== 'undefined' && this.rpcs.has(msg.id)) {
        const { resolve, reject, timer } = this.rpcs.get(msg.id);
        clearTimeout(timer);
        this.rpcs.delete(msg.id);
        if (msg.type === 'heap-snapshot-result') {
          msg.ok ? resolve(msg) : reject(new Error(msg.error || 'heap snapshot failed'));
        } else if (msg.type === 'shutdown-ack') {
          resolve(msg);
        }
      }
    });

    child.on('exit', (code, signal) => {
      this.online = false;
      this.paused = false;
      this.port = null;
      for (const [, rpc] of this.rpcs) {
        clearTimeout(rpc.timer);
        rpc.reject(new Error(`worker ${this.workerId} exited (code=${code} signal=${signal})`));
      }
      this.rpcs.clear();
      this.lastError = `进程退出 code=${code} signal=${signal}`;
    });

    return this._waitReady(10_000);
  }

  _waitReady(timeoutMs) {
    return new Promise((resolve, reject) => {
      const t = setInterval(() => {
        if (this.online) {
          clearInterval(t);
          clearTimeout(to);
          resolve();
        }
      }, 30);
      const to = setTimeout(() => {
        clearInterval(t);
        reject(new Error(`worker ${this.workerId} 启动超时`));
      }, timeoutMs);
    });
  }

  rpc(type, payload = {}, timeoutMs = SNAPSHOT_RPC_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      if (!this.child || this.child.killed) return reject(new Error('进程不在线'));
      const id = randomUUID();
      const timer = setTimeout(() => {
        this.rpcs.delete(id);
        reject(new Error(`IPC ${type} 超时 (${timeoutMs}ms)`));
      }, timeoutMs);
      this.rpcs.set(id, { resolve, reject, timer });
      this.child.send({ id, type, ...payload });
    });
  }

  ping() {
    if (this.child && !this.child.killed) this.child.send({ type: 'ping', id: randomUUID() });
  }

  async stop() {
    if (!this.child || this.child.killed) return;
    try {
      await this.rpc('shutdown', {}, 3000);
    } catch {
      /* 兜底强杀 */
    }
    if (this.child && !this.child.killed) this.child.kill('SIGKILL');
    this.online = false;
    this.paused = false;
  }

  describe() {
    return {
      workerId: this.workerId,
      generation: this.generation,
      online: this.online,
      paused: this.paused,
      port: this.port,
      pid: this.lastStats?.pid ?? this.child?.pid ?? null,
      instanceToken: this.instanceToken,
      lastError: this.lastError,
      lastStats: this.lastStats,
      session: this.session,
      collection: collectionState.workerId === this.workerId ? collectionState.phase : null,
    };
  }
}

// ---------- 全局采集状态（同一时间最多一个进程因采集暂停） ----------
const collectionState = {
  workerId: null,
  phase: null, // waiting-idle | snapshotting
  kind: null, // baseline | review
};
// 采集锁：Promise 链式队列，保证同一时间只有一个临界区执行
let lockTail = Promise.resolve();
function withCollectionLock(fn) {
  const run = lockTail.then(() => fn());
  // 无论成功失败都释放锁，不把拒绝抛给下一个等待者
  lockTail = run.then(() => {}, () => {});
  return run;
}

const workers = new Map(WORKER_IDS.map((id) => [id, new RendererHandle(id)]));

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// ---------- 采集：等待空闲 -> 抓真实 V8 堆快照 -> 无论结果如何恢复接单 ----------
async function runCollection(workerId, kind, idleTimeoutMs) {
  const w = workers.get(workerId);
  if (!w) throw jsonError(404, '渲染进程不存在');
  return withCollectionLock(async () => {
    if (!w.online) throw jsonError(409, '进程不在线，无法采集');
    if (kind === 'review') {
      if (!w.session.baseline || w.session.baseline.instanceToken !== w.instanceToken) {
        throw jsonError(409, '当前实例缺少基线快照：进程重启过或从未抓基线，请先重新抓基线');
      }
    }

    const startedAt = Date.now();
    const instanceAtStart = w.instanceToken;
    w.paused = true; // 暂停接单：预览入口直接返回 503，不再接新请求
    collectionState.workerId = workerId;
    collectionState.kind = kind;
    try {
      // 1) 等在途请求做完（轮询真实 inflight 计数），超时即失败并恢复
      collectionState.phase = 'waiting-idle';
      const deadline = startedAt + idleTimeoutMs;
      while ((w.lastStats?.inflight ?? 0) > 0) {
        if (Date.now() > deadline) {
          throw jsonError(504, `等待空闲超时（${idleTimeoutMs}ms），仍有 ${w.lastStats?.inflight} 个在途请求`);
        }
        if (!w.online || w.instanceToken !== instanceAtStart) {
          throw jsonError(409, '等待期间进程重启或退出，采集中止');
        }
        w.ping();
        await sleep(IDLE_POLL_MS);
      }

      // 2) 通过 V8 Inspector 抓真实堆快照
      collectionState.phase = 'snapshotting';
      const stamp = new Date().toISOString().replace(/[:.]/g, '-');
      const fileName = `${workerId}.${kind}.${stamp}.heapsnapshot`;
      const filePath = path.join(SNAPSHOT_DIR, fileName);
      const result = await w.rpc('heap-snapshot', { filePath });
      const record = {
        kind,
        fileName,
        bytes: result.bytes,
        at: new Date().toISOString(),
        instanceToken: w.instanceToken,
        generation: w.generation,
        inflightAtCapture: result.inflight,
        downloadUrl: `/api/workers/${workerId}/snapshot/${encodeURIComponent(fileName)}`,
      };

      // 3) 同实例配对：baseline 覆盖旧会话；review 必须与基线同实例
      if (kind === 'baseline') {
        w.session = { instanceToken: w.instanceToken, baseline: record, review: null };
      } else {
        if (w.session.baseline?.instanceToken !== w.instanceToken) {
          throw jsonError(409, '实例已变化，请重新抓基线');
        }
        w.session.review = record;
      }
      return { ok: true, kind, snapshot: record, session: w.session, waitedMs: Date.now() - startedAt };
    } finally {
      // 抓完 / 等待超时 / 采集失败：若进程仍在线，恢复接单
      if (w.online && w.instanceToken === instanceAtStart) w.paused = false;
      collectionState.workerId = null;
      collectionState.phase = null;
      collectionState.kind = null;
    }
  });
}

// ---------- HTTP 工具 ----------
function jsonError(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

async function readJson(req) {
  const chunks = [];
  let size = 0;
  for await (const c of req) {
    size += c.length;
    if (size > 64 * 1024) throw jsonError(413, '请求体过大');
    chunks.push(c);
  }
  if (chunks.length === 0) return {};
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

function sendJson(res, status, body) {
  const buf = Buffer.from(JSON.stringify(body));
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'content-length': buf.length });
  res.end(buf);
}

// ---------- 路由 ----------
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || '127.0.0.1'}`);
  const p = url.pathname;
  try {
    if (req.method === 'GET' && (p === '/' || p === '/index.html')) {
      const html = await fs.readFile(path.join(ROOT, 'public', 'index.html'));
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
      return res.end(html);
    }

    if (req.method === 'GET' && p === '/healthz') {
      return sendJson(res, 200, {
        ok: true,
        workers: [...workers.values()].map((w) => ({
          workerId: w.workerId,
          online: w.online,
          paused: w.paused,
          generation: w.generation,
        })),
        collection: { ...collectionState },
      });
    }

    if (req.method === 'GET' && p === '/api/status') {
      return sendJson(res, 200, {
        collection: { ...collectionState },
        workers: [...workers.values()].map((w) => w.describe()),
      });
    }

    let m;
    // 发预览请求（快/慢），由编排器转发到所选渲染进程
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/preview$/)) && req.method === 'POST') {
      const w = workers.get(m[1]);
      if (!w) throw jsonError(404, '渲染进程不存在');
      if (!w.online) throw jsonError(503, '进程不在线（可能正在重启）');
      if (w.paused) {
        throw jsonError(503, '该进程正在采集堆快照，已暂停接单，请改用另一个进程');
      }
      const body = await readJson(req).catch(() => ({}));
      const mode = body.mode === 'slow' ? 'slow' : 'fast';
      const upstream = await fetch(`http://127.0.0.1:${w.port}/preview?mode=${mode}`, { method: 'POST' });
      const data = await upstream.json();
      return sendJson(res, upstream.status, data);
    }

    // 采集（baseline / review），body: { idleTimeoutMs }
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/collect\/(baseline|review)$/)) && req.method === 'POST') {
      const body = await readJson(req).catch(() => ({}));
      let idleTimeoutMs = Number(body.idleTimeoutMs ?? 10_000);
      if (!Number.isFinite(idleTimeoutMs)) idleTimeoutMs = 10_000;
      idleTimeoutMs = Math.min(IDLE_LIMIT_MAX, Math.max(IDLE_LIMIT_MIN, idleTimeoutMs));
      if (collectionState.workerId) {
        throw jsonError(409, `已有采集任务在执行（${collectionState.workerId} / ${collectionState.kind}），同一时间只允许一个进程采集`);
      }
      const result = await runCollection(m[1], m[2], idleTimeoutMs);
      return sendJson(res, 200, result);
    }

    // 重启样例进程（重启后实例 token 变化，基线自动失效）
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/restart$/)) && req.method === 'POST') {
      const w = workers.get(m[1]);
      if (!w) throw jsonError(404, '渲染进程不存在');
      const result = await withCollectionLock(async () => {
        await w.stop();
        await sleep(150);
        await w.start();
        return { ok: true, workerId: w.workerId, generation: w.generation, instanceToken: w.instanceToken };
      });
      return sendJson(res, 200, result);
    }

    // 下载堆快照：仅当前会话（同一实例的基线/复查）中的文件可下载
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/snapshot\/(.+)$/)) && req.method === 'GET') {
      const w = workers.get(m[1]);
      if (!w) throw jsonError(404, '渲染进程不存在');
      const fileName = decodeURIComponent(m[2]);
      const allowed = [w.session.baseline?.fileName, w.session.review?.fileName].filter(Boolean);
      if (!allowed.includes(fileName)) {
        throw jsonError(404, '快照不属于当前进程实例的有效基线/复查配对，不提供下载');
      }
      const filePath = path.join(SNAPSHOT_DIR, path.basename(fileName));
      const buf = await fs.readFile(filePath);
      res.writeHead(200, {
        'content-type': 'application/json; charset=utf-8',
        'content-disposition': `attachment; filename="${fileName}"`,
        'content-length': buf.length,
      });
      return res.end(buf);
    }

    throw jsonError(404, 'not found');
  } catch (err) {
    const status = err.status || 500;
    if (status >= 500) console.error('[api]', err);
    sendJson(res, status, { ok: false, status, error: err.message || String(err) });
  }
});

// ---------- 启动 ----------
for (const id of WORKER_IDS) {
  const w = workers.get(id);
  try {
    await w.start();
    console.log(`[main] ${id} 就绪 pid=${w.child.pid} port=${w.port}`);
  } catch (err) {
    console.error(`[main] ${id} 启动失败:`, err.message);
  }
}

setInterval(() => {
  for (const w of workers.values()) w.ping();
}, STATS_POLL_MS);

server.listen(PORT, () => {
  console.log(`[main] 值班页: http://0.0.0.0:${PORT}  快照目录: ${SNAPSHOT_DIR}`);
});

async function shutdown() {
  console.log('[main] 退出中，停止渲染进程...');
  await Promise.allSettled([...workers.values()].map((w) => w.stop()));
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
