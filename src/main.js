// main.js —— 票据预览值班页主进程（编排器）
// 职责：
//   - fork 并看护两个工位（worker-a / worker-b）的渲染进程，各自独立 V8 实例、可并发预览；
//   - 渲染进程存活名额：全局同时最多 MAX_ALIVE_RENDERERS（2 或 3）个进程，
//     “启动中 / 服务中 / 退出中”的进程都占名额，fork 前占、exit 后还，并发重启不超限；
//   - 平滑换代（重启）：
//       有名额空缺 → 先 fork 替身，原实例继续接单直到替身就绪，交接后只把新单发给替身；
//       无空缺     → 原实例先停收、排空已接预览（含慢预览，有硬上限）后退出，再 fork 替身；
//     换代全程有界，持续来单不会造成无限等待；
//   - 已转发的预览由渲染进程跑完，浏览器断开也不影响；
//   - 替身启动失败：原实例还在则继续服务并保留快照，已退出则工位标离线、可再重启；
//   - V8 堆快照采集编排：全局同时最多一个进程暂停接单、基线/复查同实例配对、
//     重启/交接后旧快照立即失效。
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
// 渲染进程排空（优雅退出）的硬上限；测试可用环境变量缩短。
const DRAIN_TIMEOUT_MS = Number(process.env.DRAIN_TIMEOUT_MS || 120_000) || 120_000;
// 替身就绪等待上限，超时视为启动失败。
const READY_TIMEOUT_MS = Math.min(60_000, Math.max(1000, Number(process.env.READY_TIMEOUT_MS) || 10_000));

function parseMaxAlive(v) {
  const n = Number(v);
  if (n === 2 || n === 3) return n;
  if (v) console.warn(`[main] MAX_ALIVE_RENDERERS=${v} 非法（仅允许 2 或 3），回退为 2`);
  return 2;
}
const MAX_ALIVE = parseMaxAlive(process.env.MAX_ALIVE_RENDERERS);

await fs.mkdir(SNAPSHOT_DIR, { recursive: true });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function jsonError(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

// ---------- 全局存活名额信号量（FIFO，公平排队） ----------
// 不变量：slots.used == 已 fork 且尚未收到 exit 的渲染进程数（含启动中/退出中）。
class SlotSemaphore {
  constructor(max) {
    this.max = max;
    this.used = 0;
    this.peak = 0; // 服务启动以来的存活进程数峰值
    this._waiters = [];
  }

  acquire() {
    return new Promise((resolve) => {
      this._waiters.push(resolve);
      this._pump();
    });
  }

  release() {
    this.used -= 1;
    this._pump();
  }

  _pump() {
    while (this._waiters.length > 0 && this.used < this.max) {
      this.used += 1;
      if (this.used > this.peak) this.peak = this.used;
      const resolve = this._waiters.shift();
      resolve();
    }
  }
}
const slots = new SlotSemaphore(MAX_ALIVE);

// ---------- 渲染进程实例（每次 fork 一个，代际隔离） ----------
class RendererInstance {
  constructor(workerId, generation, failMode) {
    this.workerId = workerId;
    this.generation = generation;
    this.failMode = failMode || '';
    this.child = null;
    this.port = null;
    this.instanceToken = null;
    this.online = false; // 收到 ready 后为 true
    this.exited = false;
    this.paused = false; // 为采集暂停接单时为 true
    this.lastStats = null;
    this.rpcs = new Map();
    this.exitInfo = null;
    this._readyWaiters = [];
    this._slotReleased = false;
  }

  rpc(type, payload = {}, timeoutMs = SNAPSHOT_RPC_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      if (!this.child || this.child.killed || this.exited) return reject(new Error('进程不在线'));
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
    if (this.child && !this.child.killed && !this.exited) {
      this.child.send({ type: 'ping', id: randomUUID() });
    }
  }
}

// fork 新实例：先占名额，fork 失败立刻归还；exit 事件中归还名额。
async function spawnInstance(station, failMode) {
  await slots.acquire();
  station.generation += 1;
  const inst = new RendererInstance(station.workerId, station.generation, failMode);
  let child;
  try {
    child = fork(path.join(__dirname, 'renderer.js'), [], {
      env: {
        ...process.env,
        WORKER_ID: station.workerId,
        SNAPSHOT_DIR,
        ...(failMode ? { RENDERER_FAIL_MODE: failMode } : {}),
      },
      stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
    });
  } catch (err) {
    slots.release();
    throw err;
  }
  inst.child = child;
  wireInstance(inst, station);
  return inst;
}

function wireInstance(inst, station) {
  const child = inst.child;
  child.stdout.on('data', (d) => process.stdout.write(`[${inst.workerId}#${inst.generation}] ${d}`));
  child.stderr.on('data', (d) => process.stderr.write(`[${inst.workerId}#${inst.generation}] ${d}`));

  child.on('message', (msg) => {
    if (!msg || typeof msg !== 'object') return;
    if (msg.type === 'ready') {
      inst.port = msg.port;
      inst.instanceToken = msg.instanceToken;
      inst.online = true;
      const waiters = inst._readyWaiters.splice(0);
      for (const w of waiters) w.resolve();
      return;
    }
    if (msg.type === 'pong' || msg.type === 'final-stats') {
      inst.lastStats = {
        inflight: msg.inflight,
        stats: msg.stats,
        mem: msg.mem,
        leakStoreLength: msg.leakStoreLength,
        uptimeSec: msg.uptimeSec,
        pid: msg.pid,
      };
      return;
    }
    if (typeof msg.id !== 'undefined' && inst.rpcs.has(msg.id)) {
      const { resolve, reject, timer } = inst.rpcs.get(msg.id);
      clearTimeout(timer);
      inst.rpcs.delete(msg.id);
      if (msg.type === 'heap-snapshot-result') {
        msg.ok ? resolve(msg) : reject(new Error(msg.error || 'heap snapshot failed'));
      } else {
        resolve(msg);
      }
    }
  });

  child.on('exit', (code, signal) => {
    inst.exited = true;
    inst.online = false;
    inst.paused = false;
    inst.port = null;
    inst.exitInfo = { code, signal, at: new Date().toISOString() };
    for (const [, rpc] of inst.rpcs) {
      clearTimeout(rpc.timer);
      rpc.reject(new Error(`worker ${inst.workerId} 退出 (code=${code} signal=${signal})`));
    }
    inst.rpcs.clear();
    // 名额只在真正 exit 时释放：退出中的进程始终占名额。
    if (!inst._slotReleased) {
      inst._slotReleased = true;
      slots.release();
    }
    // 拒绝所有等待 ready 的调用方（启动失败路径）。
    const waiters = inst._readyWaiters.splice(0);
    for (const w of waiters) w.reject(new Error(`worker ${inst.workerId} 启动失败/退出 (code=${code} signal=${signal})`));
    // 工位按“实例身份”迁移状态：旧实例的迟到消息不会碰到替身。
    station.onInstanceExit(inst, code, signal);
  });
}

function waitReady(inst, timeoutMs) {
  return new Promise((resolve, reject) => {
    if (inst.online) return resolve();
    let waiter;
    const timer = setTimeout(() => {
      inst._readyWaiters = inst._readyWaiters.filter((w) => w !== waiter);
      reject(new Error(`worker ${inst.workerId} 替身启动超时（${timeoutMs}ms 未就绪）`));
    }, timeoutMs);
    waiter = {
      resolve: () => {
        clearTimeout(timer);
        resolve();
      },
      reject: (err) => {
        clearTimeout(timer);
        reject(err);
      },
    };
    inst._readyWaiters.push(waiter);
  });
}

// 优雅退出：通知渲染进程停收并排空已接预览，超时硬杀；返回后名额已释放。
function shutdownInstance(inst, hardTimeoutMs = DRAIN_TIMEOUT_MS + 3000) {
  return new Promise((resolve) => {
    if (!inst || inst.exited || !inst.child || inst.child.killed) return resolve();
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve();
    };
    inst.child.once('exit', finish);
    const timer = setTimeout(() => {
      try {
        inst.child.kill('SIGKILL');
      } catch {}
      setTimeout(finish, 1000); // 等 exit 事件释放名额的兜底
    }, hardTimeoutMs);
    try {
      inst.child.send({ type: 'shutdown', id: randomUUID() });
    } catch {
      try {
        inst.child.kill('SIGKILL');
      } catch {}
    }
  });
}

// 启动失败：直接强杀并等待名额释放。
function killInstance(inst) {
  return new Promise((resolve) => {
    if (!inst || inst.exited || !inst.child || inst.child.killed) return resolve();
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      resolve();
    };
    inst.child.once('exit', finish);
    setTimeout(finish, 1500); // 兜底
    try {
      inst.child.kill('SIGKILL');
    } catch {
      finish();
    }
  });
}

// ---------- 工位：一个 workerId 的当前实例 + 换代协调 ----------
class Station {
  constructor(workerId) {
    this.workerId = workerId;
    this.generation = 0;
    this.active = null; // 当前接单实例
    this.standby = null; // 换代中的替身（就绪前不接单）
    this.paused = false; // 采集暂停
    this.restarting = false;
    this.restartPhase = null; // starting-standby | draining-old
    this.lastError = null;
    // 快照会话：仅属于当前 active 实例；交接/退出即作废。
    this.session = { instanceToken: null, baseline: null, review: null };
    this.lastRestart = null; // 最近一次换代的指标与结果
    this.failMode = null; // 测试注入：下一次 fork 的失败模式
    this._mu = Promise.resolve();
  }

  mutex(fn) {
    const run = this._mu.then(() => fn());
    this._mu = run.then(() => {}, () => {});
    return run;
  }

  invalidateSession(inst) {
    if (this.session.instanceToken && inst.instanceToken && this.session.instanceToken === inst.instanceToken) {
      this.session = { instanceToken: null, baseline: null, review: null };
    }
  }

  // 仅按实例身份处理 exit：已被替换的旧实例迟到退出消息不影响替身。
  onInstanceExit(inst, code, signal) {
    if (inst === this.standby) {
      this.standby = null;
      this.lastError = `替身实例退出 code=${code} signal=${signal}`;
      return;
    }
    if (inst === this.active) {
      this.active = null;
      this.paused = false;
      this.invalidateSession(inst); // 原实例退出 → 旧快照立即失效
      if (!this.standby) this.lastError = `进程退出 code=${code} signal=${signal}`;
      return;
    }
    // 旧实例（已完成交接）的迟到 exit：忽略。
  }

  describe() {
    const a = this.active;
    return {
      workerId: this.workerId,
      generation: this.generation,
      online: !!a?.online,
      paused: this.paused,
      restarting: this.restarting,
      restartPhase: this.restartPhase,
      port: a?.port ?? null,
      pid: a?.lastStats?.pid ?? a?.child?.pid ?? null,
      instanceToken: a?.instanceToken ?? null,
      lastError: this.lastError,
      lastStats: a?.lastStats ?? null,
      session: this.session,
      collection: collectionState.workerId === this.workerId ? collectionState.phase : null,
      standby: this.standby
        ? {
            generation: this.standby.generation,
            online: this.standby.online,
            pid: this.standby.lastStats?.pid ?? this.standby.child?.pid ?? null,
          }
        : null,
      lastRestart: this.lastRestart,
    };
  }
}

const stations = new Map(WORKER_IDS.map((id) => [id, new Station(id)]));

// ---------- 全局采集状态（同一时间最多一个进程因采集暂停） ----------
const collectionState = {
  workerId: null,
  phase: null, // waiting-idle | snapshotting
  kind: null, // baseline | review
};
let lockTail = Promise.resolve();
function withCollectionLock(fn) {
  const run = lockTail.then(() => fn());
  lockTail = run.then(() => {}, () => {});
  return run;
}

// ---------- 平滑换代（重启） ----------
async function restartStation(station, opts = {}) {
  if (station.restarting) throw jsonError(409, `${station.workerId} 正在换代中，请勿重复触发`);
  if (collectionState.workerId === station.workerId) {
    throw jsonError(409, '该进程正在采集堆快照，请等待采集结束再重启');
  }
  return station.mutex(() => doRestart(station, opts));
}

async function doRestart(station) {
  station.restarting = true;
  const failMode = station.failMode || null;
  station.failMode = null; // 仅作用于下一次 fork
  const t0 = Date.now();
  const old = station.active;
  let mode = null;
  let intakeStoppedAt = null;
  const stopIntake = () => {
    if (intakeStoppedAt === null) intakeStoppedAt = Date.now();
  };
  let peak = slots.used;
  const sampler = setInterval(() => {
    peak = Math.max(peak, slots.used);
  }, 50);
  const buildMetrics = (ok, error = null) => ({
    at: new Date().toISOString(),
    ok,
    mode,
    error,
    // 替身接手前的等待时间（整个换代耗时）
    waitMs: Date.now() - t0,
    // 停收时长：从该工位停止接新单到新实例开始接单；工位原本离线则无停收窗口
    intakeStoppedMs: intakeStoppedAt === null ? null : Date.now() - intakeStoppedAt,
    // 本次换代期间观测到的全局存活进程数峰值
    peakAlive: peak,
    capacityMax: slots.max,
    oldGeneration: old?.generation ?? null,
    newGeneration: station.active?.generation ?? null,
  });

  try {
    // 路径 A：有名额空缺且原实例在线 —— 替身先行，原实例接单到替身就绪。
    if (old && old.online && slots.used < slots.max) {
      mode = 'standby-first';
      station.restartPhase = 'starting-standby';
      let standby;
      try {
        standby = await spawnInstance(station, failMode);
      } catch (err) {
        throw jsonError(500, `fork 替身失败：${err.message}`);
      }
      station.standby = standby;
      try {
        await waitReady(standby, READY_TIMEOUT_MS);
      } catch (err) {
        await killInstance(standby); // 释放名额
        station.standby = null;
        // 原实例仍在：继续服务，快照保留。
        if (station.active === old && old.online) {
          station.lastError = `替身启动失败，原实例继续服务：${err.message}`;
          station.lastRestart = buildMetrics(false, err.message);
          throw jsonError(502, `替身启动失败，原实例仍在服务：${err.message}`);
        }
        station.lastRestart = buildMetrics(false, err.message);
        throw jsonError(502, `替身启动失败且原实例已不在：${err.message}`);
      }
      // 交接：同一 tick 内切走新单 → 旧会话/快照立即失效。
      // 替身先行路径全程未停收（原实例接单到替身就绪），不记录停收窗口。
      const oldInst = station.active;
      station.active = standby;
      station.standby = null;
      station.paused = false;
      station.session = { instanceToken: standby.instanceToken, baseline: null, review: null };
      station.lastError = null;
      // 旧实例排空后退出；它的 exit 是“迟到消息”，不再影响当前 active。
      void shutdownInstance(oldInst).catch(() => {});
      station.lastRestart = buildMetrics(true);
      return {
        ok: true,
        workerId: station.workerId,
        mode,
        generation: standby.generation,
        instanceToken: standby.instanceToken,
        metrics: station.lastRestart,
      };
    }

    // 路径 B：无空缺（或工位已离线）—— 先停收、排空退出原实例释放名额，再 fork 替身。
    mode = 'stop-first';
    if (old) {
      station.restartPhase = 'draining-old';
      stopIntake();
      // 立即停收：active 置空后路由对新单返回 503，不再转给排空中的旧实例（已转的单照跑）。
      station.active = null;
      station.invalidateSession(old); // 旧实例进入退出流程，旧快照即失效
      await shutdownInstance(old); // 有硬上限，持续来单也不会无限等待
    }
    station.restartPhase = 'starting-standby';
    let standby;
    try {
      standby = await spawnInstance(station, failMode);
    } catch (err) {
      station.lastRestart = buildMetrics(false, err.message);
      throw jsonError(500, `fork 替身失败：${err.message}`);
    }
    station.standby = standby;
    try {
      await waitReady(standby, READY_TIMEOUT_MS);
    } catch (err) {
      await killInstance(standby);
      station.standby = null;
      // 原实例已退出 → 工位离线，快照已失效，可再次调用重启。
      station.lastError = `替身启动失败，工位离线：${err.message}`;
      station.lastRestart = buildMetrics(false, err.message);
      throw jsonError(502, `替身启动失败，工位已离线，可再次重启：${err.message}`);
    }
    stopIntake();
    station.active = standby;
    station.standby = null;
    station.paused = false;
    station.session = { instanceToken: standby.instanceToken, baseline: null, review: null };
    station.lastError = null;
    station.lastRestart = buildMetrics(true);
    return {
      ok: true,
      workerId: station.workerId,
      mode,
      generation: standby.generation,
      instanceToken: standby.instanceToken,
      metrics: station.lastRestart,
    };
  } finally {
    clearInterval(sampler);
    station.restarting = false;
    station.restartPhase = null;
  }
}

// ---------- 采集：等待空闲 -> 抓真实 V8 堆快照 -> 无论结果如何恢复接单 ----------
async function runCollection(workerId, kind, idleTimeoutMs) {
  const station = stations.get(workerId);
  if (!station) throw jsonError(404, '渲染进程不存在');
  return withCollectionLock(async () => {
    const w = station.active;
    if (station.restarting) throw jsonError(409, '该工位正在换代，请等换代结束后再采集');
    if (!w || !w.online) throw jsonError(409, '进程不在线，无法采集');
    if (kind === 'review') {
      if (!station.session.baseline || station.session.baseline.instanceToken !== w.instanceToken) {
        throw jsonError(409, '当前实例缺少基线快照：进程重启过或从未抓基线，请先重新抓基线');
      }
    }

    const startedAt = Date.now();
    const instanceAtStart = w.instanceToken;
    station.paused = true; // 暂停接单：预览入口直接返回 503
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
        if (!w.online || w.instanceToken !== instanceAtStart || station.active !== w) {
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
        station.session = { instanceToken: w.instanceToken, baseline: record, review: null };
      } else {
        if (station.session.baseline?.instanceToken !== w.instanceToken) {
          throw jsonError(409, '实例已变化，请重新抓基线');
        }
        station.session.review = record;
      }
      return { ok: true, kind, snapshot: record, session: station.session, waitedMs: Date.now() - startedAt };
    } finally {
      if (w.online && w.instanceToken === instanceAtStart && station.active === w) station.paused = false;
      collectionState.workerId = null;
      collectionState.phase = null;
      collectionState.kind = null;
    }
  });
}

// ---------- HTTP 工具 ----------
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
        capacity: { max: slots.max, alive: slots.used, peak: slots.peak },
        workers: [...stations.values()].map((s) => ({
          workerId: s.workerId,
          online: !!s.active?.online,
          paused: s.paused,
          restarting: s.restarting,
          generation: s.generation,
        })),
        collection: { ...collectionState },
      });
    }

    if (req.method === 'GET' && p === '/api/status') {
      return sendJson(res, 200, {
        capacity: { max: slots.max, alive: slots.used, peak: slots.peak },
        collection: { ...collectionState },
        workers: [...stations.values()].map((s) => s.describe()),
      });
    }

    let m;
    // 发预览请求（快/慢），由编排器转发到当前 active 渲染进程。
    // 转发后渲染进程独立完成，浏览器断开也会跑完。
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/preview$/)) && req.method === 'POST') {
      const station = stations.get(m[1]);
      if (!station) throw jsonError(404, '渲染进程不存在');
      const inst = station.active;
      if (!inst || !inst.online) {
        throw jsonError(503, '进程不在线（离线或换代中，请稍后重试或改用另一个工位）');
      }
      if (station.paused) {
        throw jsonError(503, '该进程正在采集堆快照，已暂停接单，请改用另一个进程');
      }
      const body = await readJson(req).catch(() => ({}));
      const mode = body.mode === 'slow' ? 'slow' : 'fast';
      let upstream;
      try {
        upstream = await fetch(`http://127.0.0.1:${inst.port}/preview?mode=${mode}`, { method: 'POST' });
      } catch (err) {
        throw jsonError(502, `转发渲染进程失败：${err.message}`);
      }
      const data = await upstream.json();
      // 客户端可能已断开；不影响上游已接单预览的执行。
      try {
        return sendJson(res, upstream.status, data);
      } catch (err) {
        console.log(`[api] 客户端已断开，预览仍由实例 ${inst.generation} 跑完：${err.message}`);
      }
      return;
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

    // 平滑换代（重启）：替身先行或停收排空两条路径，body 可带 { failMode } 仅供自测。
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/restart$/)) && req.method === 'POST') {
      const station = stations.get(m[1]);
      if (!station) throw jsonError(404, '渲染进程不存在');
      const body = await readJson(req).catch(() => ({}));
      if (body.failMode === 'exit' || body.failMode === 'timeout') station.failMode = body.failMode;
      const result = await restartStation(station);
      return sendJson(res, 200, result);
    }

    // 下载堆快照：仅当前 active 实例会话（基线/复查配对）中的文件可下载。
    if ((m = p.match(/^\/api\/workers\/([\w-]+)\/snapshot\/(.+)$/)) && req.method === 'GET') {
      const station = stations.get(m[1]);
      if (!station) throw jsonError(404, '渲染进程不存在');
      const fileName = decodeURIComponent(m[2]);
      const allowed = [station.session.baseline?.fileName, station.session.review?.fileName].filter(Boolean);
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
    if (!res.headersSent) sendJson(res, status, { ok: false, status, error: err.message || String(err) });
  }
});

// ---------- 启动：逐工位 fork 初始实例（各自占名额） ----------
for (const id of WORKER_IDS) {
  const station = stations.get(id);
  let inst = null;
  try {
    inst = await spawnInstance(station, null);
    await waitReady(inst, READY_TIMEOUT_MS);
    station.active = inst;
    station.session = { instanceToken: inst.instanceToken, baseline: null, review: null };
    console.log(`[main] ${id} 就绪 pid=${inst.child.pid} port=${inst.port} gen=${inst.generation}`);
  } catch (err) {
    console.error(`[main] ${id} 初始启动失败（工位离线，可通过 API 重启）:`, err.message);
    if (inst) await killInstance(inst);
    station.lastError = err.message;
  }
}
console.log(`[main] 渲染进程存活上限 MAX_ALIVE_RENDERERS=${slots.max}，当前存活 ${slots.used}`);

setInterval(() => {
  for (const station of stations.values()) {
    station.active?.ping();
    station.standby?.ping();
  }
}, STATS_POLL_MS);

server.listen(PORT, () => {
  console.log(`[main] 值班页: http://0.0.0.0:${PORT}  快照目录: ${SNAPSHOT_DIR}`);
});

async function shutdown() {
  console.log('[main] 退出中，停止所有渲染进程...');
  const all = [];
  for (const station of stations.values()) {
    if (station.active) all.push(shutdownInstance(station.active, 5000));
    if (station.standby) all.push(killInstance(station.standby));
  }
  await Promise.allSettled(all);
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 2000).unref();
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
