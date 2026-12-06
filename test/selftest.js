// test/selftest.js —— 端到端自测（零依赖，脚本自行拉起服务，测完自动关闭）
// 覆盖：
//   - 两档存活上限（MAX_ALIVE_RENDERERS=2 / 3）下的名额不变量与并发重启；
//   - 慢预览在途时换代（stop-first / standby-first 两条路径）、浏览器断开预览照跑；
//   - 持续来单下换代有界、另一工位照常预览、停收窗口新单 503；
//   - 替身启动失败：原实例保留（cap=3）或工位离线可再重启（cap=2）、快照保留/失效规则；
//   - 旧实例迟到退出不影响替身；堆快照基线/复查采集的既有行为。
// 用法：node test/selftest.js
import { spawn } from 'node:child_process';
import path from 'node:path';
import fs from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const OUT = path.join(ROOT, 'test-output');
await fs.rm(OUT, { recursive: true, force: true });
await fs.mkdir(OUT, { recursive: true });

const results = [];
function check(name, cond, detail = '') {
  results.push({ name, ok: !!cond, detail });
  console.log(`${cond ? '✅' : '❌'} ${name}${detail ? ' — ' + detail : ''}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

class TestServer {
  constructor(label, port, maxAlive) {
    this.label = label;
    this.port = port;
    this.base = `http://127.0.0.1:${port}`;
    this.maxAlive = maxAlive;
    this.proc = null;
  }

  async start() {
    this.proc = spawn(process.execPath, [path.join(ROOT, 'src', 'main.js')], {
      cwd: ROOT,
      env: {
        ...process.env,
        PORT: String(this.port),
        MAX_ALIVE_RENDERERS: String(this.maxAlive),
        SNAPSHOT_DIR: path.join(OUT, `snapshots-${this.maxAlive}`),
        SLOW_MS: '1200',
        FAST_MS: '80',
        DRAIN_TIMEOUT_MS: '10000',
        READY_TIMEOUT_MS: '4000',
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    this.proc.stdout.on('data', (d) => process.stdout.write(`[srv${this.maxAlive}] ` + d));
    this.proc.stderr.on('data', (d) => process.stderr.write(`[srv${this.maxAlive}] ` + d));
    for (let i = 0; i < 100; i++) {
      try {
        const r = await fetch(this.base + '/healthz');
        if (r.ok) {
          const j = await r.json();
          if (j.workers.every((w) => w.online) && j.capacity.max === this.maxAlive) return;
        }
      } catch {}
      await sleep(200);
    }
    throw new Error(`服务 ${this.label} 启动超时`);
  }

  async stop() {
    if (!this.proc) return;
    this.proc.kill('SIGTERM');
    await sleep(600);
    if (this.proc.exitCode === null) this.proc.kill('SIGKILL');
  }

  api(p, opts = {}) {
    return fetch(this.base + p, { headers: { 'content-type': 'application/json' }, ...opts })
      .then(async (r) => ({ status: r.status, data: await r.json().catch(() => ({})) }));
  }

  async status() {
    return (await this.api('/api/status')).data;
  }

  // 采样器：持续轮询存活数，返回观测期间的峰值。
  sampler(intervalMs = 40) {
    let peak = 0;
    const timer = setInterval(async () => {
      try {
        const j = await this.status();
        peak = Math.max(peak, j.capacity.alive);
      } catch {}
    }, intervalMs);
    return {
      get peak() {
        return peak;
      },
      stop() {
        clearInterval(timer);
      },
    };
  }
}

const A = 'worker-a';
const B = 'worker-b';

async function isRealHeapSnapshot(fileName, dir) {
  try {
    const raw = await fs.readFile(path.join(dir, fileName), 'utf8');
    const j = JSON.parse(raw);
    return !!(j.snapshot?.meta?.node_fields && Array.isArray(j.snapshot.meta.node_types) &&
      Array.isArray(j.nodes) && Array.isArray(j.edges) && Array.isArray(j.strings));
  } catch {
    return false;
  }
}

// ---------- 上限 2：无空缺路径（stop-first） ----------
async function suiteCap2(srv) {
  console.log(`\n===== 套件 1：MAX_ALIVE_RENDERERS=2（${srv.base}）=====`);

  // 1. 基础启动
  let st = await srv.status();
  check('[2] 两个工位在线且实例独立',
    st.workers.length === 2 && st.workers.every((w) => w.online) &&
    st.workers[0].instanceToken !== st.workers[1].instanceToken);
  check('[2] 名额上限为 2，初始存活 2', st.capacity.max === 2 && st.capacity.alive === 2);

  // 2. 快慢预览并发
  const t0 = Date.now();
  const [r1, r2, r3] = await Promise.all([
    srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    srv.api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'fast' }) }),
  ]);
  const elapsed = Date.now() - t0;
  check('[2] 快/慢预览均成功', r1.status === 200 && r2.status === 200 && r3.status === 200);
  check('[2] 同进程并发（两个慢请求并行，耗时 < 串行）', elapsed < 2200, `并行 ${elapsed}ms`);

  // 3. 堆快照基线/复查（保留既有能力）
  const base = await srv.api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 5000 }),
  });
  check('[2] 基线抓取成功且为真实 V8 堆快照',
    base.status === 200 &&
    (await isRealHeapSnapshot(base.data.snapshot.fileName, path.join(OUT, 'snapshots-2'))),
    base.data.snapshot?.fileName);
  check('[2] 抓取时 inflight=0', base.data.snapshot.inflightAtCapture === 0);
  for (let i = 0; i < 5; i++) {
    await srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) });
  }
  const rev = await srv.api(`/api/workers/${A}/collect/review`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 5000 }),
  });
  check('[2] 复查与基线同实例配对',
    rev.status === 200 &&
    rev.data.session.baseline.instanceToken === rev.data.session.review.instanceToken);
  const dlBad = await srv.api(`/api/workers/${A}/snapshot/${encodeURIComponent('nope.heapsnapshot')}`);
  check('[2] 会话外快照 404', dlBad.status === 404);

  // 4. 采集互斥与另一工位照常
  const slowLong = srv.api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) });
  await sleep(200);
  const collectP = srv.api(`/api/workers/${B}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 6000 }),
  });
  // 等第一个采集真正进入临界区（采集锁已持有），再发第二个采集验证互斥。
  for (let i = 0; i < 30; i++) {
    if ((await srv.status()).collection.workerId === B) break;
    await sleep(100);
  }
  const rejected = await srv.api(`/api/workers/${B}/preview`, { method: 'POST', body: '{}' });
  check('[2] 采集暂停接单返回 503', rejected.status === 503);
  const otherOk = await srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: '{}' });
  check('[2] 采集期间另一工位照常预览', otherOk.status === 200);
  const second = await srv.api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 1000 }),
  });
  check('[2] 并发第二采集被拒 409', second.status === 409);
  const collectDone = await collectP;
  await slowLong;
  check('[2] 采集完成', collectDone.status === 200);

  // 5. 慢预览在途时换代（stop-first）：已转发的慢单由旧实例跑完
  const tokenBefore = (await srv.status()).workers.find((w) => w.workerId === A).instanceToken;
  const slowP = Promise.all([
    srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
  ]);
  await sleep(250);
  const sampler = srv.sampler();
  const tRestart = Date.now();
  const restart = await srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' });
  const restartMs = Date.now() - tRestart;
  sampler.stop();
  const slowRes = await slowP;
  check('[2] 慢预览在途换代成功，走 stop-first',
    restart.status === 200 && restart.data.mode === 'stop-first',
    `耗时 ${restartMs}ms`);
  check('[2] 换代有界（等待慢单排空，未跑满 10s 排空上限）',
    restartMs < 4000, `${restartMs}ms`);
  check('[2] 两张慢单均成功且由旧实例跑完',
    slowRes.every((x) => x.status === 200 && x.data.instanceToken === tokenBefore),
    slowRes.map((x) => x.data.instanceToken?.slice(0, 8)).join(', '));
  check('[2] 换代期间存活数峰值不超过上限 2',
    sampler.peak <= 2 && restart.data.metrics.peakAlive <= 2, `peak=${Math.max(sampler.peak, restart.data.metrics.peakAlive)}`);
  const after = await srv.status();
  const wa = after.workers.find((w) => w.workerId === A);
  check('[2] 换代后实例 token 变化、工位在线', wa.online && wa.instanceToken !== tokenBefore);
  check('[2] 换代后旧快照失效（下载 404、复查被拒）',
    (await srv.api(base.data.snapshot.downloadUrl)).status === 404 &&
    (await srv.api(`/api/workers/${A}/collect/review`, {
      method: 'POST', body: JSON.stringify({ idleTimeoutMs: 2000 }),
    })).status === 409);
  check('[2] 指标含接手等待/停收时长/存活峰值',
    typeof restart.data.metrics.waitMs === 'number' &&
    typeof restart.data.metrics.intakeStoppedMs === 'number' &&
    restart.data.metrics.peakAlive === 2);

  // 6. 浏览器断开，慢单照样跑完
  const totalBefore = (await srv.status()).workers.find((w) => w.workerId === B).lastStats.stats.total;
  const ac = new AbortController();
  setTimeout(() => ac.abort(), 300);
  let aborted = false;
  try {
    await fetch(srv.base + `/api/workers/${B}/preview`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ mode: 'slow' }), signal: ac.signal,
    });
  } catch (err) {
    aborted = err.name === 'AbortError';
  }
  check('[2] 客户端主动断开（AbortError）', aborted);
  // 慢单 1.2s + 主进程 1s 周期 ping 回传统计，留足两个统计周期避免采样竞态。
  await sleep(2800);
  const stAfter = await srv.status();
  const wbAfter = stAfter.workers.find((w) => w.workerId === B);
  check('[2] 断开后慢单仍由渲染进程跑完（stats.total +1，inflight 归零）',
    wbAfter.lastStats.stats.total === totalBefore + 1 && wbAfter.lastStats.inflight === 0,
    `total ${totalBefore}→${wbAfter.lastStats.stats.total}, inflight=${wbAfter.lastStats.inflight}`);

  // 7. 持续来单下换代有界，另一工位照常，停收窗口新单 503 而非挂死
  const loadResults = [];
  const loaders = [];
  for (let i = 0; i < 8; i++) {
    loaders.push(
      srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) })
        .then((x) => loadResults.push(x.status)).catch(() => loadResults.push('err')),
    );
    await sleep(250);
  }
  await sleep(200);
  const tR2 = Date.now();
  const r2restart = await srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' });
  const r2ms = Date.now() - tR2;
  const bDuring = await srv.api(`/api/workers/${B}/preview`, { method: 'POST', body: '{}' });
  await Promise.allSettled(loaders);
  check('[2] 持续来单下换代仍有界', r2restart.status === 200 && r2ms < 6000, `${r2ms}ms`);
  check('[2] 换代期间另一工位照常出预览', bDuring.status === 200);
  check('[2] 压力期间新单只出现 200/503（无挂死/5xx 之外的错误）',
    loadResults.every((x) => x === 200 || x === 503), JSON.stringify(loadResults));

  // 8. 并发重启不超名额
  const cap2sampler = srv.sampler(30);
  const concurrent = await Promise.allSettled([
    srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' }),
    srv.api(`/api/workers/${B}/restart`, { method: 'POST', body: '{}' }),
    srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' }),
    srv.api(`/api/workers/${B}/restart`, { method: 'POST', body: '{}' }),
  ]);
  await sleep(300);
  cap2sampler.stop();
  const statuses = concurrent.map((p) => (p.status === 'fulfilled' ? p.value.status : 'rejected'));
  check('[2] 并发重启：同工位重复触发被 409 拒绝，其余成功',
    statuses.includes(200) && statuses.includes(409), JSON.stringify(statuses));
  check('[2] 并发重启全程存活数 ≤ 2', cap2sampler.peak <= 2, `peak=${cap2sampler.peak}`);
  const finalSt = await srv.status();
  check('[2] 最终两个工位恢复在线、存活 2',
    finalSt.workers.every((w) => w.online) && finalSt.capacity.alive === 2);

  // 9. 替身启动失败（cap=2，旧实例已退出 → 工位离线 → 可再重启）
  const fail = await srv.api(`/api/workers/${A}/restart`, {
    method: 'POST', body: JSON.stringify({ failMode: 'exit' }),
  });
  check('[2] 替身失败返回 502', fail.status === 502);
  const offSt = await srv.status();
  const offA = offSt.workers.find((w) => w.workerId === A);
  check('[2] 旧实例已退出时工位标离线、名额释放',
    !offA.online && offSt.capacity.alive === 1);
  check('[2] 离职工位预览返回 503',
    (await srv.api(`/api/workers/${A}/preview`, { method: 'POST', body: '{}' })).status === 503);
  const recover = await srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' });
  check('[2] 离线后可再重启恢复在线',
    recover.status === 200 && (await srv.status()).workers.find((w) => w.workerId === A).online);

  // 10. ready 超时型失败同样可恢复
  const failTo = await srv.api(`/api/workers/${B}/restart`, {
    method: 'POST', body: JSON.stringify({ failMode: 'timeout' }),
  });
  check('[2] ready 超时型替身失败返回 502 且工位离线',
    failTo.status === 502 &&
    !(await srv.status()).workers.find((w) => w.workerId === B).online);
  const recoverB = await srv.api(`/api/workers/${B}/restart`, { method: 'POST', body: '{}' });
  check('[2] 超时失败后再重启恢复', recoverB.status === 200);
  const endSt = await srv.status();
  check('[2] 收尾：两工位在线、名额归位',
    endSt.workers.every((w) => w.online) && endSt.capacity.alive === 2 &&
    endSt.capacity.peak <= 2);
}

// ---------- 上限 3：替身先行路径（standby-first） ----------
async function suiteCap3(srv) {
  console.log(`\n===== 套件 2：MAX_ALIVE_RENDERERS=3（${srv.base}）=====`);

  let st = await srv.status();
  check('[3] 上限 3、初始存活 2（留一个空缺给替身）',
    st.capacity.max === 3 && st.capacity.alive === 2);

  // 1. 普通换代走替身先行，停收≈0，峰值 3
  const tokenBefore = st.workers.find((w) => w.workerId === A).instanceToken;
  const sampler = srv.sampler(30);
  const r = await srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' });
  sampler.stop();
  check('[3] 换代走 standby-first', r.status === 200 && r.data.mode === 'standby-first');
  check('[3] 替身先行无停收窗口、存活峰值 3',
    r.data.metrics.intakeStoppedMs === null && r.data.metrics.peakAlive === 3,
    JSON.stringify(r.data.metrics));
  check('[3] 采样存活数全程 ≤ 3', sampler.peak <= 3, `peak=${sampler.peak}`);
  const now = await srv.status();
  check('[3] 新实例接单（token 变化）',
    now.workers.find((w) => w.workerId === A).instanceToken !== tokenBefore);

  // 2. 替身失败：原实例继续服务且快照保留
  const base = await srv.api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 5000 }),
  });
  check('[3] 基线抓取成功', base.status === 200);
  const keepToken = (await srv.status()).workers.find((w) => w.workerId === A).instanceToken;
  const failExit = await srv.api(`/api/workers/${A}/restart`, {
    method: 'POST', body: JSON.stringify({ failMode: 'exit' }),
  });
  check('[3] 替身 exit 失败返回 502', failExit.status === 502);
  let s3 = await srv.status();
  let wa = s3.workers.find((w) => w.workerId === A);
  check('[3] 原实例仍在线、token 未变', wa.online && wa.instanceToken === keepToken);
  check('[3] 旧快照保留且仍可下载',
    wa.session.baseline?.instanceToken === keepToken &&
    (await srv.api(base.data.snapshot.downloadUrl)).status === 200);
  const failTo = await srv.api(`/api/workers/${A}/restart`, {
    method: 'POST', body: JSON.stringify({ failMode: 'timeout' }),
  });
  check('[3] 替身 ready 超时失败返回 502，原实例仍服务',
    failTo.status === 502 &&
    (await srv.status()).workers.find((w) => w.workerId === A).instanceToken === keepToken);
  const review = await srv.api(`/api/workers/${A}/collect/review`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 5000 }),
  });
  check('[3] 原实例上复查仍可与保留的基线配对', review.status === 200);
  check('[3] 失败换代释放名额（存活回到 2）',
    (await srv.status()).capacity.alive === 2);

  // 3. 慢单在途时替身先行：旧实例跑完慢单，迟到 exit 不影响替身
  const oldToken = (await srv.status()).workers.find((w) => w.workerId === A).instanceToken;
  const slowP = srv.api(`/api/workers/${A}/preview`, {
    method: 'POST', body: JSON.stringify({ mode: 'slow' }),
  });
  await sleep(200);
  const t0 = Date.now();
  const roll = await srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' });
  const rollMs = Date.now() - t0;
  check('[3] 替身先行换代快速完成（不等慢单）',
    roll.status === 200 && roll.data.mode === 'standby-first' && rollMs < 1500, `${rollMs}ms`);
  const slow = await slowP;
  check('[3] 在途慢单由旧实例跑完', slow.status === 200 && slow.data.instanceToken === oldToken);
  check('[3] 交接后新单只发给替身（token 已是新实例）',
    (await srv.status()).workers.find((w) => w.workerId === A).instanceToken === roll.data.instanceToken);
  await sleep(2500); // 等旧实例排空退出
  s3 = await srv.status();
  wa = s3.workers.find((w) => w.workerId === A);
  check('[3] 旧实例迟到退出后替身仍在线、无错误状态',
    wa.online && wa.instanceToken === roll.data.instanceToken && !wa.lastError && !wa.standby);
  check('[3] 旧实例退出后名额释放，存活 2、峰值曾到 3',
    s3.capacity.alive === 2 && s3.capacity.peak === 3);

  // 4. 两工位并发重启，峰值不超过 3
  const smp = srv.sampler(30);
  const rs = await Promise.allSettled([
    srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' }),
    srv.api(`/api/workers/${B}/restart`, { method: 'POST', body: '{}' }),
    srv.api(`/api/workers/${A}/restart`, { method: 'POST', body: '{}' }),
  ]);
  await sleep(300);
  smp.stop();
  const codes = rs.map((p) => (p.status === 'fulfilled' ? p.value.status : 'rejected'));
  check('[3] 并发重启有成功有 409 去重', codes.includes(200) && codes.includes(409), JSON.stringify(codes));
  check('[3] 并发重启全程存活 ≤ 3', smp.peak <= 3, `peak=${smp.peak}`);
  const endSt = await srv.status();
  check('[3] 收尾两工位在线', endSt.workers.every((w) => w.online) && endSt.capacity.alive === 2);
}

let exitCode = 0;
const srv2 = new TestServer('cap2', 8091, 2);
const srv3 = new TestServer('cap3', 8092, 3);
try {
  await srv2.start();
  await suiteCap2(srv2);
  await srv3.start();
  await suiteCap3(srv3);
} catch (err) {
  check('自测流程未抛出异常', false, err.stack || err.message);
} finally {
  await srv2.stop();
  await srv3.stop();
}

const failed = results.filter((r) => !r.ok);
console.log(`\n自测结果：${results.length - failed.length}/${results.length} 通过`);
if (failed.length) {
  console.log('失败项：');
  for (const f of failed) console.log(' - ' + f.name + (f.detail ? '：' + f.detail : ''));
  exitCode = 1;
} else {
  console.log('全部通过 🎉');
}
process.exit(exitCode);
