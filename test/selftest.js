// test/selftest.js —— 端到端自测（零依赖，直接对运行中的值班服务发 HTTP 请求）
// 用法：先启动 `node src/main.js`，另开终端运行 `node test/selftest.js`
// 或：node test/selftest.js --spawn（脚本自己拉起服务，测完自动关闭）
import { spawn } from 'node:child_process';
import path from 'node:path';
import fs from 'node:fs/promises';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const BASE = process.env.BASE_URL || 'http://127.0.0.1:8080';
const OUT = path.join(ROOT, 'test-output');
await fs.rm(OUT, { recursive: true, force: true });
await fs.mkdir(OUT, { recursive: true });

let results = [];
function check(name, cond, detail = '') {
  results.push({ name, ok: !!cond, detail });
  console.log(`${cond ? '✅' : '❌'} ${name}${detail ? ' — ' + detail : ''}`);
}

async function api(p, opts = {}) {
  const r = await fetch(BASE + p, { headers: { 'content-type': 'application/json' }, ...opts });
  const data = await r.json().catch(() => ({}));
  return { status: r.status, data };
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let serverProc = null;
async function maybeSpawn() {
  if (!process.argv.includes('--spawn')) return;
  serverProc = spawn(process.execPath, [path.join(ROOT, 'src', 'main.js')], {
    cwd: ROOT,
    env: { ...process.env, SNAPSHOT_DIR: path.join(OUT, 'snapshots'), PORT: '8080' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  serverProc.stdout.on('data', (d) => process.stdout.write('[server] ' + d));
  serverProc.stderr.on('data', (d) => process.stderr.write('[server] ' + d));
  // 等健康检查通过
  for (let i = 0; i < 100; i++) {
    try {
      const r = await fetch(BASE + '/healthz');
      if (r.ok) {
        const j = await r.json();
        if (j.workers.every((w) => w.online)) {
          console.log('服务已就绪\n');
          return;
        }
      }
    } catch {}
    await sleep(200);
  }
  throw new Error('服务启动超时');
}

async function shutdown() {
  if (serverProc) {
    serverProc.kill('SIGTERM');
    await sleep(800);
  }
}

const A = 'worker-a';
const B = 'worker-b';

try {
  await maybeSpawn();

  // 1. 两个渲染进程都在线且是不同实例
  let { data: st } = await api('/api/status');
  check('启动两个样例渲染进程', st.workers.length === 2 && st.workers.every((w) => w.online),
    st.workers.map((w) => `${w.workerId}:pid=${w.pid}`).join(', '));
  const [wa0, wb0] = st.workers;
  check('两个进程是独立实例（不同 instanceToken）',
    wa0.instanceToken !== wb0.instanceToken && wa0.pid !== wb0.pid);

  // 2. 快/慢请求，且可并发处理
  const t0 = Date.now();
  const [r1, r2, r3] = await Promise.all([
    api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'fast' }) }),
  ]);
  const elapsed = Date.now() - t0;
  check('快/慢预览请求都成功', r1.status === 200 && r2.status === 200 && r3.status === 200);
  check('同一进程并发处理（两个慢请求并行，总耗时 < 串行）',
    elapsed < 4500, `并行耗时 ${elapsed}ms（串行约 5000ms）`);
  check('慢请求由 A 处理、快请求由 B 处理',
    r1.data.workerId === A && r3.data.workerId === B && r3.data.workMs < r1.data.workMs);

  // 3. 抓基线
  const base = await api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 8000 }),
  });
  check('基线抓取成功', base.status === 200 && base.data.snapshot?.fileName.endsWith('.heapsnapshot'),
    base.data.snapshot?.fileName);
  check('基线是真实 V8 堆快照（含标准 snapshot.meta.node_fields）',
    await isRealHeapSnapshot(base.data.snapshot.fileName, OUT, 'snapshots'));
  check('抓取时在途请求为 0（等空闲后才抓）', base.data.snapshot.inflightAtCapture === 0);
  check('采集结束后进程恢复接单', (await api('/api/status')).data.workers.find((w) => w.workerId === A).paused === false);

  // 4. 试跑：制造堆增长
  for (let i = 0; i < 8; i++) {
    await api(`/api/workers/${A}/preview`, { method: 'POST', body: JSON.stringify({ mode: i % 2 ? 'slow' : 'fast' }) });
  }

  // 5. 抓复查，且与基线同一实例
  const rev = await api(`/api/workers/${A}/collect/review`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 8000 }),
  });
  check('复查抓取成功', rev.status === 200);
  check('两份快照属于同一进程实例',
    rev.data.session.baseline.instanceToken === rev.data.session.review.instanceToken &&
    rev.data.session.baseline.instanceToken === wa0.instanceToken);
  check('复查也是真实 V8 堆快照',
    await isRealHeapSnapshot(rev.data.snapshot.fileName, OUT, 'snapshots'));

  // 6. 只提供当前同实例两份快照下载，旧文件不可下载
  const dl1 = await api(base.data.snapshot.downloadUrl);
  const dl2 = await api(rev.data.snapshot.downloadUrl);
  check('基线/复查快照均可下载且内容完整',
    dl1.status === 200 && dl2.status === 200 &&
    dl1.data && typeof dl1.data === 'object' /* JSON 已被解析为对象 */);
  const dlBad = await api(`/api/workers/${A}/snapshot/${encodeURIComponent('worker-a.baseline.nope.heapsnapshot')}`);
  check('非当前会话配对中的快照不提供下载', dlBad.status === 404);
  const dlB = await api(`/api/workers/${B}/snapshot/${encodeURIComponent(base.data.snapshot.fileName)}`);
  check('A 的快照不能从 B 的路径下载（按进程隔离）', dlB.status === 404);

  // 7. 空闲等待时限可配；超时后恢复接单
  // 先灌两个慢请求（每个 2.5s），轮询确认编排器已观测到 inflight>0，再要求 1s 空闲时限
  const slowP = Promise.all([
    api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
    api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) }),
  ]);
  for (let i = 0; i < 20; i++) {
    const inflight = (await api('/api/status')).data.workers.find((w) => w.workerId === B).lastStats?.inflight ?? 0;
    if (inflight > 0) break;
    await sleep(100);
  }
  const t1 = Date.now();
  const timeout = await api(`/api/workers/${B}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 1000 }),
  });
  const waitMs = Date.now() - t1;
  check('等待空闲超时返回失败', timeout.status === 504 && /等待空闲超时/.test(timeout.data.error),
    timeout.data.error);
  check('约在设定时限处超时', waitMs >= 900 && waitMs < 2000, `${waitMs}ms`);
  await slowP;
  await sleep(200);
  check('超时后进程仍在线且恢复接单',
    (await api('/api/status')).data.workers.find((w) => w.workerId === B).paused === false);

  // 8. 同一时间最多一个进程因采集暂停，另一个照常服务
  const slowLong = api(`/api/workers/${B}/preview`, { method: 'POST', body: JSON.stringify({ mode: 'slow' }) });
  await sleep(300);
  const collectP = api(`/api/workers/${B}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 6000 }),
  });
  await sleep(500);
  st = (await api('/api/status')).data;
  const bw = st.workers.find((w) => w.workerId === B);
  check('采集期间该进程暂停接单', bw.paused === true && st.collection.workerId === B);
  const rejected = await api(`/api/workers/${B}/preview`, {
    method: 'POST', body: JSON.stringify({ mode: 'fast' }),
  });
  check('暂停接单的进程拒绝新预览（503）', rejected.status === 503);
  const otherOk = await api(`/api/workers/${A}/preview`, {
    method: 'POST', body: JSON.stringify({ mode: 'fast' }),
  });
  check('另一个进程照常生成预览', otherOk.status === 200);
  const concurrentCollect = await api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 1000 }),
  });
  check('第二个进程同时发起采集被拒绝（全局最多一个采集）',
    concurrentCollect.status === 409);
  const collectDone = await collectP;
  await slowLong;
  check('等待在途请求完成后抓取成功', collectDone.status === 200,
    `等待+抓取共 ${collectDone.data.waitedMs}ms`);

  // 9. 采集失败/完成后恢复接单（完成路径再验一次）
  await sleep(200);
  check('采集完成后自动恢复接单',
    (await api('/api/status')).data.workers.find((w) => w.workerId === B).paused === false);

  // 10. 重启进程；重启后实例变化、基线失效，必须重抓
  const tokenBefore = st.workers.find((w) => w.workerId === A).instanceToken;
  const restart = await api(`/api/workers/${A}/restart`, { method: 'POST' });
  check('进程可重启', restart.status === 200);
  st = (await api('/api/status')).data;
  const waNew = st.workers.find((w) => w.workerId === A);
  check('重启后实例 token 变化', waNew.instanceToken !== tokenBefore);
  const reviewNoBase = await api(`/api/workers/${A}/collect/review`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 2000 }),
  });
  check('重启后直接抓复查被拒绝，提示重新抓基线',
    reviewNoBase.status === 409 && /基线/.test(reviewNoBase.error || reviewNoBase.data?.error || ''),
    reviewNoBase.data.error);
  const oldDl = await api(base.data.snapshot.downloadUrl);
  check('重启后旧基线不再提供下载', oldDl.status === 404);
  const newBase = await api(`/api/workers/${A}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 3000 }),
  });
  check('重新抓基线成功，新会话配对新实例',
    newBase.status === 200 && newBase.data.snapshot.instanceToken === waNew.instanceToken);
  const newReview = await api(`/api/workers/${A}/collect/review`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 3000 }),
  });
  check('新实例上可完成复查，两份快照同实例',
    newReview.status === 200 &&
    newReview.data.session.baseline.instanceToken === newReview.data.session.review.instanceToken);

  // 11. 等待空闲时限参数边界（非法值被钳制，不导致 500）
  const clamp = await api(`/api/workers/${B}/collect/baseline`, {
    method: 'POST', body: JSON.stringify({ idleTimeoutMs: 5 }),
  });
  check('超小的时限值被钳制处理（返回 200 或 504，而非 500）',
    clamp.status === 200 || clamp.status === 504);
} catch (err) {
  check('自测流程未抛出异常', false, err.stack || err.message);
} finally {
  await shutdown();
}

const failed = results.filter((r) => !r.ok);
console.log(`\n自测结果：${results.length - failed.length}/${results.length} 通过`);
if (failed.length) {
  console.log('失败项：');
  for (const f of failed) console.log(' - ' + f.name + (f.detail ? '：' + f.detail : ''));
  process.exit(1);
}
console.log('全部通过 🎉');

async function isRealHeapSnapshot(fileName, ...dirs) {
  for (const d of dirs) {
    try {
      const raw = await fs.readFile(path.join(d, fileName), 'utf8');
      const j = JSON.parse(raw);
      // Node V8 Inspector 输出的标准堆快照：snapshot.meta.node_fields/node_types + nodes/edges/strings
      return !!(j.snapshot?.meta?.node_fields && Array.isArray(j.snapshot.meta.node_types) &&
        Array.isArray(j.nodes) && Array.isArray(j.edges) && Array.isArray(j.strings));
    } catch {}
  }
  // 兜底：在常见位置找
  for (const base of [path.join(ROOT, 'data', 'snapshots'), path.join(OUT, 'snapshots')]) {
    try {
      const raw = await fs.readFile(path.join(base, fileName), 'utf8');
      const j = JSON.parse(raw);
      // Node V8 Inspector 输出的标准堆快照：snapshot.meta.node_fields/node_types + nodes/edges/strings
      return !!(j.snapshot?.meta?.node_fields && Array.isArray(j.snapshot.meta.node_types) &&
        Array.isArray(j.nodes) && Array.isArray(j.edges) && Array.isArray(j.strings));
    } catch {}
  }
  return false;
}
