'use strict';

/*
 * 冒烟验证脚本（可复现）：
 *   node scripts/smoke-test.js
 * 覆盖两个场景：
 *   A. 本机直连模式：上传 / 列表 / 下载 / 重命名 / 删除 + 鉴权 + 落盘校验
 *   B. 云端中继 + 本机桥接模式：离线入云端队列、本机上线自动领取、三级队列端到端
 */

const { spawn } = require('node:child_process');
const fsp = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '..');
const TMP_BASE = path.join(os.tmpdir(), `tri-netdisk-smoke-${Date.now()}`);
const KEY = 'smoke-key-123456';
const results = [];

function assert(cond, msg) {
  if (!cond) throw new Error(`断言失败：${msg}`);
  results.push(`通过：${msg}`);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function startServer({ name, env }) {
  const child = spawn(process.execPath, [path.join(ROOT, 'server.js')], {
    cwd: ROOT,
    env: { ...process.env, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', (d) => process.stdout.write(`[${name}] ${d}`));
  child.stderr.on('data', (d) => process.stderr.write(`[${name}:err] ${d}`));
  return child;
}

const base = (port) => `http://127.0.0.1:${port}`;

async function waitHealth(port, timeoutMs = 15000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    try {
      const res = await fetch(`${base(port)}/api/health`);
      if (res.ok) return;
    } catch (err) { /* 服务尚未就绪 */ }
    if (Date.now() > deadline) throw new Error(`服务启动超时：端口 ${port}`);
    await sleep(200);
  }
}

async function postOp(port, { opId, op, payload, body }) {
  const headers = { 'x-netdisk-key': KEY, 'x-op': op, 'x-op-id': opId };
  let reqBody;
  if (op === 'upload') {
    headers['content-type'] = 'application/octet-stream';
    headers['x-file-name'] = encodeURIComponent(payload.name);
    headers['x-file-type'] = encodeURIComponent(payload.mime || 'application/octet-stream');
    reqBody = body;
  } else {
    headers['content-type'] = 'application/json';
    reqBody = JSON.stringify(payload || {});
  }
  const res = await fetch(`${base(port)}/api/ops`, { method: 'POST', headers, body: reqBody });
  const data = await res.json();
  if (!res.ok || !data.ok) throw new Error(`POST /api/ops 失败（${res.status}）：${JSON.stringify(data)}`);
  return data;
}

async function waitOp(port, opId, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const res = await fetch(`${base(port)}/api/ops/${opId}`, { headers: { 'x-netdisk-key': KEY } });
    if (res.status === 404) {
      if (Date.now() > deadline) throw new Error(`任务不存在或超时：${opId}`);
      await sleep(200);
      continue;
    }
    const data = await res.json();
    const job = data.job;
    if (job.status === 'done' || job.status === 'failed') return job;
    if (Date.now() > deadline) throw new Error(`等待任务超时：${opId}（当前状态 ${job.status}）`);
    await sleep(200);
  }
}

async function testLocalDirect() {
  const dataDir = path.join(TMP_BASE, 'local-data');
  const port = 18787;
  const child = startServer({
    name: 'local',
    env: {
      PORT: String(port),
      NETDISK_MODE: 'local',
      NETDISK_DATA_DIR: dataDir,
      NETDISK_CLOUD_KEY: KEY,
    },
  });
  try {
    await waitHealth(port);

    const unauth = await fetch(`${base(port)}/api/status`);
    assert(unauth.status === 401, '本机模式：未携带口令访问返回 401');

    const content = Buffer.from('你好，三级队列网盘！local direct mode test data\n'.repeat(20), 'utf8');
    const upId = `local-up-${Date.now()}`;
    await postOp(port, { opId: upId, op: 'upload', payload: { name: '测试文档.txt', mime: 'text/plain' }, body: content });
    const upJob = await waitOp(port, upId);
    assert(upJob.status === 'done' && upJob.result.file.size === content.length, '本机直连：上传任务完成，文件大小一致');

    const db = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
    assert(db.files.some((f) => f.id === upId && f.name === '测试文档.txt'), '本机直连：索引写入本机 data/db.json');
    const stored = await fsp.readFile(path.join(dataDir, 'blobs', upId));
    assert(stored.equals(content), '本机直连：文件本体写入本机 data/blobs 且内容一致');

    const listId = `local-list-${Date.now()}`;
    await postOp(port, { opId: listId, op: 'list' });
    const listJob = await waitOp(port, listId);
    assert(listJob.status === 'done' && listJob.result.files.length === 1, '本机直连：列表返回 1 个文件');

    const dlId = `local-dl-${Date.now()}`;
    await postOp(port, { opId: dlId, op: 'download', payload: { id: upId } });
    const dlJob = await waitOp(port, dlId);
    assert(dlJob.status === 'done' && dlJob.blobId === upId, '本机直连：下载任务完成并给出文件标识');
    const dlRes = await fetch(`${base(port)}/api/blobs/${dlJob.blobId}`, { headers: { 'x-netdisk-key': KEY } });
    const dlBuf = Buffer.from(await dlRes.arrayBuffer());
    assert(dlRes.ok && dlBuf.equals(content), '本机直连：下载内容与原文件一致');

    const rnId = `local-rn-${Date.now()}`;
    await postOp(port, { opId: rnId, op: 'rename', payload: { id: upId, name: '重命名后.txt' } });
    const rnJob = await waitOp(port, rnId);
    assert(rnJob.status === 'done' && rnJob.result.file.name === '重命名后.txt', '本机直连：重命名成功');

    const delId = `local-del-${Date.now()}`;
    await postOp(port, { opId: delId, op: 'delete', payload: { id: upId } });
    const delJob = await waitOp(port, delId);
    const dbAfter = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
    assert(delJob.status === 'done' && dbAfter.files.length === 0, '本机直连：删除成功且索引清空');
  } finally {
    child.kill();
  }
}

async function testCloudBridge() {
  const cloudTmp = path.join(TMP_BASE, 'cloud-tmp');
  await fsp.mkdir(cloudTmp, { recursive: true });
  const dataDir = path.join(TMP_BASE, 'bridge-data');
  const cloudPort = 18800;
  const localPort = 18801;

  const cloud = startServer({
    name: 'cloud',
    env: {
      PORT: String(cloudPort),
      NETDISK_MODE: 'cloud',
      NETDISK_CLOUD_KEY: KEY,
      TEMP: cloudTmp,
      TMP: cloudTmp,
    },
  });
  let local = null;
  try {
    await waitHealth(cloudPort);

    // 1. 本机后端离线：任务留在云端队列等待领取
    const qId = `cloud-q-${Date.now()}`;
    await postOp(cloudPort, { opId: qId, op: 'list' });
    await sleep(400);
    const pendingJob = (await (await fetch(`${base(cloudPort)}/api/ops/${qId}`, { headers: { 'x-netdisk-key': KEY } })).json()).job;
    const cloudStatus = await (await fetch(`${base(cloudPort)}/api/status`, { headers: { 'x-netdisk-key': KEY } })).json();
    assert(
      pendingJob.status === 'pending' && cloudStatus.queues.cloud.pending >= 1 && cloudStatus.queues.agent.connected === false,
      '云端中继：本机后端离线时任务进入云端队列等待'
    );

    // 2. 启动本机数据后端 + 云端桥接
    local = startServer({
      name: 'local-bridge',
      env: {
        PORT: String(localPort),
        NETDISK_MODE: 'local',
        NETDISK_DATA_DIR: dataDir,
        NETDISK_CLOUD_KEY: KEY,
        NETDISK_CLOUD_URL: base(cloudPort),
      },
    });
    await waitHealth(localPort);
    const drained = await waitOp(cloudPort, qId, 30000);
    assert(drained.status === 'done' && Array.isArray(drained.result.files), '云端中继：本机后端上线后自动领取并完成云端队列任务');

    // 3. 通过云端上传 → 落在本机 data 目录
    const content = Buffer.from('三级队列网盘：前端 → 云端中继 → 本机数据后端\n'.repeat(30), 'utf8');
    const upId = `cloud-up-${Date.now()}`;
    await postOp(cloudPort, { opId: upId, op: 'upload', payload: { name: '云端上传.txt', mime: 'text/plain' }, body: content });
    const upJob = await waitOp(cloudPort, upId, 30000);
    assert(upJob.status === 'done' && upJob.result.file.size === content.length, '云端中继：上传任务经本机后端完成');
    const stored = await fsp.readFile(path.join(dataDir, 'blobs', upId));
    assert(stored.equals(content), '云端中继：文件本体最终落在本机 data/blobs');
    const db = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
    assert(db.files.some((f) => f.id === upId), '云端中继：文件索引落在本机 data/db.json');

    // 4. 下载
    const dlId = `cloud-dl-${Date.now()}`;
    await postOp(cloudPort, { opId: dlId, op: 'download', payload: { id: upId } });
    const dlJob = await waitOp(cloudPort, dlId, 30000);
    assert(dlJob.status === 'done' && Boolean(dlJob.blobId), '云端中继：下载任务完成并生成结果文件');
    const dlRes = await fetch(`${base(cloudPort)}/api/blobs/${dlJob.blobId}`, { headers: { 'x-netdisk-key': KEY } });
    const dlBuf = Buffer.from(await dlRes.arrayBuffer());
    assert(dlRes.ok && dlBuf.equals(content), '云端中继：从云端取回的下载内容与原文件一致');

    // 5. 重命名 + 删除
    const rnId = `cloud-rn-${Date.now()}`;
    await postOp(cloudPort, { opId: rnId, op: 'rename', payload: { id: upId, name: '改名后.txt' } });
    const rnJob = await waitOp(cloudPort, rnId, 30000);
    assert(rnJob.status === 'done' && rnJob.result.file.name === '改名后.txt', '云端中继：重命名生效');
    const delId = `cloud-del-${Date.now()}`;
    await postOp(cloudPort, { opId: delId, op: 'delete', payload: { id: upId } });
    const delJob = await waitOp(cloudPort, delId, 30000);
    const dbAfter = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
    assert(delJob.status === 'done' && dbAfter.files.length === 0, '云端中继：删除生效且本机索引清空');

    // 6. 本机后端状态展示桥接信息
    const localStatus = await (await fetch(`${base(localPort)}/api/status`, { headers: { 'x-netdisk-key': KEY } })).json();
    assert(
      localStatus.mode === 'local' && localStatus.queues.cloud && localStatus.queues.cloud.connected === true,
      '本机后端：状态接口显示已连接云端中继'
    );
  } finally {
    if (local) local.kill();
    cloud.kill();
  }
}

async function main() {
  try {
    await testLocalDirect();
    await testCloudBridge();
    console.log('\n冒烟验证全部通过：');
    for (const line of results) console.log(`  - ${line}`);
  } catch (err) {
    console.error('\n冒烟验证失败：', err);
    process.exitCode = 1;
  } finally {
    await fsp.rm(TMP_BASE, { recursive: true, force: true }).catch(() => {});
  }
}

main();
