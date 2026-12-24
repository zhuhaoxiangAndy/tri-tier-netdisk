'use strict';

/*
 * 冒烟验证脚本（可复现）：
 *   node scripts/smoke-test.js
 * 覆盖两个场景：
 *   A. 本机直连模式：文件夹、上传、在线文本保存/修改、列表统计、移动、下载、回收站（删除/还原/彻底删除/清空）+ 鉴权
 *   B. 云端中继 + 本机桥接模式：离线入云端队列、本机上线自动领取、文件夹与文本编辑经中继端到端
 */

const { spawn } = require('node:child_process');
const http = require('node:http');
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
    if (payload.parentId) headers['x-parent-id'] = payload.parentId;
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

async function runOp(port, opId, op, payload, body) {
  await postOp(port, { opId, op, payload, body });
  return waitOp(port, opId);
}

async function fetchJson(url) {
  const res = await fetch(url, { headers: { 'x-netdisk-key': KEY } });
  return res.json();
}

async function readDb(dataDir) {
  return JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
}

function exists(filePath) {
  return fsp.access(filePath).then(() => true).catch(() => false);
}

// 本地测试资源服务器：/file.txt 返回固定内容，/slow 挂起连接用于测试取消
function startPayloadServer(payload) {
  return new Promise((resolve) => {
    const srv = http.createServer((req, res) => {
      if (req.url === '/slow') {
        res.writeHead(200, { 'content-type': 'application/octet-stream' });
        res.write('x');
        return;
      }
      res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8', 'content-length': String(payload.length) });
      res.end(payload);
    });
    srv.listen(18999, '127.0.0.1', () => resolve(srv));
  });
}

async function pollTask(port, taskId, timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  let seq = 0;
  for (;;) {
    seq += 1;
    const tj = await runOp(port, `odp-${taskId.slice(0, 8)}-${seq}-${Date.now()}`, 'offlineTasks', {});
    const task = (tj.result.tasks || []).find((t) => t.id === taskId);
    if (task && ['done', 'failed', 'canceled'].includes(task.status)) return task;
    if (Date.now() > deadline) throw new Error(`等待离线任务超时：${taskId}（${task ? task.status : '不存在'}）`);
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

    // 新建文件夹
    const folderId = `local-mk-${Date.now()}`;
    const mkJob = await runOp(port, folderId, 'mkdir', { name: '工作文档', parentId: null });
    assert(mkJob.status === 'done' && mkJob.result.item.kind === 'folder', '本机直连：新建文件夹成功');
    const subId = `local-mk2-${Date.now()}`;
    await runOp(port, subId, 'mkdir', { name: '子目录', parentId: folderId });

    // 上传到文件夹
    const content = Buffer.from('你好，三级队列网盘！local direct mode test data\n'.repeat(20), 'utf8');
    const upId = `local-up-${Date.now()}`;
    const upJob = await runOp(port, upId, 'upload', { name: '测试文档.txt', mime: 'text/plain', parentId: folderId }, content);
    assert(upJob.status === 'done' && upJob.result.item.size === content.length, '本机直连：上传任务完成，文件大小一致');
    assert(upJob.result.item.parentId === folderId, '本机直连：上传文件归属所选文件夹');
    const db = await readDb(dataDir);
    assert(db.version === 2 && db.files.some((f) => f.id === upId && f.parentId === folderId), '本机直连：索引写入本机 data/db.json（v2）');
    const stored = await fsp.readFile(path.join(dataDir, 'blobs', upId));
    assert(stored.equals(content), '本机直连：文件本体写入本机 data/blobs 且内容一致');

    // 在线文本：新建 + 修改
    const textId = `local-tx-${Date.now()}`;
    const txNew = await runOp(port, textId, 'saveText', { name: '笔记.txt', parentId: folderId, content: '第一版内容\nhello' });
    const expectBytes1 = Buffer.byteLength('第一版内容\nhello', 'utf8');
    assert(txNew.status === 'done' && txNew.result.item.size === expectBytes1, '本机直连：在线新建文本保存成功');
    const txEdit = await runOp(port, `local-txe-${Date.now()}`, 'saveText', { id: textId, name: '笔记-修改.txt', parentId: folderId, content: '第二版内容，已通过编辑器覆盖保存。' });
    const storedText = await fsp.readFile(path.join(dataDir, 'blobs', textId), 'utf8');
    assert(txEdit.status === 'done' && txEdit.result.item.name === '笔记-修改.txt' && storedText === '第二版内容，已通过编辑器覆盖保存。', '本机直连：在线编辑覆盖已有文本成功');

    // 列表与统计
    const listJob = await runOp(port, `local-list-${Date.now()}`, 'list', {});
    assert(listJob.status === 'done' && listJob.result.files.length === 4, '本机直连：列表返回 2 个文件夹 + 2 个文件');
    assert(listJob.result.stats.folders === 2 && listJob.result.stats.files === 2 && listJob.result.stats.bytes === content.length + txEdit.result.item.size, '本机直连：容量与数量统计正确');

    // 移动：文件移到根目录；文件夹移动到自身子目录应被拒绝
    const mvJob = await runOp(port, `local-mv-${Date.now()}`, 'move', { ids: [upId], targetId: null });
    assert(mvJob.status === 'done' && mvJob.result.moved[0].parentId === null, '本机直连：移动文件到根目录成功');
    const badMove = await runOp(port, `local-mvb-${Date.now()}`, 'move', { ids: [folderId], targetId: subId });
    assert(badMove.status === 'failed' && badMove.error.code === 'BAD_TARGET', '本机直连：拒绝把文件夹移动到自身子目录');

    // 下载
    const dlJob = await runOp(port, `local-dl-${Date.now()}`, 'download', { id: upId });
    assert(dlJob.status === 'done' && dlJob.blobId === upId, '本机直连：下载任务完成并给出文件标识');
    const dlRes = await fetch(`${base(port)}/api/blobs/${dlJob.blobId}`, { headers: { 'x-netdisk-key': KEY } });
    const dlBuf = Buffer.from(await dlRes.arrayBuffer());
    assert(dlRes.ok && dlBuf.equals(content), '本机直连：下载内容与原文件一致');

    // 回收站：删除 → 还原 → 删除文件夹 → 还原子树 → 彻底删除
    const del1 = await runOp(port, `local-del-${Date.now()}`, 'delete', { id: upId });
    const afterDel = await readDb(dataDir);
    assert(del1.status === 'done' && afterDel.files.find((f) => f.id === upId).trashedAt, '本机直连：删除进入回收站（记录保留删除时间）');
    assert(await exists(path.join(dataDir, 'blobs', upId)), '本机直连：回收站中的文件本体仍保留');
    const restore1 = await runOp(port, `local-rs-${Date.now()}`, 'restore', { id: upId });
    assert(restore1.status === 'done' && !(await readDb(dataDir)).files.find((f) => f.id === upId).trashedAt, '本机直连：回收站还原成功');

    const delFolder = await runOp(port, `local-delf-${Date.now()}`, 'delete', { id: folderId });
    let dbNow = await readDb(dataDir);
    assert(delFolder.status === 'done' && delFolder.result.trashed === 3, '本机直连：删除文件夹连带子目录与文本进入回收站（共 3 项）');
    assert(dbNow.files.filter((f) => f.trashedAt).length === 3, '本机直连：子级记录全部标记为已删除');

    const restoreFolder = await runOp(port, `local-rsf-${Date.now()}`, 'restore', { id: folderId });
    dbNow = await readDb(dataDir);
    assert(restoreFolder.status === 'done' && dbNow.files.filter((f) => f.trashedAt).length === 0, '本机直连：还原文件夹连带子树全部恢复');

    await runOp(port, `local-delf2-${Date.now()}`, 'delete', { id: folderId });
    const purgeJob = await runOp(port, `local-pg-${Date.now()}`, 'purge', { id: folderId });
    dbNow = await readDb(dataDir);
    assert(purgeJob.status === 'done' && purgeJob.result.purged === 3 && !dbNow.files.some((f) => [folderId, subId, textId].includes(f.id)), '本机直连：彻底删除文件夹移除整棵子树记录');
    assert(!(await exists(path.join(dataDir, 'blobs', textId))), '本机直连：彻底删除后文本文件本体已从磁盘移除');

    // 清空回收站
    await runOp(port, `local-del3-${Date.now()}`, 'delete', { id: upId });
    const emptyJob = await runOp(port, `local-empty-${Date.now()}`, 'emptyTrash', {});
    dbNow = await readDb(dataDir);
    assert(emptyJob.status === 'done' && emptyJob.result.purged === 1 && dbNow.files.length === 0, '本机直连：清空回收站后数据目录为空');
    assert(!(await exists(path.join(dataDir, 'blobs', upId))), '本机直连：清空回收站后文件本体已移除');

    // 离线下载：HTTP 直链完成后入库；慢任务可取消；非法链接与非法磁力被拒绝
    const payload = Buffer.from('离线下载测试内容 offline http payload\n'.repeat(50), 'utf8');
    const payloadSrv = await startPayloadServer(payload);
    try {
      const addJob = await runOp(port, `local-od-${Date.now()}`, 'offlineAdd', { url: 'http://127.0.0.1:18999/file.txt', parentId: null });
      assert(addJob.status === 'done' && addJob.result.task.kind === 'http', '本机直连：离线下载任务创建成功');
      const doneTask = await pollTask(port, addJob.result.task.id);
      assert(doneTask.status === 'done' && Boolean(doneTask.fileId), '本机直连：HTTP 离线下载完成');
      const odRes = await fetch(`${base(port)}/api/blobs/${doneTask.fileId}`, { headers: { 'x-netdisk-key': KEY } });
      assert(Buffer.from(await odRes.arrayBuffer()).equals(payload), '本机直连：离线下载文件内容与原资源一致');
      const odList = await runOp(port, `local-odl-${Date.now()}`, 'list', {});
      assert(odList.result.files.some((f) => f.id === doneTask.fileId && f.name === 'file.txt'), '本机直连：离线下载文件出现在网盘列表');

      const slowAdd = await runOp(port, `local-ods-${Date.now()}`, 'offlineAdd', { url: 'http://127.0.0.1:18999/slow', parentId: null });
      await sleep(400);
      const cancelJob = await runOp(port, `local-odc-${Date.now()}`, 'offlineCancel', { id: slowAdd.result.task.id });
      assert(cancelJob.status === 'done', '本机直连：离线下载任务取消成功');
      const canceledTask = await pollTask(port, slowAdd.result.task.id);
      assert(canceledTask.status === 'canceled', '本机直连：取消后任务状态为已取消');

      const badUrl = await runOp(port, `local-odb-${Date.now()}`, 'offlineAdd', { url: 'ftp://example.com/x', parentId: null });
      assert(badUrl.status === 'failed' && badUrl.error.code === 'BAD_URL', '本机直连：拒绝不支持的下载链接');
      const badMagnet = await runOp(port, `local-odm-${Date.now()}`, 'offlineAdd', { url: 'magnet:?xt=urn:btih:zzzz', parentId: null });
      assert(badMagnet.status === 'failed' && badMagnet.error.code === 'BAD_URL', '本机直连：拒绝非法磁力链接');

      const rmJob = await runOp(port, `local-odr-${Date.now()}`, 'offlineRemove', { id: slowAdd.result.task.id });
      assert(rmJob.status === 'done', '本机直连：移除已结束的离线任务成功');
    } finally {
      payloadSrv.close();
    }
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
    const pendingJob = (await fetchJson(`${base(cloudPort)}/api/ops/${qId}`)).job;
    const cloudStatus = await fetchJson(`${base(cloudPort)}/api/status`);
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

    // 3. 通过云端建文件夹并上传到文件夹
    const folderId = `cloud-mk-${Date.now()}`;
    const mkJob = await runOp(cloudPort, folderId, 'mkdir', { name: '云端文件夹', parentId: null });
    assert(mkJob.status === 'done' && mkJob.result.item.kind === 'folder', '云端中继：新建文件夹经本机后端完成');

    const content = Buffer.from('三级队列网盘：前端 → 云端中继 → 本机数据后端\n'.repeat(30), 'utf8');
    const upId = `cloud-up-${Date.now()}`;
    const upJob = await runOp(cloudPort, upId, 'upload', { name: '云端上传.txt', mime: 'text/plain', parentId: folderId }, content);
    assert(upJob.status === 'done' && upJob.result.item.size === content.length && upJob.result.item.parentId === folderId, '云端中继：上传到指定文件夹经本机后端完成');
    const stored = await fsp.readFile(path.join(dataDir, 'blobs', upId));
    assert(stored.equals(content), '云端中继：文件本体最终落在本机 data/blobs');
    const db = await readDb(dataDir);
    assert(db.files.some((f) => f.id === upId && f.parentId === folderId), '云端中继：文件索引落在本机 data/db.json');

    // 4. 在线文本编辑器保存（经中继）
    const textId = `cloud-tx-${Date.now()}`;
    const txJob = await runOp(cloudPort, textId, 'saveText', { name: '云端笔记.txt', parentId: folderId, content: '通过云端中继写入本机文本文件。' });
    const storedText = await fsp.readFile(path.join(dataDir, 'blobs', textId), 'utf8');
    assert(txJob.status === 'done' && storedText === '通过云端中继写入本机文本文件。', '云端中继：在线文本保存经本机后端落盘');

    // 5. 下载
    const dlJob = await runOp(cloudPort, `cloud-dl-${Date.now()}`, 'download', { id: upId });
    assert(dlJob.status === 'done' && Boolean(dlJob.blobId), '云端中继：下载任务完成并生成结果文件');
    const dlRes = await fetch(`${base(cloudPort)}/api/blobs/${dlJob.blobId}`, { headers: { 'x-netdisk-key': KEY } });
    const dlBuf = Buffer.from(await dlRes.arrayBuffer());
    assert(dlRes.ok && dlBuf.equals(content), '云端中继：从云端取回的下载内容与原文件一致');

    // 6. 重命名 + 回收站（删除 / 还原 / 彻底删除）
    const rnJob = await runOp(cloudPort, `cloud-rn-${Date.now()}`, 'rename', { id: upId, name: '改名后.txt' });
    assert(rnJob.status === 'done' && rnJob.result.item.name === '改名后.txt', '云端中继：重命名生效');

    const delJob = await runOp(cloudPort, `cloud-del-${Date.now()}`, 'delete', { id: upId });
    let dbNow = await readDb(dataDir);
    assert(delJob.status === 'done' && dbNow.files.find((f) => f.id === upId).trashedAt, '云端中继：删除进入本机回收站');
    const restoreJob = await runOp(cloudPort, `cloud-rs-${Date.now()}`, 'restore', { id: upId });
    dbNow = await readDb(dataDir);
    assert(restoreJob.status === 'done' && !dbNow.files.find((f) => f.id === upId).trashedAt, '云端中继：从回收站还原成功');
    await runOp(cloudPort, `cloud-del2-${Date.now()}`, 'delete', { id: upId });
    const purgeJob = await runOp(cloudPort, `cloud-pg-${Date.now()}`, 'purge', { id: upId });
    dbNow = await readDb(dataDir);
    assert(purgeJob.status === 'done' && !dbNow.files.some((f) => f.id === upId), '云端中继：彻底删除生效且本机记录移除');
    assert(!(await exists(path.join(dataDir, 'blobs', upId))), '云端中继：彻底删除后本机文件本体移除');

    // 7. 本机后端状态展示桥接信息
    const localStatus = await fetchJson(`${base(localPort)}/api/status`);
    assert(
      localStatus.mode === 'local' && localStatus.queues.cloud && localStatus.queues.cloud.connected === true,
      '本机后端：状态接口显示已连接云端中继'
    );
    assert(localStatus.store.folders === 1 && localStatus.store.files === 1, '本机后端：统计信息反映剩余文件夹与文本文件');

    // 8. 离线下载经云端中继：前端提交 → 云端队列 → 本机后端执行下载并入库
    const payload = Buffer.from('云端离线下载测试 payload\n'.repeat(40), 'utf8');
    const payloadSrv = await startPayloadServer(payload);
    try {
      const odAdd = await runOp(cloudPort, `cloud-od-${Date.now()}`, 'offlineAdd', { url: 'http://127.0.0.1:18999/file.txt', parentId: null });
      assert(odAdd.status === 'done' && odAdd.result.task.kind === 'http', '云端中继：离线下载任务创建成功');
      const odTask = await pollTask(cloudPort, odAdd.result.task.id, 25000);
      assert(odTask.status === 'done' && Boolean(odTask.fileId), '云端中继：离线下载经本机后端完成');
      const odBytes = await fsp.readFile(path.join(dataDir, 'blobs', odTask.fileId));
      assert(odBytes.equals(payload), '云端中继：离线下载文件落在本机 data/blobs 且内容一致');
    } finally {
      payloadSrv.close();
    }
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
