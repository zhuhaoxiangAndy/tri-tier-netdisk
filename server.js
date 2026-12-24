'use strict';

const http = require('node:http');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const os = require('node:os');

const { LocalStore } = require('./lib/store');
const { LocalQueue } = require('./lib/local-queue');
const { CloudRelay } = require('./lib/cloud-relay');
const { CloudBridge } = require('./lib/bridge');
const { DownloadManager } = require('./lib/downloads');

const MODE = String(process.env.NETDISK_MODE || 'local').toLowerCase() === 'cloud' ? 'cloud' : 'local';
const PORT = Number(process.env.PORT) || (MODE === 'cloud' ? 8000 : 8787);
const HOST = '0.0.0.0';
let ACCESS_KEY = process.env.NETDISK_CLOUD_KEY || process.env.NETDISK_TOKEN || '';
const PUBLIC_DIR = path.join(__dirname, 'public');
const LOCAL_CONFIG_FILE = path.join(__dirname, 'local.config.json');
const VALID_OPS = new Set(['list', 'upload', 'download', 'rename', 'delete', 'mkdir', 'move', 'saveText', 'restore', 'purge', 'emptyTrash', 'offlineAdd', 'offlineTasks', 'offlineCancel', 'offlineRemove']);
const OP_ID_RE = /^[a-zA-Z0-9-]{8,80}$/;
const MAX_JSON_BODY = 2 * 1024 * 1024;

const MIME_BY_EXT = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

let store = null;
let queue = null;
let relay = null;
let bridge = null;

function nowIso() {
  return new Date().toISOString();
}

function httpError(status, code, message) {
  const err = new Error(message);
  err.status = status;
  err.code = code;
  return err;
}

function setCors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'content-type, x-netdisk-key, x-op, x-op-id, x-file-name, x-file-type, x-parent-id');
  res.setHeader('Access-Control-Expose-Headers', 'content-length, content-disposition');
}

function sendJson(res, status, body) {
  const text = JSON.stringify(body);
  setCors(res);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
    'content-length': Buffer.byteLength(text),
  });
  res.end(text);
}

function sendError(res, status, code, message) {
  sendJson(res, status, { ok: false, error: { code, message } });
}

function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > limit) {
        reject(httpError(413, 'BODY_TOO_LARGE', '请求内容过大'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', (err) => reject(err));
  });
}

// 把请求体流式写入磁盘，超限立即终止并清理
function streamToFile(req, filePath, maxBytes) {
  return new Promise((resolve, reject) => {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    const out = fs.createWriteStream(filePath);
    let size = 0;
    let settled = false;
    const fail = (status, code, message) => {
      if (settled) return;
      settled = true;
      req.unpipe(out);
      out.destroy();
      fsp.rm(filePath, { force: true }).catch(() => {});
      reject(httpError(status, code, message));
      req.resume();
    };
    req.on('data', (chunk) => {
      size += chunk.length;
      if (maxBytes && size > maxBytes) {
        fail(413, 'FILE_TOO_LARGE', `文件超过云端中继上限（${Math.floor(maxBytes / 1024 / 1024)} MB），大文件请在本机直连模式下上传`);
      }
    });
    req.on('aborted', () => fail(400, 'ABORTED', '上传被中断'));
    req.on('error', (err) => fail(400, 'UPLOAD_ERROR', '读取上传数据失败：' + err.message));
    out.on('error', (err) => fail(500, 'IO_ERROR', '写入文件失败：' + err.message));
    out.on('finish', () => {
      if (settled) return;
      settled = true;
      resolve(size);
    });
    req.pipe(out);
  });
}

function decodeHeader(value) {
  if (!value) return '';
  try {
    return decodeURIComponent(String(value));
  } catch (err) {
    return String(value);
  }
}

function authorized(req) {
  if (!ACCESS_KEY) return true;
  return req.headers['x-netdisk-key'] === ACCESS_KEY;
}

function contentDisposition(name) {
  const fallback = String(name || 'file').replace(/[^\x20-\x7e]/g, '_').replace(/"/g, "'");
  return `attachment; filename="${fallback}"; filename*=UTF-8''${encodeURIComponent(name || 'file')}`;
}

function streamFile(res, filePath, { mime, name, size }) {
  return new Promise((resolve, reject) => {
    const stream = fs.createReadStream(filePath);
    stream.on('error', (err) => reject(err));
    stream.on('open', () => {
      const headers = {
        'content-type': mime || 'application/octet-stream',
        'cache-control': 'no-store',
      };
      if (typeof size === 'number') headers['content-length'] = size;
      if (name) headers['content-disposition'] = contentDisposition(name);
      setCors(res);
      res.writeHead(200, headers);
      stream.pipe(res);
      stream.on('end', resolve);
    });
    res.on('close', () => stream.destroy());
  });
}

async function handleStatic(req, res, pathname) {
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    sendError(res, 405, 'METHOD_NOT_ALLOWED', '不支持的请求方法');
    return;
  }
  let rel = pathname === '/' ? '/index.html' : pathname;
  rel = decodeURIComponent(rel);
  const filePath = path.normalize(path.join(PUBLIC_DIR, rel));
  if (!filePath.startsWith(PUBLIC_DIR + path.sep) && filePath !== PUBLIC_DIR) {
    sendError(res, 403, 'FORBIDDEN', '非法路径');
    return;
  }
  let stat;
  try {
    stat = await fsp.stat(filePath);
  } catch (err) {
    sendError(res, 404, 'NOT_FOUND', '页面不存在');
    return;
  }
  if (!stat.isFile()) {
    sendError(res, 404, 'NOT_FOUND', '页面不存在');
    return;
  }
  const mime = MIME_BY_EXT[path.extname(filePath).toLowerCase()] || 'application/octet-stream';
  setCors(res);
  res.writeHead(200, {
    'content-type': mime,
    'content-length': stat.size,
    'cache-control': rel === '/index.html' ? 'no-store' : 'no-cache',
  });
  if (req.method === 'HEAD') {
    res.end();
    return;
  }
  fs.createReadStream(filePath).pipe(res);
}

async function handleApi(req, res, url) {
  const pathname = url.pathname;
  const method = req.method || 'GET';

  // 健康检查：无需口令，用于前端判断是否需要输入访问口令
  if (pathname === '/api/health' && method === 'GET') {
    sendJson(res, 200, {
      ok: true,
      mode: MODE,
      authRequired: Boolean(ACCESS_KEY),
      time: nowIso(),
    });
    return;
  }

  if (!authorized(req)) {
    sendError(res, 401, 'UNAUTHORIZED', '需要访问口令');
    return;
  }

  // ---------- 前端通用接口（本机模式与云端模式一致） ----------
  if (pathname === '/api/status' && method === 'GET') {
    if (MODE === 'cloud') {
      sendJson(res, 200, {
        ok: true,
        mode: 'cloud',
        queues: relay.status(),
        authRequired: Boolean(ACCESS_KEY),
      });
    } else {
      sendJson(res, 200, {
        ok: true,
        mode: 'local',
        queues: {
          local: queue.counts(),
          cloud: bridge ? bridge.status() : null,
        },
        store: store.stats(),
        cloudConfigured: Boolean(bridge),
        authRequired: Boolean(ACCESS_KEY),
      });
    }
    return;
  }

  if (pathname === '/api/ops' && method === 'POST') {
    const opId = String(req.headers['x-op-id'] || '');
    const op = String(req.headers['x-op'] || '');
    if (!OP_ID_RE.test(opId) || !VALID_OPS.has(op)) {
      req.resume();
      sendError(res, 400, 'BAD_OP', '缺少或非法的操作标识');
      return;
    }

    if (op === 'upload') {
      const name = decodeHeader(req.headers['x-file-name']) || '未命名文件';
      const mime = decodeHeader(req.headers['x-file-type']) || 'application/octet-stream';
      const rawParent = String(req.headers['x-parent-id'] || '');
      const parentId = OP_ID_RE.test(rawParent) ? rawParent : null;
      if (MODE === 'local') {
        const existing = queue.view(opId);
        if (existing) {
          req.resume();
          sendJson(res, 200, { ok: true, job: { id: opId, status: existing.status } });
          return;
        }
        const inputFile = path.join(store.incomingDir, `${opId}.upload`);
        const size = await streamToFile(req, inputFile, 0);
        queue.enqueue({ id: opId, op, payload: { name, mime, size, parentId }, inputFile });
      } else {
        if (relay.has(opId)) {
          req.resume();
          sendJson(res, 200, { ok: true, job: { id: opId, status: relay.view(opId).status } });
          return;
        }
        const inputFile = relay.inputBlobPath(opId);
        const size = await streamToFile(req, inputFile, relay.maxUploadBytes);
        relay.registerJob({ id: opId, op, payload: { name, mime, size, parentId }, hasInput: true });
      }
      sendJson(res, 200, { ok: true, job: { id: opId, status: 'pending' } });
      return;
    }

    // 非上传操作：JSON 负载
    const raw = await readBody(req, MAX_JSON_BODY);
    let payload = {};
    if (raw.length) {
      try {
        payload = JSON.parse(raw.toString('utf8'));
      } catch (err) {
        sendError(res, 400, 'BAD_JSON', '请求内容不是合法的 JSON');
        return;
      }
      if (!payload || typeof payload !== 'object' || Array.isArray(payload)) payload = {};
    }
    if (MODE === 'local') {
      const existing = queue.view(opId);
      if (!existing) queue.enqueue({ id: opId, op, payload });
      sendJson(res, 200, { ok: true, job: { id: opId, status: existing ? existing.status : 'pending' } });
    } else {
      const existing = relay.view(opId);
      if (!existing) relay.registerJob({ id: opId, op, payload, hasInput: false });
      sendJson(res, 200, { ok: true, job: { id: opId, status: existing ? existing.status : 'pending' } });
    }
    return;
  }

  if (pathname.startsWith('/api/ops/') && method === 'GET') {
    const id = decodeURIComponent(pathname.slice('/api/ops/'.length));
    const job = MODE === 'local' ? queue.view(id) : relay.view(id);
    if (!job) {
      sendError(res, 404, 'NOT_FOUND', '任务不存在或已过期');
      return;
    }
    sendJson(res, 200, { ok: true, job });
    return;
  }

  if (pathname.startsWith('/api/blobs/') && method === 'GET') {
    const id = decodeURIComponent(pathname.slice('/api/blobs/'.length));
    if (!/^[a-zA-Z0-9-]{8,80}$/.test(id)) {
      sendError(res, 400, 'BAD_ID', '非法的文件标识');
      return;
    }
    if (MODE === 'local') {
      const file = store.get(id);
      if (!file || file.trashedAt) {
        sendError(res, 404, 'NOT_FOUND', '文件不存在或已被删除');
        return;
      }
      await streamFile(res, store.blobPath(id), { mime: file.mime, name: file.name, size: file.size });
    } else {
      const job = relay.jobs.get(id);
      if (!job || !job.hasOutput) {
        sendError(res, 404, 'NOT_FOUND', '下载内容不存在或已过期');
        return;
      }
      const fileMeta = (job.result && job.result.file) || {};
      let stat = null;
      try {
        stat = await fsp.stat(relay.outputBlobPath(id));
      } catch (err) {
        stat = null;
      }
      if (!stat) {
        sendError(res, 404, 'NOT_FOUND', '下载内容不存在或已过期');
        return;
      }
      await streamFile(res, relay.outputBlobPath(id), {
        mime: fileMeta.mime || 'application/octet-stream',
        name: fileMeta.name || 'download',
        size: stat.size,
      });
    }
    return;
  }

  // ---------- 云端中继专用接口：供本机后端桥接代理领取任务 ----------
  if (MODE === 'cloud') {
    if (pathname === '/api/agent/pull' && method === 'GET') {
      const waitSec = Math.min(25, Math.max(0, Number(url.searchParams.get('wait') || 0)));
      const job = await relay.pull(waitSec * 1000);
      if (!job) {
        setCors(res);
        res.writeHead(204);
        res.end();
        return;
      }
      sendJson(res, 200, { ok: true, job });
      return;
    }

    if (pathname.startsWith('/api/agent/input/') && method === 'GET') {
      const id = decodeURIComponent(pathname.slice('/api/agent/input/'.length));
      const job = relay.jobs.get(id);
      if (!job || !job.hasInput) {
        sendError(res, 404, 'NOT_FOUND', '没有待领取的上传数据');
        return;
      }
      let stat = null;
      try {
        stat = await fsp.stat(relay.inputBlobPath(id));
      } catch (err) {
        stat = null;
      }
      if (!stat) {
        sendError(res, 404, 'NOT_FOUND', '上传数据不存在或已过期');
        return;
      }
      await streamFile(res, relay.inputBlobPath(id), { mime: 'application/octet-stream', size: stat.size });
      return;
    }

    if (pathname.startsWith('/api/agent/output/') && method === 'POST') {
      const id = decodeURIComponent(pathname.slice('/api/agent/output/'.length));
      if (!relay.has(id)) {
        req.resume();
        sendError(res, 404, 'NOT_FOUND', '任务不存在或已过期');
        return;
      }
      await streamToFile(req, relay.outputBlobPath(id), relay.maxUploadBytes);
      relay.markOutput(id);
      sendJson(res, 200, { ok: true });
      return;
    }

    if (pathname.startsWith('/api/agent/complete/') && method === 'POST') {
      const id = decodeURIComponent(pathname.slice('/api/agent/complete/'.length));
      const raw = await readBody(req, MAX_JSON_BODY);
      let body = {};
      try {
        body = raw.length ? JSON.parse(raw.toString('utf8')) : {};
      } catch (err) {
        sendError(res, 400, 'BAD_JSON', '请求内容不是合法的 JSON');
        return;
      }
      relay.complete(id, body);
      sendJson(res, 200, { ok: true });
      return;
    }
  }

  sendError(res, 404, 'NOT_FOUND', '接口不存在');
}

async function handle(req, res) {
  if (req.method === 'OPTIONS') {
    setCors(res);
    res.writeHead(204);
    res.end();
    return;
  }
  const url = new URL(req.url || '/', 'http://localhost');
  const pathname = url.pathname;
  if (pathname === '/api' || pathname.startsWith('/api/')) {
    try {
      await handleApi(req, res, url);
    } catch (err) {
      if (res.headersSent) {
        res.destroy();
        return;
      }
      const status = err.status || 500;
      if (status >= 500) console.error('[netdisk] 接口异常：', err);
      sendError(res, status, err.code || 'INTERNAL_ERROR', err.message || '服务内部错误');
    }
    return;
  }
  await handleStatic(req, res, pathname);
}

// 本机私有配置（local.config.json，不入库）：存放云端中继地址与访问口令。
// 环境变量优先；环境变量缺失时读取该文件，便于以系统级进程直接启动本机后端。
async function loadLocalConfig() {
  try {
    const raw = await fsp.readFile(LOCAL_CONFIG_FILE, 'utf8');
    const cfg = JSON.parse(raw);
    return cfg && typeof cfg === 'object' ? cfg : {};
  } catch (err) {
    return {};
  }
}

async function main() {
  if (MODE === 'cloud') {
    relay = new CloudRelay({ dir: path.join(os.tmpdir(), 'netdisk-relay') });
    await relay.init();
  } else {
    let cloudUrl = String(process.env.NETDISK_CLOUD_URL || '').trim();
    if (!ACCESS_KEY || !cloudUrl) {
      const localCfg = await loadLocalConfig();
      if (!ACCESS_KEY && localCfg.key) ACCESS_KEY = String(localCfg.key);
      if (!cloudUrl && localCfg.cloudUrl) cloudUrl = String(localCfg.cloudUrl).trim();
    }
    const dataDir = process.env.NETDISK_DATA_DIR || path.join(__dirname, 'data');
    store = new LocalStore(dataDir);
    await store.init();
    queue = new LocalQueue({ file: path.join(dataDir, 'queue.json'), store });
    await queue.init();
    store.downloads = new DownloadManager({ store, dir: path.join(dataDir, 'downloads') });
    await store.downloads.init();
    if (cloudUrl) {
      bridge = new CloudBridge({ cloudUrl, key: ACCESS_KEY, store });
      bridge.start();
    }
  }

  const server = http.createServer((req, res) => {
    handle(req, res).catch((err) => {
      console.error('[netdisk] 请求处理失败：', err);
      if (!res.headersSent) sendError(res, 500, 'INTERNAL_ERROR', '服务内部错误');
      else res.destroy();
    });
  });

  server.on('error', (err) => {
    console.error('[netdisk] 启动失败：', err.message);
    process.exit(1);
  });

  server.listen(PORT, HOST, () => {
    console.log(`[netdisk] mode=${MODE} listening on http://${HOST}:${PORT}`);
    if (MODE === 'local') {
      console.log(`[netdisk] data dir: ${store.dir}`);
      console.log(`[netdisk] cloud bridge: ${bridge ? bridge.cloudUrl : 'disabled (local only)'}`);
      console.log(`[netdisk] access key: ${ACCESS_KEY ? 'enabled' : 'disabled'}`);
    }
  });

  const shutdown = () => {
    if (store && store.downloads) store.downloads.stop();
    if (bridge) bridge.stop();
    if (relay) relay.stop();
    server.close(() => process.exit(0));
    setTimeout(() => process.exit(0), 1500).unref();
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

main().catch((err) => {
  console.error('[netdisk] 启动失败：', err);
  process.exit(1);
});
