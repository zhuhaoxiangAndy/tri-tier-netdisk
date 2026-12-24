'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const crypto = require('node:crypto');
const { Readable } = require('node:stream');

const MAX_CONCURRENT = 2;
const MAX_TASKS = 50;
const PERSIST_INTERVAL_MS = 800;
const TERMINAL = new Set(['done', 'failed', 'canceled']);
const ACTIVE = new Set(['queued', 'metadata', 'downloading']);

function dlError(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

function sanitizeName(raw) {
  let name = String(raw == null ? '' : raw)
    .replace(/[\u0000-\u001f\u007f\\/:*?"<>|]/g, '_')
    .replace(/\s+/g, ' ')
    .trim();
  if (!name || name === '.' || name === '..') name = '未命名';
  if (name.length > 160) name = name.slice(0, 160);
  return name;
}

const MIME_MAP = {
  '.txt': 'text/plain; charset=utf-8',
  '.md': 'text/plain; charset=utf-8',
  '.html': 'text/html; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.mp4': 'video/mp4',
  '.mkv': 'video/x-matroska',
  '.mp3': 'audio/mpeg',
  '.flac': 'audio/flac',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.png': 'image/png',
  '.gif': 'image/gif',
  '.pdf': 'application/pdf',
  '.zip': 'application/zip',
  '.iso': 'application/octet-stream',
};

function guessMime(name, fallback) {
  if (fallback && fallback !== 'application/octet-stream') return fallback;
  const ext = path.extname(String(name || '')).toLowerCase();
  return MIME_MAP[ext] || 'application/octet-stream';
}

function isValidMagnet(url) {
  if (!/^magnet:\?/i.test(url)) return false;
  if (/xt=urn:btih:[a-zA-Z0-9]{32,40}/i.test(url)) return true;
  return /xt=urn:btmh:[a-zA-Z0-9]+/i.test(url);
}

// 本机离线下载管理器：任务持久化在 data/downloads.json，下载临时文件在 data/downloads/tmp，
// 完成后通过 store 写入正式数据目录（文件本体 data/blobs，索引 data/db.json）。
// HTTP/HTTPS 直链使用 Node 内置 fetch 流式下载；磁力链接按需加载本地 tools/bt 中的 webtorrent。
class DownloadManager {
  constructor({ store, dir }) {
    this.store = store;
    this.dir = dir;
    this.file = path.join(dir, 'downloads.json');
    this.tmpDir = path.join(dir, 'tmp');
    this.tasks = new Map();
    this.running = new Map();
    this.active = 0;
    this.stopped = false;
    this._persistTimer = null;
    this._persistChain = Promise.resolve();
  }

  async init() {
    await fsp.mkdir(this.tmpDir, { recursive: true });
    try {
      const raw = await fsp.readFile(this.file, 'utf8');
      for (const t of JSON.parse(raw).tasks || []) {
        if (ACTIVE.has(t.status)) {
          // 服务重启：中断的任务重新排队
          t.status = 'queued';
          t.bytes = 0;
          t.total = 0;
          t.speed = 0;
          t.error = null;
        }
        this.tasks.set(t.id, t);
      }
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
    }
    await this._persist();
    this._kick();
  }

  stop() {
    this.stopped = true;
    for (const entry of this.running.values()) {
      try { if (entry.abort) entry.abort.abort(); } catch (err) { /* 忽略 */ }
      try { if (entry.client) entry.client.destroy(); } catch (err) { /* 忽略 */ }
    }
    clearTimeout(this._persistTimer);
  }

  add({ url, parentId, id }) {
    // 同一队列任务重投时返回已有任务，避免重复下载（幂等）
    const taskId = typeof id === 'string' && /^[a-zA-Z0-9-]{8,80}$/.test(id) ? id : crypto.randomUUID();
    if (this.tasks.has(taskId)) return this.view(this.tasks.get(taskId));
    const clean = String(url || '').trim();
    let kind;
    if (/^magnet:\?/i.test(clean)) {
      if (!isValidMagnet(clean)) throw dlError('BAD_URL', '磁力链接格式不正确，应包含 xt=urn:btih:<哈希>');
      kind = 'magnet';
    } else if (/^https?:\/\//i.test(clean)) {
      let parsed;
      try {
        parsed = new URL(clean);
      } catch (err) {
        throw dlError('BAD_URL', '下载链接格式不正确');
      }
      if (!parsed.hostname) throw dlError('BAD_URL', '下载链接缺少主机名');
      kind = 'http';
    } else {
      throw dlError('BAD_URL', '仅支持 HTTP / HTTPS 直链或磁力链接（magnet:?xt=urn:btih:…）');
    }

    this._prune();
    const now = Date.now();
    let name = '磁力下载任务';
    if (kind === 'http') {
      const parsed = new URL(clean);
      const base = decodeURIComponent(path.posix.basename(parsed.pathname || ''));
      name = base && base !== '/' ? sanitizeName(base) : `下载文件-${new Date(now).toISOString().slice(11, 19).replace(/:/g, '')}`;
    }
    const task = {
      id: taskId,
      kind,
      url: clean,
      name,
      parentId: this.store._parentOrNull ? this.store._parentOrNull(parentId || null) : (parentId || null),
      status: 'queued',
      bytes: 0,
      total: 0,
      speed: 0,
      mime: '',
      error: null,
      fileId: null,
      createdAt: now,
      updatedAt: now,
    };
    this.tasks.set(task.id, task);
    this._persist();
    this._kick();
    return this.view(task);
  }

  view(task) {
    const percent = task.total > 0 ? Math.min(100, Math.floor((task.bytes / task.total) * 100)) : (task.status === 'done' ? 100 : 0);
    return {
      id: task.id,
      kind: task.kind,
      url: task.url,
      name: task.name,
      parentId: task.parentId,
      status: task.status,
      bytes: task.bytes,
      total: task.total,
      percent,
      speed: task.speed,
      error: task.error,
      fileId: task.fileId,
      createdAt: task.createdAt,
      updatedAt: task.updatedAt,
    };
  }

  list() {
    return Array.from(this.tasks.values())
      .sort((a, b) => b.createdAt - a.createdAt)
      .map((t) => this.view(t));
  }

  cancel(id) {
    const task = this.tasks.get(id);
    if (!task) throw dlError('NOT_FOUND', '下载任务不存在');
    if (TERMINAL.has(task.status)) return this.view(task);
    task.status = 'canceled';
    task.speed = 0;
    task.updatedAt = Date.now();
    const entry = this.running.get(task.id);
    if (entry) {
      try { if (entry.abort) entry.abort.abort(); } catch (err) { /* 忽略 */ }
      try { if (entry.client) entry.client.destroy(); } catch (err) { /* 忽略 */ }
    }
    fsp.rm(path.join(this.tmpDir, `${task.id}.part`), { force: true }).catch(() => {});
    if (entry && entry.tmpDir) fsp.rm(entry.tmpDir, { recursive: true, force: true }).catch(() => {});
    this._persist();
    return this.view(task);
  }

  remove(id) {
    const task = this.tasks.get(id);
    if (!task) return;
    if (!TERMINAL.has(task.status)) throw dlError('TASK_ACTIVE', '任务进行中，请先取消');
    this.tasks.delete(id);
    this._persist();
  }

  _prune() {
    if (this.tasks.size < MAX_TASKS) return;
    const finished = Array.from(this.tasks.values())
      .filter((t) => TERMINAL.has(t.status))
      .sort((a, b) => a.createdAt - b.createdAt);
    while (this.tasks.size >= MAX_TASKS && finished.length) {
      const old = finished.shift();
      this.tasks.delete(old.id);
    }
  }

  _touch() {
    if (this._persistTimer) return;
    this._persistTimer = setTimeout(() => {
      this._persistTimer = null;
      this._persist().catch(() => {});
    }, PERSIST_INTERVAL_MS);
    if (this._persistTimer.unref) this._persistTimer.unref();
  }

  _persist() {
    this._persistChain = this._persistChain.then(async () => {
      const tmp = `${this.file}.tmp`;
      const tasks = Array.from(this.tasks.values()).map((t) => ({ ...t }));
      await fsp.writeFile(tmp, JSON.stringify({ version: 1, tasks }), 'utf8');
      await fsp.rename(tmp, this.file);
    }).catch((err) => {
      console.error('[downloads] 保存任务失败：', err.message);
    });
    return this._persistChain;
  }

  _kick() {
    if (this.stopped) return;
    while (this.active < MAX_CONCURRENT) {
      const next = Array.from(this.tasks.values())
        .filter((t) => t.status === 'queued')
        .sort((a, b) => a.createdAt - b.createdAt)[0];
      if (!next) return;
      next.status = next.kind === 'magnet' ? 'metadata' : 'downloading';
      next.updatedAt = Date.now();
      this.active += 1;
      this._run(next).catch((err) => {
        console.error('[downloads] 任务执行异常：', err);
      }).finally(() => {
        this.active -= 1;
        this._kick();
      });
    }
  }

  async _run(task) {
    task.error = null;
    task.bytes = 0;
    task.total = 0;
    task.speed = 0;
    this._persist();
    try {
      if (task.kind === 'magnet') await this._runMagnet(task);
      else await this._runHttp(task);
      if (task.status !== 'canceled') {
        task.status = 'done';
        task.speed = 0;
        task.updatedAt = Date.now();
        if (!task.total) task.total = task.bytes;
      }
    } catch (err) {
      if (task.status !== 'canceled') {
        task.status = 'failed';
        task.error = String((err && err.message) || err);
        task.speed = 0;
        task.updatedAt = Date.now();
      }
    } finally {
      this.running.delete(task.id);
      await fsp.rm(path.join(this.tmpDir, `${task.id}.part`), { force: true }).catch(() => {});
      await this._persist();
    }
  }

  async _runHttp(task) {
    const abort = new AbortController();
    this.running.set(task.id, { abort });
    const res = await fetch(task.url, {
      redirect: 'follow',
      signal: abort.signal,
      headers: { 'user-agent': 'TriDrive-OfflineDownload/1.0' },
    });
    if (!res.ok) throw dlError('HTTP_STATUS', `远端返回状态码 ${res.status}`);
    if (!res.body) throw dlError('EMPTY_BODY', '远端未返回内容');
    const len = Number(res.headers.get('content-length') || 0);
    task.total = Number.isFinite(len) && len > 0 ? len : 0;

    let name = task.name;
    const cd = res.headers.get('content-disposition') || '';
    const match = /filename\*=UTF-8''([^;]+)|filename="?([^";]+)"?/i.exec(cd);
    if (match) {
      try {
        const decoded = decodeURIComponent(match[1] || match[2] || '');
        if (decoded) name = sanitizeName(decoded);
      } catch (err) { /* 忽略非 UTF-8 文件名 */ }
    }
    task.name = name;
    task.mime = guessMime(name, String(res.headers.get('content-type') || '').split(';')[0].trim().toLowerCase() === 'application/octet-stream' ? '' : String(res.headers.get('content-type') || '').split(';')[0].trim().toLowerCase());
    task.updatedAt = Date.now();
    await this._persist();

    await fsp.mkdir(this.tmpDir, { recursive: true });
    const tmpFile = path.join(this.tmpDir, `${task.id}.part`);
    const out = fs.createWriteStream(tmpFile);
    let lastT = Date.now();
    let lastB = 0;

    await new Promise((resolve, reject) => {
      const stream = Readable.fromWeb(res.body);
      stream.on('data', (chunk) => {
        task.bytes += chunk.length;
        const now = Date.now();
        if (now - lastT >= 700) {
          task.speed = Math.round(((task.bytes - lastB) * 1000) / (now - lastT));
          lastT = now;
          lastB = task.bytes;
          this._touch();
        }
      });
      stream.on('error', reject);
      out.on('error', reject);
      out.on('finish', resolve);
      stream.pipe(out);
    });

    if (task.status === 'canceled') {
      await fsp.rm(tmpFile, { force: true }).catch(() => {});
      return;
    }
    await this.store.putFileFromPath(task.id, tmpFile, { name, mime: task.mime, parentId: task.parentId });
    task.fileId = task.id;
  }

  // webtorrent 为 ESM 模块，需使用动态 import 加载
  async _loadWebTorrent() {
    const { pathToFileURL } = require('node:url');
    const candidates = [];
    if (process.env.NETDISK_WEBTORRENT_PATH) candidates.push(process.env.NETDISK_WEBTORRENT_PATH);
    candidates.push(path.join(__dirname, '..', 'tools', 'bt', 'node_modules', 'webtorrent'));
    for (const candidate of candidates) {
      try {
        const entry = require.resolve(candidate);
        const mod = await import(pathToFileURL(entry).href);
        return mod.default || mod;
      } catch (err) { /* 尝试下一个位置 */ }
    }
    return null;
  }

  async _runMagnet(task) {
    const WebTorrent = await this._loadWebTorrent();
    if (!WebTorrent) {
      throw dlError('NO_WEBTORRENT', '磁力下载组件未安装：请在项目根目录执行 npm install --prefix tools/bt webtorrent@1.9.7 --ignore-scripts 后重试');
    }
    const tmpDir = path.join(this.tmpDir, `bt-${task.id}`);
    await fsp.mkdir(tmpDir, { recursive: true });
    const client = new WebTorrent({ maxConns: 80 });
    // 客户端级错误（DHT/网络等）只记录日志，不能让未监听的 error 事件使进程退出
    client.on('error', (err) => {
      console.error('[downloads] 磁力客户端错误：', (err && err.message) || err);
    });
    this.running.set(task.id, { client, tmpDir });

    try {
      const torrent = await new Promise((resolve, reject) => {
        const t = client.add(task.url, { path: tmpDir });
        const timeout = setTimeout(() => {
          cleanup();
          reject(new Error('获取磁力元数据超时（60 秒），请检查链接、网络或资源做种情况'));
        }, 60000);
        const guard = setInterval(() => {
          if (task.status === 'canceled') {
            cleanup();
            resolve(null);
          }
        }, 300);
        function cleanup() {
          clearTimeout(timeout);
          clearInterval(guard);
        }
        t.on('metadata', () => { cleanup(); resolve(t); });
        t.on('error', (err) => { cleanup(); reject(new Error(`磁力任务失败：${err.message || err}`)); });
      });
      if (!torrent || task.status === 'canceled') return;

      task.status = 'downloading';
      task.name = sanitizeName(torrent.name || task.name);
      task.total = Number(torrent.length) || 0;
      task.updatedAt = Date.now();
      await this._persist();

      let lastT = Date.now();
      let lastB = 0;
      await new Promise((resolve, reject) => {
        const tick = setInterval(() => {
          task.bytes = Number(torrent.downloaded) || 0;
          const now = Date.now();
          if (now - lastT >= 700) {
            task.speed = Math.round(((task.bytes - lastB) * 1000) / (now - lastT));
            lastT = now;
            lastB = task.bytes;
            this._touch();
          }
          if (task.status === 'canceled') {
            clearInterval(tick);
            resolve();
          }
        }, 300);
        torrent.on('done', () => {
          clearInterval(tick);
          resolve();
        });
        torrent.on('error', (err) => {
          clearInterval(tick);
          reject(new Error(`磁力下载失败：${err.message || err}`));
        });
      });
      if (task.status === 'canceled') return;

      task.bytes = Number(torrent.downloaded) || task.total;
      const files = torrent.files || [];
      if (!files.length) throw new Error('磁力资源中没有可下载的文件');

      if (files.length === 1) {
        const f = files[0];
        const srcPath = path.join(tmpDir, f.path);
        const finalName = sanitizeName(f.name || torrent.name || task.name);
        await this.store.putFileFromPath(task.id, srcPath, {
          name: finalName,
          mime: guessMime(finalName, ''),
          parentId: task.parentId,
        });
        task.name = finalName;
        task.fileId = task.id;
      } else {
        const folderName = sanitizeName(torrent.name || '磁力文件夹');
        const folderId = `btf-${task.id}`;
        await this.store.mkdir(folderId, folderName, task.parentId);
        let index = 0;
        for (const f of files) {
          index += 1;
          const rel = String(f.path || f.name || `file-${index}`);
          const srcPath = path.join(tmpDir, rel);
          const finalName = sanitizeName(path.basename(rel));
          const fileId = `bt-${task.id}-${index}`;
          await this.store.putFileFromPath(fileId, srcPath, {
            name: finalName,
            mime: guessMime(finalName, ''),
            parentId: folderId,
          });
        }
        task.name = folderName;
        task.fileId = folderId;
      }
    } finally {
      try { await client.destroy(); } catch (err) { /* 忽略 */ }
      await fsp.rm(tmpDir, { recursive: true, force: true }).catch(() => {});
      this.running.delete(task.id);
    }
  }
}

module.exports = { DownloadManager };
