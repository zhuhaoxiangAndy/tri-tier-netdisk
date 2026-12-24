'use strict';

/* ============================================================
 * TriDrive 前端
 * 第一级队列：浏览器 IndexedDB。所有操作先写入本地队列，
 * 再依次提交到服务端（本机直连后端或云端中继），断网自动重试。
 * ============================================================ */

const $ = (sel) => document.querySelector(sel);
const els = {};

const state = {
  key: localStorage.getItem('netdisk.key') || '',
  health: null,
  serverStatus: null,
  serverOnline: false,
  unlocked: false,
  files: [],
  search: '',
  pendingUploads: new Map(), // opId -> { name, size }
  frontendPending: 0,
  renameTarget: null,
  deleteTarget: null,
};

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function el(tag, props = {}, children = []) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === 'class') node.className = v;
    else if (k === 'text') node.textContent = v;
    else if (k === 'html') node.innerHTML = v;
    else if (k.startsWith('on') && typeof v === 'function') node.addEventListener(k.slice(2).toLowerCase(), v);
    else if (v !== null && v !== undefined && v !== false) node.setAttribute(k, v === true ? '' : v);
  }
  for (const child of [].concat(children)) {
    if (child === null || child === undefined) continue;
    node.appendChild(typeof child === 'string' ? document.createTextNode(child) : child);
  }
  return node;
}

function formatBytes(n) {
  n = Number(n) || 0;
  if (n < 1024) return `${n} B`;
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} KB`;
  if (n < 1024 ** 3) return `${(n / 1024 ** 2).toFixed(2)} MB`;
  return `${(n / 1024 ** 3).toFixed(2)} GB`;
}

function formatTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '—';
  const pad = (x) => String(x).padStart(2, '0');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function timeAgo(ts) {
  if (!ts) return '—';
  const diff = Math.max(0, Date.now() - ts);
  if (diff < 5000) return '刚刚';
  if (diff < 60000) return `${Math.floor(diff / 1000)} 秒前`;
  if (diff < 3600000) return `${Math.floor(diff / 60000)} 分钟前`;
  return `${Math.floor(diff / 3600000)} 小时前`;
}

function toast(message, kind = 'info') {
  const node = el('div', { class: `toast ${kind}`, text: message });
  els.toasts.appendChild(node);
  setTimeout(() => {
    node.classList.add('leaving');
    setTimeout(() => node.remove(), 300);
  }, 3400);
}

/* ---------------- 网络请求 ---------------- */

async function api(path, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (state.key) headers['x-netdisk-key'] = state.key;
  let res;
  try {
    res = await fetch(path, { method: opts.method || 'GET', headers, body: opts.body });
  } catch (err) {
    const e = new Error('网络不可达');
    e.code = 'NETWORK';
    throw e;
  }
  if (res.status === 401) {
    const e = new Error('需要访问口令');
    e.code = 'AUTH';
    e.status = 401;
    throw e;
  }
  return res;
}

async function readError(res) {
  let message = `请求失败（${res.status}）`;
  let code = `HTTP_${res.status}`;
  try {
    const data = await res.json();
    if (data && data.error) {
      message = data.error.message || message;
      code = data.error.code || code;
    }
  } catch (err) { /* 忽略非 JSON 响应 */ }
  const e = new Error(message);
  e.code = code;
  e.status = res.status;
  return e;
}

/* ---------------- 前端队列（IndexedDB） ---------------- */

const IDB_NAME = 'netdisk-frontend-queue';
const IDB_STORE = 'ops';
let dbPromise = null;

function openDb() {
  if (!dbPromise) {
    dbPromise = new Promise((resolve, reject) => {
      const req = indexedDB.open(IDB_NAME, 1);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains(IDB_STORE)) {
          db.createObjectStore(IDB_STORE, { keyPath: 'opId' });
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error);
    });
  }
  return dbPromise;
}

function idbTx(mode, fn) {
  return openDb().then((db) => new Promise((resolve, reject) => {
    const t = db.transaction(IDB_STORE, mode);
    const store = t.objectStore(IDB_STORE);
    let result;
    fn(store, (val) => { result = val; });
    t.oncomplete = () => resolve(result);
    t.onerror = () => reject(t.error);
    t.onabort = () => reject(t.error);
  }));
}

const idbPut = (rec) => idbTx('readwrite', (s) => { s.put(rec); });
const idbDelete = (opId) => idbTx('readwrite', (s) => { s.delete(opId); });
const idbAll = () => idbTx('readonly', (s, set) => {
  const req = s.getAll();
  req.onsuccess = () => set(req.result || []);
});
const idbCount = () => idbTx('readonly', (s, set) => {
  const req = s.count();
  req.onsuccess = () => set(req.result || 0);
});

function genOpId() {
  if (window.crypto && crypto.randomUUID) return crypto.randomUUID();
  return `${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

let flushing = false;
let flushTimer = null;
let backoffMs = 1500;
let listTimer = null;

function scheduleFlush(delay = 0) {
  clearTimeout(flushTimer);
  flushTimer = setTimeout(() => {
    flush().catch((err) => console.error('[queue] flush error', err));
  }, delay);
}

async function refreshFrontendCount() {
  try {
    state.frontendPending = await idbCount();
  } catch (err) {
    state.frontendPending = 0;
  }
  renderQueue();
}

async function submitOp(op, payload = {}, blob = null) {
  const opId = genOpId();
  const rec = { opId, op, payload, blob, createdAt: Date.now(), attempts: 0 };
  await idbPut(rec);
  await refreshFrontendCount();
  scheduleFlush(0);
  return opId;
}

async function flush() {
  if (flushing || !state.unlocked) return;
  flushing = true;
  try {
    const all = (await idbAll()).sort((a, b) => a.createdAt - b.createdAt);
    for (const rec of all) {
      const outcome = await processRecord(rec);
      if (outcome === 'retry') {
        scheduleFlush(backoffMs);
        backoffMs = Math.min(15000, Math.round(backoffMs * 1.6));
        return;
      }
      if (outcome === 'auth') return;
      backoffMs = 1500;
      await refreshFrontendCount();
      await pollStatus();
    }
  } finally {
    flushing = false;
  }
  await refreshFrontendCount();
  const remain = await idbCount().catch(() => 0);
  if (remain > 0 && state.unlocked) scheduleFlush(200);
}

async function processRecord(rec) {
  try {
    await ensureServerJob(rec);
    const job = await waitJob(rec);
    if (job.status === 'done') {
      await onOpDone(rec, job);
    } else {
      await onOpFailed(rec, job.error || { message: '操作失败' });
    }
    await idbDelete(rec.opId);
    return 'ok';
  } catch (err) {
    if (err && err.code === 'NETWORK') {
      rec.attempts = (rec.attempts || 0) + 1;
      await idbPut(rec).catch(() => {});
      return 'retry';
    }
    if (err && err.code === 'AUTH') {
      requireUnlock('登录已失效，请重新输入访问口令');
      return 'auth';
    }
    await idbDelete(rec.opId).catch(() => {});
    state.pendingUploads.delete(rec.opId);
    renderFiles();
    toast(err && err.message ? err.message : '操作失败', 'error');
    return 'ok';
  }
}

async function ensureServerJob(rec) {
  const headers = { 'x-op': rec.op, 'x-op-id': rec.opId };
  let body = null;
  if (rec.op === 'upload') {
    if (!rec.blob) {
      const e = new Error('上传队列中缺少文件内容');
      e.code = 'EMPTY_FILE';
      throw e;
    }
    headers['content-type'] = 'application/octet-stream';
    headers['x-file-name'] = encodeURIComponent(rec.payload.name || '未命名文件');
    headers['x-file-type'] = encodeURIComponent(rec.payload.mime || 'application/octet-stream');
    body = rec.blob;
  } else {
    headers['content-type'] = 'application/json';
    body = JSON.stringify(rec.payload || {});
  }
  const res = await api('/api/ops', { method: 'POST', headers, body });
  if (!res.ok) throw await readError(res);
  return res.json();
}

async function waitJob(rec) {
  let delay = 300;
  for (;;) {
    await sleep(delay);
    const res = await api(`/api/ops/${encodeURIComponent(rec.opId)}`);
    if (res.status === 404) {
      const e = new Error('队列任务不存在或已过期，请重试');
      e.code = 'NOT_FOUND';
      throw e;
    }
    if (!res.ok) throw await readError(res);
    const data = await res.json();
    const job = data.job;
    if (job.status === 'done' || job.status === 'failed') return job;
    delay = Math.min(1500, delay + 250);
  }
}

async function onOpDone(rec, job) {
  const result = job.result || {};
  switch (rec.op) {
    case 'list':
      state.files = Array.isArray(result.files) ? result.files : [];
      renderFiles();
      break;

    case 'upload':
      state.pendingUploads.delete(rec.opId);
      renderFiles();
      toast(`已上传：${result.file ? result.file.name : rec.payload.name}`, 'ok');
      requestList();
      break;

    case 'download': {
      const file = result.file || {};
      const blobId = job.blobId || file.id;
      const res = await api(`/api/blobs/${encodeURIComponent(blobId)}`);
      if (!res.ok) throw await readError(res);
      const blob = await res.blob();
      triggerDownload(blob, file.name || rec.payload.name || 'download');
      toast(`下载已开始：${file.name || '文件'}`, 'ok');
      break;
    }

    case 'rename':
      toast('已重命名', 'ok');
      requestList();
      break;

    case 'delete':
      toast('已删除', 'ok');
      requestList();
      break;

    default:
      break;
  }
}

async function onOpFailed(rec, error) {
  state.pendingUploads.delete(rec.opId);
  renderFiles();
  toast(`操作失败：${(error && error.message) || '未知错误'}`, 'error');
  if (rec.op !== 'list') requestList();
}

function triggerDownload(blob, name) {
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name || 'download';
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 60000);
}

function requestList() {
  clearTimeout(listTimer);
  listTimer = setTimeout(() => {
    submitOp('list').catch(() => {});
  }, 120);
}

async function restorePending() {
  try {
    const all = await idbAll();
    for (const rec of all) {
      if (rec.op === 'upload') {
        const size = (rec.payload && rec.payload.size) || (rec.blob && rec.blob.size) || 0;
        state.pendingUploads.set(rec.opId, { name: (rec.payload && rec.payload.name) || '未命名文件', size });
      }
    }
  } catch (err) {
    console.warn('恢复前端队列失败', err);
  }
  await refreshFrontendCount();
}

/* ---------------- 业务操作 ---------------- */

async function handleUpload(fileList) {
  const files = Array.from(fileList || []);
  if (!files.length) return;
  for (const file of files) {
    const opId = genOpId();
    const rec = {
      opId,
      op: 'upload',
      payload: { name: file.name, size: file.size, mime: file.type || 'application/octet-stream' },
      blob: file,
      createdAt: Date.now(),
      attempts: 0,
    };
    await idbPut(rec);
    state.pendingUploads.set(opId, { name: file.name, size: file.size });
  }
  await refreshFrontendCount();
  renderFiles();
  toast(`已进入前端上传队列：${files.length} 个文件`, 'info');
  scheduleFlush(0);
}

async function queueDownload(file) {
  await submitOp('download', { id: file.id });
  toast(`已加入下载队列：${file.name}`, 'info');
}

async function queueDelete(file) {
  await submitOp('delete', { id: file.id });
}

async function queueRename(file, name) {
  await submitOp('rename', { id: file.id, name });
}

/* ---------------- 状态轮询 ---------------- */

let statusTimer = null;

async function pollStatus() {
  if (!state.unlocked) return;
  try {
    const res = await api('/api/status');
    if (res.ok) {
      state.serverStatus = await res.json();
      state.serverOnline = true;
    } else {
      state.serverOnline = false;
    }
  } catch (err) {
    if (err.code === 'AUTH') {
      requireUnlock('访问口令已失效，请重新输入');
      return;
    }
    state.serverOnline = false;
  }
  renderQueue();
  renderModeChip();
}

function startStatusPolling() {
  clearInterval(statusTimer);
  statusTimer = setInterval(pollStatus, 3000);
}

/* ---------------- 渲染：文件列表 ---------------- */

const TYPE_RULES = [
  { re: /\.(png|jpe?g|gif|webp|bmp|svg|ico|heic)$/i, label: 'IMG', cls: 't-img' },
  { re: /\.(mp4|mov|mkv|avi|webm|flv|wmv)$/i, label: 'VID', cls: 't-vid' },
  { re: /\.(mp3|wav|flac|aac|ogg|m4a)$/i, label: 'AUD', cls: 't-aud' },
  { re: /\.pdf$/i, label: 'PDF', cls: 't-pdf' },
  { re: /\.(docx?|xlsx?|pptx?|txt|md|csv)$/i, label: 'DOC', cls: 't-doc' },
  { re: /\.(zip|rar|7z|tar|gz|bz2)$/i, label: 'ZIP', cls: 't-zip' },
  { re: /\.(js|ts|json|html?|css|py|go|rs|c|cpp|java|sh)$/i, label: 'CODE', cls: 't-code' },
];

function typeOf(name) {
  for (const rule of TYPE_RULES) if (rule.re.test(name)) return rule;
  return { label: 'FILE', cls: 't-file' };
}

function renderFiles() {
  const box = els.fileList;
  box.textContent = '';
  const pending = Array.from(state.pendingUploads.entries());
  const keyword = state.search.trim().toLowerCase();
  const files = state.files.filter((f) => !keyword || String(f.name).toLowerCase().includes(keyword));

  els.fileSummary.textContent = `${state.files.length} 个文件${keyword ? ` · 匹配 ${files.length} 个` : ''}`;

  for (const [, p] of pending) {
    box.appendChild(el('div', { class: 'file-row pending' }, [
      el('div', { class: 'file-main' }, [
        el('span', { class: 'file-badge t-up', text: 'UP' }),
        el('div', { class: 'file-text' }, [
          el('div', { class: 'file-name', text: p.name, title: p.name }),
          el('div', { class: 'file-sub', text: `${formatBytes(p.size)} · 已进入上传队列，等待处理…` }),
        ]),
      ]),
      el('div', { class: 'file-actions' }, [el('span', { class: 'spinner' })]),
    ]));
  }

  if (!files.length && !pending.length) {
    box.appendChild(el('div', { class: 'empty' }, [
      el('div', {
        class: 'empty-icon',
        html: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"><path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2Z"/><path d="M3 11h18"/></svg>',
      }),
      el('strong', { text: keyword ? '没有匹配的文件' : '网盘还是空的' }),
      el('span', { text: keyword ? '换个关键词试试' : '上传第一个文件，数据会保存到你本机的 data/ 目录' }),
    ]));
    return;
  }

  for (const file of files) {
    const type = typeOf(file.name);
    box.appendChild(el('div', { class: 'file-row' }, [
      el('div', { class: 'file-main' }, [
        el('span', { class: `file-badge ${type.cls}`, text: type.label }),
        el('div', { class: 'file-text' }, [
          el('div', { class: 'file-name', text: file.name, title: file.name }),
          el('div', { class: 'file-sub', text: `${formatBytes(file.size)} · ${formatTime(file.createdAt)}` }),
        ]),
      ]),
      el('div', { class: 'file-actions' }, [
        el('button', { class: 'btn ghost small', type: 'button', text: '下载', onclick: () => queueDownload(file) }),
        el('button', { class: 'btn ghost small', type: 'button', text: '重命名', onclick: () => openRename(file) }),
        el('button', { class: 'btn ghost small danger', type: 'button', text: '删除', onclick: () => openDelete(file) }),
      ]),
    ]));
  }
}

/* ---------------- 渲染：三级队列面板 ---------------- */

function tierCard(index, title, sub, badgeText, badgeTone, metaLines) {
  return el('div', { class: 'tier' }, [
    el('div', { class: 'tier-head' }, [
      el('span', { class: 'tier-index', text: String(index) }),
      el('div', { class: 'tier-title' }, [el('strong', { text: title }), el('span', { text: sub })]),
      el('span', { class: `q-badge ${badgeTone}`, text: badgeText }),
    ]),
    el('div', { class: 'tier-meta' }, metaLines.map((line) => el('span', { text: line }))),
  ]);
}

function renderQueue() {
  const box = els.queuePanel;
  if (!box) return;
  box.textContent = '';
  const status = state.serverStatus;
  const offline = !state.serverOnline || !status;

  // 第一级：前端队列
  const fp = state.frontendPending;
  box.appendChild(tierCard(
    1, '前端队列', '浏览器 IndexedDB · 断网自动重试',
    fp > 0 ? `${fp} 待处理` : '空闲', fp > 0 ? 'warn' : 'ok',
    ['所有操作先写入本地队列，再提交给下一级']
  ));

  if (offline) {
    box.appendChild(tierCard(2, '远程本地队列', '本机数据后端', '离线', 'bad', ['暂时无法连接服务端，正在自动重试…']));
    box.appendChild(tierCard(3, '本机云端队列', '部署中继', '离线', 'bad', ['暂时无法读取云端队列状态']));
    return;
  }

  if (status.mode === 'local') {
    const local = (status.queues && status.queues.local) || {};
    const active = (local.pending || 0) + (local.running || 0);
    box.appendChild(tierCard(
      2, '远程本地队列', '本机数据后端 · 文件落在本机 data/',
      active > 0 ? `${active} 处理中` : '空闲', active > 0 ? 'warn' : 'ok',
      [
        `待处理 ${local.pending || 0} · 处理中 ${local.running || 0} · 已完成 ${local.done || 0} · 失败 ${local.failed || 0}`,
        '持久队列文件：data/queue.json',
      ]
    ));

    const bridge = status.queues && status.queues.cloud;
    if (bridge) {
      const connected = Boolean(bridge.connected);
      box.appendChild(tierCard(
        3, '本机云端队列', '部署实例中继',
        connected ? '中继在线' : '中继离线', connected ? 'ok' : 'warn',
        connected
          ? ['已连接云端中继，本机后端正在长轮询领取云端任务']
          : [`最近错误：${bridge.lastError || '连接中断'}`, '本机后端会自动重连']
      ));
    } else {
      box.appendChild(tierCard(
        3, '本机云端队列', '部署实例中继', '未配置', 'idle',
        ['当前为本机直连模式，未设置云端中继地址']
      ));
    }
    return;
  }

  // 云端中继模式
  const cloud = (status.queues && status.queues.cloud) || {};
  const agent = (status.queues && status.queues.agent) || {};
  const active = (cloud.pending || 0) + (cloud.running || 0);
  const agentOnline = Boolean(agent.connected);

  box.appendChild(tierCard(
    2, '远程本地队列', '本机数据后端',
    agentOnline ? '本机在线' : '本机离线', agentOnline ? 'ok' : 'warn',
    [
      agentOnline ? '本机后端已连接云端中继，文件落在本机 data/ 目录' : '请在本机启动数据后端，任务会在云端队列里等待领取',
      agent.lastSeen ? `最近心跳：${timeAgo(agent.lastSeen)}` : '尚无心跳记录',
    ]
  ));

  box.appendChild(tierCard(
    3, '本机云端队列', '当前部署实例中继',
    active > 0 ? `${active} 处理中` : '空闲', active > 0 ? 'warn' : 'ok',
    [
      `待领取 ${cloud.pending || 0} · 处理中 ${cloud.running || 0} · 已完成 ${cloud.done || 0} · 失败 ${cloud.failed || 0}`,
      '云端只做公网入口与临时缓冲，不持久保存文件',
    ]
  ));
}

function renderModeChip() {
  const chip = els.modeChip;
  if (!chip) return;
  if (!state.unlocked) {
    chip.textContent = state.health && state.health.authRequired ? '等待口令' : '连接中…';
    chip.className = 'chip warn';
    return;
  }
  if (!state.serverOnline) {
    chip.textContent = '服务端离线';
    chip.className = 'chip bad';
    return;
  }
  const mode = state.serverStatus && state.serverStatus.mode;
  chip.textContent = mode === 'cloud' ? '云端中继模式' : '本机直连模式';
  chip.className = 'chip ok';
}

function renderAll() {
  renderFiles();
  renderQueue();
  renderModeChip();
}

/* ---------------- 弹窗与口令 ---------------- */

function showUnlock(message, allowCancel = false) {
  state.unlocked = false;
  els.unlockError.textContent = message || '';
  els.unlockCancel.classList.toggle('hidden', !allowCancel);
  els.unlockOverlay.classList.remove('hidden');
  setTimeout(() => els.unlockInput.focus(), 60);
}

function hideUnlock() {
  els.unlockOverlay.classList.add('hidden');
}

function requireUnlock(message) {
  state.unlocked = false;
  showUnlock(message || '请输入访问口令', Boolean(state.key));
}

async function tryUnlock() {
  const value = els.unlockInput.value.trim();
  if (!value) {
    els.unlockError.textContent = '口令不能为空';
    return;
  }
  try {
    const res = await fetch('/api/status', { headers: { 'x-netdisk-key': value } });
    if (res.status === 401) {
      els.unlockError.textContent = '口令不正确，请重试';
      return;
    }
    if (!res.ok) {
      els.unlockError.textContent = `服务异常（${res.status}）`;
      return;
    }
    localStorage.setItem('netdisk.key', value);
    state.key = value;
    state.serverStatus = await res.json();
    state.serverOnline = true;
    state.unlocked = true;
    els.unlockInput.value = '';
    els.unlockError.textContent = '';
    hideUnlock();
    await restorePending();
    startStatusPolling();
    renderAll();
    scheduleFlush(0);
    requestList();
  } catch (err) {
    els.unlockError.textContent = '网络异常，请稍后重试';
  }
}

function openRename(file) {
  state.renameTarget = file;
  els.renameInput.value = file.name;
  els.renameOverlay.classList.remove('hidden');
  setTimeout(() => {
    els.renameInput.focus();
    const dot = file.name.lastIndexOf('.');
    els.renameInput.setSelectionRange(0, dot > 0 ? dot : file.name.length);
  }, 60);
}

function closeRename() {
  state.renameTarget = null;
  els.renameOverlay.classList.add('hidden');
}

function saveRename() {
  const file = state.renameTarget;
  const name = els.renameInput.value.trim();
  closeRename();
  if (!file || !name || name === file.name) return;
  queueRename(file, name).catch(() => toast('重命名失败', 'error'));
}

function openDelete(file) {
  state.deleteTarget = file;
  els.deleteName.textContent = file.name;
  els.confirmOverlay.classList.remove('hidden');
}

function closeDelete() {
  state.deleteTarget = null;
  els.confirmOverlay.classList.add('hidden');
}

function confirmDelete() {
  const file = state.deleteTarget;
  closeDelete();
  if (!file) return;
  queueDelete(file).catch(() => toast('删除失败', 'error'));
}

/* ---------------- 启动流程 ---------------- */

async function resume() {
  try {
    const res = await api('/api/status');
    if (!res.ok) throw await readError(res);
    state.serverStatus = await res.json();
    state.serverOnline = true;
    state.unlocked = true;
    hideUnlock();
    await restorePending();
    startStatusPolling();
    renderAll();
    scheduleFlush(0);
    requestList();
  } catch (err) {
    if (err && err.code === 'AUTH') {
      showUnlock(state.key ? '口令无效，请重新输入' : '请输入访问口令');
      return;
    }
    state.serverOnline = false;
    await restorePending();
    renderAll();
    scheduleFlush(2000);
  }
}

async function boot() {
  cacheEls();
  bindEvents();
  renderAll();
  await refreshFrontendCount();
  try {
    const res = await fetch('/api/health');
    state.health = await res.json();
  } catch (err) {
    state.health = null;
  }
  renderModeChip();
  if (state.health && state.health.authRequired && !state.key) {
    showUnlock('请输入访问口令');
    return;
  }
  await resume();
}

function cacheEls() {
  const ids = [
    'modeChip', 'keyBtn', 'dropzone', 'fileInput', 'pickBtn', 'fileSummary', 'searchInput', 'fileList',
    'queuePanel', 'refreshBtn', 'toasts', 'unlockOverlay', 'unlockInput', 'unlockError', 'unlockBtn', 'unlockCancel',
    'renameOverlay', 'renameInput', 'renameCancel', 'renameSave', 'confirmOverlay', 'deleteName', 'deleteCancel', 'deleteConfirm',
  ];
  for (const id of ids) els[id] = document.getElementById(id);
}

function bindEvents() {
  els.pickBtn.addEventListener('click', (e) => {
    e.stopPropagation();
    els.fileInput.click();
  });
  els.dropzone.addEventListener('click', () => els.fileInput.click());
  els.dropzone.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault();
      els.fileInput.click();
    }
  });
  els.fileInput.addEventListener('change', () => {
    handleUpload(els.fileInput.files).catch((err) => toast(err.message || '加入上传队列失败', 'error'));
    els.fileInput.value = '';
  });

  ['dragenter', 'dragover'].forEach((evt) => {
    els.dropzone.addEventListener(evt, (e) => {
      e.preventDefault();
      e.stopPropagation();
      els.dropzone.classList.add('dragover');
    });
  });
  ['dragleave', 'dragend'].forEach((evt) => {
    els.dropzone.addEventListener(evt, (e) => {
      e.preventDefault();
      els.dropzone.classList.remove('dragover');
    });
  });
  els.dropzone.addEventListener('drop', (e) => {
    e.preventDefault();
    e.stopPropagation();
    els.dropzone.classList.remove('dragover');
    if (e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files.length) {
      handleUpload(e.dataTransfer.files).catch((err) => toast(err.message || '加入上传队列失败', 'error'));
    }
  });
  window.addEventListener('dragover', (e) => e.preventDefault());
  window.addEventListener('drop', (e) => e.preventDefault());

  els.searchInput.addEventListener('input', () => {
    state.search = els.searchInput.value;
    renderFiles();
  });

  els.refreshBtn.addEventListener('click', () => {
    pollStatus();
    requestList();
  });

  els.keyBtn.addEventListener('click', () => {
    const allowCancel = state.unlocked;
    state.unlocked = false;
    showUnlock('输入访问口令后重新连接', allowCancel);
  });
  els.unlockBtn.addEventListener('click', tryUnlock);
  els.unlockInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') tryUnlock();
  });
  els.unlockCancel.addEventListener('click', () => {
    if (state.key) resume();
    else hideUnlock();
  });

  els.renameCancel.addEventListener('click', closeRename);
  els.renameSave.addEventListener('click', saveRename);
  els.renameInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') saveRename();
    if (e.key === 'Escape') closeRename();
  });

  els.deleteCancel.addEventListener('click', closeDelete);
  els.deleteConfirm.addEventListener('click', confirmDelete);

  window.addEventListener('online', () => {
    if (!state.unlocked) resume();
    else scheduleFlush(0);
  });
  window.addEventListener('offline', () => {
    state.serverOnline = false;
    renderQueue();
    renderModeChip();
  });
}

boot().catch((err) => {
  console.error('boot failed', err);
});
