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
  files: [],       // 正常目录中的全部条目（文件 + 文件夹）
  trash: [],       // 回收站顶层条目
  stats: null,
  view: 'files',   // 'files' | 'trash'
  currentFolder: null,
  selected: new Set(),
  search: '',
  sort: { by: 'name', dir: 'asc' },
  pendingUploads: new Map(), // opId -> { name, size, parentId }
  frontendPending: 0,
  renameTarget: null,
  editor: { mode: 'new', id: null, parentId: null },
  previewItem: null,
  confirmCb: null,
  offlineTasks: [],
  offlineDoneSeen: new Set(),
  offlineTimer: null,
  offlinePolling: false,
};

let previewUrl = null;
let listTimer = null;
let flushing = false;
let flushTimer = null;
let backoffMs = 1500;
let statusTimer = null;

function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }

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

async function submitOp(op, payload = {}, blob = null, opts = {}) {
  const opId = genOpId();
  const rec = {
    opId, op, payload, blob,
    intent: opts.intent || null,
    quiet: Boolean(opts.quiet),
    createdAt: Date.now(),
    attempts: 0,
  };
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
    renderList();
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
    if (rec.payload.parentId) headers['x-parent-id'] = rec.payload.parentId;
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

function isTextLike(item) {
  const mime = String((item && item.mime) || '').toLowerCase();
  const ext = extOf((item && item.name) || '');
  if (mime.startsWith('text/')) return true;
  if (mime.includes('json') || mime.includes('javascript') || mime.includes('xml')) return true;
  return ['txt', 'md', 'markdown', 'json', 'js', 'mjs', 'cjs', 'ts', 'css', 'html', 'htm', 'xml', 'yml', 'yaml', 'log', 'csv', 'ini', 'conf', 'sh', 'ps1', 'py', 'bat', 'env'].includes(ext);
}

async function onOpDone(rec, job) {
  const result = job.result || {};
  switch (rec.op) {
    case 'list': {
      state.files = Array.isArray(result.files) ? result.files : [];
      state.trash = Array.isArray(result.trash) ? result.trash : [];
      state.stats = result.stats || null;
      const liveIds = new Set(state.files.map((f) => f.id));
      for (const id of Array.from(state.selected)) if (!liveIds.has(id)) state.selected.delete(id);
      renderAll();
      break;
    }

    case 'upload':
      state.pendingUploads.delete(rec.opId);
      renderList();
      if (!rec.quiet) toast(`已上传：${result.item ? result.item.name : rec.payload.name}`, 'ok');
      requestList();
      break;

    case 'mkdir':
      toast(`已创建文件夹：${result.item.name}`, 'ok');
      requestList();
      break;

    case 'saveText':
      toast(`已保存：${result.item.name}`, 'ok');
      requestList();
      break;

    case 'download': {
      const fileMeta = result.file || {};
      const blobId = job.blobId || fileMeta.id;
      const res = await api(`/api/blobs/${encodeURIComponent(blobId)}`);
      if (!res.ok) throw await readError(res);
      const blob = await res.blob();
      if (rec.intent === 'preview') {
        openPreview(fileMeta, blob);
      } else if (rec.intent === 'edit') {
        const text = await blob.text();
        openEditorForEdit(fileMeta, text);
      } else {
        triggerDownload(blob, fileMeta.name || rec.payload.name || 'download');
        toast(`下载已开始：${fileMeta.name || '文件'}`, 'ok');
      }
      break;
    }

    case 'rename':
      if (!rec.quiet) toast('已重命名', 'ok');
      requestList();
      break;

    case 'move':
      if (!rec.quiet) toast(`已移动 ${(result.moved || []).length} 项`, 'ok');
      requestList();
      break;

    case 'delete':
      if (!rec.quiet) toast('已移入回收站', 'ok');
      requestList();
      break;

    case 'restore':
      if (!rec.quiet) toast('已还原', 'ok');
      requestList();
      break;

    case 'purge':
      if (!rec.quiet) toast('已彻底删除', 'ok');
      requestList();
      break;

    case 'emptyTrash':
      toast(`已清空回收站（${result.purged || 0} 项）`, 'ok');
      requestList();
      break;

    case 'offlineAdd':
      toast(`已加入离线下载：${result.task ? result.task.name : '任务'}`, 'info');
      setTimeout(() => pollOffline(), 400);
      break;

    case 'offlineTasks': {
      const tasks = Array.isArray(result.tasks) ? result.tasks : [];
      state.offlineTasks = tasks;
      let needList = false;
      for (const t of tasks) {
        if (t.status === 'done' && !state.offlineDoneSeen.has(t.id)) {
          state.offlineDoneSeen.add(t.id);
          needList = true;
          toast(`离线下载完成：${t.name}`, 'ok');
        }
      }
      if (needList) requestList();
      renderOfflineTasks();
      break;
    }

    case 'offlineCancel':
      toast('离线下载任务已取消', 'ok');
      setTimeout(() => pollOffline(), 300);
      break;

    case 'offlineRemove':
      setTimeout(() => pollOffline(), 200);
      break;

    default:
      break;
  }
}

async function onOpFailed(rec, error) {
  state.pendingUploads.delete(rec.opId);
  renderList();
  if (!rec.quiet) toast(`操作失败：${(error && error.message) || '未知错误'}`, 'error');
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
        state.pendingUploads.set(rec.opId, {
          name: (rec.payload && rec.payload.name) || '未命名文件',
          size,
          parentId: (rec.payload && rec.payload.parentId) || null,
        });
      }
    }
  } catch (err) {
    console.warn('恢复前端队列失败', err);
  }
  await refreshFrontendCount();
}

/* ---------------- 数据辅助 ---------------- */

function extOf(name) {
  const s = String(name || '');
  const i = s.lastIndexOf('.');
  return i > 0 ? s.slice(i + 1).toLowerCase() : '';
}

function itemById(id) {
  return state.files.find((f) => f.id === id) || null;
}

function collectDescendants(ids) {
  const out = new Set();
  const stack = [...ids];
  while (stack.length) {
    const cur = stack.pop();
    for (const f of state.files) {
      if ((f.parentId || null) === cur && !out.has(f.id)) {
        out.add(f.id);
        stack.push(f.id);
      }
    }
  }
  return out;
}

function pathOf(folderId) {
  const chain = [];
  let guard = 0;
  let cur = folderId ? itemById(folderId) : null;
  while (cur && guard < 50) {
    chain.unshift(cur);
    cur = cur.parentId ? itemById(cur.parentId) : null;
    guard += 1;
  }
  return chain;
}

function pathLabel() {
  const chain = pathOf(state.currentFolder);
  return chain.length ? `全部文件 / ${chain.map((c) => c.name).join(' / ')}` : '全部文件';
}

function visibleItems() {
  let list;
  if (state.view === 'trash') {
    list = state.trash.slice();
  } else {
    list = state.files.filter((f) => (f.parentId || null) === state.currentFolder);
  }
  const kw = state.search.trim().toLowerCase();
  if (kw) list = list.filter((f) => String(f.name).toLowerCase().includes(kw));
  const dir = state.sort.dir === 'asc' ? 1 : -1;
  list.sort((a, b) => {
    if (state.view === 'files') {
      const af = a.kind === 'folder';
      const bf = b.kind === 'folder';
      if (af !== bf) return af ? -1 : 1;
    }
    let va;
    let vb;
    if (state.sort.by === 'size') { va = a.size || 0; vb = b.size || 0; }
    else if (state.sort.by === 'time') {
      va = (state.view === 'trash' ? a.trashedAt : a.updatedAt) || a.createdAt || '';
      vb = (state.view === 'trash' ? b.trashedAt : b.updatedAt) || b.createdAt || '';
    } else { va = a.name || ''; vb = b.name || ''; }
    if (typeof va === 'number') return (va - vb) * dir;
    return String(va).localeCompare(String(vb), 'zh') * dir;
  });
  return list;
}

/* ---------------- 操作入口 ---------------- */

function navigate(folderId) {
  state.currentFolder = folderId || null;
  state.selected.clear();
  state.view = 'files';
  state.search = '';
  els.searchInput.value = '';
  renderAll();
}

function setView(view) {
  state.view = view;
  state.selected.clear();
  state.search = '';
  els.searchInput.value = '';
  renderAll();
}

async function handleUpload(fileList) {
  const files = Array.from(fileList || []);
  if (!files.length) return;
  const parentId = state.view === 'files' ? state.currentFolder : null;
  for (const file of files) {
    const opId = genOpId();
    const rec = {
      opId,
      op: 'upload',
      payload: { name: file.name, size: file.size, mime: file.type || 'application/octet-stream', parentId },
      blob: file,
      createdAt: Date.now(),
      attempts: 0,
    };
    await idbPut(rec);
    state.pendingUploads.set(opId, { name: file.name, size: file.size, parentId });
  }
  await refreshFrontendCount();
  renderList();
  toast(`已进入前端上传队列：${files.length} 个文件`, 'info');
  scheduleFlush(0);
}

async function queueDownload(file, intent = 'save') {
  await submitOp('download', { id: file.id }, null, { intent });
}

async function queueDelete(ids) {
  let n = 0;
  for (const id of ids) {
    await submitOp('delete', { id }, null, { quiet: ids.length > 1 });
    n += 1;
  }
  state.selected.clear();
  renderAll();
  toast(`已提交删除：${n} 项（可在回收站还原）`, 'info');
}

async function queueRestore(ids) {
  for (const id of ids) await submitOp('restore', { id }, null, { quiet: ids.length > 1 });
  toast(`已提交还原：${ids.length} 项`, 'info');
}

async function queuePurge(ids) {
  for (const id of ids) await submitOp('purge', { id }, null, { quiet: ids.length > 1 });
  toast(`已提交彻底删除：${ids.length} 项`, 'info');
}

async function queueEmptyTrash() {
  await submitOp('emptyTrash', {});
  toast('已提交清空回收站', 'info');
}

async function queueRename(item, name) {
  await submitOp('rename', { id: item.id, name });
  toast(`已提交重命名：${name}`, 'info');
}

/* ---------------- 渲染：工具栏 / 路径 / 列表 ---------------- */

function renderToolbar() {
  const inTrash = state.view === 'trash';
  els.viewFilesBtn.classList.toggle('active', !inTrash);
  els.viewTrashBtn.classList.toggle('active', inTrash);
  els.newFolderBtn.classList.toggle('hidden', inTrash);
  els.newTextBtn.classList.toggle('hidden', inTrash);
  els.offlineBtn.classList.toggle('hidden', inTrash);
  els.emptyTrashBtn.classList.toggle('hidden', !inTrash);
  els.emptyTrashBtn.disabled = state.trash.length === 0;
  els.colName.textContent = inTrash ? '名称（回收站）' : '名称';
  els.colTime.textContent = inTrash ? '删除时间' : '修改时间';
  els.sortDirBtn.textContent = state.sort.dir === 'asc' ? '升序' : '降序';
  els.searchInput.placeholder = inTrash ? '搜索回收站…' : '搜索当前目录…';
  els.selectAll.disabled = inTrash;
  els.selectAll.closest('.chk').classList.toggle('disabled', inTrash);
  els.batchBar.classList.toggle('hidden', inTrash || state.selected.size === 0);
  els.batchCount.textContent = `已选 ${state.selected.size} 项`;
  const hasFile = Array.from(state.selected).some((id) => {
    const it = itemById(id);
    return it && it.kind === 'file';
  });
  els.batchDownload.disabled = !hasFile;
}

function renderBreadcrumb() {
  const box = els.breadcrumb;
  box.textContent = '';
  if (state.view === 'trash') {
    box.appendChild(el('span', { class: 'crumb current', text: '回收站' }));
    return;
  }
  const rootBtn = el('button', { type: 'button', class: 'crumb' + (state.currentFolder ? '' : ' current'), text: '全部文件' });
  rootBtn.addEventListener('click', () => { if (state.currentFolder) navigate(null); });
  box.appendChild(rootBtn);
  const chain = pathOf(state.currentFolder);
  chain.forEach((f, idx) => {
    box.appendChild(el('span', { class: 'crumb-sep', text: '/' }));
    const btn = el('button', { type: 'button', class: 'crumb' + (idx === chain.length - 1 ? ' current' : ''), text: f.name });
    btn.addEventListener('click', () => { if (idx !== chain.length - 1) navigate(f.id); });
    box.appendChild(btn);
  });
}

function renderDzHint() {
  const target = state.view === 'files' ? pathLabel() : '全部文件';
  els.dzHint.textContent = `上传到：${target} · 或点击选择文件`;
}

function badgeOf(item) {
  if (item.kind === 'folder' || item.t) return { label: 'DIR', cls: 't-dir' };
  return typeOf(item.name);
}

const TYPE_RULES = [
  { re: /\.(png|jpe?g|gif|webp|bmp|svg|ico|heic)$/i, label: 'IMG', cls: 't-img' },
  { re: /\.(mp4|mov|mkv|avi|webm|flv|wmv)$/i, label: 'VID', cls: 't-vid' },
  { re: /\.(mp3|wav|flac|aac|ogg|m4a)$/i, label: 'AUD', cls: 't-aud' },
  { re: /\.pdf$/i, label: 'PDF', cls: 't-pdf' },
  { re: /\.(docx?|xlsx?|pptx?|txt|md|csv)$/i, label: 'DOC', cls: 't-doc' },
  { re: /\.(zip|rar|7z|tar|gz|bz2)$/i, label: 'ZIP', cls: 't-zip' },
  { re: /\.(js|ts|json|html?|css|py|go|rs|c|cpp|java|sh|ps1|xml|ya?ml)$/i, label: 'CODE', cls: 't-code' },
];

function typeOf(name) {
  for (const rule of TYPE_RULES) if (rule.re.test(name)) return rule;
  return { label: 'FILE', cls: 't-file' };
}

function rowForItem(item) {
  const inTrash = state.view === 'trash';
  const isSel = state.selected.has(item.id);
  const badge = badgeOf(item);
  const row = el('div', { class: 'file-row' + (isSel ? ' selected' : '') });

  if (inTrash) {
    row.appendChild(el('span'));
  } else {
    const cb = el('input', { type: 'checkbox' });
    cb.checked = isSel;
    cb.addEventListener('change', () => {
      if (cb.checked) state.selected.add(item.id);
      else state.selected.delete(item.id);
      renderList();
      renderToolbar();
    });
    row.appendChild(el('label', { class: 'chk' }, [cb, el('span', { class: 'box' })]));
  }

  row.appendChild(el('span', { class: `file-badge ${badge.cls}`, text: badge.label }));

  const nameEl = el('div', {
    class: 'file-name',
    text: item.name,
    title: item.name,
    onclick: () => { if (item.kind === 'folder') navigate(item.id); else queueDownload(item, 'preview').catch(() => {}); },
  });
  const main = el('div', { class: 'file-text' }, [nameEl]);
  if (inTrash) main.appendChild(el('div', { class: 'file-sub', text: '已删除，可还原或彻底删除' }));
  row.appendChild(main);

  row.appendChild(el('span', { class: 'col-size', text: item.kind === 'folder' ? '—' : formatBytes(item.size) }));
  row.appendChild(el('span', {
    class: 'col-time',
    text: inTrash ? formatTime(item.trashedAt) : formatTime(item.updatedAt || item.createdAt),
  }));

  const actions = el('div', { class: 'file-actions' });
  const addBtn = (label, cls, fn) => {
    const b = el('button', { class: `btn ghost small ${cls || ''}`, type: 'button', text: label });
    b.addEventListener('click', (e) => { e.stopPropagation(); fn(); });
    actions.appendChild(b);
  };

  if (inTrash) {
    addBtn('还原', '', () => queueRestore([item.id]));
    addBtn('彻底删除', 'danger', () => openConfirm({
      title: '彻底删除',
      message: `将彻底删除「${item.name}」及其内容，无法恢复。`,
      confirmText: '彻底删除',
      onConfirm: () => queuePurge([item.id]),
    }));
  } else if (item.kind === 'folder') {
    addBtn('打开', '', () => navigate(item.id));
    addBtn('重命名', '', () => openRename(item));
    addBtn('移动', '', () => openMove([item.id]));
    addBtn('删除', 'danger', () => openConfirm({
      title: '移入回收站',
      message: `将把文件夹「${item.name}」及其全部内容移入回收站，可在回收站还原。`,
      confirmText: '移入回收站',
      onConfirm: () => queueDelete([item.id]),
    }));
  } else {
    addBtn('预览', '', () => queueDownload(item, 'preview').catch(() => {}));
    if (isTextLike(item)) addBtn('编辑', '', () => queueDownload(item, 'edit').catch(() => {}));
    addBtn('下载', '', () => queueDownload(item, 'save').catch(() => {}));
    addBtn('重命名', '', () => openRename(item));
    addBtn('移动', '', () => openMove([item.id]));
    addBtn('删除', 'danger', () => openConfirm({
      title: '移入回收站',
      message: `将把「${item.name}」移入回收站，可在回收站还原。`,
      confirmText: '移入回收站',
      onConfirm: () => queueDelete([item.id]),
    }));
  }
  row.appendChild(actions);
  return row;
}

function renderList() {
  const box = els.fileList;
  box.textContent = '';
  const items = visibleItems();
  const inTrash = state.view === 'trash';
  const keyword = state.search.trim().toLowerCase();

  // 待上传条目：只显示在当前目录
  if (!inTrash) {
    for (const [opId, p] of state.pendingUploads) {
      if ((p.parentId || null) !== state.currentFolder) continue;
      box.appendChild(el('div', { class: 'file-row pending' }, [
        el('span'),
        el('span', { class: 'file-badge t-up', text: 'UP' }),
        el('div', { class: 'file-text' }, [
          el('div', { class: 'file-name', text: p.name, title: p.name }),
          el('div', { class: 'file-sub', text: `${formatBytes(p.size)} · 已进入上传队列，等待处理…` }),
        ]),
        el('span', { class: 'col-size', text: formatBytes(p.size) }),
        el('span', { class: 'col-time', text: '排队中' }),
        el('div', { class: 'file-actions' }, [el('span', { class: 'spinner' })]),
      ]));
    }
  }

  const hasPendingHere = !inTrash && Array.from(state.pendingUploads.values()).some((p) => (p.parentId || null) === state.currentFolder);

  if (!items.length && !hasPendingHere) {
    const emptyText = inTrash
      ? (keyword ? '回收站里没有匹配的条目' : '回收站是空的')
      : (keyword ? '没有匹配的文件' : (state.currentFolder ? '这个文件夹还是空的' : '网盘还是空的'));
    const emptySub = inTrash
      ? '删除的文件会先进入这里，可随时还原'
      : (keyword ? '换个关键词试试' : '拖拽文件到上方区域上传，或点击「新建文本」写一份笔记');
    box.appendChild(el('div', { class: 'empty' }, [
      el('div', {
        class: 'empty-icon',
        html: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"><path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2Z"/><path d="M3 11h18"/></svg>',
      }),
      el('strong', { text: emptyText }),
      el('span', { text: emptySub }),
    ]));
  } else {
    for (const item of items) box.appendChild(rowForItem(item));
  }

  // 全选复选框状态
  const selectable = inTrash ? [] : items.map((i) => i.id);
  const selectedCount = selectable.filter((id) => state.selected.has(id)).length;
  els.selectAll.checked = selectable.length > 0 && selectedCount === selectable.length;
  els.selectAll.indeterminate = selectedCount > 0 && selectedCount < selectable.length;

  renderToolbar();
}

function renderStorage() {
  const s = state.stats;
  const chip = els.storageChip;
  const body = els.storageBody;
  if (!s) {
    chip.textContent = '存储 —';
    chip.className = 'chip plain';
    return;
  }
  chip.textContent = `已用 ${formatBytes(s.bytes)}`;
  chip.className = 'chip ok plain';
  body.textContent = '';
  body.appendChild(el('span', { html: `已用空间 <strong>${formatBytes(s.bytes)}</strong> · ${s.files} 个文件 · ${s.folders} 个文件夹` }));
  body.appendChild(el('span', { html: `回收站 <strong>${s.trashItems || 0}</strong> 项（${formatBytes(s.trashBytes || 0)}）` }));
  body.appendChild(el('span', { html: '数据目录 <code>data/</code>（本机）· 复制即可迁移' }));
}

function renderAll() {
  renderBreadcrumb();
  renderDzHint();
  renderList();
  renderStorage();
  renderQueue();
  renderModeChip();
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

/* ---------------- 状态轮询 ---------------- */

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

/* ---------------- 口令与弹窗 ---------------- */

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

/* ---------------- 文本编辑器 ---------------- */

function updateEditorStatus() {
  const text = els.editorArea.value;
  const lines = text ? text.split('\n').length : 0;
  const bytes = new Blob([text]).size;
  els.editorStatus.textContent = `${lines} 行 · ${text.length} 字符 · ${formatBytes(bytes)}`;
}

function openEditorNew() {
  state.editor = { mode: 'new', id: null, parentId: state.view === 'files' ? state.currentFolder : null };
  els.editorTitle.textContent = '新建文本';
  els.editorHint.textContent = `保存到：${state.view === 'files' ? pathLabel() : '全部文件'} · Ctrl+S 保存`;
  els.editorName.value = '新建文本.txt';
  els.editorArea.value = '';
  updateEditorStatus();
  els.editorOverlay.classList.remove('hidden');
  setTimeout(() => { els.editorName.focus(); els.editorName.select(); }, 60);
}

function openEditorForEdit(item, text) {
  state.editor = { mode: 'edit', id: item.id, parentId: item.parentId || null };
  els.editorTitle.textContent = '编辑文本';
  els.editorHint.textContent = `文件：${item.name} · Ctrl+S 保存`;
  els.editorName.value = item.name;
  els.editorArea.value = text;
  updateEditorStatus();
  els.editorOverlay.classList.remove('hidden');
  setTimeout(() => els.editorArea.focus(), 80);
}

function closeEditor() {
  els.editorOverlay.classList.add('hidden');
}

async function saveEditor() {
  const name = els.editorName.value.trim() || '未命名.txt';
  const content = els.editorArea.value;
  if (new Blob([content]).size > 1536 * 1024) {
    toast('文本超过在线编辑器上限（1.5 MB），请保存为文件上传', 'error');
    return;
  }
  if (state.editor.mode === 'edit' && state.editor.id) {
    await submitOp('saveText', {
      id: state.editor.id,
      name,
      parentId: state.editor.parentId,
      content,
    });
  } else {
    await submitOp('saveText', { name, parentId: state.editor.parentId, content });
  }
  closeEditor();
  toast(`已提交保存：${name}`, 'info');
}

/* ---------------- 在线预览 ---------------- */

function releasePreviewUrl() {
  if (previewUrl) {
    URL.revokeObjectURL(previewUrl);
    previewUrl = null;
  }
}

function openPreview(item, blob) {
  releasePreviewUrl();
  state.previewItem = item;
  els.previewTitle.textContent = item.name;
  els.previewBody.textContent = '';
  els.previewBody.classList.remove('is-text');
  els.previewEdit.classList.toggle('hidden', !isTextLike(item));

  const mime = String(blob.type || item.mime || '').toLowerCase();
  const ext = extOf(item.name);
  const imgExt = ['png', 'jpg', 'jpeg', 'gif', 'webp', 'bmp', 'svg', 'ico', 'avif'].includes(ext);
  const vidExt = ['mp4', 'webm', 'mov', 'mkv', 'm4v'].includes(ext);
  const audExt = ['mp3', 'wav', 'flac', 'aac', 'ogg', 'm4a'].includes(ext);

  if (mime.startsWith('image/') || imgExt) {
    previewUrl = URL.createObjectURL(blob);
    els.previewBody.appendChild(el('img', { src: previewUrl, alt: item.name, class: 'preview-img' }));
  } else if (mime.startsWith('video/') || vidExt) {
    previewUrl = URL.createObjectURL(blob);
    els.previewBody.appendChild(el('video', { src: previewUrl, controls: true, class: 'preview-media' }));
  } else if (mime.startsWith('audio/') || audExt) {
    previewUrl = URL.createObjectURL(blob);
    els.previewBody.appendChild(el('audio', { src: previewUrl, controls: true, class: 'preview-audio' }));
  } else if (mime.includes('pdf') || ext === 'pdf') {
    previewUrl = URL.createObjectURL(blob);
    els.previewBody.appendChild(el('iframe', { src: previewUrl, class: 'preview-pdf', title: item.name }));
  } else if (isTextLike(item)) {
    els.previewBody.classList.add('is-text');
    blob.text().then((text) => {
      if (!state.previewItem || state.previewItem.id !== item.id) return;
      const shown = text.length > 200000 ? `${text.slice(0, 200000)}\n\n…（文件较大，已截断预览）` : text;
      els.previewBody.textContent = '';
      els.previewBody.appendChild(el('pre', { class: 'preview-text', text: shown || '（空文件）' }));
    });
  } else {
    els.previewBody.appendChild(el('div', { class: 'preview-empty', text: '该类型暂不支持在线预览，请点击右上角「下载」保存到本地查看。' }));
  }
  els.previewOverlay.classList.remove('hidden');
}

function closePreview() {
  releasePreviewUrl();
  state.previewItem = null;
  els.previewBody.textContent = '';
  els.previewOverlay.classList.add('hidden');
}

/* ---------------- 重命名 / 新建文件夹 / 移动 / 确认 ---------------- */

function openRename(item) {
  state.renameTarget = item;
  els.renameTitle.textContent = item.kind === 'folder' ? '重命名文件夹' : '重命名文件';
  els.renameInput.value = item.name;
  els.renameOverlay.classList.remove('hidden');
  setTimeout(() => {
    els.renameInput.focus();
    if (item.kind === 'folder') {
      els.renameInput.setSelectionRange(0, item.name.length);
    } else {
      const dot = item.name.lastIndexOf('.');
      els.renameInput.setSelectionRange(0, dot > 0 ? dot : item.name.length);
    }
  }, 60);
}

function closeRename() {
  state.renameTarget = null;
  els.renameOverlay.classList.add('hidden');
}

function saveRename() {
  const item = state.renameTarget;
  const name = els.renameInput.value.trim();
  closeRename();
  if (!item || !name || name === item.name) return;
  queueRename(item, name).catch(() => toast('重命名失败', 'error'));
}

function openMkdir() {
  els.mkdirSub.textContent = `将创建在：${pathLabel()}`;
  els.mkdirInput.value = '新建文件夹';
  els.mkdirOverlay.classList.remove('hidden');
  setTimeout(() => {
    els.mkdirInput.focus();
    els.mkdirInput.select();
  }, 60);
}

function closeMkdir() {
  els.mkdirOverlay.classList.add('hidden');
}

async function saveMkdir() {
  const name = els.mkdirInput.value.trim();
  if (!name) {
    toast('请输入文件夹名称', 'error');
    return;
  }
  closeMkdir();
  await submitOp('mkdir', { name, parentId: state.currentFolder });
  toast(`已提交新建文件夹：${name}`, 'info');
}

let moveCtx = null; // { ids: [], targetId: undefined | null | string }

function openMove(ids) {
  const valid = ids.filter((id) => itemById(id));
  if (!valid.length) return;
  moveCtx = { ids: valid, targetId: undefined };
  els.moveSub.textContent = `将移动 ${valid.length} 项，选择目标文件夹：`;
  renderMovePicker();
  els.moveOverlay.classList.remove('hidden');
}

function closeMove() {
  moveCtx = null;
  els.moveOverlay.classList.add('hidden');
}

function renderMovePicker() {
  const box = els.moveList;
  box.textContent = '';
  const blocked = collectDescendants(moveCtx.ids);
  for (const id of moveCtx.ids) blocked.add(id);

  const addRow = (label, value, cls, depth) => {
    const row = el('button', {
      type: 'button',
      class: `picker-row ${cls}${moveCtx.targetId === value ? ' selected' : ''}`,
      text: label,
    });
    row.style.paddingLeft = `${12 + depth * 18}px`;
    row.addEventListener('click', () => {
      moveCtx.targetId = value;
      renderMovePicker();
    });
    box.appendChild(row);
  };

  addRow('全部文件（根目录）', null, 'root', 0);
  const folders = state.files
    .filter((f) => f.kind === 'folder')
    .sort((a, b) => String(a.name).localeCompare(String(b.name), 'zh'));
  const build = (parentId, depth) => {
    for (const f of folders.filter((x) => (x.parentId || null) === parentId)) {
      if (blocked.has(f.id)) continue;
      addRow(f.name, f.id, 'folder', depth);
      build(f.id, depth + 1);
    }
  };
  build(null, 0);
  els.moveConfirm.disabled = moveCtx.targetId === undefined;
}

async function confirmMove() {
  if (!moveCtx || moveCtx.targetId === undefined) return;
  const { ids, targetId } = moveCtx;
  closeMove();
  state.selected.clear();
  await submitOp('move', { ids, targetId });
  toast(`已提交移动：${ids.length} 项`, 'info');
}

function openConfirm({ title, message, confirmText = '确认', danger = true, onConfirm }) {
  state.confirmCb = onConfirm;
  els.confirmTitle.textContent = title;
  els.confirmMessage.textContent = message;
  els.confirmOk.textContent = confirmText;
  els.confirmOk.className = `btn ${danger ? 'danger-solid' : 'primary'}`;
  els.confirmOverlay.classList.remove('hidden');
}

function closeConfirm() {
  state.confirmCb = null;
  els.confirmOverlay.classList.add('hidden');
}

function runConfirm() {
  const cb = state.confirmCb;
  closeConfirm();
  if (cb) cb();
}

/* ---------------- 批量操作 ---------------- */

async function batchDownload() {
  const files = Array.from(state.selected).map(itemById).filter((it) => it && it.kind === 'file');
  if (!files.length) {
    toast('所选项目中没有可下载的文件', 'error');
    return;
  }
  for (const f of files) await submitOp('download', { id: f.id }, null, { intent: 'save' });
  toast(`已加入下载队列：${files.length} 个文件`, 'info');
}

function batchMove() {
  if (!state.selected.size) return;
  openMove(Array.from(state.selected));
}

function batchDelete() {
  const ids = Array.from(state.selected);
  if (!ids.length) return;
  openConfirm({
    title: '批量移入回收站',
    message: `将把所选的 ${ids.length} 项移入回收站，可在回收站还原。`,
    confirmText: '移入回收站',
    onConfirm: () => queueDelete(ids),
  });
}

function batchClear() {
  state.selected.clear();
  renderList();
}

/* ---------------- 离线下载 ---------------- */

const OFFLINE_STATUS = {
  queued: { text: '排队中', tone: 'idle' },
  metadata: { text: '获取元数据', tone: 'warn' },
  downloading: { text: '下载中', tone: 'warn' },
  done: { text: '已完成', tone: 'ok' },
  failed: { text: '失败', tone: 'bad' },
  canceled: { text: '已取消', tone: 'idle' },
};

function openOffline() {
  const target = state.view === 'files' ? pathLabel() : '全部文件';
  els.offlineTarget.textContent = `支持 HTTP / HTTPS 直链与磁力链接（magnet:?xt=urn:btih:…），完成后自动保存到：${target}`;
  els.offlineOverlay.classList.remove('hidden');
  renderOfflineTasks();
  pollOffline();
  clearInterval(state.offlineTimer);
  state.offlineTimer = setInterval(pollOffline, 2000);
  setTimeout(() => els.offlineUrl.focus(), 60);
}

function closeOffline() {
  clearInterval(state.offlineTimer);
  state.offlineTimer = null;
  els.offlineOverlay.classList.add('hidden');
}

async function pollOffline() {
  if (!state.unlocked || state.offlinePolling) return;
  if (!state.serverOnline) return;
  if (els.offlineOverlay.classList.contains('hidden')) return;
  state.offlinePolling = true;
  setTimeout(() => { state.offlinePolling = false; }, 1200);
  try {
    await submitOp('offlineTasks', {}, null, { quiet: true });
  } catch (err) {
    state.offlinePolling = false;
  }
}

async function addOfflineTask() {
  const url = els.offlineUrl.value.trim();
  if (!url) {
    toast('请粘贴下载直链或磁力链接', 'error');
    return;
  }
  const parentId = state.view === 'files' ? state.currentFolder : null;
  els.offlineAddBtn.disabled = true;
  try {
    await submitOp('offlineAdd', { url, parentId });
    els.offlineUrl.value = '';
  } catch (err) {
    toast((err && err.message) || '提交失败', 'error');
  }
  els.offlineAddBtn.disabled = false;
}

function renderOfflineTasks() {
  const box = els.offlineTasks;
  if (!box) return;
  box.textContent = '';
  const tasks = state.offlineTasks || [];
  if (!tasks.length) {
    box.appendChild(el('div', { class: 'offline-empty', text: '暂无离线下载任务' }));
    return;
  }
  for (const t of tasks) {
    const st = OFFLINE_STATUS[t.status] || { text: t.status, tone: 'idle' };
    const pct = t.status === 'done' ? 100 : (t.percent || 0);
    const metaParts = [];
    if (t.total > 0) metaParts.push(`${formatBytes(t.bytes)} / ${formatBytes(t.total)}`);
    else if (t.bytes > 0) metaParts.push(formatBytes(t.bytes));
    if (t.speed > 0 && t.status === 'downloading') metaParts.push(`${formatBytes(t.speed)}/秒`);
    if (t.kind === 'magnet') metaParts.push('磁力');
    if (t.status === 'done' && t.fileId) metaParts.push('已存入网盘');
    if (t.error) metaParts.push(t.error);
    const active = ['queued', 'metadata', 'downloading'].includes(t.status);

    const badge = el('span', { class: `q-badge ${st.tone}`, text: st.text });
    const head = el('div', { class: 'offline-task-head' }, [
      el('div', { class: 'offline-task-title' }, [
        el('strong', { text: t.name || '下载任务', title: t.url }),
        el('span', { class: 'offline-task-url', text: t.url, title: t.url }),
      ]),
      badge,
    ]);
    const track = el('div', { class: 'progress-track' }, [
      el('div', { class: `progress-fill${t.status === 'failed' ? ' bad' : ''}`, style: `width:${Math.max(0, Math.min(100, pct))}%` }),
    ]);
    const actionBtn = el('button', { class: `btn ghost small${active ? ' danger' : ''}`, type: 'button', text: active ? '取消' : '移除' });
    actionBtn.addEventListener('click', () => {
      if (active) submitOp('offlineCancel', { id: t.id }, null, { quiet: true }).catch(() => {});
      else submitOp('offlineRemove', { id: t.id }, null, { quiet: true }).catch(() => {});
    });
    const foot = el('div', { class: 'offline-task-foot' }, [
      el('span', { class: 'offline-task-meta', text: metaParts.join(' · ') || '—' }),
      actionBtn,
    ]);
    box.appendChild(el('div', { class: 'offline-task' }, [head, track, foot]));
  }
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
    'storageChip', 'modeChip', 'keyBtn', 'dropzone', 'fileInput', 'dzHint', 'pickBtn',
    'viewFilesBtn', 'viewTrashBtn', 'newFolderBtn', 'newTextBtn', 'searchInput', 'sortBy', 'sortDirBtn',
    'breadcrumb', 'emptyTrashBtn', 'batchBar', 'batchCount', 'batchDownload', 'batchMove', 'batchDelete', 'batchClear',
    'selectAll', 'colName', 'colTime', 'fileList',
    'refreshBtn', 'queuePanel', 'storageBody', 'toasts',
    'unlockOverlay', 'unlockInput', 'unlockError', 'unlockBtn', 'unlockCancel',
    'editorOverlay', 'editorTitle', 'editorHint', 'editorName', 'editorArea', 'editorStatus', 'editorCancel', 'editorSave',
    'previewOverlay', 'previewTitle', 'previewEdit', 'previewDownload', 'previewClose', 'previewBody',
    'offlineBtn', 'offlineOverlay', 'offlineTarget', 'offlineUrl', 'offlineAddBtn', 'offlineRefresh', 'offlineTasks', 'offlineClose',
    'renameOverlay', 'renameTitle', 'renameInput', 'renameCancel', 'renameSave',
    'mkdirOverlay', 'mkdirSub', 'mkdirInput', 'mkdirCancel', 'mkdirSave',
    'moveOverlay', 'moveSub', 'moveList', 'moveCancel', 'moveConfirm',
    'confirmOverlay', 'confirmTitle', 'confirmMessage', 'confirmCancel', 'confirmOk',
  ];
  for (const id of ids) els[id] = document.getElementById(id);
}

function bindEvents() {
  // 上传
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

  // 视图切换与工具栏
  els.viewFilesBtn.addEventListener('click', () => setView('files'));
  els.viewTrashBtn.addEventListener('click', () => setView('trash'));
  els.newFolderBtn.addEventListener('click', openMkdir);
  els.newTextBtn.addEventListener('click', openEditorNew);
  els.searchInput.addEventListener('input', () => {
    state.search = els.searchInput.value;
    renderList();
  });
  els.sortBy.addEventListener('change', () => {
    state.sort.by = els.sortBy.value;
    renderList();
  });
  els.sortDirBtn.addEventListener('click', () => {
    state.sort.dir = state.sort.dir === 'asc' ? 'desc' : 'asc';
    renderList();
  });
  els.refreshBtn.addEventListener('click', () => {
    pollStatus();
    requestList();
  });
  els.emptyTrashBtn.addEventListener('click', () => {
    if (!state.trash.length) return;
    openConfirm({
      title: '清空回收站',
      message: `将彻底删除回收站中的 ${state.trash.length} 项内容，无法恢复。`,
      confirmText: '清空回收站',
      onConfirm: () => queueEmptyTrash(),
    });
  });

  // 选择与批量
  els.selectAll.addEventListener('change', () => {
    const items = visibleItems();
    if (els.selectAll.checked) {
      for (const it of items) state.selected.add(it.id);
    } else {
      state.selected.clear();
    }
    renderList();
  });
  els.batchDownload.addEventListener('click', () => { batchDownload().catch(() => {}); });
  els.batchMove.addEventListener('click', batchMove);
  els.batchDelete.addEventListener('click', batchDelete);
  els.batchClear.addEventListener('click', batchClear);

  // 口令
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

  // 编辑器
  els.editorCancel.addEventListener('click', closeEditor);
  els.editorSave.addEventListener('click', () => { saveEditor().catch(() => toast('保存失败', 'error')); });
  els.editorArea.addEventListener('input', updateEditorStatus);
  els.editorArea.addEventListener('keydown', (e) => {
    if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 's') {
      e.preventDefault();
      saveEditor().catch(() => toast('保存失败', 'error'));
      return;
    }
    if (e.key === 'Tab') {
      e.preventDefault();
      const area = els.editorArea;
      const start = area.selectionStart;
      const end = area.selectionEnd;
      area.value = `${area.value.slice(0, start)}  ${area.value.slice(end)}`;
      area.selectionStart = start + 2;
      area.selectionEnd = start + 2;
      updateEditorStatus();
    }
    if (e.key === 'Escape') closeEditor();
  });

  // 预览
  els.previewClose.addEventListener('click', closePreview);
  els.previewDownload.addEventListener('click', () => {
    if (state.previewItem) queueDownload(state.previewItem, 'save').catch(() => {});
  });
  els.previewEdit.addEventListener('click', () => {
    const item = state.previewItem;
    closePreview();
    if (item) queueDownload(item, 'edit').catch(() => {});
  });

  // 重命名
  els.renameCancel.addEventListener('click', closeRename);
  els.renameSave.addEventListener('click', saveRename);
  els.renameInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') saveRename();
    if (e.key === 'Escape') closeRename();
  });

  // 新建文件夹
  els.mkdirCancel.addEventListener('click', closeMkdir);
  els.mkdirSave.addEventListener('click', () => { saveMkdir().catch(() => toast('新建文件夹失败', 'error')); });
  els.mkdirInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') saveMkdir().catch(() => toast('新建文件夹失败', 'error'));
    if (e.key === 'Escape') closeMkdir();
  });

  // 移动
  els.moveCancel.addEventListener('click', closeMove);
  els.moveConfirm.addEventListener('click', () => { confirmMove().catch(() => toast('移动失败', 'error')); });

  // 确认
  els.confirmCancel.addEventListener('click', closeConfirm);
  els.confirmOk.addEventListener('click', runConfirm);

  // 离线下载
  els.offlineBtn.addEventListener('click', openOffline);
  els.offlineClose.addEventListener('click', closeOffline);
  els.offlineAddBtn.addEventListener('click', () => { addOfflineTask().catch(() => toast('提交失败', 'error')); });
  els.offlineUrl.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') {
      e.preventDefault();
      addOfflineTask().catch(() => toast('提交失败', 'error'));
    }
  });
  els.offlineRefresh.addEventListener('click', () => pollOffline());

  // 网络状态
  window.addEventListener('online', () => {
    if (!state.unlocked) resume();
    else scheduleFlush(0);
  });
  window.addEventListener('offline', () => {
    state.serverOnline = false;
    renderQueue();
    renderModeChip();
  });

  // 点击遮罩不关闭弹窗（避免误触丢失编辑内容）；Esc 关闭部分弹窗
  document.addEventListener('keydown', (e) => {
    if (e.key !== 'Escape') return;
    if (!els.previewOverlay.classList.contains('hidden')) closePreview();
    else if (!els.mkdirOverlay.classList.contains('hidden')) closeMkdir();
    else if (!els.moveOverlay.classList.contains('hidden')) closeMove();
    else if (!els.renameOverlay.classList.contains('hidden')) closeRename();
    else if (!els.confirmOverlay.classList.contains('hidden')) closeConfirm();
    else if (!els.offlineOverlay.classList.contains('hidden') && document.activeElement !== els.offlineUrl) closeOffline();
  });
}

boot().catch((err) => {
  console.error('boot failed', err);
});
