'use strict';

const fsp = require('node:fs/promises');

const MAX_TEXT_BYTES = 1536 * 1024; // 在线文本编辑器单文件上限 1.5 MB

function opError(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

// 过滤路径分隔符与控制字符，避免文件名引发路径问题
function sanitizeName(raw) {
  let name = String(raw == null ? '' : raw)
    .replace(/[\u0000-\u001f\u007f\\/:*?"<>|]/g, '_')
    .replace(/\s+/g, ' ')
    .trim();
  if (!name || name === '.' || name === '..') name = '未命名';
  if (name.length > 180) name = name.slice(0, 180);
  return name;
}

function requireLive(store, id) {
  const rec = store.get(String(id || ''));
  if (!rec || rec.trashedAt) throw opError('NOT_FOUND', '文件或文件夹不存在，可能已被删除');
  return rec;
}

// 统一的网盘操作执行器：本机直连队列与云端桥接共用同一份实现。
// 返回 { result, outputBuf? }；下载操作通过 outputBuf 回传文件内容。
async function execute(store, job, inputBuf) {
  const p = job.payload || {};
  switch (job.op) {
    case 'list':
      return { result: { files: store.list(), trash: store.trash(), stats: store.stats() } };

    case 'upload': {
      if (!inputBuf) throw opError('EMPTY_FILE', '没有收到文件内容');
      const item = await store.putFile(job.id, inputBuf, {
        name: sanitizeName(p.name),
        mime: p.mime || 'application/octet-stream',
        parentId: p.parentId || null,
      });
      return { result: { item } };
    }

    case 'mkdir': {
      const item = await store.mkdir(job.id, sanitizeName(p.name), p.parentId || null);
      return { result: { item } };
    }

    case 'saveText': {
      const content = String(p.content == null ? '' : p.content);
      if (Buffer.byteLength(content, 'utf8') > MAX_TEXT_BYTES) {
        throw opError('TEXT_TOO_LARGE', '文本超过在线编辑器上限（1.5 MB）');
      }
      let item;
      if (p.id) {
        const rec = requireLive(store, p.id);
        if (rec.kind !== 'file') throw opError('NOT_FILE', '该目标不是文件');
        item = await store.writeText(rec.id, {
          name: p.name ? sanitizeName(p.name) : rec.name,
          parentId: rec.parentId,
          content,
        });
      } else {
        item = await store.writeText(job.id, {
          name: sanitizeName(p.name || '未命名.txt'),
          parentId: p.parentId || null,
          content,
        });
      }
      return { result: { item } };
    }

    case 'download': {
      const rec = requireLive(store, p.id);
      if (rec.kind !== 'file') throw opError('IS_FOLDER', '文件夹不支持直接下载');
      const buf = await fsp.readFile(store.blobPath(rec.id));
      return { result: { file: { ...rec } }, outputBuf: buf };
    }

    case 'rename': {
      const item = await store.renameItem(String(p.id || ''), sanitizeName(p.name));
      if (!item) throw opError('NOT_FOUND', '文件或文件夹不存在');
      return { result: { item } };
    }

    case 'move': {
      const ids = Array.isArray(p.ids) ? p.ids : (p.id ? [p.id] : []);
      if (!ids.length) throw opError('EMPTY_SELECTION', '没有选择要移动的项目');
      const moved = await store.moveItems(ids, p.targetId || null);
      return { result: { moved } };
    }

    case 'delete': {
      const trashed = await store.softDelete(String(p.id || ''));
      if (!trashed) throw opError('NOT_FOUND', '文件或文件夹不存在');
      return { result: { ok: true, trashed } };
    }

    case 'restore': {
      const restored = await store.restore(String(p.id || ''));
      if (!restored) throw opError('NOT_FOUND', '回收站中没有该项目');
      return { result: { ok: true, restored } };
    }

    case 'purge': {
      const purged = await store.purge(String(p.id || ''));
      if (!purged) throw opError('NOT_FOUND', '回收站中没有该项目');
      return { result: { ok: true, purged } };
    }

    case 'emptyTrash': {
      const purged = await store.emptyTrash();
      return { result: { ok: true, purged } };
    }

    case 'offlineAdd': {
      const mgr = store.downloads;
      if (!mgr) throw opError('UNAVAILABLE', '离线下载当前不可用');
      const task = mgr.add({ url: p.url, parentId: p.parentId || null, id: job.id });
      return { result: { task } };
    }

    case 'offlineTasks': {
      const mgr = store.downloads;
      return { result: { tasks: mgr ? mgr.list() : [] } };
    }

    case 'offlineCancel': {
      const mgr = store.downloads;
      if (!mgr) throw opError('UNAVAILABLE', '离线下载当前不可用');
      const task = mgr.cancel(String(p.id || ''));
      return { result: { task } };
    }

    case 'offlineRemove': {
      const mgr = store.downloads;
      if (!mgr) throw opError('UNAVAILABLE', '离线下载当前不可用');
      mgr.remove(String(p.id || ''));
      return { result: { ok: true } };
    }

    default:
      throw opError('UNKNOWN_OP', `不支持的队列操作：${job.op}`);
  }
}

module.exports = { execute, sanitizeName, opError, MAX_TEXT_BYTES };
