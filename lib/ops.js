'use strict';

const fsp = require('node:fs/promises');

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
  if (!name || name === '.' || name === '..') name = '未命名文件';
  if (name.length > 180) name = name.slice(0, 180);
  return name;
}

// 统一的网盘操作执行器：本机直连队列与云端桥接共用同一份实现。
// 返回 { result, outputBuf? }；下载操作通过 outputBuf 回传文件内容。
async function execute(store, job, inputBuf) {
  const payload = job.payload || {};
  switch (job.op) {
    case 'list':
      return { result: { files: store.list() } };

    case 'upload': {
      if (!inputBuf) throw opError('EMPTY_FILE', '没有收到文件内容');
      const file = await store.putFile(job.id, inputBuf, {
        name: sanitizeName(payload.name),
        mime: payload.mime || 'application/octet-stream',
      });
      return { result: { file } };
    }

    case 'download': {
      const file = store.get(String(payload.id || ''));
      if (!file) throw opError('NOT_FOUND', '文件不存在或已被删除');
      const buf = await fsp.readFile(store.blobPath(file.id));
      return { result: { file: { ...file } }, outputBuf: buf };
    }

    case 'rename': {
      const file = await store.renameFile(String(payload.id || ''), sanitizeName(payload.name));
      if (!file) throw opError('NOT_FOUND', '文件不存在或已被删除');
      return { result: { file } };
    }

    case 'delete': {
      const ok = await store.deleteFile(String(payload.id || ''));
      if (!ok) throw opError('NOT_FOUND', '文件不存在或已被删除');
      return { result: { ok: true } };
    }

    default:
      throw opError('UNKNOWN_OP', `不支持的队列操作：${job.op}`);
  }
}

module.exports = { execute, sanitizeName, opError };
