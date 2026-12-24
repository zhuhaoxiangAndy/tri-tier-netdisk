'use strict';

const fsp = require('node:fs/promises');
const path = require('node:path');

// 本机文件型数据库（v2）：
//   data/db.json 保存索引（文件 + 文件夹 + 回收站标记），data/blobs/<id> 保存文件本体。
//   整个 data/ 目录自包含，复制到其他机器即可复用与迁移。
class LocalStore {
  constructor(dataDir) {
    this.dir = path.resolve(dataDir);
    this.dbFile = path.join(this.dir, 'db.json');
    this.blobsDir = path.join(this.dir, 'blobs');
    this.incomingDir = path.join(this.dir, 'incoming');
    this.db = { version: 2, files: [], updatedAt: null };
    this._lock = Promise.resolve();
  }

  async init() {
    await fsp.mkdir(this.blobsDir, { recursive: true });
    await fsp.mkdir(this.incomingDir, { recursive: true });
    try {
      const raw = await fsp.readFile(this.dbFile, 'utf8');
      const parsed = JSON.parse(raw);
      if (parsed && Array.isArray(parsed.files)) this.db = parsed;
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
      await this._save();
      return;
    }
    if (this._migrate()) await this._save();
  }

  // v1 → v2：旧记录补齐 kind / parentId / trashedAt
  _migrate() {
    let changed = false;
    for (const rec of this.db.files) {
      if (!rec.kind) { rec.kind = 'file'; changed = true; }
      if (rec.parentId === undefined) { rec.parentId = null; changed = true; }
      if (rec.trashedAt === undefined) { rec.trashedAt = null; changed = true; }
    }
    if (this.db.version !== 2) { this.db.version = 2; changed = true; }
    return changed;
  }

  _serial(fn) {
    const run = this._lock.then(fn, fn);
    this._lock = run.catch(() => {});
    return run;
  }

  async _save() {
    this.db.updatedAt = new Date().toISOString();
    const tmp = `${this.dbFile}.${process.pid}.tmp`;
    await fsp.writeFile(tmp, JSON.stringify(this.db, null, 2), 'utf8');
    await fsp.rename(tmp, this.dbFile);
  }

  _liveRecords() {
    return this.db.files.filter((r) => !r.trashedAt);
  }

  _isLive(id) {
    const r = this.get(id);
    return Boolean(r && !r.trashedAt);
  }

  list() {
    return this._liveRecords()
      .map((r) => ({ ...r }))
      .sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt)));
  }

  // 回收站顶层条目：自身已删除、但父级仍在正常目录中的条目
  trash() {
    return this.db.files
      .filter((r) => r.trashedAt && (!r.parentId || this._isLive(r.parentId)))
      .map((r) => ({ ...r }))
      .sort((a, b) => String(b.trashedAt).localeCompare(String(a.trashedAt)));
  }

  get(id) {
    return this.db.files.find((r) => r.id === id) || null;
  }

  blobPath(id) {
    return path.join(this.blobsDir, id);
  }

  _descendants(id) {
    const out = [];
    const stack = [id];
    while (stack.length) {
      const cur = stack.pop();
      for (const rec of this.db.files) {
        if (rec.parentId === cur) {
          out.push(rec);
          stack.push(rec.id);
        }
      }
    }
    return out;
  }

  _subtree(id) {
    const root = this.get(id);
    return root ? [root, ...this._descendants(id)] : [];
  }

  _isDescendant(candidateId, ancestorId) {
    if (!candidateId) return false;
    if (candidateId === ancestorId) return true;
    let cur = this.get(candidateId);
    while (cur && cur.parentId) {
      if (cur.parentId === ancestorId) return true;
      cur = this.get(cur.parentId);
    }
    return false;
  }

  // 父级不存在、不是文件夹或已在回收站时退回根目录，避免出现不可见孤儿
  _parentOrNull(parentId) {
    if (!parentId) return null;
    const p = this.get(parentId);
    return p && p.kind === 'folder' && !p.trashedAt ? parentId : null;
  }

  // 上传写入（幂等：同一任务 id 重试时覆盖原记录）
  async putFile(id, buf, { name, mime, parentId }) {
    return this._serial(async () => {
      await fsp.writeFile(this.blobPath(id), buf);
      const now = new Date().toISOString();
      const existing = this.get(id);
      if (existing && existing.kind === 'file') {
        existing.name = name;
        existing.size = buf.length;
        existing.mime = mime || 'application/octet-stream';
        existing.parentId = this._parentOrNull(parentId);
        existing.trashedAt = null;
        existing.updatedAt = now;
        await this._save();
        return { ...existing };
      }
      const rec = {
        id,
        kind: 'file',
        name,
        size: buf.length,
        mime: mime || 'application/octet-stream',
        parentId: this._parentOrNull(parentId),
        trashedAt: null,
        createdAt: now,
        updatedAt: now,
      };
      this.db.files.push(rec);
      await this._save();
      return { ...rec };
    });
  }

  async mkdir(id, name, parentId) {
    return this._serial(async () => {
      const existing = this.get(id);
      if (existing) return { ...existing };
      const now = new Date().toISOString();
      const rec = {
        id,
        kind: 'folder',
        name,
        size: 0,
        mime: null,
        parentId: this._parentOrNull(parentId),
        trashedAt: null,
        createdAt: now,
        updatedAt: now,
      };
      this.db.files.push(rec);
      await this._save();
      return { ...rec };
    });
  }

  // 文本编辑器保存：带 id 为覆盖已有文本文件，不带 id 为新建文本文件
  async writeText(id, { name, parentId, content }) {
    const buf = Buffer.from(String(content == null ? '' : content), 'utf8');
    return this._serial(async () => {
      const now = new Date().toISOString();
      const existing = id ? this.get(id) : null;
      if (existing && existing.kind === 'file') {
        await fsp.writeFile(this.blobPath(existing.id), buf);
        existing.name = name || existing.name;
        existing.size = buf.length;
        existing.mime = 'text/plain; charset=utf-8';
        existing.updatedAt = now;
        await this._save();
        return { ...existing };
      }
      const newId = id || `text-${Date.now()}`;
      await fsp.writeFile(this.blobPath(newId), buf);
      const rec = {
        id: newId,
        kind: 'file',
        name: name || '未命名.txt',
        size: buf.length,
        mime: 'text/plain; charset=utf-8',
        parentId: this._parentOrNull(parentId),
        trashedAt: null,
        createdAt: now,
        updatedAt: now,
      };
      this.db.files.push(rec);
      await this._save();
      return { ...rec };
    });
  }

  async renameItem(id, name) {
    return this._serial(async () => {
      const rec = this.get(id);
      if (!rec || rec.trashedAt) return null;
      rec.name = name;
      rec.updatedAt = new Date().toISOString();
      await this._save();
      return { ...rec };
    });
  }

  async moveItems(ids, targetId) {
    return this._serial(async () => {
      let target = null;
      if (targetId) {
        target = this.get(targetId);
        if (!target || target.kind !== 'folder' || target.trashedAt) {
          const err = new Error('目标文件夹不存在或已在回收站');
          err.code = 'BAD_TARGET';
          throw err;
        }
      }
      // 先整体校验，再统一修改，避免部分生效
      const recs = [];
      for (const id of ids) {
        const rec = this.get(id);
        if (!rec || rec.trashedAt) continue;
        if (rec.kind === 'folder' && targetId && this._isDescendant(targetId, rec.id)) {
          const err = new Error('不能把文件夹移动到自身或其子文件夹中');
          err.code = 'BAD_TARGET';
          throw err;
        }
        recs.push(rec);
      }
      const now = new Date().toISOString();
      const moved = [];
      for (const rec of recs) {
        rec.parentId = targetId || null;
        rec.updatedAt = now;
        moved.push({ ...rec });
      }
      if (moved.length) await this._save();
      return moved;
    });
  }

  // 软删除：移入回收站（文件夹连带其所有后代）
  async softDelete(id) {
    return this._serial(async () => {
      const rec = this.get(id);
      if (!rec || rec.trashedAt) return 0;
      const now = new Date().toISOString();
      let count = 0;
      for (const node of this._subtree(id)) {
        if (!node.trashedAt) {
          node.trashedAt = now;
          node.updatedAt = now;
          count += 1;
        }
      }
      if (count) await this._save();
      return count;
    });
  }

  async restore(id) {
    return this._serial(async () => {
      const rec = this.get(id);
      if (!rec || !rec.trashedAt) return 0;
      const now = new Date().toISOString();
      // 原父目录仍在回收站中时，还原到根目录
      if (rec.parentId) {
        const parent = this.get(rec.parentId);
        if (!parent || parent.trashedAt) rec.parentId = null;
      }
      let count = 0;
      for (const node of this._subtree(id)) {
        if (node.trashedAt) {
          node.trashedAt = null;
          node.updatedAt = now;
          count += 1;
        }
      }
      if (count) await this._save();
      return count;
    });
  }

  async _purgeSubtree(id) {
    const nodes = this._subtree(id);
    for (const node of nodes) {
      if (node.kind === 'file') await fsp.rm(this.blobPath(node.id), { force: true }).catch(() => {});
    }
    const ids = new Set(nodes.map((n) => n.id));
    this.db.files = this.db.files.filter((r) => !ids.has(r.id));
    return nodes.length;
  }

  async purge(id) {
    return this._serial(async () => {
      const rec = this.get(id);
      if (!rec || !rec.trashedAt) return 0;
      const count = await this._purgeSubtree(id);
      await this._save();
      return count;
    });
  }

  async emptyTrash() {
    return this._serial(async () => {
      const roots = this.db.files.filter((r) => r.trashedAt && (!r.parentId || this._isLive(r.parentId)));
      let count = 0;
      for (const root of roots) count += await this._purgeSubtree(root.id);
      if (count) await this._save();
      return count;
    });
  }

  // 从磁盘已有文件写入（离线下载完成后移入数据目录；同盘直接重命名，跨盘退回复制）
  async putFileFromPath(id, srcPath, { name, mime, parentId }) {
    return this._serial(async () => {
      const dest = this.blobPath(id);
      try {
        await fsp.rename(srcPath, dest);
      } catch (err) {
        await fsp.copyFile(srcPath, dest);
        await fsp.rm(srcPath, { force: true }).catch(() => {});
      }
      const stat = await fsp.stat(dest);
      const now = new Date().toISOString();
      const existing = this.get(id);
      if (existing && existing.kind === 'file') {
        existing.name = name;
        existing.size = stat.size;
        existing.mime = mime || 'application/octet-stream';
        existing.parentId = this._parentOrNull(parentId);
        existing.trashedAt = null;
        existing.updatedAt = now;
        await this._save();
        return { ...existing };
      }
      const rec = {
        id,
        kind: 'file',
        name,
        size: stat.size,
        mime: mime || 'application/octet-stream',
        parentId: this._parentOrNull(parentId),
        trashedAt: null,
        createdAt: now,
        updatedAt: now,
      };
      this.db.files.push(rec);
      await this._save();
      return { ...rec };
    });
  }

  stats() {
    const live = this._liveRecords();
    const trashed = this.db.files.filter((r) => r.trashedAt);
    const sumBytes = (arr) => arr.reduce((s, r) => s + (r.kind === 'file' ? Number(r.size || 0) : 0), 0);
    return {
      files: live.filter((r) => r.kind === 'file').length,
      folders: live.filter((r) => r.kind === 'folder').length,
      bytes: sumBytes(live),
      trashItems: trashed.length,
      trashBytes: sumBytes(trashed),
    };
  }
}

module.exports = { LocalStore };
