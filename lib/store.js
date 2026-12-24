'use strict';

const fsp = require('node:fs/promises');
const path = require('node:path');

// 本机文件型数据库：data/db.json 保存索引，data/blobs/<id> 保存文件本体。
// 整个 data/ 目录自包含，复制到其他机器即可复用与迁移。
class LocalStore {
  constructor(dataDir) {
    this.dir = path.resolve(dataDir);
    this.dbFile = path.join(this.dir, 'db.json');
    this.blobsDir = path.join(this.dir, 'blobs');
    this.incomingDir = path.join(this.dir, 'incoming');
    this.db = { version: 1, files: [], updatedAt: null };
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
    }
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

  list() {
    return this.db.files
      .map((f) => ({ ...f }))
      .sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt)));
  }

  get(id) {
    return this.db.files.find((f) => f.id === id) || null;
  }

  blobPath(id) {
    return path.join(this.blobsDir, id);
  }

  // 上传写入（幂等：同一任务 id 重试时覆盖原记录，不会产生重复条目）
  async putFile(id, buf, { name, mime }) {
    return this._serial(async () => {
      await fsp.writeFile(this.blobPath(id), buf);
      const now = new Date().toISOString();
      const existing = this.db.files.find((f) => f.id === id);
      if (existing) {
        existing.name = name;
        existing.size = buf.length;
        existing.mime = mime || 'application/octet-stream';
        existing.updatedAt = now;
        await this._save();
        return { ...existing };
      }
      const rec = {
        id,
        name,
        size: buf.length,
        mime: mime || 'application/octet-stream',
        createdAt: now,
        updatedAt: now,
      };
      this.db.files.push(rec);
      await this._save();
      return { ...rec };
    });
  }

  async renameFile(id, name) {
    return this._serial(async () => {
      const f = this.get(id);
      if (!f) return null;
      f.name = name;
      f.updatedAt = new Date().toISOString();
      await this._save();
      return { ...f };
    });
  }

  async deleteFile(id) {
    return this._serial(async () => {
      const idx = this.db.files.findIndex((f) => f.id === id);
      if (idx === -1) return false;
      this.db.files.splice(idx, 1);
      await this._save();
      await fsp.rm(this.blobPath(id), { force: true });
      return true;
    });
  }

  stats() {
    return {
      files: this.db.files.length,
      bytes: this.db.files.reduce((sum, f) => sum + Number(f.size || 0), 0),
      updatedAt: this.db.updatedAt,
    };
  }
}

module.exports = { LocalStore };
