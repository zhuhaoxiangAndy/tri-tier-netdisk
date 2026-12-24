'use strict';

const fsp = require('node:fs/promises');
const ops = require('./ops');

const FINISHED_TTL_MS = 30 * 60 * 1000; // 已完成/失败任务保留 30 分钟供前端取结果

// 第二级队列：本机数据后端的持久队列（data/queue.json）。
// 任务按入队顺序串行执行，进程重启后未完成任务会自动恢复执行。
class LocalQueue {
  constructor({ file, store }) {
    this.file = file;
    this.store = store;
    this.jobs = new Map();
    this.order = [];
    this.running = false;
    this._saveChain = Promise.resolve();
  }

  async init() {
    try {
      const raw = await fsp.readFile(this.file, 'utf8');
      const data = JSON.parse(raw);
      for (const job of data.jobs || []) {
        if (job.status === 'running') job.status = 'pending'; // 崩溃恢复
        this.jobs.set(job.id, job);
        if (job.status === 'pending') this.order.push(job.id);
      }
    } catch (err) {
      if (err.code !== 'ENOENT') throw err;
    }
    this._prune();
    await this._save();
    this._kick();
  }

  enqueue(job) {
    if (this.jobs.has(job.id)) return this.jobs.get(job.id);
    const now = Date.now();
    const rec = {
      id: job.id,
      op: job.op,
      payload: job.payload || {},
      inputFile: job.inputFile || null,
      status: 'pending',
      result: null,
      error: null,
      createdAt: now,
      updatedAt: now,
    };
    this.jobs.set(rec.id, rec);
    this.order.push(rec.id);
    this._save();
    this._kick();
    return rec;
  }

  view(id) {
    const job = this.jobs.get(id);
    if (!job) return null;
    return {
      id: job.id,
      op: job.op,
      status: job.status,
      result: job.result,
      error: job.error,
      blobId: job.status === 'done' && job.op === 'download' && job.result && job.result.file ? job.result.file.id : undefined,
      createdAt: job.createdAt,
      updatedAt: job.updatedAt,
    };
  }

  counts() {
    const counts = { pending: 0, running: 0, done: 0, failed: 0 };
    for (const job of this.jobs.values()) counts[job.status] = (counts[job.status] || 0) + 1;
    return counts;
  }

  _save() {
    this._saveChain = this._saveChain.then(async () => {
      const tmp = `${this.file}.tmp`;
      await fsp.writeFile(tmp, JSON.stringify({ jobs: Array.from(this.jobs.values()) }), 'utf8');
      await fsp.rename(tmp, this.file);
    }).catch((err) => {
      console.error('[local-queue] 保存队列失败：', err.message);
    });
    return this._saveChain;
  }

  _prune() {
    const cutoff = Date.now() - FINISHED_TTL_MS;
    for (const [id, job] of this.jobs) {
      if ((job.status === 'done' || job.status === 'failed') && job.updatedAt < cutoff) {
        this.jobs.delete(id);
      }
    }
  }

  _kick() {
    if (this.running) return;
    this.running = true;
    this._run().catch((err) => {
      console.error('[local-queue] 队列处理异常：', err);
    }).finally(() => {
      this.running = false;
      if (this.order.length) this._kick();
    });
  }

  async _run() {
    while (this.order.length) {
      const id = this.order.shift();
      const job = this.jobs.get(id);
      if (!job || job.status !== 'pending') continue;
      job.status = 'running';
      job.updatedAt = Date.now();
      await this._save();
      try {
        let inputBuf = null;
        if (job.op === 'upload' && job.inputFile) inputBuf = await fsp.readFile(job.inputFile);
        const out = await ops.execute(this.store, job, inputBuf);
        job.result = out.result;
        job.status = 'done';
      } catch (err) {
        job.status = 'failed';
        job.error = { code: err.code || 'OP_FAILED', message: err.message || String(err) };
      } finally {
        if (job.inputFile) {
          await fsp.rm(job.inputFile, { force: true }).catch(() => {});
          job.inputFile = null;
        }
        job.updatedAt = Date.now();
        await this._save();
      }
    }
    this._prune();
    if (this.jobs.size) await this._save();
  }
}

module.exports = { LocalQueue };
