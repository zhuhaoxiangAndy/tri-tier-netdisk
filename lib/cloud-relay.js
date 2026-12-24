'use strict';

const fsp = require('node:fs/promises');
const path = require('node:path');

const MAX_ACTIVE_JOBS = 500;
const FINISHED_TTL_MS = 60 * 60 * 1000; // 完成的任务与结果保留 1 小时
const RUNNING_LEASE_MS = 5 * 60 * 1000; // 本机后端领取任务后的处理租约
const MAX_UPLOAD_BYTES = 64 * 1024 * 1024; // 中继单文件上限 64 MB
const AGENT_ONLINE_MS = 45 * 1000; // 长轮询 25 秒，45 秒内有心跳视为在线

function relayError(code, message, status) {
  const err = new Error(message);
  err.code = code;
  err.status = status || 400;
  return err;
}

// 第三级队列：云端部署实例上的中继队列。
// 只做公网入口与任务缓冲，文件本体保存在本机 data/ 目录。
class CloudRelay {
  constructor({ dir }) {
    this.dir = dir;
    this.blobsDir = path.join(dir, 'blobs');
    this.maxUploadBytes = MAX_UPLOAD_BYTES;
    this.jobs = new Map();
    this.pending = [];
    this.waiters = [];
    this.agent = { lastSeen: 0 };
    this._sweeper = null;
  }

  async init() {
    await fsp.mkdir(this.blobsDir, { recursive: true });
    this._sweeper = setInterval(() => {
      this._sweep().catch(() => {});
    }, 60 * 1000);
    if (this._sweeper.unref) this._sweeper.unref();
  }

  stop() {
    if (this._sweeper) clearInterval(this._sweeper);
  }

  has(id) {
    return this.jobs.has(id);
  }

  inputBlobPath(id) {
    return path.join(this.blobsDir, `in-${id}`);
  }

  outputBlobPath(id) {
    return path.join(this.blobsDir, `out-${id}`);
  }

  touchAgent() {
    this.agent.lastSeen = Date.now();
  }

  registerJob(job) {
    if (this.jobs.has(job.id)) return this.jobs.get(job.id);
    if (this.pending.length + this._count('running') >= MAX_ACTIVE_JOBS) {
      throw relayError('QUEUE_FULL', '云端队列已满，请稍后再试', 429);
    }
    const now = Date.now();
    const rec = {
      id: job.id,
      op: job.op,
      payload: job.payload || {},
      status: 'pending',
      result: null,
      error: null,
      hasInput: Boolean(job.hasInput),
      hasOutput: false,
      createdAt: now,
      updatedAt: now,
    };
    this.jobs.set(rec.id, rec);
    this.pending.push(rec.id);
    this._notify();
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
      blobId: job.hasOutput ? job.id : undefined,
      createdAt: job.createdAt,
      updatedAt: job.updatedAt,
    };
  }

  markOutput(id) {
    const job = this.jobs.get(id);
    if (!job) return false;
    job.hasOutput = true;
    job.updatedAt = Date.now();
    return true;
  }

  complete(id, body) {
    const job = this.jobs.get(id);
    if (!job) throw relayError('NOT_FOUND', '任务不存在或已过期', 404);
    if (job.status === 'done' || job.status === 'failed') return job;
    if (body && body.ok) {
      job.status = 'done';
      job.result = body.result || {};
      if (job.hasOutput) job.result = { ...job.result, blobId: id };
    } else {
      job.status = 'failed';
      const error = (body && body.error) || {};
      job.error = {
        code: error.code || 'OP_FAILED',
        message: error.message || '本机后端处理失败',
      };
    }
    job.updatedAt = Date.now();
    return job;
  }

  async pull(waitMs) {
    this.touchAgent();
    const deadline = Date.now() + Math.max(0, waitMs);
    for (;;) {
      this._reclaim();
      const job = this._takePending();
      if (job) return job;
      const remain = deadline - Date.now();
      if (remain <= 0) return null;
      const woke = await new Promise((resolve) => {
        const waiter = {
          resolve,
          timer: setTimeout(() => {
            const idx = this.waiters.indexOf(waiter);
            if (idx >= 0) this.waiters.splice(idx, 1);
            resolve(false);
          }, remain),
        };
        this.waiters.push(waiter);
      });
      if (woke) continue;
      if (!this.pending.length) return null;
    }
  }

  status() {
    return {
      cloud: this.counts(),
      agent: {
        connected: Date.now() - this.agent.lastSeen < AGENT_ONLINE_MS,
        lastSeen: this.agent.lastSeen || null,
      },
    };
  }

  counts() {
    const counts = { pending: 0, running: 0, done: 0, failed: 0 };
    for (const job of this.jobs.values()) counts[job.status] = (counts[job.status] || 0) + 1;
    return counts;
  }

  _count(status) {
    let n = 0;
    for (const job of this.jobs.values()) if (job.status === status) n += 1;
    return n;
  }

  _takePending() {
    while (this.pending.length) {
      const id = this.pending.shift();
      const job = this.jobs.get(id);
      if (!job || job.status !== 'pending') continue;
      job.status = 'running';
      job.updatedAt = Date.now();
      return { id: job.id, op: job.op, payload: job.payload, hasInput: job.hasInput };
    }
    return null;
  }

  _reclaim() {
    const now = Date.now();
    for (const job of this.jobs.values()) {
      if (job.status === 'running' && now - job.updatedAt > RUNNING_LEASE_MS) {
        job.status = 'pending';
        job.updatedAt = now;
        this.pending.push(job.id);
      }
    }
  }

  _notify() {
    const waiters = this.waiters.splice(0);
    for (const waiter of waiters) {
      clearTimeout(waiter.timer);
      waiter.resolve(true);
    }
  }

  async _sweep() {
    const cutoff = Date.now() - FINISHED_TTL_MS;
    for (const [id, job] of this.jobs) {
      if ((job.status === 'done' || job.status === 'failed') && job.updatedAt < cutoff) {
        this.jobs.delete(id);
        await fsp.rm(this.inputBlobPath(id), { force: true }).catch(() => {});
        await fsp.rm(this.outputBlobPath(id), { force: true }).catch(() => {});
      }
    }
  }
}

module.exports = { CloudRelay, MAX_UPLOAD_BYTES };
