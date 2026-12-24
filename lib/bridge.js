'use strict';

const ops = require('./ops');

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// 本机数据后端的云端桥接代理：主动向部署实例发起长轮询，领取云端队列中的任务，
// 在本机 data/ 目录上执行，再把结果回传给云端中继供前端读取。
class CloudBridge {
  constructor({ cloudUrl, key, store }) {
    this.cloudUrl = String(cloudUrl || '').replace(/\/+$/, '');
    this.key = key || '';
    this.store = store;
    this.stopped = false;
    this.connected = false;
    this.lastSeen = null;
    this.lastError = null;
    this._loopPromise = null;
  }

  start() {
    this.stopped = false;
    this._loopPromise = this._loop();
  }

  stop() {
    this.stopped = true;
  }

  status() {
    return {
      configured: true,
      connected: this.connected,
      lastSeen: this.lastSeen,
      lastError: this.lastError,
      url: this.cloudUrl,
    };
  }

  _headers(extra) {
    const headers = { ...(extra || {}) };
    if (this.key) headers['x-netdisk-key'] = this.key;
    return headers;
  }

  async _loop() {
    while (!this.stopped) {
      try {
        const res = await fetch(`${this.cloudUrl}/api/agent/pull?wait=25`, {
          headers: this._headers(),
          signal: AbortSignal.timeout(40 * 1000),
        });
        if (res.status === 204) {
          this._markConnected();
          continue;
        }
        if (res.status === 401 || res.status === 403) {
          throw new Error('云端访问口令不匹配（401）');
        }
        if (!res.ok) throw new Error(`云端中继返回 ${res.status}`);
        const data = await res.json();
        this._markConnected();
        if (data && data.job) await this._handle(data.job);
      } catch (err) {
        const wasConnected = this.connected;
        this.connected = false;
        this.lastError = String((err && err.message) || err);
        await sleep(wasConnected ? 1500 : 3000);
      }
    }
  }

  _markConnected() {
    this.connected = true;
    this.lastSeen = Date.now();
    this.lastError = null;
  }

  async _handle(job) {
    let inputBuf = null;
    if (job.hasInput) {
      const res = await fetch(`${this.cloudUrl}/api/agent/input/${encodeURIComponent(job.id)}`, {
        headers: this._headers(),
        signal: AbortSignal.timeout(120 * 1000),
      });
      if (!res.ok) throw new Error(`读取上传数据失败（${res.status}）`);
      inputBuf = Buffer.from(await res.arrayBuffer());
    }

    let result;
    let outputBuf = null;
    try {
      const out = await ops.execute(this.store, { id: job.id, op: job.op, payload: job.payload }, inputBuf);
      result = out.result;
      outputBuf = out.outputBuf || null;
    } catch (err) {
      await this._complete(job.id, {
        ok: false,
        error: { code: err.code || 'OP_FAILED', message: err.message || String(err) },
      });
      return;
    }

    if (outputBuf) {
      const res = await fetch(`${this.cloudUrl}/api/agent/output/${encodeURIComponent(job.id)}`, {
        method: 'POST',
        headers: this._headers({ 'content-type': 'application/octet-stream' }),
        body: outputBuf,
      });
      if (!res.ok) throw new Error(`回传下载数据失败（${res.status}）`);
    }

    await this._complete(job.id, { ok: true, result });
  }

  async _complete(id, payload) {
    const res = await fetch(`${this.cloudUrl}/api/agent/complete/${encodeURIComponent(id)}`, {
      method: 'POST',
      headers: this._headers({ 'content-type': 'application/json' }),
      body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(`回传任务结果失败（${res.status}）`);
  }
}

module.exports = { CloudBridge };
