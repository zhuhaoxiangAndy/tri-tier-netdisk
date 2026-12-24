'use strict';

/*
 * 数据迁移工具（把本机 data/ 目录打包成单个 JSON 备份文件，或从备份恢复）：
 *   node scripts/backup.js export [dataDir] [outFile]
 *   node scripts/backup.js restore <backupFile> [dataDir]
 * 直接复制整个 data/ 目录同样可以完成迁移，本脚本适合需要单文件传输的场景。
 */

const fsp = require('node:fs/promises');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '..');
const FORMAT = 'tridrive-netdisk-backup';

async function exportData(dataDir, outFile) {
  const db = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
  const bundle = {
    format: FORMAT,
    version: 1,
    exportedAt: new Date().toISOString(),
    db: { version: db.version || 1, files: db.files || [] },
    blobs: {},
  };
  for (const f of bundle.db.files) {
    try {
      bundle.blobs[f.id] = (await fsp.readFile(path.join(dataDir, 'blobs', f.id))).toString('base64');
    } catch (err) {
      console.warn(`跳过缺失的文件本体：${f.name}（${f.id}）`);
    }
  }
  if (!outFile) {
    const stamp = new Date().toISOString().replace(/[-:T]/g, '').slice(0, 14);
    outFile = path.join(ROOT, `netdisk-backup-${stamp}.json`);
  }
  await fsp.writeFile(outFile, JSON.stringify(bundle), 'utf8');
  console.log(`已导出 ${bundle.db.files.length} 个文件到：${outFile}`);
  return outFile;
}

async function restoreData(backupFile, dataDir) {
  const bundle = JSON.parse(await fsp.readFile(backupFile, 'utf8'));
  if (!bundle || bundle.format !== FORMAT) throw new Error('不是有效的网盘备份文件');
  await fsp.mkdir(path.join(dataDir, 'blobs'), { recursive: true });
  let merged = { version: 1, files: [], updatedAt: null };
  try {
    merged = JSON.parse(await fsp.readFile(path.join(dataDir, 'db.json'), 'utf8'));
  } catch (err) { /* 目标目录尚无数据库，按空库处理 */ }
  const existing = new Set((merged.files || []).map((f) => f.id));
  for (const f of bundle.db.files || []) {
    if (bundle.blobs[f.id] !== undefined) {
      await fsp.writeFile(path.join(dataDir, 'blobs', f.id), Buffer.from(bundle.blobs[f.id], 'base64'));
    }
    if (!existing.has(f.id)) merged.files.push(f);
  }
  merged.version = merged.version || 1;
  merged.updatedAt = new Date().toISOString();
  await fsp.writeFile(path.join(dataDir, 'db.json'), JSON.stringify(merged, null, 2), 'utf8');
  console.log(`已恢复到数据目录（现有 ${merged.files.length} 个文件）：${dataDir}`);
  return dataDir;
}

(async () => {
  const [cmd, a1, a2] = process.argv.slice(2);
  try {
    if (cmd === 'export') {
      await exportData(a1 ? path.resolve(a1) : path.join(ROOT, 'data'), a2 ? path.resolve(a2) : null);
    } else if (cmd === 'restore') {
      if (!a1) throw new Error('用法：node scripts/backup.js restore <backupFile> [dataDir]');
      await restoreData(path.resolve(a1), a2 ? path.resolve(a2) : path.join(ROOT, 'data'));
    } else {
      console.log('用法：\n  node scripts/backup.js export [dataDir] [outFile]\n  node scripts/backup.js restore <backupFile> [dataDir]');
      process.exitCode = 1;
    }
  } catch (err) {
    console.error(`执行失败：${err.message}`);
    process.exitCode = 1;
  }
})();
