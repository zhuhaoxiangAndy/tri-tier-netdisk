# TriDrive · 三级队列网盘

一个把「网盘数据放在自己电脑上」的网盘网站：云端只做公网入口与中继队列，文件本体和索引始终保存在本机 `data/` 目录，整个目录复制即可迁移复用。

零第三方依赖，只使用 Node.js 内置模块（Node.js 20 及以上）。

## 三级队列

```
浏览器（前端队列 · IndexedDB）
    │  断网时操作先存入本地队列，恢复后自动重试
    ▼
云端部署实例（本机云端队列 · 中继）
    │  公网入口，任务缓冲在实例临时目录，不持久保存文件
    ▼  本机后端主动长轮询领取任务（无需公网 IP / 端口映射）
本机数据后端（远程本地队列 · 持久队列 data/queue.json）
    ▼
本机文件型数据库（data/db.json 索引 + data/blobs/ 文件本体）
```

- **前端队列**：所有操作（上传、下载、重命名、删除、列表）先写入浏览器 IndexedDB，再提交给下一级；网络恢复或刷新页面后自动续传，同一操作编号幂等，不会重复执行。
- **远程本地队列**：本机 Node 服务保存持久队列 `data/queue.json`，串行执行任务；进程重启后未完成任务自动恢复。
- **本机云端队列**：部署实例上的中继队列。本机后端未启动时任务在此等待；本机后端上线后通过长轮询自动领取并执行，再把结果回传供浏览器读取。

## 快速开始（本机直连模式）

```powershell
# 在本机运行（数据落在 ./data 目录），访问 http://127.0.0.1:8787
node server.js
```

也可以设置访问口令后再启动：

```powershell
$env:NETDISK_CLOUD_KEY = "你的访问口令"
node server.js
```

## 连接云端中继（推荐用法）

线上入口已部署在：<https://37rrz80oppayqq4ys82.traesite.cn>（所有人可见，接口由访问口令保护；口令保存在本机私有的 `local.config.json` 中，不随仓库公开）。

云端部署实例提供公网访问地址。本机启动数据后端并连接中继后，任何设备打开云端地址都能读写你本机的网盘：

```powershell
# 方式一：使用启动脚本（自动读取 local.config.json）
.\scripts\start-local.ps1

# 方式二：直接启动，server.js 在本机模式下会自动读取项目根目录的 local.config.json
node server.js

# 方式三：手动用环境变量覆盖
$env:NETDISK_MODE = "local"
$env:NETDISK_CLOUD_URL = "https://<云端部署地址>"
$env:NETDISK_CLOUD_KEY = "云端访问口令"
node server.js
```

`local.config.json`（不入库，已在 `.gitignore` 中忽略）：

```json
{
  "cloudUrl": "https://<云端部署地址>",
  "key": "<云端访问口令>"
}
```

换机器迁移时，复制 `data/` 目录并重新填写 `local.config.json`（云端地址不变，口令与云端部署时的 `NETDISK_CLOUD_KEY` 一致）即可继续使用。

打开云端地址后，输入同一个访问口令即可进入网盘；页面右侧的「三级队列」面板会实时显示前端队列、本机后端在线状态与云端队列数量。

## 环境变量

| 变量 | 说明 | 默认值 |
| --- | --- | --- |
| `NETDISK_MODE` | `local` 本机数据后端 / `cloud` 云端中继 | `local` |
| `PORT` | 监听端口 | 本机 `8787`，云端 `8000` |
| `NETDISK_DATA_DIR` | 本机数据目录 | `./data` |
| `NETDISK_CLOUD_KEY` | 访问口令（保护本机与云端接口，同时用于本机连接中继） | 空（不校验） |
| `NETDISK_CLOUD_URL` | 本机要连接的云端中继地址，仅 `local` 模式使用 | 空（仅本机直连） |

## 数据存储与迁移

`data/` 目录完全自包含：

```
data/
├── db.json          # 文件索引（名称、大小、类型、时间）
├── blobs/<id>       # 文件本体
├── incoming/        # 上传临时文件（处理完自动清理）
└── queue.json       # 本机持久队列
```

迁移方式二选一：

1. **整目录复制**：把 `data/` 复制到新机器的项目目录下，启动 `node server.js` 即可。
2. **单文件备份/恢复**：

```powershell
node scripts/backup.js export                     # 导出到项目根目录 netdisk-backup-<时间>.json
node scripts/backup.js export ./data D:\out.json  # 指定数据目录与输出文件
node scripts/backup.js restore D:\out.json        # 恢复到 ./data（按文件 id 合并）
node scripts/backup.js restore D:\out.json E:\new-data
```

## 开发与验证

```powershell
node scripts/smoke-test.js   # 端到端冒烟：本机直连 + 云端中继桥接两个场景
```

## 目录结构

```
server.js              HTTP 入口（按 NETDISK_MODE 切换本机 / 云端模式）
lib/store.js           本机文件型数据库（data/db.json + data/blobs）
lib/ops.js             网盘操作执行器（本机与桥接共用）
lib/local-queue.js     本机持久队列（data/queue.json）
lib/cloud-relay.js     云端中继队列
lib/bridge.js          本机连接云端中继的桥接代理
public/                前端页面（IndexedDB 前端队列）
scripts/               冒烟测试、备份恢复、本机启动脚本
```

## 云端部署

线上实例：<https://37rrz80oppayqq4ys82.traesite.cn>（站点 ID：`37rrz80oppayqq4ys82`，首次部署 ID：`dep_6b2d852059251b8fcd22d27c`）。

云端运行 `NETDISK_MODE=cloud`，页面与中继接口同源提供；中继临时数据写入实例临时目录，重新部署或实例回收后清空，真正的文件数据只在本机 `data/` 目录。
