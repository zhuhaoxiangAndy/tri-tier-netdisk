# TriDrive · 三级队列网盘

一个把「网盘数据放在自己电脑上」的网盘网站：云端只做公网入口与中继队列，文件本体和索引始终保存在本机 `data/` 目录，整个目录复制即可迁移复用。

零第三方依赖，只使用 Node.js 内置模块（Node.js 20 及以上）。

## 功能特性

- **在线文本编辑器**：顶部「新建文本」或文本文件行的「编辑」打开编辑器（等宽字体、字符/行数统计、Tab 缩进、Ctrl+S 保存），保存结果直接写入本机数据目录
- **离线下载与磁力链接**：顶部「离线下载」支持 HTTP / HTTPS 直链与磁力链接（magnet:?xt=urn:btih:…），任务由本机数据后端在后台下载，实时显示进度、速度，支持取消、移除；完成后自动存入当前目录（多文件磁力资源会建成文件夹）。即使通过云端入口提交，下载与保存也在本机执行
- **文件夹与路径导航**：新建文件夹、进入子目录、面包屑返回上一级，上传自动归属当前目录
- **在线预览**：图片、音频、视频、PDF、文本在线预览，文本可一键转入编辑器
- **回收站**：删除先进入回收站，支持还原、彻底删除、清空回收站；删除文件夹连带其子树，还原时一并恢复
- **多选批量操作**：勾选多项后批量下载、批量移动（文件夹树选择器，禁止移入自身子目录）、批量删除
- **排序与搜索**：按名称 / 大小 / 时间升降序排序，当前目录或回收站内关键词搜索
- **容量统计**：顶栏与侧栏实时显示已用空间、文件/文件夹数量与回收站占用
- **三级队列**：见下文，所有操作走前端队列，离线与断网自动续传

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

## 离线下载与磁力说明

- **HTTP / HTTPS 直链**：零依赖，本机后端内置，直接可用。
- **磁力链接**：依赖 `webtorrent`，仅需在本机安装一次（不入库，`.gitignore` 已忽略 `tools/`）：

```powershell
npm install --prefix tools/bt webtorrent@1.9.7 --ignore-scripts
```

  说明：新版 webtorrent 2.x 依赖原生模块 `node-datachannel`，其预编译二进制下载在国内网络常被阻断；1.9.7 为纯 JavaScript 实现，安装即用。未安装时提交磁力任务会在任务列表中给出明确提示，不影响其它功能。云端部署包不包含也不依赖该组件（云端只中继任务，下载始终由本机后端执行）。也可用环境变量 `NETDISK_WEBTORRENT_PATH` 指定已安装的 webtorrent 目录。磁力下载实际可用性取决于资源做种情况与所在网络对 DHT / 跟踪器的连通性。
- 任务状态保存在 `data/downloads.json`，临时文件在 `data/downloads/tmp`（完成或取消后清理）；服务重启时未完成任务会自动重新排队。
- 并发下载数为 2，任务记录最多保留 50 条。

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
├── db.json          # 索引 v2：文件 + 文件夹 + 回收站标记（trashedAt）
├── blobs/<id>       # 文件本体
├── incoming/        # 上传临时文件（处理完自动清理）
├── downloads/       # 离线下载任务记录与临时文件（downloads.json + tmp/）
└── queue.json       # 本机持久队列
```

旧版 v1 的 `db.json` 在启动时会自动迁移到 v2（补齐 `kind`、`parentId`、`trashedAt`），无需手工处理。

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
lib/downloads.js       本机离线下载管理器（HTTP 直链 / 磁力链接）
public/                前端页面（IndexedDB 前端队列）
scripts/               冒烟测试、备份恢复、本机启动脚本
```

## 云端部署

线上实例：<https://37rrz80oppayqq4ys82.traesite.cn>（站点 ID：`37rrz80oppayqq4ys82`，首次部署 ID：`dep_6b2d852059251b8fcd22d27c`）。

云端运行 `NETDISK_MODE=cloud`，页面与中继接口同源提供；中继临时数据写入实例临时目录，重新部署或实例回收后清空，真正的文件数据只在本机 `data/` 目录。
