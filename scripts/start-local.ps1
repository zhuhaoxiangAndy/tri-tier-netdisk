param(
  [string]$CloudUrl,
  [string]$Key,
  [int]$Port = 8787,
  [string]$DataDir,
  [string]$LogFile
)

# 本机数据后端启动脚本：数据落在 data/ 目录，可选连接云端中继。
# 云端地址与访问口令优先从项目根目录的 local.config.json 读取（该文件不入库）。
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$configFile = Join-Path $root 'local.config.json'

if (Test-Path $configFile) {
  $cfg = Get-Content $configFile -Raw -Encoding UTF8 | ConvertFrom-Json
  if (-not $CloudUrl -and $cfg.cloudUrl) { $CloudUrl = [string]$cfg.cloudUrl }
  if (-not $Key -and $cfg.key) { $Key = [string]$cfg.key }
}

$env:NETDISK_MODE = 'local'
$env:PORT = [string]$Port
if ($CloudUrl) { $env:NETDISK_CLOUD_URL = $CloudUrl } else { Remove-Item Env:NETDISK_CLOUD_URL -ErrorAction SilentlyContinue }
if ($Key) { $env:NETDISK_CLOUD_KEY = $Key }
if ($DataDir) { $env:NETDISK_DATA_DIR = $DataDir }

Write-Host '[TriDrive] 本机数据后端启动中…'
if ($CloudUrl) { Write-Host "[TriDrive] 云端中继地址：$CloudUrl" } else { Write-Host '[TriDrive] 云端中继：未配置（仅本机直连）' }
Write-Host "[TriDrive] 本机访问地址：http://127.0.0.1:$Port"
Write-Host "[TriDrive] 数据目录：$(if ($DataDir) { $DataDir } else { Join-Path $root 'data' })"

if ($LogFile) {
  # 后台常驻模式：把标准输出与错误输出追加写入日志文件
  $logDir = Split-Path -Parent $LogFile
  if ($logDir) { New-Item -ItemType Directory -Force -Path $logDir | Out-Null }
  & node (Join-Path $root 'server.js') *>> $LogFile
} else {
  node (Join-Path $root 'server.js')
}
