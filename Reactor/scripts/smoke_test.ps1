<#
===============================================================================
 smoke_test.ps1 — Windows 一键构建 + 功能/压力测试

 用法：
   powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1
   powershell -ExecutionPolicy Bypass -File scripts\smoke_test.ps1 -Port 19627 -Sub 4

 说明：Windows 上没有 epoll，会自动使用 select 后端；
       同一套 Reactor / 主从架构代码在 Linux 上则切换为 epoll。
===============================================================================
#>
param(
    [int]$Port = 19627,
    [int]$Sub = 4,
    [int]$Workers = 0,
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
New-Item -ItemType Directory -Force -Path build\logs | Out-Null

function Build-All {
    Write-Host "==> 1/3 编译 (MinGW g++ -std=c++17)" -ForegroundColor Cyan
    # 源文件按组件分目录，先递归收集，避免依赖各 shell 的通配展开差异
    $srcFiles = (Get-ChildItem -Recurse -Filter *.cpp -Path src).FullName

    g++ -std=c++17 -O2 -Wall -Wextra -Iinclude -o build\echo_server.exe `
        $srcFiles examples\echo_server.cpp -lws2_32
    if ($LASTEXITCODE -ne 0) { throw "echo_server 编译失败" }

    g++ -std=c++17 -O2 -Wall -Wextra -Iinclude -o build\echo_client.exe `
        $srcFiles examples\echo_client.cpp -lws2_32
    if ($LASTEXITCODE -ne 0) { throw "echo_client 编译失败" }
}

if (-not $SkipBuild) { Build-All }

Write-Host "==> 2/3 启动服务器（端口 $Port, 从 Reactor $Sub, 业务线程 $Workers）" -ForegroundColor Cyan
$server = Start-Process -FilePath ".\build\echo_server.exe" `
    -ArgumentList "--port", "$Port", "--sub", "$Sub", "--workers", "$Workers", "--run-seconds", "60" `
    -RedirectStandardOutput "build\logs\server.out" `
    -RedirectStandardError "build\logs\server.err" `
    -PassThru -NoNewWindow

Start-Sleep -Milliseconds 1200
if ($server.HasExited) {
    Get-Content build\logs\server.out -Encoding UTF8
    throw "服务器启动失败（端口可能被占用）"
}

$failed = $false
function Run-Test([string]$name, [string[]]$clientArgs) {
    Write-Host "--- $name ---" -ForegroundColor Yellow
    & .\build\echo_client.exe @clientArgs
    if ($LASTEXITCODE -ne 0) { $script:failed = $true }
}

try {
    Write-Host "==> 3/3 运行测试" -ForegroundColor Cyan
    Run-Test "单连接回显" @("--port", "$Port", "--conns", "1", "--messages", "20")
    Run-Test "32 连接 x 200 消息 (pipeline=8)" @("--port", "$Port", "--conns", "32", "--messages", "200", "--pipeline", "8")
    Run-Test "200 连接并发" @("--port", "$Port", "--conns", "200", "--messages", "50", "--pipeline", "4", "--timeout", "30000")
    Run-Test "大报文 200KB (输出缓冲/EPOLLOUT 续发)" @("--port", "$Port", "--conns", "4", "--messages", "10", "--payload", "200000", "--timeout", "20000")

    if (Get-Command python -ErrorAction SilentlyContinue) {
        Write-Host "--- 异常场景（短连接 / RST / 半包）---" -ForegroundColor Yellow
        python tools\stress_test.py --port $Port --mode all --conns 50 --messages 100
        if ($LASTEXITCODE -ne 0) { $failed = $true }
    }
}
finally {
    if (-not $server.HasExited) {
        $server.WaitForExit(70000) | Out-Null
    }
}

Write-Host ""
Write-Host "===== 服务器日志（末尾 15 行）=====" -ForegroundColor Cyan
Get-Content build\logs\server.out -Encoding UTF8 -Tail 15

if (Select-String -Path build\logs\server.out -Pattern "事件分离器 : select" -Quiet) {
    Write-Host "确认：Windows 下使用 select 后端（Linux 会自动切换为 epoll）" -ForegroundColor Green
}

if ($failed) {
    Write-Host "存在失败用例 ✘" -ForegroundColor Red
    exit 1
}
Write-Host "全部测试通过 ✔" -ForegroundColor Green
exit 0
