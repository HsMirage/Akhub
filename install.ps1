# 从 Akhub 正式发布页面获取 Windows 桌面安装器。
# .\install.ps1 -DryRun 仅预览下载地址
# .\install.ps1 -Version vX.Y.Z 指定版本
[CmdletBinding()]
param(
    [string]$Version = $env:AKHUB_VERSION,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
$repo = 'HsMirage/Akhub'
$platform = 'windows-x86_64'

if (-not $Version) {
    $latest = Invoke-RestMethod -Uri "https://api.github.com/repos/$repo/releases/latest" -UseBasicParsing -TimeoutSec 30
    $Version = $latest.tag_name
}
if ($Version -cnotmatch '\Av?[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?\z') {
    throw '无法确认发行版本。请使用 vX.Y.Z 格式的发行标签。'
}
$tag = 'v' + $Version.TrimStart('v')
$asset = "akhub-desktop-$tag-$platform-setup.exe"
$base = "https://github.com/$repo/releases/download/$tag"

if ($DryRun) {
    Write-Output "$base/$asset"
    Write-Output "$base/checksums.txt"
    return
}

# 仅在精确匹配文件名且校验通过后启动交互式安装器。
$tempDir = Join-Path ([IO.Path]::GetTempPath()) ('akhub-desktop-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $tempDir | Out-Null
try {
    $manifest = Join-Path $tempDir 'checksums.txt'
    Invoke-WebRequest -Uri "$base/checksums.txt" -OutFile $manifest -UseBasicParsing -TimeoutSec 30
    $pattern = '\A([0-9a-fA-F]{64})[ \t]+\*?(?:\./)?' + [regex]::Escape($asset) + '\z'
    $expected = @(foreach ($line in Get-Content -LiteralPath $manifest) {
        if ($line -cmatch $pattern) { $Matches[1] }
    })
    if ($expected.Count -ne 1) {
        throw "校验清单中找不到唯一的 $asset，已停止安装。"
    }
    $installer = Join-Path $tempDir $asset
    Write-Output "正在下载 $asset"
    Invoke-WebRequest -Uri "$base/$asset" -OutFile $installer -UseBasicParsing -TimeoutSec 300
    $actual = (Get-FileHash -LiteralPath $installer -Algorithm SHA256).Hash
    if ($actual -ne $expected[0]) {
        throw '安装包校验失败，已停止安装。'
    }
    Write-Output '校验通过。升级前请退出正在运行的 Akhub 桌面应用。'
    $process = Start-Process -FilePath $installer -Wait -PassThru
    if ($process.ExitCode -ne 0) {
        throw "安装程序未正常完成，退出码 $($process.ExitCode)。"
    }
} finally {
    Remove-Item -LiteralPath $tempDir -Recurse -Force -ErrorAction SilentlyContinue
}
