$ErrorActionPreference = 'Stop'
# 只在独立 PowerShell 测试进程内模拟下载与安装，使用无执行能力的文本夹具。
$check = @{ Mode = 'valid'; Launches = 0; Downloads = 0; Dirs = [System.Collections.Generic.List[string]]::new() }
$installer = Join-Path (Split-Path -Parent $PSScriptRoot) 'install.ps1'
$release = 'akhub-desktop-v9.9.9-windows-x86_64-setup.exe'
$trial = Join-Path ([System.IO.Path]::GetTempPath()) ("test-install-" + [guid]::NewGuid())
[System.IO.File]::WriteAllText($trial, "dummy-installer-for-local-test")
$hash = (Get-FileHash -LiteralPath $trial -Algorithm SHA256).Hash.ToLowerInvariant()
function Invoke-RestMethod {
    param([string]$Uri,[switch]$UseBasicParsing,[int]$TimeoutSec)
    if ($Uri -ne "https://api.github.com/repos/HsMirage/Akhub/releases/latest") { throw 'unexpected latest URL' }
    [pscustomobject]@{ tag_name='v9.9.9' }
}
function Invoke-WebRequest {
    param([string]$Uri,[string]$OutFile,[switch]$UseBasicParsing,[int]$TimeoutSec)
    $check.Dirs.Add((Split-Path $OutFile))
    if ($Uri -eq 'https://github.com/HsMirage/Akhub/releases/download/v9.9.9/checksums.txt') {
        $row = "$hash  ./$release"
        switch ($check.Mode) {
            'missing' { $row = "$hash  ./wrong-$release" }
            'duplicate' { $row = @($row,$row) }
            'offline' { throw 'test simulated offline' }
            'wrong' { $row = ('0' * 64) + "  ./$release" }
        }
        Set-Content -Value $row -LiteralPath $OutFile -Encoding Ascii
    } elseif ($Uri -eq ("https://github.com/HsMirage/Akhub/releases/download/v9.9.9/" + $release)) {
        $check.Downloads++
        [System.IO.File]::Copy($trial,$OutFile)
    } else {
        throw 'unexpected address'
    }
}
function Start-Process {
    param([string]$FilePath,[switch]$Wait,[switch]$PassThru)
    if ((Split-Path -Leaf $FilePath) -ne $release -or !$Wait -or !$PassThru) {throw 'unexpected installer invocation'}
    $check.Launches++
    [pscustomobject]@{ExitCode=0}
}
try {
    $dry = & $installer -Version '9.9.9' -DryRun
    if ($dry[0] -ne ("https://github.com/HsMirage/Akhub/releases/download/v9.9.9/" + $release) -or $check.Downloads -ne 0) {throw 'incorrect preview'}
    foreach ($scenario in 'missing','duplicate','offline','wrong','invalid') {
        $check.Mode = $scenario
        $denied = $false
        try {
            if ($check.Mode -eq 'invalid') {& $installer -Version 'nightly' | Out-Null}
            else {& $installer -Version 'v9.9.9' | Out-Null}
        } catch { $denied=$true }
        if (!$denied -or $check.Launches -ne 0) { throw "应拒绝 $($check.Mode)" }
    }
    $check.Mode='valid'
    & $installer -Version '' | Out-Null
    if ($check.Launches -ne 1 -or $check.Downloads -ne 2) {throw "安装器调用次数错误"}
    foreach ($path in $check.Dirs) {
        if (Test-Path -LiteralPath $path) {throw 'temporary directory survived'}
    }
    'Windows 桌面安装器预览、清单校验、错误拒绝和临时目录清理通过'
} finally {
    Remove-Item -LiteralPath $trial -Force
}
