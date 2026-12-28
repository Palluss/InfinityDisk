param([switch]$Fixture)
$ErrorActionPreference = 'Stop'
$setup = Get-ChildItem src-tauri/target/release/bundle/nsis/*-setup.exe | Select-Object -First 1
$version = (Get-Content src-tauri/tauri.conf.json -Raw | ConvertFrom-Json).version
$root = Join-Path $env:RUNNER_TEMP "InfinityDisk upgrade"
$vendor = New-Item -ItemType Directory -Path "$root\vendor" -Force
$legacy = "$vendor\rclone.exe"
$target = "$vendor\rclone-$version.exe"
# Keep an exclusive handle open, reproducing the failure of the old FileOpen probe.
$fixtureExe = "$vendor\rclone-0.12.0.exe"
Set-Content "$root\fixture.cs" 'class Fixture { static void Main() { System.Threading.Thread.Sleep(120000); } }'
& "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe" /nologo "/out:$fixtureExe" "$root\fixture.cs"
if ($LASTEXITCODE -ne 0) { throw 'Failed to create process fixture' }
$mount = Start-Process $fixtureExe -ArgumentList 'mount :webdav: T: --webdav-url=http://127.0.0.1:8080/' -PassThru
$other = Start-Process $fixtureExe -ArgumentList 'version' -PassThru
$lock = [IO.File]::Open($legacy, 'CreateNew', 'ReadWrite', 'None')
try {
    try {
        $probe = [IO.File]::OpenWrite($legacy)
        $probe.Dispose()
        throw 'Legacy probe unexpectedly succeeded'
    } catch [System.Management.Automation.MethodInvocationException] {
        Write-Host 'Confirmed legacy helper cannot be opened for writing'
    }
    $env:INFINITY_INSTALL_TEST = "1"
    $install = Start-Process $setup.FullName -ArgumentList "/S /D=$root" -PassThru -Wait
    Get-Content "$env:TEMP\infinity-test.log"
    if ($install.ExitCode -ne 0) { throw "Installer failed: $($install.ExitCode)" }
    if ((Get-FileHash $target).Hash -ne (Get-FileHash "src-tauri/vendor/rclone-$version.exe").Hash) {
        throw 'Installed helper differs from the bundled copy'
    }
    if (!$mount.HasExited -or $other.HasExited) { throw "Wrong process state. Mount exited=$($mount.HasExited), unrelated exited=$($other.HasExited)" }
    if ($Fixture) { & $target } else { & $target version }
    if ($LASTEXITCODE -ne 0) { throw 'Installed rclone failed to run' }
} finally {
    $lock.Dispose()
    foreach ($child in @($mount, $other)) {
        if (!$child.HasExited) { $child.Kill() }
    }
}

if (!$Fixture) {
    $exe = Join-Path $root 'infinitydisk.exe'
    $cfg = Join-Path $env:APPDATA 'InfinityDisk'
    New-Item -ItemType Directory -Force $cfg | Out-Null
    $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
    '{"autoStart":true,"autoMount":false}' | Set-Content "$cfg\config.json"
    $child = Start-Process $exe -PassThru
    try {
        Start-Sleep 6
        if ($child.HasExited) { throw 'Manual startup failed' }
        $value = Get-ItemPropertyValue $runKey InfinityDisk
        if ($value -ne "`"$exe`" --oculto") { throw "Invalid Run entry $value" }
    } finally { if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() } }
    $child = Start-Process $exe -ArgumentList '--oculto' -PassThru
    try {
        Start-Sleep 6
        $child.Refresh()
        if ($child.HasExited -or $child.MainWindowHandle -ne 0) { throw 'Hidden login failed' }
    } finally { if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() } }
    '{"autoStart":false,"autoMount":false}' | Set-Content "$cfg\config.json"
    $child = Start-Process $exe -ArgumentList '--oculto' -PassThru
    if (!$child.WaitForExit(10000) -or (Get-ItemPropertyValue $runKey InfinityDisk -ErrorAction SilentlyContinue)) { throw 'Disabled login failed' }
    $upgrade = Start-Process $setup.FullName -ArgumentList "/P /UPDATE /R /ARGS" -PassThru
    if (!$upgrade.WaitForExit(60000) -or $upgrade.ExitCode) { throw 'Update failed' }
    Start-Sleep 6
    $restarted = Get-Process infinitydisk -ErrorAction SilentlyContinue | Where-Object Path -eq $exe
    if (!$restarted) { throw 'Update did not restart installed executable' }
    $restarted.Kill()
    Write-Host 'Run, hidden/disabled login and NSIS update restart passed'
}
