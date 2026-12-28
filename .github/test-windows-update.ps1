param([switch]$Fixture)
$ErrorActionPreference = 'Stop'
$setup = Get-ChildItem src-tauri/target/release/bundle/nsis/*-setup.exe | Select-Object -First 1
$version = (Get-Content src-tauri/tauri.conf.json -Raw | ConvertFrom-Json).version
$root = Join-Path $env:RUNNER_TEMP "InfinityDisk upgrade"
if (!$Fixture) {
    if ($env:GITHUB_ACTIONS -ne 'true') { throw 'Login tests require a disposable Windows runner' }
    Add-Type @'
using System;
using System.Runtime.InteropServices;
using System.Text;
public static class AppWindow {
  delegate bool Callback(IntPtr h, IntPtr param);
  [DllImport("user32.dll")] static extern bool EnumWindows(Callback fn, IntPtr arg);
  [DllImport("user32.dll")] static extern bool IsWindowVisible(IntPtr h);
  [DllImport("user32.dll")] static extern uint GetWindowThreadProcessId(IntPtr h, out uint process);
  [DllImport("user32.dll", CharSet=CharSet.Unicode)] static extern int GetWindowText(IntPtr h, StringBuilder title, int n);
  public static bool Visible(int pid) {
    bool found = false;
    EnumWindows((h,arg) => {
      uint owner;
      GetWindowThreadProcessId(h, out owner);
      if (pid == owner && IsWindowVisible(h)) {
        var title = new StringBuilder(256);
        GetWindowText(h, title, 256);
        Console.WriteLine("PID {0} visible title [{1}]",pid,title);
        if (title.ToString() == "InfinityDisk") found = true;
      }
      return true;
    }, IntPtr.Zero);
    return found;
  }
}
'@
    $baseline = Join-Path $env:RUNNER_TEMP 'baseline.exe'
    Invoke-WebRequest 'https://github.com/Palluss/InfinityDisk/releases/download/v0.12.2/InfinityDisk_0.12.2_x64-setup.exe' -OutFile $baseline
    if ((Get-FileHash $baseline).Hash -ne 'a4b86595ac6a67ba4183b540576e1128ee1528627a38390d0158c0c4e0394bcb') {
        throw 'Unexpected 0.12.2 installer'
    }
    $old = Start-Process $baseline -ArgumentList "/S /D=$root" -Wait -PassThru
    if ($old.ExitCode) { throw 'Baseline install failed' }
    $exe = Join-Path $root 'infinitydisk.exe'
    $cfg = Join-Path $env:APPDATA 'InfinityDisk'
    New-Item -ItemType Directory -Force $cfg | Out-Null
    '{"autoStart":true,"autoMount":false}' | Set-Content "$cfg\config.json"
    $child = Start-Process $exe -ArgumentList '--oculto' -PassThru
    try {
        Start-Sleep 6
        $child.Refresh()
        if ($child.HasExited -or ![AppWindow]::Visible($child.Id)) { throw 'Cannot reproduce visible window on 0.12.2' }
        Write-Host 'Reproduced visible 0.12.2 window with --oculto'
    } finally { if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() } }
}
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
    $flags = if ($Fixture) { "/S /D=$root" } else { "/P /UPDATE /R /ARGS" }
    $install = Start-Process $setup.FullName -ArgumentList $flags -PassThru
    if (!$install.WaitForExit(60000)) { throw 'Installer timeout' }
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
    $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
    Start-Sleep 6
    $child = Get-Process infinitydisk -ErrorAction SilentlyContinue | Where-Object Path -eq $exe
    if (!$child) { throw 'NSIS update did not restart the app' }
    try {
        Start-Sleep 6
        if ($child.HasExited) { throw 'Update restart failed' }
        $value = Get-ItemPropertyValue $runKey InfinityDisk
        if ($value -ne "`"$exe`" --oculto") { throw "Invalid Run entry $value" }
    } finally { if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() } }
    $child = Start-Process $exe -ArgumentList '--oculto' -PassThru
    try {
        Start-Sleep 6
        $child.Refresh()
        if ($child.HasExited) { throw "Hidden login exited with code $($child.ExitCode)" }
        if ([AppWindow]::Visible($child.Id)) { throw 'InfinityDisk visible on hidden login' }
        $open = Start-Process $exe -PassThru
        if (!$open.WaitForExit(10000)) { throw 'Second instance remained open' }
        Start-Sleep 2
        if (![AppWindow]::Visible($child.Id)) { throw 'Manual activation did not reveal window' }
    } finally { if (!$child.HasExited) { $child.Kill(); $child.WaitForExit() } }
    '{"autoStart":false,"autoMount":false}' | Set-Content "$cfg\config.json"
    $child = Start-Process $exe -ArgumentList '--oculto' -PassThru
    if (!$child.WaitForExit(10000) -or (Get-ItemProperty $runKey).InfinityDisk) { throw 'Disabled login failed' }
    Write-Host 'Run, hidden/disabled login and NSIS update restart passed'
}
