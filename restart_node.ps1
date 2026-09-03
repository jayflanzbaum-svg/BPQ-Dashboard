# restart_node.ps1 — one-click BPQ stack restart / shutdown / start, triggered
# from the dashboard (/api/restart-node).
#
# Modes (-Mode, default 'restart'):
#   restart  close the whole stack, pause, then relaunch it
#   stop     close the whole stack and leave it down (deliberate shutdown)
#   start    launch the stack without closing anything first
#
# Config-driven via the [restart] section of bpq_dashboard.cfg (see
# bpq_dashboard.cfg.example) — every key is optional and falls back to a
# generic default if the section/file/key is absent:
#   start_script          -> path to launch (default below is Jason's own)
#   close_processes       -> comma list of image names to close/kill
#                            (default: bpq32/BPQMail/BPQChat/VARA/VARAFM/
#                             direwolf/rigctld.exe)
#   extra_helper_needles  -> comma list of extra command-line substrings to
#                            match and kill (your own helper scripts/tabs
#                            that aren't one of the processes above; default
#                            none)
#   displayfusion_profile -> DisplayFusion window-position-profile to reapply
#                            after the restart (default: none — step skipped)
#
# Routine (steps 1-2 are skipped in 'start' mode; 3-5 in 'stop' mode):
#   1. BPQ32 Console > Window > Close All BPQ32 Programs (closes its own
#      console/Mail/Chat and shuts down its VARA TNCs)
#   2. Close any cmd/py/python process whose command line matches a
#      close_processes name or an extra_helper_needles substring
#   3. Wait at human speed, then launch start_script
#   4. Verify and log — no automatic fix-ups; anything still down after
#      this shows up via the dashboard's modem monitoring (banner +
#      email/SMS) just like any other outage
#   5. Optionally reapply a DisplayFusion window-position profile
#
# SAFETY: helper processes are matched by *command line*, never by bare
# python.exe/cmd.exe image name — so this can never kill dashboard_server.py
# (which is also python) or unrelated console windows.

param(
    # restart = close the stack then relaunch it (default, the banner button)
    # stop    = close the stack and leave it down
    # start   = launch the stack without closing anything first
    [ValidateSet('restart', 'stop', 'start')]
    [string]$Mode = 'restart'
)

$ErrorActionPreference = 'SilentlyContinue'
$LogFile = Join-Path $PSScriptRoot 'bpq_restart.log'
$CfgFile = Join-Path $PSScriptRoot 'bpq_dashboard.cfg'

function Log($msg) {
    # Retry a few times — the log lives in a Dropbox folder and sync can hold
    # a transient lock; a lost line must not go silently missing.
    $line = "$([datetime]::Now.ToString('yyyy-MM-dd HH:mm:ss'))  $msg"
    foreach ($try in 1..5) {
        try { Add-Content -Path $LogFile -Value $line -ErrorAction Stop; return }
        catch { Start-Sleep -Milliseconds 400 }
    }
}

function Read-Ini($path) {
    # Minimal hand-rolled INI reader (PowerShell 5.1-safe, no Import-Module).
    $ini = @{}
    if (-not (Test-Path $path)) { return $ini }
    $section = ''
    foreach ($line in Get-Content $path) {
        $l = $line.Trim()
        if ($l -eq '' -or $l.StartsWith('#') -or $l.StartsWith(';')) { continue }
        if ($l -match '^\[(.+)\]$') { $section = $matches[1]; $ini[$section] = @{}; continue }
        if ($l -match '^([^=]+)=(.*)$') {
            $k = $matches[1].Trim(); $v = $matches[2].Trim()
            if ($section) { $ini[$section][$k] = $v }
        }
    }
    return $ini
}

function Split-CommaList($s) {
    if (-not $s) { return @() }
    return ($s -split ',' | ForEach-Object { $_.Trim() } | Where-Object { $_ })
}

$cfg     = Read-Ini $CfgFile
$restart = $cfg['restart']
if (-not $restart) { $restart = @{} }

$StartBat = if ($restart['start_script']) { $restart['start_script'] } `
            else { 'C:\Users\Jason\AppData\Roaming\BPQ32\start-bpq-wt.bat' }

$CloseImages = Split-CommaList $restart['close_processes']
if (-not $CloseImages) {
    $CloseImages = @('bpq32.exe', 'BPQMail.exe', 'BPQChat.exe',
                      'VARA.exe', 'VARAFM.exe', 'direwolf.exe', 'rigctld.exe')
}
$CloseNames = $CloseImages | ForEach-Object { $_ -replace '\.exe$', '' }

$needles = @('direwolf') + (Split-CommaList $restart['extra_helper_needles'])

$dfProfile = $restart['displayfusion_profile']

Add-Type @"
using System;
using System.Runtime.InteropServices;
using System.Text;
public class BpqMenu {
  [DllImport("user32.dll")] public static extern IntPtr GetMenu(IntPtr hWnd);
  [DllImport("user32.dll")] public static extern int GetMenuItemCount(IntPtr hMenu);
  [DllImport("user32.dll")] public static extern IntPtr GetSubMenu(IntPtr hMenu, int nPos);
  [DllImport("user32.dll")] public static extern uint GetMenuItemID(IntPtr hMenu, int nPos);
  [DllImport("user32.dll", CharSet=CharSet.Auto)] public static extern int GetMenuString(IntPtr hMenu, uint uIDItem, StringBuilder lpString, int nMaxCount, uint uFlag);
  [DllImport("user32.dll")] public static extern IntPtr PostMessage(IntPtr hWnd, uint Msg, IntPtr wParam, IntPtr lParam);
}
"@

Log "=== Full-stack $Mode requested from dashboard ==="

if ($Mode -eq 'start') {
    Log 'start mode - nothing to close, launching only'
} else {
    # ── 1. BPQ32 Console > Window > Close All BPQ32 Programs ─────────────────────
    # Find the menu item by its text (verified: 'Close all BPQ32 Programs',
    # command id 412 in v6.0.25.1) and post the same WM_COMMAND the menu click
    # sends. Falls back to graceful window closes if the menu walk fails.
    $closedViaMenu = $false
    $bpq = Get-Process -Name bpq32 | Where-Object { $_.MainWindowHandle -ne [IntPtr]::Zero } | Select-Object -First 1
    if ($bpq) {
        $hMenu = [BpqMenu]::GetMenu($bpq.MainWindowHandle)
        if ($hMenu -ne [IntPtr]::Zero) {
            $count = [BpqMenu]::GetMenuItemCount($hMenu)
            for ($i = 0; $i -lt $count -and -not $closedViaMenu; $i++) {
                $hSub = [BpqMenu]::GetSubMenu($hMenu, $i)
                if ($hSub -eq [IntPtr]::Zero) { continue }
                $n = [BpqMenu]::GetMenuItemCount($hSub)
                for ($j = 0; $j -lt $n; $j++) {
                    $sb = New-Object System.Text.StringBuilder 256
                    [BpqMenu]::GetMenuString($hSub, [uint32]$j, $sb, 256, 0x400) | Out-Null
                    if (($sb.ToString() -replace '&', '') -like '*Close all BPQ32*') {
                        $id = [BpqMenu]::GetMenuItemID($hSub, $j)
                        if ($id -ne 4294967295) {
                            [BpqMenu]::PostMessage($bpq.MainWindowHandle, 0x0111, [IntPtr][int64]$id, [IntPtr]::Zero) | Out-Null
                            Log "sent 'Close all BPQ32 Programs' (menu id $id) to BPQ32 Console"
                            $closedViaMenu = $true
                            break
                        }
                    }
                }
            }
        }
    }
    if (-not $closedViaMenu) {
        Log 'BPQ32 menu not found - falling back to graceful window closes'
        foreach ($name in $CloseNames) {
            Get-Process -Name $name | ForEach-Object {
                Log "closing $($_.ProcessName) (pid $($_.Id)) gracefully"
                $_.CloseMainWindow() | Out-Null
            }
        }
    }

    # Give the stack up to 25s to shut everything down (console, Mail, Chat, VARA
    # TNCs) and let any window-manager cleanup trigger (e.g. DisplayFusion) run.
    foreach ($wait in 1..25) {
        Start-Sleep -Seconds 1
        if (-not (Get-Process -Name $CloseNames)) { break }
    }

    # Force-kill any stragglers so the relaunch starts from a clean slate.
    foreach ($img in $CloseImages) {
        $found = tasklist /FI "IMAGENAME eq $img" /NH 2>$null | Select-String $img
        if ($found) {
            Log "straggler: force-killing $img"
            taskkill /F /IM $img 2>$null | Out-Null
        }
    }

    # ── 2. Close matching helper-script windows ───────────────────────────────────
    # Killing each helper's host process closes its console/tab. Matched against
    # the FULL COMMAND LINE (never bare image name), so this can never kill
    # dashboard_server.py (also python) or an unrelated console window.
    Get-CimInstance Win32_Process |
        Where-Object { $_.Name -in @('cmd.exe', 'py.exe', 'python.exe', 'pythonw.exe') -and $_.CommandLine } |
        ForEach-Object {
            $cl = $_.CommandLine.ToLower()
            foreach ($n in $needles) {
                if ($cl.Contains($n)) {
                    Log "closing helper: $($_.Name) (pid $($_.ProcessId)) [matched '$n']"
                    Stop-Process -Id $_.ProcessId -Force
                    break
                }
            }
        }
}

# In 'stop' mode we are done: the stack stays down until the operator
# starts it again from the dashboard. Alerts stay suppressed server-side
# for as long as the stack is marked stopped, so the silence is deliberate.
if ($Mode -eq 'stop') {
    Start-Sleep -Seconds 3
    $status = foreach ($p in $CloseNames) {
        if (Get-Process -Name $p) { "$p=STILL-UP" } else { "$p=down" }
    }
    Log ("final state: " + ($status -join ' '))
    Log '=== Stack shutdown complete ==='
    exit 0
}

# ── 3. Human-speed pause, then launch the start script ────────────────────────
# Only needed after a shutdown — in 'start' mode there is nothing to settle.
if ($Mode -ne 'start') { Start-Sleep -Seconds 30 }
Log "relaunching $StartBat"
Start-Process -FilePath $StartBat -WorkingDirectory (Split-Path $StartBat)

# ── 4. Verify and log — no automatic fix-ups ──────────────────────────────────
# The start script needs time to launch everything back up. Anything still
# down after this shows up on the dashboard via the modem monitor, exactly
# like any other outage.
Start-Sleep -Seconds 75
$status = foreach ($p in $CloseNames) {
    if (Get-Process -Name $p) { "$p=up" } else { "$p=DOWN" }
}
Log ("final state: " + ($status -join ' '))

# ── 5. Optionally reapply a DisplayFusion window-position profile ────────────
$dfCmd = 'C:\Program Files\DisplayFusion\DisplayFusionCommand.exe'
if ($dfProfile -and (Test-Path $dfCmd)) {
    & $dfCmd -windowpositionprofileload $dfProfile
    Log "applied DisplayFusion window position profile '$dfProfile'"
}
Log '=== Restart script complete ==='
