# restart_node.ps1 — one-click full BPQ stack restart, triggered from the
# dashboard (/api/restart-node). Mirrors Jason's manual recovery routine
# EXACTLY, because that routine is known-good:
#   1. BPQ32 Console > Window > Close All BPQ32 Programs
#      (BPQ closes its own console/Mail/Chat and shuts down its VARA TNCs;
#       the DisplayFusion trigger fires as usual and closes Direwolf,
#       PinPoint, and anything else it normally handles)
#   2. Close the Windows Terminal service-tab window (HAMLIB / OPENAI /
#      SPOTS / SFLDIGI) — the one thing the DF trigger never closes
#   3. Wait at human speed, then launch start-bpq-wt.bat
# No automatic post-launch fix-ups: if something still comes up dead, the
# dashboard's modem monitoring surfaces it (banner + email/SMS) just like
# any other outage.
#
# SAFETY: helper processes are matched by *command line*, never by bare
# python.exe/cmd.exe image name — so this can never kill dashboard_server.py
# (which is also python) or unrelated console windows.

$ErrorActionPreference = 'SilentlyContinue'
$LogFile  = Join-Path $PSScriptRoot 'bpq_restart.log'
$StartBat = 'C:\Users\Jason\AppData\Roaming\BPQ32\start-bpq-wt.bat'

function Log($msg) {
    # Retry a few times — the log lives in a Dropbox folder and sync can hold
    # a transient lock; a lost line must not go silently missing.
    $line = "$([datetime]::Now.ToString('yyyy-MM-dd HH:mm:ss'))  $msg"
    foreach ($try in 1..5) {
        try { Add-Content -Path $LogFile -Value $line -ErrorAction Stop; return }
        catch { Start-Sleep -Milliseconds 400 }
    }
}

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

Log '=== Full-stack restart requested from dashboard ==='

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
    foreach ($name in 'bpq32', 'BPQMail', 'BPQChat') {
        Get-Process -Name $name | ForEach-Object {
            Log "closing $($_.ProcessName) (pid $($_.Id)) gracefully"
            $_.CloseMainWindow() | Out-Null
        }
    }
}

# Give BPQ up to 25s to shut everything down (console, Mail, Chat, VARA TNCs)
# and let the DisplayFusion trigger do its usual cleanup.
foreach ($wait in 1..25) {
    Start-Sleep -Seconds 1
    if (-not (Get-Process -Name bpq32, BPQMail, BPQChat, VARA, VARAFM)) { break }
}

# Force-kill any stragglers so the relaunch starts from a clean slate.
foreach ($img in 'bpq32.exe', 'BPQMail.exe', 'BPQChat.exe',
                 'VARA.exe', 'VARAFM.exe', 'direwolf.exe', 'rigctld.exe') {
    $found = tasklist /FI "IMAGENAME eq $img" /NH 2>$null | Select-String $img
    if ($found) {
        Log "straggler: force-killing $img"
        taskkill /F /IM $img 2>$null | Out-Null
    }
}

# ── 2. Close the WT service-tab window (the one DF never closes) ─────────────
# Killing each tab's host process closes its tab; the window goes away when
# its last tab dies. Also catches any orphaned Direwolf console windows.
$needles = @('direwolf', 'tab_hamlib.bat', 'tab_openai.bat', 'tab_spots.bat',
             'tab_wx.bat', 'bpq_wx.py', 'wxloop', 'openai_bpq_app.py',
             'bpq_spots.py', 'daily_grib.py')
Get-CimInstance Win32_Process |
    Where-Object { $_.Name -in @('cmd.exe', 'py.exe', 'python.exe', 'pythonw.exe') -and $_.CommandLine } |
    ForEach-Object {
        $cl = $_.CommandLine.ToLower()
        foreach ($n in $needles) {
            if ($cl.Contains($n)) {
                Log "closing service tab: $($_.Name) (pid $($_.ProcessId)) [matched '$n']"
                Stop-Process -Id $_.ProcessId -Force
                break
            }
        }
    }

# ── 3. Human-speed pause, then launch the BAT ─────────────────────────────────
Start-Sleep -Seconds 30
Log "relaunching $StartBat"
Start-Process -FilePath $StartBat -WorkingDirectory (Split-Path $StartBat)

# ── 4. Verify and log — no automatic fix-ups ──────────────────────────────────
# The bat needs ~25s to launch everything (8s Direwolf head start + console +
# Mail/Chat + WT tabs). Anything still down after that shows up on the
# dashboard via the modem monitor, exactly like any other outage.
Start-Sleep -Seconds 75
$status = foreach ($p in 'bpq32', 'BPQMail', 'BPQChat', 'VARA', 'VARAFM', 'direwolf', 'rigctld') {
    if (Get-Process -Name $p) { "$p=up" } else { "$p=DOWN" }
}
Log ("final state: " + ($status -join ' '))

# ── 5. Snap every window into Jason's saved layout (the DF "1" button) ───────
$dfCmd = 'C:\Program Files\DisplayFusion\DisplayFusionCommand.exe'
if (Test-Path $dfCmd) {
    & $dfCmd -windowpositionprofileload 'BPQ32'
    Log "applied DisplayFusion window position profile 'BPQ32'"
}
Log '=== Restart script complete ==='
