@echo off
REM ============================================================
REM  start_dashboard.bat  --  guarded start of dashboard_server.py
REM
REM  The dashboard server is what notices the node is down and
REM  sends the email/SMS alerts, so it has to come up with the
REM  station -- not only when someone runs refresh.bat by hand.
REM  Before this existed the monitor started manually and nothing
REM  restarted it after a reboot, so a node that died overnight
REM  could stay dead and silent until someone walked up to it.
REM
REM  Called from start-bpq-wt.bat, which is run by the "BPQ Node
REM  Autostart" scheduled task at logon and relaunched by
REM  restart_node.ps1 after a full-stack restart.
REM
REM  Guard: restart_node.ps1 deliberately never kills this server
REM  (it is python.exe, same as the helper tabs, so it is matched
REM  by command line and skipped). After a dashboard-triggered
REM  restart it is therefore still running, and a second copy
REM  would fail to bind TCP 5999 and leave a dead window behind.
REM  So: if something is already listening on 5999, do nothing.
REM
REM  Usage:
REM    start_dashboard.bat          start the server if it is not up
REM    start_dashboard.bat CHECK    report only, never start anything
REM
REM  Written 2026-09-04.
REM ============================================================

setlocal

REM Absolute paths on purpose. Git Bash and friends put their own
REM find.exe / findstr.exe ahead of Windows' on PATH, which would
REM silently break the guard below and start a second server.
REM Same lesson as the tasklist guard in autostart-bpq.bat.
set "NETSTAT=%SystemRoot%\System32\netstat.exe"
set "FINDSTR=%SystemRoot%\System32\findstr.exe"

set "DASH=%~dp0"
set "PYTHON=C:\Users\Jason\AppData\Local\Python\pythoncore-3.14-64\python.exe"
if not exist "%PYTHON%" set "PYTHON=python"

REM --- Guard: never start a second server. ---------------------
"%NETSTAT%" -aon | "%FINDSTR%" /R /C:":5999 .*LISTENING" >nul
if not errorlevel 1 (
    echo [dashboard] Already listening on 5999 -- nothing to do.
    endlocal & exit /b 0
)

if /i "%~1"=="CHECK" (
    echo [dashboard] CHECK: nothing on 5999 -- a real run would start the server now.
    endlocal & exit /b 0
)

cd /d "%DASH%"

REM Keep one previous run's output for post-mortems, same .log/.log.1
REM convention as bpq_restart.log. The server only starts once per
REM logon, so this cannot grow without bound.
if exist "dashboard_server.log" move /y "dashboard_server.log" "dashboard_server.log.1" >nul 2>&1

REM -u is not optional here: with stdout redirected to a file Python
REM block-buffers it, so a crash would lose the last several KB of
REM output -- exactly the part explaining the crash.
echo [dashboard] Starting dashboard_server.py...
REM Hidden since 2026-11-21: a /MIN console became a stray empty Windows
REM Terminal window. A hidden console is never handed to Windows Terminal.
REM The DASHBOARD tab in the BPQ-Node window shows the log.
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoProfile -Command "Start-Process -FilePath '%DASH%run_server_hidden.cmd' -ArgumentList '%PYTHON%' -WorkingDirectory '%DASH%' -WindowStyle Hidden"
endlocal & exit /b 0
