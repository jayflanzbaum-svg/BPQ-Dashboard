@echo off
REM ============================================================
REM  start_live_console.bat  --  guarded, hidden start of live_console.py
REM
REM  The live console is the one-page view of the whole node
REM  (http://127.0.0.1:5998). It only reads: it never sends anything to
REM  BPQ32, a modem or the radio, so it is safe to start and stop at will.
REM
REM  Same pattern as start_dashboard.bat: if something is already
REM  listening on 5998, do nothing, so calling this twice (or after a
REM  dashboard-triggered stack restart, which leaves the console alone)
REM  never stacks a second copy.
REM
REM  Usage:
REM    start_live_console.bat          start it if it is not up
REM    start_live_console.bat CHECK    report only, never start anything
REM    start_live_console.bat OPEN     start it if needed, then open the page
REM
REM  Output goes to live_console.log (the program writes it itself, so
REM  pythonw with no console is fine). Written 2026-11-22.
REM ============================================================

setlocal

REM Absolute paths: Git Bash puts its own find/findstr ahead on PATH.
set "NETSTAT=%SystemRoot%\System32\netstat.exe"
set "FINDSTR=%SystemRoot%\System32\findstr.exe"

set "HERE=%~dp0"
set "PYW=C:\Users\Jason\AppData\Local\Python\pythoncore-3.14-64\pythonw.exe"
if not exist "%PYW%" set "PYW=pythonw"

"%NETSTAT%" -aon | "%FINDSTR%" /R /C:":5998 .*LISTENING" >nul
if not errorlevel 1 (
    echo [live console] Already listening on 5998 -- nothing to start.
    goto :maybe_open
)

if /i "%~1"=="CHECK" (
    echo [live console] CHECK: nothing on 5998 -- a real run would start it now.
    endlocal & exit /b 0
)

echo [live console] Starting live_console.py hidden...
"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe" -NoProfile -Command "Start-Process -FilePath '%PYW%' -ArgumentList 'live_console.py' -WorkingDirectory '%HERE%' -WindowStyle Hidden"

:maybe_open
if /i "%~1"=="OPEN" (
    REM Give a fresh start a moment to bind the port before the browser asks.
    "%SystemRoot%\System32\timeout.exe" /t 3 /nobreak >nul
    start "" "http://127.0.0.1:5998"
)
endlocal & exit /b 0
