@echo off
REM ============================================================
REM  return_to_console.bat  --  hand the RDP session back to the
REM  physical monitor.
REM
REM  Why this exists: connecting over Remote Desktop MOVES your
REM  session off the physical console. Session 1 (console) is then
REM  logged into by nobody and shows the sign-in screen, while your
REM  real desktop -- and the whole BPQ stack running in it -- lives
REM  in an rdp-tcp session. Walking up to the machine then looks
REM  exactly like "Windows logged me out", which it did not.
REM
REM  tscon reattaches that same session to the console: the desktop
REM  reappears on the monitor, still signed in, and BPQ32/Direwolf/
REM  VARA keep running untouched. No restart, no relogin.
REM
REM  Running the node inside an RDP session is worth avoiding
REM  anyway. Audio device enumeration differs between console and
REM  RDP sessions, so a dropped or reconnected RDP session can pull
REM  the soundcard out from under Direwolf and VARA -- the exact
REM  "all three modems died at once" signature seen in bpq_modem.log.
REM
REM  *** THIS ENDS YOUR REMOTE DESKTOP CONNECTION IMMEDIATELY. ***
REM  That is the whole point -- the session moves to the monitor --
REM  but do not run it expecting to keep working over RDP.
REM
REM  Usage:
REM    return_to_console.bat          move this session to the console
REM    return_to_console.bat CHECK    report only, change nothing
REM
REM  Written 2026-09-06.
REM ============================================================

setlocal EnableExtensions

REM Absolute paths on purpose -- Git Bash and friends shadow several
REM of these on PATH. Same lesson as autostart-bpq.bat's guard.
set "QWINSTA=%SystemRoot%\System32\qwinsta.exe"
set "TSCON=%SystemRoot%\System32\tscon.exe"

REM %SESSIONNAME% is CONSOLE when already on the monitor, RDP-Tcp#n
REM over Remote Desktop.
if /i "%SESSIONNAME%"=="Console" (
    echo [console] Already on the physical console -- nothing to do.
    endlocal & exit /b 0
)

REM tscon accepts a session NAME as well as a numeric id, and Windows
REM hands us the name in %SESSIONNAME% -- so there is nothing to parse.
REM (An earlier version scraped the numeric id out of qwinsta output and
REM got it wrong; the name works and cannot be misparsed.)

if /i "%~1"=="CHECK" (
    echo [console] CHECK: this session is on %SESSIONNAME%; a real run would
    echo           move it to the console and drop this RDP connection.
    "%QWINSTA%" 2>nul
    endlocal & exit /b 0
)

echo [console] Moving session %SESSIONNAME% to the console...
echo [console] This remote connection will end now. The desktop reappears
echo [console] on the monitor with the BPQ stack still running.
"%TSCON%" "%SESSIONNAME%" /dest:console
endlocal & exit /b 0
