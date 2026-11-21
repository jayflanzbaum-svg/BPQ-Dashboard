@echo off
REM run_server_hidden.cmd -- the dashboard server's own process, started HIDDEN
REM by start_dashboard.bat (2026-11-21). It used to run in a minimized console
REM window of its own, which Windows Terminal turned into a stray empty
REM "BPQ Dashboard Server" window: its output goes to the log file, so there
REM was never anything to see in it. The DASHBOARD tab in the BPQ-Node window
REM follows that log instead. To stop the server, use the dashboard or end
REM python.exe running dashboard_server.py in Task Manager.
REM
REM -u is not optional: with stdout redirected to a file Python block-buffers
REM it, so a crash would lose the last few KB of output (the part explaining
REM the crash).
cd /d "%~dp0"
"%~1" -u dashboard_server.py >> dashboard_server.log 2>&1
