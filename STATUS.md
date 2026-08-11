---
updated: 2026-08-10
summary: Python tool that parses BPQ32 packet-radio logs and live web data to generate a standalone HTML analytics dashboard for the N4SFL BBS / Winlink gateway node.
---

## Recent work
- 2026-08-10: Fixed restart_node.ps1 orphaning bpq_wx.py on every stack restart — `$needles` had a kill match for the WX-DAILY loop tab (`wxloop`, `daily_grib.py`) but none for the actual WX-APP server (`tab_wx.bat` / `bpq_wx.py`), so the old process kept port 63051 and the fresh one launched by start-bpq-wt.bat died with WinError 10048. Added both needles.
- 2026-08-10: Rewrote `_probe_vara()` to read BPQ32's own "VARA Status" driver-window page (`/Node/Port?N`) instead of comparing VARA's log file against process-start time — the old check could only detect recovery if VARA.exe restarted, which it usually doesn't after a soundcard blip, so VARA HF/FM could get stuck "down" forever. Added `bpq_port` to the `[modem:VARA HF/FM]` cfg sections.
- 2026-08-10: Notification code (`_send_modem_alert`, `_send_outage_alert`, etc.) reviewed — fully wired, never actually fires: `[notifications]` in bpq_dashboard.cfg still has `enabled = false` and the placeholder `smtp_pass`. Needs a Gmail App Password (requires 2-Step Verification on jayflanzbaum@gmail.com first) before it can go live.
- 2026-08-09: One-click restart VALIDATED end-to-end (user-clicked, twice): final state all seven processes up, including the menu-not-found fallback path. Restart now finishes by applying the DisplayFusion window position profile so every window snaps into Jason's layout.
- 2026-08-09: restart_node.ps1 now mirrors Jason's manual routine exactly: posts BPQ32's own "Close all BPQ32 Programs" menu command (id 412), lets the DisplayFusion trigger clean up, closes the WT service-tab window, human-speed pause, relaunches start-bpq-wt.bat, verifies + logs. No auto-fixups — monitoring is the safety net.

## Open issues
- [ ] Orphaned bpq_wx.py (pid 7976 as of 2026-08-10, still bound to 127.0.0.1:63051 from before the needles fix) needs a manual kill + WX-APP tab relaunch — Jason is handling this himself.
- [ ] Email/SMS alerts still disabled: need a Gmail App Password for jayflanzbaum@gmail.com (requires 2-Step Verification first), then flip `enabled = true` in `[notifications]` and restart dashboard_server.py.
- [ ] Refactor 53 hardcoded color rules in `build_html()` into `:root` CSS variables (TODO at bpq_dashboard.py:1614).
- [ ] Uncommitted local changes (bpq_dashboard.cfg, dashboard_server.py, restart_node.ps1) not yet committed/pushed.

## Future ideas
- [ ] Safe Direwolf auto-restart path (kill stale process + backoff) so alert-only mode can graduate to auto-recovery.

## Decisions & blockers
- Standard-library-only by design: no external Python packages, so it runs on a bare BPQ32 Windows/RPi host.
- HTML is one large f-string in `build_html()`; literal braces in CSS/JS must be doubled; watch the recurring "function absorption" hazard after edits.
- VARA modems are alert-only (`autorestart = false`) — BPQ32 owns VARA.exe/VARAFM.exe; recovery is the full-stack restart.
- Modem monitoring runs in alert-only mode by deliberate choice.
- VARA logs timestamps in UTC; dashboard/BPQ logs are local — conversions matter when comparing.
