---
updated: 2026-08-11
summary: Python tool that parses BPQ32 packet-radio logs and live web data to generate a standalone HTML analytics dashboard for the N4SFL BBS / Winlink gateway node.
---

## Recent work
- 2026-08-11: Added a "Pause Alerts" toggle to the dashboard header — operator can silence outage/modem email+SMS alerts (and modem auto-restart) for up to 24h before deliberately powering the station off, without disabling monitoring itself. New `alerts_paused_until` node-state field, `_alerts_paused()` helper, `/api/pause-alerts` + `/api/resume-alerts` endpoints in `dashboard_server.py`; header pill + `pauseAlerts()`/`resumeAlerts()` JS in `bpq_dashboard.py`. Auto-expires so a forgotten pause can't silence alerts forever.
- 2026-08-10: Email/SMS alerts confirmed LIVE (Gmail App Password set, `enabled = true`) and WX-APP confirmed fixed after the restart_node.ps1 needles fix — both prior open issues closed.
- 2026-08-10: Modem alert emails/SMS now batch — one probe cycle collects every modem's state change and sends a SINGLE combined email + SMS (with per-modem specifics) instead of one per modem. `_apply_modem_result()` returns its alert instead of sending it directly; `_probe_all_modems()` sends the batch.
- 2026-08-10: Fixed "Notable events & issues" sort — crash and modem/outage cards only carried a day-granularity `date`, so same-day events tied and fell back to insertion order (crashes always above modem events regardless of actual time). Added a full-timestamp `ts` field and a JS tiebreaker.
- 2026-08-10: Rewrote `_probe_vara()` to read BPQ32's own "VARA Status" driver-window page instead of comparing VARA's log file against process-start time — the old check could only detect recovery if VARA.exe restarted, so VARA HF/FM could get stuck "down" forever.

## Open issues
- [ ] Pause-alerts feature not yet tested against the live BPQ32 machine — needs `git pull` + `refresh.bat` + a dashboard_server.py restart, then a real pause/resume click-through.
- [ ] Refactor 53 hardcoded color rules in `build_html()` into `:root` CSS variables (TODO at bpq_dashboard.py:1614).
- [ ] Uncommitted local changes (bpq_dashboard.py, dashboard_server.py, .gitignore) not yet committed/pushed.

## Future ideas
- [ ] Safe Direwolf auto-restart path (kill stale process + backoff) so alert-only mode can graduate to auto-recovery.

## Decisions & blockers
- Standard-library-only by design: no external Python packages, so it runs on a bare BPQ32 Windows/RPi host.
- HTML is one large f-string in `build_html()`; literal braces in CSS/JS must be doubled; watch the recurring "function absorption" hazard after edits.
- VARA modems are alert-only (`autorestart = false`) — BPQ32 owns VARA.exe/VARAFM.exe; recovery is the full-stack restart.
- Modem monitoring runs in alert-only mode by deliberate choice.
- VARA logs timestamps in UTC; dashboard/BPQ logs are local — conversions matter when comparing.
