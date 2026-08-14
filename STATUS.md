---
updated: 2026-08-14
summary: Python tool that parses BPQ32 packet-radio logs and live web data to generate a standalone HTML analytics dashboard, generalized so any BPQ32 sysop can run it — Jason's own instance serves the N4SFL BBS / Winlink gateway node.
---

## Recent work
- 2026-08-14: Added Linux/Mac support — `dashboard_server.py` auto-detects the OS and branches Direwolf probing (`tasklist`/PowerShell vs `pgrep`), modem auto-restart, and the full-stack restart script (`restart_node.ps1` vs new `restart_node.sh`, both reading the same `[restart]` cfg section). Fixed a real cross-platform bug in the same pass: the startup PATH-mangling block was unconditional and would have corrupted `PATH` on Linux. Not yet run against a real LinBPQ machine. Also added `SETUP.md` (full walkthrough, linked from README) and a `backups/` convention (gitignored) for dated local copies of `bpq_dashboard.cfg`.
- 2026-08-14: Genericized the whole project for public sharing (repo is public on GitHub). Station identity (callsign/grid/lat-lng/log dir) moved from hardcoded `.py` constants to a `[station]` section in `bpq_dashboard.cfg`, editable via a new in-dashboard ⚙ Settings page (`/api/settings` in `dashboard_server.py`). Fixed ~10 places that checked the literal string `"N4SFL"` instead of the `HOME_CALL` variable (a real classification bug for anyone else's callsign, not just cosmetic). Bundled default welcome-message template is now generic (was signed "Jason N4SFL" and advertised his personal BBS door apps). `restart_node.ps1` is now config-driven (`[restart]`: start_script/close_processes/extra_helper_needles/displayfusion_profile) instead of hardcoding Jason's exact recovery routine — his own values relocated into his local `bpq_dashboard.cfg`. Added `LICENSE` (MIT).
- 2026-08-14: **Privacy fix**: `bbs_users.txt` (tracked in git, real callsigns + connect timestamps for 14 other hams) was exposed on the public repo. Removed from tracking, replaced with `bbs_users.txt.example`, and purged from git history via `git filter-branch` + force-push. A pre-purge backup tag exists **locally only** (`n4sfl-production-2026-08-14`, deliberately never pushed to origin — pushing it would re-expose the same data via the tag ref).
- 2026-08-12: Fixed the Welcome-modal "Send via Winlink" button — it was building a `mailto:` link (a leftover from before BPQ-Alt-Webmail existed), which silently did nothing since no mailto handler is registered on this machine. Now uses the same `bpq-alt-webmail.html#compose?to=&subject=&body=&type=` deep link as the envelope-icon links elsewhere (`winlink_cell()`).
- 2026-08-11: Added a "BBS User" column to the Winlink User Detail table — flags (via `s.bbs_callers` cross-reference) stations that also connect directly to the BBS, vs. pure Winlink-only clients.

## Open issues
- [ ] Linux/Mac path (`restart_node.sh`, `pgrep`-based Direwolf probing) not yet run against a real LinBPQ machine — syntax-checked and unit-tested against a throwaway config only.
- [ ] Settings page (`⚙ Settings`) not yet tested against the live BPQ32 machine end-to-end — needs `git pull`, a `dashboard_server.py` restart, then a real save-and-rebuild click-through.
- [ ] Investigate whether the node-initiated `N4SFL-10 → callsign` packet-forward deliveries (like KO4DJG) should be visually distinguished from genuine self-initiated RMS dial-ins (like WC9P) in the Winlink table, rather than just cross-referenced against the BBS table.
- [ ] Refactor 53 hardcoded color rules in `build_html()` into `:root` CSS variables (TODO at bpq_dashboard.py:1614).

## Future ideas
- [ ] Safe Direwolf auto-restart path (kill stale process + backoff) so alert-only mode can graduate to auto-recovery.
- [ ] Extend the Settings page to cover `[restart]`/`[modem:*]` (currently cfg-file-only, documented in `bpq_dashboard.cfg.example`).

## Decisions & blockers
- This repo folder lives directly on the N4SFL BPQ32 machine (synced via Dropbox) — editing here IS editing production. `git push`/`pull` is for GitHub backup/history only, not deployment. After any edit: restart `dashboard_server.py` to pick up server-side changes, and run `refresh.bat` (or wait for the log watcher) to regenerate the HTML.
- Standard-library-only by design: no external Python packages, so it runs on a bare BPQ32 Windows/RPi host.
- HTML is one large f-string in `build_html()`; literal braces in CSS/JS must be doubled; watch the recurring "function absorption" hazard after edits.
- VARA modems are alert-only (`autorestart = false`) — BPQ32 owns VARA.exe/VARAFM.exe; recovery is the full-stack restart.
- VARA logs timestamps in UTC; dashboard/BPQ logs are local — conversions matter when comparing.
- History was rewritten and force-pushed on 2026-08-14 — anyone with an existing clone/fork should re-clone rather than pull.
- `bpq_dashboard.cfg` has never been in git (gitignored from day one) — its only protection is Dropbox's own sync/versioning of this folder, plus manual dated copies dropped in `backups/` (also gitignored). No separate off-machine backup exists for it beyond that.
