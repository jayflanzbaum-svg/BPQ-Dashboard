# BPQ-Dashboard

Analytics dashboard for BPQ32 packet radio BBS and Winlink gateway nodes.

Parses BPQ32 log files, fetches live data from the BPQ32 web interface, and generates a standalone HTML dashboard with an interactive map, KPI cards, date filtering, and sortable detail tables.

![BPQ-Dashboard screenshot](docs/screenshot.jpg)

## Features

- **Station map** — Leaflet map with markers for Guest BBS users, Partner BBS users, and Winlink Gateway users. Locations resolved via QRZ XML API with Maidenhead grid fallback.
- **KPI cards** — Inbound connects, Guest BBS users, Partner BBS users, Winlink Gateway users, Crashes
- **BBS User Detail** — sortable table with role (Guest/Partner), location, distance, mode, last active, connects, messages, email
- **Winlink User Detail** — sortable table with location, distance, mode, client, sessions, messages, data, email
- **Activity by day** — sortable daily table with CMS polls, inbound connects, messages, unique stations
- **Forwarding partner health** — per-peer outbound forwarding bars with mode tags, filterable by date
- **Notable events** — crash/restart alerts with timestamp, new guest user notifications, forwarding failures
- **Date range filter** — Today / Yesterday / Last 7 days / This month / This year / Custom
- **Persistent history** — SQLite database accumulates parsed data across runs so no history is lost when BPQ32 rotates log files
- **Email integration** — QRZ email lookup with in-dashboard override editor; opens Outlook web compose
- **Light + dark mode** — toggle in the header
- **In-dashboard Settings page** — configure station identity, QRZ/sysop credentials, and outage notifications without editing any files
- **Modem monitoring** — optional per-modem (Direwolf/VARA) liveness checks and auto-restart, configured in `bpq_dashboard.cfg`
- **One-click stack control** — restart, shut down or start the whole BPQ stack from the action bar (not just when something is down); config-driven, works with any BPQ32/LinBPQ stack, DisplayFusion optional
- **Cross-platform** — Windows or Linux/Mac, auto-detected

## Requirements

- BPQ32 (Windows) or LinBPQ (Linux/Raspberry Pi) with `HTTPPORT=8010`
- Python 3.9+
- No external Python packages — standard library only
- Linux/Mac only: `pgrep`/`pkill`/`ps` (standard on any Linux distro; installed by default on macOS)

### Windows vs. Linux/Mac — what's the same, what differs

The dashboard, history database, notifications, and Settings page work identically on both. `dashboard_server.py` auto-detects the OS at startup and picks the matching implementation for two features:

| Feature | Windows | Linux/Mac |
|---|---|---|
| Direwolf liveness probe | `tasklist`/PowerShell process check | `pgrep` |
| Modem auto-restart | launched in a new console window | launched detached, output discarded |
| Full-stack restart script | `restart_node.ps1` | `restart_node.sh` |
| DisplayFusion window-profile reload | optional, config-driven | not applicable — skipped |

Both restart scripts read the same `[restart]` section of `bpq_dashboard.cfg`. The Linux/Mac path (`restart_node.sh`, `pgrep`-based probing) hasn't been run against a real BPQ32/LinBPQ machine yet — it's been syntax-checked and unit-tested against a throwaway config, but treat it as new until confirmed on real hardware.

## Quick start

For a full step-by-step walkthrough (QRZ signup, sysop credentials, notifications, modem monitoring, the restart button), see **[SETUP.md](SETUP.md)**. The short version:

1. Copy `bpq_dashboard.cfg.example` to `bpq_dashboard.cfg` and fill in the `[station]` section at minimum (your callsign/grid/lat-lng/log directory) — everything else is optional.

**First run**:
```
cd Dashboard
python bpq_dashboard.py
```

**Subsequent runs** — double-click `refresh.bat`, or use `dashboard_server.py`'s Settings page in the browser.

The dashboard opens automatically in your browser at `http://127.0.0.1:5999`.

## Files

| File | Purpose |
|---|---|
| `SETUP.md` | Full setup walkthrough — start here if this is your first time |
| `bpq_dashboard.py` | Main script — parses logs, resolves locations, generates HTML |
| `dashboard_server.py` | Local HTTP server — serves the dashboard, Settings API, and monitoring |
| `restart_node.ps1` | Windows: config-driven stack restart/shutdown/start (`-Mode restart\|stop\|start`), run detached by `/api/restart-node` |
| `restart_node.sh` | Linux/Mac: same (`restart_node.sh [restart\|stop\|start]`), via `pgrep`/`pkill` instead of Windows process APIs |
| `refresh.bat` | Windows one-click refresh — runs the script and opens the browser |
| `bpq_dashboard.cfg.example` | Committed config template — copy to `bpq_dashboard.cfg` and fill in |
| `bpq_dashboard.cfg` | Your credentials/station config — gitignored, created on first run |
| `bpq_history.db` | SQLite history database — created on first run |
| `bbs_users.txt.example` | Committed placeholder — copy to `bbs_users.txt` for your own manual user list |
| `bbs_users.txt` | Your own manual BBS user list with last-connect dates — gitignored |
| `LICENSE` | MIT license |

## Configuration

Everything lives in `bpq_dashboard.cfg` (see `bpq_dashboard.cfg.example` for the full annotated template) — or use the dashboard's own **⚙ Settings** button for the Station/QRZ/Sysop/Notifications sections:

```ini
[station]
home_call = N0CALL
home_grid = FN31pr
home_lat  = 41.0
home_lng  = -74.0
op_call   = N0CALL
location  = Anytown, ST
log_dir   = C:\Users\YourUser\AppData\Roaming\BPQ32\Logs
```

More advanced sections — full-stack restart (`[restart]`) and per-modem liveness monitoring (`[modem:NAME]`) — are documented in `bpq_dashboard.cfg.example` and edited directly in the config file rather than the Settings page.

## bbs_users.txt format

Copy `bbs_users.txt.example` to `bbs_users.txt` (gitignored — it's your own
users' data) and fill in your own callsigns. One callsign per line, optional
last-connect date:
```
# Manual BBS user list
K0ABC   02-Dec 06:11Z
W1XYZ   31-Dec 05:47Z
N9TEST  09-Feb 21:01Z
KD5DEMO
```

## How it works

1. Parses `log_*_BBS.txt`, `CMSAccess_*.log`, `ConnectLog_*.log`, `log_*_DEBUG.txt`
2. Fetches the BPQ32 registered user list from `http://127.0.0.1:8010/Mail/Users`
3. Looks up callsign locations via QRZ XML API (cached in `qrz_cache.json`)
4. Merges all data with the SQLite history database
5. Generates `N4SFL_Dashboard.html`
6. `dashboard_server.py` serves it at `http://127.0.0.1:5999` and provides a `/api/email` endpoint for in-dashboard email editing

## Credits

Developed by N8FLA (Jason) — Delray Beach, FL  
Node: N4SFL.#SFL.FL.USA.NOAM  
GitHub: jayflanzbaum-svg

BPQ32 by John Wiseman G8BPQ — cantab.net/users/john.wiseman

## License

MIT — see [LICENSE](LICENSE). Free to use, modify, and distribute. Credit appreciated but not required.

73 de N8FLA
