# Setup guide

A step-by-step walkthrough for getting BPQ-Dashboard running against your own
BPQ32 or LinBPQ node. For a quick reference once you've done this once, see
the README instead — this doc is for the first time through.

## 1. Prerequisites

- **BPQ32** (Windows) or **LinBPQ** (Linux/Raspberry Pi), already running,
  with a web interface port configured. In `bpq32.cfg`:
  ```
  HTTPPORT=8010
  ```
  If you don't have this line, add it and restart BPQ32/LinBPQ. The
  dashboard talks to `http://127.0.0.1:8010` to fetch your partner and user
  lists.
- **Python 3.9+** on the same machine. No pip installs needed — standard
  library only.
- **Linux/Mac only**: `pgrep`, `pkill`, and `ps` — these ship with every
  mainstream Linux distro and macOS by default, nothing to install.

## 2. Get the code

```
git clone https://github.com/jayflanzbaum-svg/BPQ-Dashboard.git
cd BPQ-Dashboard
```

## 3. Create your config file

```
cp bpq_dashboard.cfg.example bpq_dashboard.cfg      # Linux/Mac
copy bpq_dashboard.cfg.example bpq_dashboard.cfg    # Windows
```

`bpq_dashboard.cfg` is gitignored — nothing you put in it ever gets
committed or pushed. Every section in it is optional except `[station]`.
Open it in a text editor and work through the sections below.

### 3a. `[station]` — do this one first

```ini
[station]
home_call = YOUR_CALL
home_grid = FN31pr          ; your 4 or 6-character Maidenhead grid
home_lat  = 41.0
home_lng  = -74.0
op_call   = YOUR_OP_CALL
location  = Your Town, ST
log_dir   = C:\Users\YourUser\AppData\Roaming\BPQ32\Logs   ; Windows
# log_dir = /home/pi/linbpq/logs                            ; Linux example
out_file  = YOURCALL_Dashboard.html
```

Skip this and the dashboard still runs, but with placeholder values baked
into the code — every caller gets misclassified. Do this first.

### 3b. `[qrz]` — optional, for callsign locations

Free QRZ.com account is enough for normal traffic volume:
```ini
[qrz]
username = your_qrz_login
password = your_qrz_password
```
Without this, the map still works but locations come from Maidenhead grids
only (less precise) instead of QRZ's registered address.

### 3c. `[sysop]` — optional, for accurate Guest/Partner classification

Lets the dashboard fetch your authoritative forwarding-partner and
registered-user lists from BPQ32's web interface, instead of guessing from
logs alone. Find this in your `bpq32.cfg`, in the Telnet port block:
```
USER=WinBPQ,yourpassword,SYSOP,,,,
```
The first field is the username, the second is the password:
```ini
[sysop]
username = WinBPQ
password = yourpassword
```

### 3d. `[notifications]` — optional, email/SMS on outage

Off by default. To turn on:
```ini
[notifications]
enabled = true
smtp_host = smtp.gmail.com
smtp_port = 465
smtp_user = you@gmail.com
smtp_pass = your_app_password      ; Gmail: create an App Password, not your real one
from_addr = you@gmail.com
email_to  = you@example.com
sms_to    = 5551234567@vtext.com   ; your carrier's email-to-SMS gateway, or leave blank
alert_after_failures = 3
```
Common US carrier SMS gateways: Verizon `@vtext.com`, AT&T `@txt.att.net`,
T-Mobile `@tmomail.net`.

### 3e. `[restart]` and `[modem:NAME]` — optional, more advanced

Covered in the "Modem monitoring" and "Full-stack restart" sections below —
set these up after your first successful run.

## 4. First run

```
python bpq_dashboard.py
```
This scans your BPQ32 logs, builds `YOURCALL_Dashboard.html`, and (if
`[sysop]`/`[qrz]` are set) fetches live data from the BPQ32 web interface.

Then start the local server:
```
python dashboard_server.py
```
It opens the dashboard at **http://127.0.0.1:5999**. On Windows, subsequent
runs can just double-click `refresh.bat` instead of typing the command.

## 5. Everyday use: the Settings page

Click **⚙ Settings** in the dashboard header to edit `[station]`, `[qrz]`,
`[sysop]`, and `[notifications]` without touching the config file directly.
Password fields show a blank box even when a credential is already saved —
leave them blank to keep the existing value, or type a new one to replace
it. Saving triggers an automatic rebuild.

`[restart]` and `[modem:NAME]` aren't in the Settings page yet — edit
`bpq_dashboard.cfg` directly for those (see below).

## 6. Modem (Direwolf/VARA) liveness monitoring — optional

Add one `[modem:NAME]` section per TNC you want watched:
```ini
[modem:direwolf-vhf]
enabled     = true
type        = direwolf
exe         = C:\Direwolf\direwolf.exe
config      = C:\Direwolf\direwolf-vhf.conf
autorestart = false        ; true to let the dashboard relaunch it automatically
```
See `bpq_dashboard.cfg.example` for the full field list and a VARA example.
Direwolf liveness is checked via `tasklist`/PowerShell on Windows or `pgrep`
on Linux/Mac — nothing extra to configure for that part.

## 7. One-click stack control — optional

The action bar's **⏻ Stack** menu (and the "Restart BPQ Stack" button on the
alert banners) runs `restart_node.ps1` (Windows) or `restart_node.sh`
(Linux/Mac) — picked automatically — in one of three modes:

| Menu item | Mode | What it does |
|---|---|---|
| Restart BPQ Stack | `restart` | Closes the whole stack, pauses, relaunches it |
| Shut Down BPQ Stack | `stop` | Closes it and leaves it down |
| ▶ Start BPQ Stack | `start` | Launches it without closing anything first |

The Stack menu is always available, so you can take the node off the air on
purpose — antenna work, rig off, travel — without waiting for something to
break. While it is deliberately shut down the dashboard shows an amber
"shut down from the dashboard" banner instead of a red outage one, and outage
and modem alerts stay suppressed until it is started again (from the dashboard
or by hand on the BPQ machine — either clears the flag).

All three modes read the same `[restart]` section:
```ini
[restart]
start_script         = C:\path\to\your\start-script.bat   ; or .sh on Linux
close_processes       =                                     ; blank = platform default
extra_helper_needles  =                                     ; your own extra scripts, if any
displayfusion_profile =                                     ; Windows + DisplayFusion only
```
Leave `start_script` blank and the stack will still close down, it just won't
relaunch anything — set it once you know the exact command that starts your
stack (Start and Restart need it; Shut Down doesn't). See `bpq_dashboard.cfg.example` for the full explanation
of each key, including the per-platform default process lists.

## 8. Troubleshooting

- **"Log directory not found"** — check `log_dir` in `[station]` points at
  your actual BPQ32/LinBPQ log folder.
- **Map shows grid squares but no real addresses** — `[qrz]` isn't
  configured, or your QRZ account hit its lookup limit.
- **BBS User Detail table looks wrong (everyone's a Guest, or a Partner is
  missing)** — `[sysop]` isn't configured, so the dashboard is guessing
  roles from logs alone instead of BPQ32's real user/partner lists.
- **Settings page won't save** — `dashboard_server.py` isn't running, or
  isn't reachable at `http://127.0.0.1:5999`.
- **Restart button does nothing useful** — `start_script` isn't set in
  `[restart]`.
