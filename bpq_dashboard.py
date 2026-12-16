#!/usr/bin/env python3
"""
BPQ32 BBS Log Parser — generates a standalone HTML dashboard
Reads BPQ32 logs from: C:/Users/Jason/AppData/Roaming/BPQ32/Logs

Usage:
    python bpq_dashboard.py
    python bpq_dashboard.py --days 7
    python bpq_dashboard.py --out dashboard.html
    python bpq_dashboard.py --qrz-user N8FLA --qrz-pass yourpassword

QRZ credentials can also be stored in bpq_dashboard.cfg (same folder):
    [qrz]
    username = N8FLA
    password = yourpassword

Requirements: Python 3.8+, no pip installs needed.
"""

import os, re, sys, glob, json, time, argparse, configparser
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.parse import urlencode
from urllib.error import URLError, HTTPError


# ─── CONFIG ────────────────────────────────────────────────────────────────────

LOG_DIR   = r"C:\Users\Jason\AppData\Roaming\BPQ32\Logs"
OUT_FILE  = "N4SFL_Dashboard.html"
DAYS_BACK = 0   # 0 = all available log files; set to e.g. 30 to limit

HOME_CALL = "N4SFL"
HOME_GRID = "EL96XL"
HOME_LAT  = 26.46
HOME_LNG  = -80.10
OP_CALL   = "N8FLA"
LOCATION  = "Delray Beach, FL"

# Outlook web URL — compose a new email. Change to outlook.live.com if personal account.
OUTLOOK_URL = "https://outlook.office.com/mail/deeplink/compose"

# BPQ-Alt-Webmail compose deep-link base — used for Winlink gateway user links.
WEBMAIL_URL = "http://127.0.0.1:8010/bpq-alt-webmail.html"

CACHE_FILE    = "qrz_cache.json"
QRZ_URL       = "https://xmldata.qrz.com/xml/current/"
QRZ_THROTTLE  = 0.5   # seconds between requests

# ─── MODES ─────────────────────────────────────────────────────────────────────
# BPQ's ConnectLog names the DRIVER, not the modem: a Data2G session is logged
# as "VARA" (it speaks VARA's TCP interface), and a MeshCore session as "TELNET"
# (the bridge logs in over telnet). The modem is recovered from elsewhere:
#   - the BBS log's "Incoming Connect ... on Port N" plus PORT_MODES, which maps
#     a BPQ port number to its modem (read from bpq32.cfg, see load_port_modes);
#   - the Telnet log's "User=" line for mesh logins (see parse_telnet_log).
MODE_SOUNDMODEM = "SoundModem"
MODE_DATA2G     = "Data2G"
MODE_MESH       = "Mesh"
MODE_UNKNOWN    = "Unknown"   # connects from before per-day modes were recorded

# Modes a port number can pin down more precisely than the ConnectLog can.
PORT_SPECIFIC_MODES = {"VARA HF", "VARA FM", MODE_DATA2G, MODE_SOUNDMODEM}
# Any of these makes a bare "VARA" from the ConnectLog redundant.
VARA_FAMILY = {"VARA HF", "VARA FM", MODE_DATA2G}

PORT_MODES   = {}                                  # BPQ port number → mode; set by main()
MESH_USER_RE = re.compile(r"mesh", re.IGNORECASE)  # telnet login names that are mesh users

# Tag CSS class and bar colour per mode (anything else: "tw" / purple).
MODE_TAG_CLS = {
    "VARA HF": "tv", "VARA FM": "tv2", "NETROM": "tn", "AX.25": "ta",
    MODE_SOUNDMODEM: "tsm", MODE_DATA2G: "td2", MODE_MESH: "tm",
}
MODE_COLORS = {
    "VARA HF": "#1a9e5c", "VARA FM": "#f97316", "NETROM": "#1f6feb", "AX.25": "#e3b341",
    MODE_SOUNDMODEM: "#0d9488", MODE_DATA2G: "#e11d48", MODE_MESH: "#0891b2",
    MODE_UNKNOWN: "#94a3b8",
}


# ─── MAIDENHEAD → LAT/LNG ─────────────────────────────────────────────────────

def grid_to_latlon(grid: str):
    """Convert a Maidenhead locator (4 or 6 chars) to (lat, lng) centre point."""
    g = grid.upper().strip()
    if len(g) < 4:
        return None
    try:
        lng = (ord(g[0]) - ord('A')) * 20 - 180
        lat = (ord(g[1]) - ord('A')) * 10 - 90
        lng += int(g[2]) * 2
        lat += int(g[3]) * 1
        if len(g) >= 6:
            lng += (ord(g[4]) - ord('A')) * (2/24) + (1/24)
            lat += (ord(g[5]) - ord('A')) * (1/24) + (0.5/24)
        else:
            lng += 1.0
            lat += 0.5
        return round(lat, 4), round(lng, 4)
    except (ValueError, IndexError):
        return None


# ─── QRZ CLIENT ────────────────────────────────────────────────────────────────

class QRZClient:
    """Minimal QRZ XML API client with local disk caching."""

    def __init__(self, username: str, password: str, cache_file: str = CACHE_FILE):
        self.username   = username
        self.password   = password
        self.cache_file = cache_file
        self.session    = None
        self.cache      = self._load_cache()
        self._last_req  = 0.0

    def _load_cache(self) -> dict:
        if os.path.exists(self.cache_file):
            try:
                with open(self.cache_file, encoding="utf-8") as f:
                    data = json.load(f)
                print(f"  QRZ cache: {len(data)} entries loaded from {self.cache_file}")
                return data
            except Exception:
                pass
        return {}

    def _save_cache(self):
        try:
            with open(self.cache_file, "w", encoding="utf-8") as f:
                json.dump(self.cache, f, indent=2)
        except Exception as e:
            print(f"  Warning: could not save cache: {e}")

    def _get(self, params: dict):
        elapsed = time.time() - self._last_req
        if elapsed < QRZ_THROTTLE:
            time.sleep(QRZ_THROTTLE - elapsed)
        url = QRZ_URL + "?" + urlencode(params)
        try:
            req = Request(url, headers={"User-Agent": f"{HOME_CALL}-BPQ-Dashboard/1.0"})
            with urlopen(req, timeout=4) as resp:
                self._last_req = time.time()
                return ET.fromstring(resp.read())
        except (URLError, HTTPError) as e:
            print(f"  QRZ HTTP error: {e}")
        except ET.ParseError as e:
            print(f"  QRZ XML parse error: {e}")
        return None

    def _ns(self, root) -> str:
        m = re.match(r"\{[^}]+\}", root.tag)
        return m.group(0) if m else ""

    def _reachable(self) -> bool:
        """Single quick check — is QRZ reachable? Avoids N×timeout if offline."""
        try:
            urlopen(QRZ_URL, timeout=4)
            return True
        except Exception:
            return False

    def login(self) -> bool:
        print(f"  Logging in to QRZ as {self.username}...")
        root = self._get({"username": self.username, "password": self.password,
                          "agent": f"{HOME_CALL}-BPQ-Dashboard/1.0"})
        if root is None:
            return False
        ns  = self._ns(root)
        key = root.find(f"{ns}Session/{ns}Key")
        err = root.find(f"{ns}Session/{ns}Error")
        if err is not None:
            print(f"  QRZ login error: {err.text}")
            return False
        if key is not None and key.text:
            self.session = key.text
            print(f"  QRZ session ok.")
            return True
        return False

    def lookup(self, callsign: str, _retry: bool = False):
        call = callsign.upper().strip()

        # Cache hit — but re-fetch if email field is missing (stale pre-email cache entry)
        if call in self.cache:
            cached = self.cache[call]
            if cached is not None and "email" not in cached:
                pass  # fall through to re-fetch
            else:
                return cached

        # Need session
        if not self.session:
            if not self.login():
                return None

        root = self._get({"s": self.session, "callsign": call})
        if root is None:
            return None

        ns  = self._ns(root)
        err = root.find(f"{ns}Session/{ns}Error")
        if err is not None:
            txt = (err.text or "").lower()
            # Expired session — retry once only (guard against infinite recursion)
            if ("session" in txt or "invalid" in txt) and not _retry:
                self.session = None
                if not self.login():
                    return None
                return self.lookup(call, _retry=True)
            # Not found or second failure — cache as None so we don't re-query
            self.cache[call] = None
            self._save_cache()
            return None

        rec = root.find(f"{ns}Callsign")
        if rec is None:
            return None

        def txt(tag):
            el = rec.find(f"{ns}{tag}")
            return el.text.strip() if el is not None and el.text else ""

        def esc(s):
            """HTML-escape a string for safe injection into popup HTML."""
            return (s.replace("&", "&amp;")
                     .replace("<", "&lt;")
                     .replace(">", "&gt;")
                     .replace('"', "&quot;"))

        lat_s = txt("lat")
        lng_s = txt("lon")

        result = {
            "call":    call,
            "lat":     float(lat_s) if lat_s else None,
            "lng":     float(lng_s) if lng_s else None,
            "grid":    esc(txt("grid")),
            "name":    esc(f"{txt('fname')} {txt('name')}".strip()),
            "city":    esc(txt("addr2")),
            "state":   esc(txt("state")),
            "country": esc(txt("country")),
            "email":   txt("email"),   # pulled from QRZ XML
        }

        # Derive coords from grid if QRZ didn't return them
        if (result["lat"] is None or result["lng"] is None) and result["grid"]:
            coords = grid_to_latlon(result["grid"])
            if coords:
                result["lat"], result["lng"] = coords

        parts = [p for p in [result["city"], result["state"], result["country"]] if p]
        result["location"] = ", ".join(parts)

        print(f"  QRZ {call}: {result['location'] or '?'} "
              f"({result['lat']}, {result['lng']}) grid={result['grid']}")

        self.cache[call] = result
        self._save_cache()
        return result


# ─── LOG PARSING ───────────────────────────────────────────────────────────────

def strip_ssid(call: str) -> str:
    return call.split("-")[0].upper()

def find_logs(log_dir: str, days: int) -> dict:
    files = {"bbs": [], "cms": [], "connect": [], "debug": [], "telnet": []}
    patterns = [("bbs","log_*_BBS.txt"),("cms","CMSAccess_*.log"),
                ("connect","ConnectLog_*.log"),("debug","log_*_DEBUG.txt"),
                ("telnet","Telnet_*.log")]
    if days == 0:
        # Grab every matching file regardless of age
        for kind, pat in patterns:
            files[kind] = sorted(glob.glob(os.path.join(log_dir, pat)))
    else:
        cutoff = datetime.now() - timedelta(days=days)
        for kind, pat in patterns:
            for fp in sorted(glob.glob(os.path.join(log_dir, pat))):
                try:
                    if datetime.fromtimestamp(os.path.getmtime(fp)) >= cutoff:
                        files[kind].append(fp)
                except OSError:
                    pass
    return files

def read_file(path: str) -> list:
    for enc in ("utf-8", "latin-1", "cp1252"):
        try:
            with open(path, encoding=enc, errors="replace") as f:
                return f.readlines()
        except Exception:
            continue
    return []


class Stats:
    def __init__(self):
        self.cms_polls     = 0
        self.inbound_total = 0
        self.crashes       = 0
        self.msg_personal  = 0
        self.msg_bulletin  = 0
        self.msg_nts       = 0
        self.daily = defaultdict(lambda: {
            "cms":0,"inbound":0,"msgs":0,
            "msg_p":0,"msg_b":0,"msg_t":0,
            "unique":set(),      # all callsigns seen that day
            "bbs":set(),         # BBS callers that day
            "gw":set()           # gateway users that day
        })
        self.alerts        = []
        self.infos         = []
        self.date_range    = (None, None)
        self.bbs_callers        = {}   # call → {connects, modes, grid} — ALL inbound
        self.inbound_b2_calls   = set()# calls that used B2 forwarding protocol inbound
        self.inbound_b2_msgs    = {}   # call → {received, sent} message counts inbound
        self.gateway_users      = {}   # base_call → {sessions, bytes_sent, bytes_rcvd, grid, client, dates}
        self.forward_peers      = {}   # peer → {attempts, successes} — all time
        self.forward_peers_daily = {}  # peer → {iso_date → {attempts, successes}}
        self.grids         = {}   # base_call → grid from logs
        self.station_dates = {}   # base_call → set of ISO date strings active
        self.crash_dates   = []   # ISO dates of crashes
        self.new_bbs_guests = set() # callsigns appearing for first time this run
        self.uz7ho_in_connectlog = False  # ConnectLog names soundmodem sessions itself
        # (call, ISO date, mode as the parser named it) → inbound connects that
        # day. Feeds "Inbound connects by mode"; kept per day so the DB can
        # refresh days still in the logs and keep days whose logs are gone.
        self.mode_connects = defaultdict(int)
        # (UTC "YYYY-MM-DD HH:MM:SS", session label as logged) -> one inbound
        # connect: mode, what it reached, and - when the BBS log has the
        # session - port, frequency, length and messages. Drives the click-
        # through list under "Inbound connects by mode"; persisted per connect
        # in the DB (connect_events) because the logs rotate away.
        self.connect_events = {}

    def record_grid(self, call: str, grid: str):
        base = strip_ssid(call)
        g = (grid or "").strip().upper()
        if g and len(g) >= 4 and base not in self.grids:
            self.grids[base] = g

    def record_active(self, call: str, file_date_6: str):
        """Record that a station was active on a given YYMMDD date."""
        base = strip_ssid(call)
        if base.startswith(HOME_CALL):
            return
        try:
            iso = datetime.strptime("20" + file_date_6, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            return
        if base not in self.station_dates:
            self.station_dates[base] = set()
        self.station_dates[base].add(iso)


GRID_RE = re.compile(r"\(([A-R]{2}\d{2}(?:[A-X]{2})?)\)", re.IGNORECASE)


def fmt_time_12h(t: str) -> str:
    """Convert an HH:MM:SS string to h:MM AM/PM. NOTE: this is a pure string
    reformatter — it does NOT do timezone conversion. Callers are responsible
    for ensuring `t` is already in the desired (local) timezone before calling.
    BPQ32 writes its DEBUG/BBS log timestamps in UTC; if you pass a raw log
    time here you will display the wrong wall-clock time. See parse_debug()
    for the canonical UTC->local conversion. The UTC-source assumption was
    verified empirically on N4SFL's 6.0.25.1 install (April 2026); other
    sysops should re-verify before sharing this dashboard widely, since BPQ32
    has no LOGTIMEZONE/LOGTIME directive (timezone is hardwired)."""
    try:
        h, m, s = t.split(":")
        h = int(h)
        period = "AM" if h < 12 else "PM"
        h12 = h % 12 or 12
        return f"{h12}:{m} {period}"
    except Exception:
        return t


def _bpq_utc_to_local_date6(file_date6: str, hms: str) -> str:
    """Combine BPQ32 log YYMMDD + HH:MM:SS, treat as UTC, return local YYMMDD.
    Used by all log parsers to bucket daily aggregates under the correct local
    day. BPQ32 log timestamps are UTC (verified — see parse_debug). Falls back
    to the input file date on any parse failure so callers stay safe."""
    try:
        naive_utc = datetime.strptime("20" + file_date6 + " " + hms, "%Y%m%d %H:%M:%S")
        return naive_utc.replace(tzinfo=timezone.utc).astimezone().strftime("%y%m%d")
    except (ValueError, TypeError):
        return file_date6


def parse_debug(files, s: Stats):
    # Line format in DEBUG log: YYMMDD HH:MM:SS ! Program Starting
    #
    # BPQ32 writes DEBUG log timestamps in UTC (verified by comparing MiniDump
    # filenames vs OS mtimes — every dump is exactly 4 hours ahead of mtime
    # during EDT, matching UTC-EDT offset). BPQ32 has no LOGTIMEZONE directive,
    # so this is hardwired. We convert UTC -> local before display. NOTE: when
    # the converted time crosses midnight, the local DATE may differ from the
    # date embedded in the log filename — we use the post-conversion local
    # date for both the ISO field and the dt_label so they stay consistent.
    time_re = re.compile(r"^(\d{6})\s+(\d{2}:\d{2}:\d{2})")
    first_start_seen = False
    for fp in sorted(files):   # chronological order
        m = re.search(r"(\d{6})", os.path.basename(fp))
        file_date = m.group(1) if m else "?"
        for line in read_file(fp):
            if "Program Starting" in line:
                s.crashes += 1
                tm = time_re.match(line)
                time_str = tm.group(2) if tm else "00:00:00"
                # Use the date from the log line itself if present (in case the
                # crash spans across multiple files), else fall back to filename.
                line_date = tm.group(1) if tm else file_date
                try:
                    naive_utc = datetime.strptime("20" + line_date + " " + time_str,
                                                  "%Y%m%d %H:%M:%S")
                    aware_utc = naive_utc.replace(tzinfo=timezone.utc)
                    local     = aware_utc.astimezone()
                    iso       = local.strftime("%Y-%m-%d")
                    pretty    = local.strftime("%I:%M %p").lstrip("0")
                    dt_label  = f"{iso} at {pretty} (local)"
                    if not first_start_seen:
                        first_start_seen = True
                        s.crash_dates.append({"iso": iso, "dt": dt_label, "startup": True})
                    else:
                        s.crash_dates.append({"iso": iso, "dt": dt_label, "startup": False})
                except ValueError:
                    pass


def parse_cms_access(files, s: Stats):
    conn_re   = re.compile(r"^(\d{2}:\d{2}:\d{2})\s+\d+\s+(\S+)\s+Connected to CMS")
    disc_re   = re.compile(r"Disconnected.*Bytes Sent\s*=\s*(\d+)\s+Bytes Received\s+(\d+)")
    client_re = re.compile(r"\[(RMS Express|BPQ|RadioMail|Winlink)[^\]]*\]")
    fc_re     = re.compile(r"^\S+\s+\d+\s+FC EM ")
    # ;SR: <bytes_rcvd> <freq_hz> <snr>  — freq 0=local, 1.8M-30M=HF, 30M+=FM/VHF
    sr_re     = re.compile(r"^[\d:]+\s+\d+\s+;SR:\s+\d+\s+(\d+)")
    all_dates = []

    def freq_to_mode(freq_hz: int) -> str:
        if freq_hz == 0:
            return ""
        if freq_hz > 30_000_000:
            # VHF/UHF is ambiguous: the 2m AX.25 1200bd port and the VARA FM
            # port both report here. ConnectLog supplies the real mode.
            return ""
        return "VARA HF"  # HF gateway port is VARA-only

    for fp in files:
        m = re.search(r"(\d{8})", os.path.basename(fp))
        file_date = m.group(1)[2:] if m else "?"
        all_dates.append(file_date)
        current_call    = None
        session_active  = False
        # Per-session local date set on connect; used for all subsequent buckets.
        # Lines in this file have UTC HH:MM:SS — combined with the UTC file date
        # they convert to the local-day for s.daily aggregation.
        session_date    = file_date

        for line in read_file(fp):
            line = line.rstrip()

            cm = conn_re.match(line)
            if cm:
                current_call   = cm.group(2)
                session_active = True
                # Derive local date from connect-line UTC timestamp + filename date.
                session_date   = _bpq_utc_to_local_date6(file_date, cm.group(1))
                if current_call.startswith(HOME_CALL):
                    s.cms_polls += 1
                    s.daily[session_date]["cms"] += 1
                else:
                    base = strip_ssid(current_call)
                    if base not in s.gateway_users:
                        s.gateway_users[base] = {
                            "sessions":0,"bytes_sent":0,"bytes_rcvd":0,
                            "grid":"","client":"","dates":[],"modes":set(),"msgs":0
                        }
                    s.gateway_users[base]["sessions"] += 1
                    # Track gateway-specific activity dates in ISO form, derived
                    # from the session's LOCAL date, so the dashboard's date-window
                    # filter can tell a real gateway session apart from this
                    # station's BBS-only activity.
                    try:
                        _giso = datetime.strptime("20" + session_date, "%Y%m%d").strftime("%Y-%m-%d")
                    except ValueError:
                        _giso = session_date
                    if _giso not in s.gateway_users[base]["dates"]:
                        s.gateway_users[base]["dates"].append(_giso)
                    s.record_active(base, session_date)
                    s.daily[session_date]["gw"].add(base)
                    s.daily[session_date]["unique"].add(base)
                continue

            if not session_active:
                continue

            # Frequency from ;SR: line → VARA HF or VARA FM
            srm = sr_re.match(line)
            if srm and current_call and not current_call.startswith(HOME_CALL):
                freq_hz = int(srm.group(1))
                mode    = freq_to_mode(freq_hz)
                base    = strip_ssid(current_call)
                if base in s.gateway_users:
                    if mode:
                        s.gateway_users[base]["modes"].add(mode)
                    if freq_hz > 0:
                        s.gateway_users[base].setdefault("freqs", set()).add(freq_hz)

            gm = GRID_RE.search(line)
            if gm and current_call:
                s.record_grid(current_call, gm.group(1))
                base = strip_ssid(current_call)
                if base in s.gateway_users and not s.gateway_users[base]["grid"]:
                    s.gateway_users[base]["grid"] = gm.group(1).upper()

            clm = client_re.search(line)
            if clm and current_call and not current_call.startswith(HOME_CALL):
                base = strip_ssid(current_call)
                if base in s.gateway_users:
                    s.gateway_users[base]["client"] = clm.group(0).strip("[]")

            if fc_re.match(line):
                s.daily[session_date]["msgs"] += 1
                if current_call and not current_call.startswith(HOME_CALL):
                    base = strip_ssid(current_call)
                    if base in s.gateway_users:
                        s.gateway_users[base]["msgs"] += 1

            dm = disc_re.search(line)
            if dm:
                sent = int(dm.group(1)); rcvd = int(dm.group(2))
                if current_call and not current_call.startswith(HOME_CALL):
                    base = strip_ssid(current_call)
                    if base in s.gateway_users:
                        s.gateway_users[base]["bytes_sent"] += sent
                        s.gateway_users[base]["bytes_rcvd"] += rcvd
                session_active = False; current_call = None

    if all_dates:
        s.date_range = (sorted(all_dates)[0], sorted(all_dates)[-1])


def load_port_modes(bpq_cfg_path) -> dict:
    """Map each BPQ port number to its modem, from the PORT blocks of bpq32.cfg:
    DRIVER=UZ7HO → SoundModem; DRIVER=VARA → Data2G when the block mentions
    data2g (it borrows the VARA driver), VARA FM when it mentions VARA FM,
    otherwise VARA HF; a KISS port → AX.25. Other ports (Telnet, AX/IP) are
    left out — the ConnectLog already names those correctly."""
    ports = {}
    try:
        with open(bpq_cfg_path, encoding="latin-1") as f:
            lines = f.readlines()
    except OSError as e:
        print(f"  WARNING: can't read {bpq_cfg_path} ({e}). SoundModem and Data2G "
              f"sessions will show as AX.25 / VARA unless [modes] port_N is set "
              f"in bpq_dashboard.cfg.")
        return ports

    def classify(text: str):
        drv = re.search(r"\bDRIVER\s*=\s*(\w+)", text, re.IGNORECASE)
        drv = drv.group(1).upper() if drv else ""
        if drv == "UZ7HO":
            return MODE_SOUNDMODEM
        if drv == "VARA":
            if re.search(r"data2g", text, re.IGNORECASE):
                return MODE_DATA2G
            return "VARA FM" if re.search(r"VARA\s*FM", text, re.IGNORECASE) else "VARA HF"
        if re.search(r"\bPROTOCOL\s*=\s*KISS\b", text, re.IGNORECASE):
            return "AX.25"
        return None

    for num, text in _port_blocks(lines):
        mode = classify(text)
        if mode:
            ports[num] = mode
    return ports


def _port_blocks(lines):
    """Yield (port number, block text) for each PORT...ENDPORT block of a
    bpq32.cfg, comments stripped."""
    block = None
    for raw in lines:
        line = raw.split(";", 1)[0].strip()
        if line.upper() == "PORT":
            block = []
        elif line.upper() == "ENDPORT":
            if block:
                text = " ".join(block)
                num  = re.search(r"\bPORTNUM\s*=\s*(\d+)", text, re.IGNORECASE)
                if num:
                    yield int(num.group(1)), text
            block = None
        elif block is not None and line:
            block.append(line)


def load_vara_sessions(bpq_cfg_path) -> dict:
    """Read the session logs VARA HF and VARA FM write themselves, so a VARA
    connect that never reaches the BBS can still be placed on its port.

    The ConnectLog writes "Mode VARA" for every port on the VARA driver — VARA
    HF, VARA FM and Data2G — and carries no port number; the BBS log has the
    port but only for sessions that reach the BBS. VARA HF/FM log every session
    they carry ("CALL connected"), Data2G logs none to a file. So a "VARA"
    ConnectLog entry found in a VARA program's log was on that program's port,
    and one found in none of them was on Data2G (resolve_vara_port).

    The log is found from the PATH on each VARA port's ADDR line (VARAHF.log /
    VARAFM.log beside the exe). Timestamps are UTC, like the ConnectLog (checked
    2026-11-22: 77 of 77 sessions agreed with the BBS log's port number).
    Returns {port: {"calls": {CALL: [datetime]}, "start": dt, "end": dt}}."""
    sessions = {}
    try:
        with open(bpq_cfg_path, encoding="latin-1") as f:
            lines = f.readlines()
    except OSError:
        return sessions
    line_re = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\s+(.*)")
    for num, text in _port_blocks(lines):
        if not re.search(r"\bDRIVER\s*=\s*VARA\b", text, re.IGNORECASE):
            continue
        if re.search(r"data2g", text, re.IGNORECASE):
            continue                                  # writes no log of its own
        pm = re.search(r'\bPATH\s+("([^"]+)"|\S+)', text, re.IGNORECASE)
        if not pm:
            continue
        folder = os.path.dirname((pm.group(2) or pm.group(1)).strip('"'))
        logfile = next((os.path.join(folder, n) for n in ("VARAHF.log", "VARAFM.log")
                        if os.path.exists(os.path.join(folder, n))), None)
        if not logfile:
            continue
        calls, first, last = {}, None, None
        for ln in read_file(logfile):
            m = line_re.match(ln)
            if not m:
                continue
            try:
                when = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
            except ValueError:
                continue
            first = first or when
            last = when
            cm = re.match(r"(\S+) connected\b", m.group(2))   # not "Connected to X" (outbound)
            if cm:
                calls.setdefault(cm.group(1).upper(), []).append(when)
        if first:
            sessions[num] = {"calls": calls, "start": first, "end": last, "log": logfile}
    return sessions


def resolve_vara_port(vara_sessions: dict, call: str, when: datetime):
    """Which VARA-driver port a ConnectLog "Mode VARA" session came in on, or
    None if unknown. A match within 3 s in a VARA program's log names that
    port; no match anywhere, with every VARA log covering this moment, means
    the session was on the one VARA-driver port that keeps no log (Data2G)."""
    if not vara_sessions:
        return None
    call = call.upper()
    for port, v in vara_sessions.items():
        if any(abs((t - when).total_seconds()) <= 3 for t in v["calls"].get(call, ())):
            return port
    others = [p for p, m in PORT_MODES.items() if m == MODE_DATA2G]
    covered = all(v["start"] <= when <= v["end"] for v in vara_sessions.values())
    return others[0] if len(others) == 1 and covered else None


def parse_telnet_log(files) -> dict:
    """Find mesh logins in BPQ's Telnet log. The MeshCore bridge logs each mesh
    user in over telnet, so the ConnectLog shows those sessions as plain
    "TELNET"; only the login name (matched by MESH_USER_RE) tells them apart.
    Returns base callsign → [datetime of each mesh login].

    NOTE: unlike the ConnectLog and BBS log (UTC), Telnet log timestamps are
    LOCAL time, dd/mm/yyyy (verified on N4SFL, Nov 2026: a 15:34:50 login here
    is the 20:34:50 ConnectLog entry). parse_connect_log converts to match."""
    line_re = re.compile(
        r"^(\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2})\s+(\d+)\s+\S+\s+"
        r"(User|Call Accepted Callsign)=(\S+)")
    logins = {}
    for fp in files:
        pending = {}   # telnet connection number → login name awaiting acceptance
        for line in read_file(fp):
            m = line_re.match(line)
            if not m:
                continue
            ts, conn, kind, val = m.groups()
            if kind == "User":
                pending[conn] = val
                continue
            if not MESH_USER_RE.search(pending.pop(conn, "")):
                continue
            try:
                when = datetime.strptime(ts, "%d/%m/%Y %H:%M:%S")
            except ValueError:
                continue
            logins.setdefault(strip_ssid(val), []).append(when)
    return logins


def _take_mesh_login(mesh_logins: dict, call: str, file_date6: str, hms: str) -> bool:
    """True when a ConnectLog TELNET connect (UTC) lines up, within a few
    seconds, with a mesh login for the same callsign from parse_telnet_log
    (local time). Each login is matched once."""
    pending = mesh_logins.get(strip_ssid(call))
    if not pending:
        return False
    try:
        local = (datetime.strptime("20" + file_date6 + " " + hms, "%Y%m%d %H:%M:%S")
                 .replace(tzinfo=timezone.utc).astimezone().replace(tzinfo=None))
    except ValueError:
        return False
    for i, when in enumerate(pending):
        if abs((when - local).total_seconds()) <= 5:
            del pending[i]
            return True
    return False


def apply_port_modes(s: Stats):
    """Give each BBS caller the modem-specific mode for the BPQ ports the BBS
    log saw them on (Data2G, SoundModem, VARA HF, VARA FM). The bare "VARA" the
    ConnectLog wrote for the same sessions is dropped later by resolve_modes.
    A soundmodem session is AX.25 underneath, so its "AX.25" is dropped here —
    unless the caller was also seen on a real AX.25 port, or this BPQ build
    names soundmodem sessions in the ConnectLog itself (then AX.25 means the
    packet port). Call before db_load: AX.25 from history is real."""
    for cv in s.bbs_callers.values():
        port_modes = {PORT_MODES[p] for p in cv.get("ports", ()) if p in PORT_MODES}
        specific   = port_modes & PORT_SPECIFIC_MODES
        if not specific:
            continue
        cv["modes"] |= specific
        if (MODE_SOUNDMODEM in specific and "AX.25" not in port_modes
                and not s.uz7ho_in_connectlog):
            cv["modes"].discard("AX.25")


def parse_bbs_sessions(files) -> list:
    """Inbound sessions from the BBS log, for the per-connect detail: when each
    started (UTC), its BPQ port and frequency, how long it lasted, and how many
    messages were proposed each way. A session runs from "Incoming Connect from"
    to "<label> Disconnected". Sessions still open at the end of a file keep
    end=None. Returns a list of dicts."""
    line_re = re.compile(r"^(\d{6})\s+(\d{2}:\d{2}:\d{2})\s+([|<>?])(\S+)\s+(.*)")
    in_re   = re.compile(r"Incoming Connect from (\S+)(?:\s+on Port (\d+))?(?:.*?\bFreq (\d+))?")
    out = []
    for fp in files:
        open_s = {}   # session label -> dict
        for raw in read_file(fp):
            m = line_re.match(raw)
            if not m:
                continue
            d6, hms, kind, label, rest = m.groups()
            try:
                when = datetime.strptime("20" + d6 + " " + hms, "%Y%m%d %H:%M:%S")
            except ValueError:
                continue
            if kind == "|":
                im = in_re.match(rest)
                if im:
                    sess = {"start": when, "end": None, "label": label,
                            "base": strip_ssid(im.group(1)),
                            "port": int(im.group(2)) if im.group(2) else None,
                            "freq": int(im.group(3)) if im.group(3) and int(im.group(3)) else None,
                            "rx": 0, "tx": 0, "rej": 0, "used": False}
                    open_s[label] = sess
                    out.append(sess)
                elif label in open_s and rest.strip() == f"{label} Disconnected":
                    open_s.pop(label)["end"] = when
                continue
            sess = open_s.get(label)
            if not sess:
                continue
            if kind == "<" and re.match(r"F[AC] ", rest):
                sess["rx"] += 1
            elif kind == ">" and re.match(r"F[AC] ", rest):
                sess["tx"] += 1
            elif kind == "?" and rest.startswith("Message Rejected"):
                sess["rej"] += 1
    return out


def _take_bbs_session(by_base: dict, call: str, when: datetime):
    """The not-yet-used BBS-log session for this caller that started within 5 s
    of a ConnectLog connect (both UTC), nearest first, or None."""
    best = None
    for sess in by_base.get(strip_ssid(call), ()):
        if sess["used"]:
            continue
        gap = abs((sess["start"] - when).total_seconds())
        if gap <= 5 and (best is None or gap < best[0]):
            best = (gap, sess)
    if best:
        best[1]["used"] = True
        return best[1]
    return None


def parse_connect_log(files, s: Stats, mesh_logins=None, vara_sessions=None, bbs_sessions=None):
    re_conn = re.compile(
        r"^(\d{2}:\d{2}:\d{2})\s+Call from\s+(\S+)(?:\s+at Node \S+)?\s+to\s+(\S+)\s+Mode\s+(.+)"
    )
    mesh_logins = mesh_logins or {}
    vara_sessions = vara_sessions or {}
    sessions_by_base: dict = {}
    for _sess in (bbs_sessions or ()):
        sessions_by_base.setdefault(_sess["base"], []).append(_sess)
    # Gateway ports — connects here are Winlink RMS users
    GATEWAY_PORTS = {f"{HOME_CALL}-10", f"{HOME_CALL}-11"}

    for fp in files:
        m = re.search(r"(\d{6})", os.path.basename(fp))
        file_date = m.group(1) if m else "?"
        for line in read_file(fp):
            cm = re_conn.match(line.strip())
            if cm:
                call = strip_ssid(cm.group(2))
                dest = cm.group(3)
                mode = cm.group(4).strip()   # the DRIVER: "VARA", "AX.25", "TELNET", "NETROM"
                _port = None                 # BPQ port, when something in the logs names it
                if mode.upper() == "UZ7HO":
                    mode = MODE_SOUNDMODEM
                    s.uz7ho_in_connectlog = True
                elif mode.upper() == "TELNET" and _take_mesh_login(
                        mesh_logins, cm.group(2), file_date, cm.group(1)):
                    mode = MODE_MESH
                elif (mode.upper() == "VARA" and vara_sessions
                        and not cm.group(2).upper().startswith(HOME_CALL)):
                    # Data2G / VARA HF / VARA FM all log as "VARA" — place the
                    # session on its port from the VARA programs' own logs.
                    # Inbound only: our own outbound dials ("Call from N4SFL-10
                    # to X") are in those logs as "Connected to", not "X connected".
                    try:
                        _when = datetime.strptime("20" + file_date + " " + cm.group(1),
                                                  "%Y%m%d %H:%M:%S")
                    except ValueError:
                        _when = None
                    _port = resolve_vara_port(vara_sessions, cm.group(2), _when) if _when else None
                    if _port in PORT_MODES:
                        mode = PORT_MODES[_port]
                # Convert UTC timestamp -> local date so a connect made shortly
                # before midnight UTC (= late evening local) lands in the
                # correct local-day bucket.
                local_date = _bpq_utc_to_local_date6(file_date, cm.group(1))
                # AX.25 gateway sessions are logged the other way round:
                # "Call from N4SFL-10 to K4ANL Mode AX.25". Credit the mode to
                # the remote user rather than dropping it as an own connect.
                if cm.group(2) in GATEWAY_PORTS:
                    base = strip_ssid(dest)
                    if base in s.gateway_users:
                        s.gateway_users[base].setdefault("modes", set()).add(mode)
                    continue
                # Skip own auto-connects
                if call in (HOME_CALL,):
                    continue
                # Connects to gateway port = Winlink RMS users, not BBS callers.
                # Capture their mode then skip BBS accounting.
                if dest in GATEWAY_PORTS:
                    base = strip_ssid(call)
                    if base in s.gateway_users:
                        # Track all modes this station has used
                        s.gateway_users[base].setdefault("modes", set()).add(mode)
                    s.record_active(call, local_date)
                    continue
                # Match this connect to its BBS-log session (port, freq, length,
                # messages). If the VARA programs' logs couldn't place a "VARA"
                # session (they stop short of the newest minutes), the BBS log's
                # port number still pins the modem — a Data2G session otherwise
                # lands in VARA HF.
                try:
                    _utc = datetime.strptime("20" + file_date + " " + cm.group(1), "%Y%m%d %H:%M:%S")
                except ValueError:
                    _utc = None
                _bs = _take_bbs_session(sessions_by_base, cm.group(2), _utc) if _utc else None
                if (_bs and _bs["port"] in PORT_MODES and mode == "VARA"
                        and PORT_MODES[_bs["port"]] in PORT_SPECIFIC_MODES):
                    mode = PORT_MODES[_bs["port"]]
                s.inbound_total += 1
                s.daily[local_date]["inbound"] += 1
                s.daily[local_date]["unique"].add(call)
                s.daily[local_date]["bbs"].add(call)
                if call not in s.bbs_callers:
                    s.bbs_callers[call] = {"connects":0,"modes":set(),"grid":""}
                s.bbs_callers[call]["connects"] += 1
                s.bbs_callers[call]["modes"].add(mode)
                try:
                    _miso = datetime.strptime("20" + local_date, "%Y%m%d").strftime("%Y-%m-%d")
                except ValueError:
                    _miso = ""
                if _miso:
                    s.mode_connects[(call, _miso, mode)] += 1
                    if _utc:
                        _port_n = (_bs["port"] if _bs and _bs["port"] is not None else _port)
                        s.connect_events[(_utc.strftime("%Y-%m-%d %H:%M:%S"), cm.group(2))] = {
                            "mode": mode,
                            "dest": "node" if dest == f"{HOME_CALL}-8" else "bbs",
                            "port": _port_n,
                            "freq": _bs["freq"] if _bs else None,
                            "secs": (int((_bs["end"] - _bs["start"]).total_seconds())
                                     if _bs and _bs["end"] else None),
                            "rx": _bs["rx"] if _bs else None,
                            "tx": _bs["tx"] if _bs else None,
                            "rej": _bs["rej"] if _bs else None,
                        }
                # Node port (-8) = node user (apps, NODES, onward connects);
                # anything else (-1 BBS appl, NETROM to -1) = straight to the BBS.
                # A node caller who then types BBS also gets "bbs" from
                # parse_bbs_log's Incoming Connect line.
                s.bbs_callers[call].setdefault("access", set()).add(
                    "node" if dest == f"{HOME_CALL}-8" else "bbs")
                s.record_active(call, local_date)


def parse_bbs_log(files, s: Stats):
    conn_out_re = re.compile(r"^(\d{6})\s+\S+\s+\|(\w[\w-]*)\s+Connecting to BBS (\w[\w-]*)")
    radio_re    = re.compile(r"^(\d{6})\s+\S+\s+>(\w[\w-]*)\s+RADIO\s+([\d.]+)")
    ok_re       = re.compile(r"\*\*\* Connected to|}\s+Connected to")
    fail_re     = re.compile(r"VARA\} Failure|Failure with|Can't Connect|Error - Port|Channel is busy")
    call_in_re  = re.compile(r"\|(\w[\w-]*)\s+Incoming Connect from (\w[\w-]+)"
                             r"(?:\s+on Port (\d+))?(?:.*?\bFreq (\d+))?")
    # Outbound script line naming the BPQ port: ">PEER  ATTACH 5" or ">PEER  C 2 CALL"
    out_port_re = re.compile(r"^\d{6}\s+\S+\s+>\w[\w-]*\s+(?:ATTACH|C)\s+(\d+)(?:\s|$)")

    def add_peer_mode(peer, iso, mode):
        s.forward_peers[peer]["modes"].add(mode)
        entry = s.forward_peers_daily.get(peer, {}).get(iso)
        if entry is not None and mode not in entry.setdefault("modes", []):
            entry["modes"].append(mode)

    def freq_to_mode(freq_mhz: float) -> str:
        if 1.8 <= freq_mhz <= 30.0:
            return "VARA HF"
        if freq_mhz > 30.0:
            return "VARA FM"
        return "VARA HF"  # default — almost always HF for BBS forwarding

    for fp in files:
        current_peer    = None
        peer_attempt    = False
        last_incoming   = None
        inbound_b2      = False   # current inbound session is using B2 protocol
        inbound_msgs_rx = 0       # messages received this inbound session
        inbound_msgs_tx = 0       # messages sent this inbound session
        current_freq    = None    # frequency for current outbound attempt
        current_pmode   = None    # modem of the port the current outbound attempt uses
        line_date6      = None    # YYMMDD from current line

        for line in read_file(fp):
            # Extract date+time from start of line (format: YYMMDD HH:MM:SS ...).
            # BPQ32 writes BBS log timestamps in UTC; convert to local before
            # bucketing so late-evening messages don't slide into tomorrow.
            dt_match = re.match(r"^(\d{6})\s+(\d{2}:\d{2}:\d{2})", line)
            if dt_match:
                line_date6 = _bpq_utc_to_local_date6(dt_match.group(1), dt_match.group(2))
            try:
                line_iso = datetime.strptime("20" + line_date6, "%Y%m%d").strftime("%Y-%m-%d") if line_date6 else ""
            except ValueError:
                line_iso = ""

            # Outbound connect attempt
            co = conn_out_re.match(line)
            if co:
                current_peer  = strip_ssid(co.group(3))
                peer_attempt  = True
                current_freq  = None  # reset — RADIO line comes after
                current_pmode = None  # reset — ATTACH / C n line comes after
                if current_peer in ("RMS", HOME_CALL):
                    peer_attempt = False
                    continue
                if current_peer not in s.forward_peers:
                    s.forward_peers[current_peer] = {"attempts":0,"successes":0,"modes":set()}
                s.forward_peers[current_peer]["attempts"] += 1
                if current_peer not in s.forward_peers_daily:
                    s.forward_peers_daily[current_peer] = {}
                if line_iso not in s.forward_peers_daily.get(current_peer, {}):
                    s.forward_peers_daily[current_peer][line_iso] = {"attempts":0,"successes":0}
                s.forward_peers_daily[current_peer][line_iso]["attempts"] += 1
                continue

            # ATTACH n / C n — the port this attempt goes out on. When the port
            # pins down the modem (Data2G, SoundModem, VARA HF/FM) that wins
            # over the frequency guess below.
            opm = out_port_re.match(line)
            if opm and peer_attempt and current_peer:
                current_pmode = PORT_MODES.get(int(opm.group(1)))
                if current_pmode in PORT_SPECIFIC_MODES:
                    add_peer_mode(current_peer, line_iso, current_pmode)
                continue

            # RADIO line — frequency for current outbound attempt
            rm = radio_re.match(line)
            if rm and peer_attempt and current_peer:
                try:
                    freq_mhz = float(rm.group(3))
                    current_freq = freq_mhz
                    if current_pmode not in PORT_SPECIFIC_MODES:
                        add_peer_mode(current_peer, line_iso, freq_to_mode(freq_mhz))
                except ValueError:
                    pass
                continue

            if peer_attempt and current_peer:
                if ok_re.search(line):
                    s.forward_peers[current_peer]["successes"] += 1
                    # An outbound forward we started still means the peer was active that day
                    # (map pin + date filter); it is not an inbound caller.
                    if line_date6:
                        s.record_active(current_peer, line_date6)
                    if current_peer in s.forward_peers_daily and line_iso in s.forward_peers_daily.get(current_peer, {}):
                        s.forward_peers_daily[current_peer][line_iso]["successes"] += 1
                    # If no frequency was set for this attempt, detect NETROM from the } pattern
                    if (current_freq is None and "} Connected to" in line
                            and current_pmode not in PORT_SPECIFIC_MODES):
                        s.forward_peers[current_peer]["modes"].add("NETROM")
                    peer_attempt = False
                elif fail_re.search(line):
                    peer_attempt = False

            ic = call_in_re.search(line)
            if ic:
                # Close out previous inbound session tracking
                if last_incoming and inbound_b2:
                    base = strip_ssid(last_incoming)
                    s.inbound_b2_calls.add(base)
                    if base not in s.inbound_b2_msgs:
                        s.inbound_b2_msgs[base] = {"received": 0, "sent": 0}
                    s.inbound_b2_msgs[base]["received"] += inbound_msgs_rx
                    s.inbound_b2_msgs[base]["sent"]     += inbound_msgs_tx
                last_incoming   = strip_ssid(ic.group(2))
                inbound_b2      = False
                inbound_msgs_rx = 0
                inbound_msgs_tx = 0
                entry = s.bbs_callers.setdefault(
                    last_incoming, {"connects": 0, "modes": set(), "grid": ""})
                entry.setdefault("access", set()).add("bbs")
                # Capture the RF frequency BPQ logs for this inbound connect
                # (Hz). NETROM node connects have no Port/Freq fields → None.
                # The port number is what identifies the modem — see
                # apply_port_modes.
                if ic.group(3):
                    entry.setdefault("ports", set()).add(int(ic.group(3)))
                if ic.group(4):
                    entry.setdefault("freqs", set()).add(int(ic.group(4)))
                    if ic.group(3):
                        entry.setdefault("port_freqs", {}).setdefault(
                            int(ic.group(3)), set()).add(int(ic.group(4)))

            # B2 forwarding protocol detection on inbound sessions.
            # Two protocol variants we count for message-type breakdown:
            #   FA [BPT] ...     - FBB B2, used by BBS-to-BBS partners (WB4MOZ etc.)
            #                      Type letter is the second field directly.
            #   FC <enc> <MID>   - WL2K B2, used by RMS / Winlink CMS gateway.
            #                      Type comes from first character of the MID
            #                      (P-prefix = Personal, B = Bulletin, T = NTS).
            # Both are mutually exclusive per session, so we process each line
            # against both regexes — at most one will match.
            if last_incoming and not last_incoming.startswith(HOME_CALL):
                # FBB B2 inbound file-announce
                fa_in = re.search(r"<\S+\s+FA ([BPT]) ", line)
                if fa_in:
                    inbound_b2 = True
                    inbound_msgs_rx += 1
                    _mt = fa_in.group(1)
                    if _mt == 'P':   s.msg_personal += 1; s.daily[line_date6]["msg_p"] += 1
                    elif _mt == 'B': s.msg_bulletin += 1; s.daily[line_date6]["msg_b"] += 1
                    elif _mt == 'T': s.msg_nts += 1;      s.daily[line_date6]["msg_t"] += 1
                # WL2K B2 inbound file-proposal — RMS / CMS sessions
                #   Example line: "<RMS       FC EM PW5XY289UP75 4482 2019 0"
                #   Group 1 captures the first letter of the MID (3rd field).
                fc_in = re.search(r"<\S+\s+FC \S+\s+([BPT])\S*\s", line)
                if fc_in:
                    inbound_b2 = True
                    inbound_msgs_rx += 1
                    _mt = fc_in.group(1)
                    if _mt == 'P':   s.msg_personal += 1; s.daily[line_date6]["msg_p"] += 1
                    elif _mt == 'B': s.msg_bulletin += 1; s.daily[line_date6]["msg_b"] += 1
                    elif _mt == 'T': s.msg_nts += 1;      s.daily[line_date6]["msg_t"] += 1
                # FA outbound = we're offering them a message
                if re.search(r">\S+\s+FA [BPT] ", line):
                    inbound_b2 = True
                    inbound_msgs_tx += 1
                # B2 handshake or FQ = session was definitely forwarding
                if re.search(r"[<>]\S+\s+\[BPQ-", line) or re.search(r"[<>]\S+\s+\[WL2K-", line):
                    inbound_b2 = True

            # Inbound disconnect — save B2 status
            if last_incoming and re.search(r"\|" + re.escape(last_incoming) + r"\s+" + re.escape(last_incoming) + r"\s+Disconnected", line):
                if inbound_b2:
                    base = strip_ssid(last_incoming)
                    s.inbound_b2_calls.add(base)
                    if base not in s.inbound_b2_msgs:
                        s.inbound_b2_msgs[base] = {"received": 0, "sent": 0}
                    s.inbound_b2_msgs[base]["received"] += inbound_msgs_rx
                    s.inbound_b2_msgs[base]["sent"]     += inbound_msgs_tx
                last_incoming   = None
                inbound_b2      = False
                inbound_msgs_rx = 0
                inbound_msgs_tx = 0

            gm = GRID_RE.search(line)
            if gm and last_incoming:
                s.record_grid(last_incoming, gm.group(1))
                if last_incoming in s.bbs_callers and not s.bbs_callers[last_incoming]["grid"]:
                    s.bbs_callers[last_incoming]["grid"] = gm.group(1).upper()


# ─── GEO RESOLUTION ────────────────────────────────────────────────────────────

def resolve_geo(calls: list, s: Stats, qrz) -> dict:
    results = {}
    total   = len(calls)
    # Single reachability check — if QRZ is offline, skip all lookups immediately
    if qrz and not qrz._reachable():
        print("  QRZ unreachable — using grid data only.")
        qrz = None

    for i, call in enumerate(calls, 1):
        base = strip_ssid(call)
        if base in results:
            continue
        print(f"  [{i}/{total}] {base}...", end=" ", flush=True)

        # 1. QRZ
        if qrz:
            info = qrz.lookup(base)
            if info and info.get("lat") is not None:
                results[base] = {**info, "source": "qrz"}
                continue

        # 2. Grid from logs
        grid = (s.grids.get(base) or
                s.bbs_callers.get(base, {}).get("grid","") or
                s.gateway_users.get(base, {}).get("grid",""))
        if grid:
            coords = grid_to_latlon(grid)
            if coords:
                print(f"grid {grid}")
                results[base] = {"lat":coords[0],"lng":coords[1],"grid":grid,
                                 "name":"","location":f"grid {grid}","source":"grid"}
                continue

        print("no location")
        results[base] = None

    return results


# ─── HTML BUILD ────────────────────────────────────────────────────────────────

def email_cell(email: str, call: str) -> str:
    """Return a table cell with envelope icon (if email known) and edit pencil."""
    import urllib.parse
    pencil = ("<svg xmlns='http://www.w3.org/2000/svg' width='13' height='13' viewBox='0 0 24 24' "
              "fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'>"
              "<path d='M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7'/>"
              "<path d='M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z'/></svg>")
    env = ("<svg xmlns='http://www.w3.org/2000/svg' width='15' height='15' viewBox='0 0 24 24' "
           "fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'>"
           "<rect x='2' y='4' width='20' height='16' rx='2'/><polyline points='22,4 12,13 2,4'/></svg>")
    edit_btn = (f"<button onclick=\"editEmail('{call}','{email}')\" "
                f"title='Edit email' "
                f"style='background:none;border:none;cursor:pointer;color:#64748b;padding:2px;margin-left:4px;"
                f"vertical-align:middle;opacity:.6' onmouseover=\"this.style.opacity=1\" onmouseout=\"this.style.opacity=.6\">"
                f"{pencil}</button>")
    if email:
        subject = urllib.parse.quote(f"Ham radio — {call} via {HOME_CALL}-8")
        href    = f"{OUTLOOK_URL}?to={urllib.parse.quote(email)}&subject={subject}"
        return (f"<td style='text-align:center;white-space:nowrap'>"
                f"<a href='{href}' target='_blank' title='{email}' "
                f"style='color:#3b82f6;vertical-align:middle;text-decoration:none'>{env}</a>"
                f"{edit_btn}</td>")
    else:
        return (f"<td style='text-align:center'>"
                f"<span style='color:#cbd5e1;vertical-align:middle'>—</span>"
                f"{edit_btn}</td>")


def winlink_cell(call: str) -> str:
    """Return a table cell with a Winlink compose link via BPQ-Alt-Webmail."""
    import urllib.parse
    env = ("<svg xmlns='http://www.w3.org/2000/svg' width='15' height='15' viewBox='0 0 24 24' "
           "fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'>"
           "<rect x='2' y='4' width='20' height='16' rx='2'/><polyline points='22,4 12,13 2,4'/></svg>")
    params = urllib.parse.urlencode({"to": f"{call}@winlink.org", "type": "P"})
    href   = f"{WEBMAIL_URL}#compose?{params}"
    addr   = f"{call}@winlink.org"
    return (f"<td style='text-align:center;white-space:nowrap'>"
            f"<a href='{href}' target='bpq-alt-webmail' onclick='return wlCompose(this)' "
            f"title='Compose Winlink message to {addr}' "
            f"style='color:#8b5cf6;vertical-align:middle;text-decoration:none'>{env}</a></td>")


def welcome_cell(call: str, kind: str = "winlink") -> str:
    """Return a table cell with the welcomed check/cross toggle and a pencil
    that opens the welcome-message composer. `kind` picks which ledger and
    which saved template the row is wired to — "winlink" for the gateway
    table, "bbs" for the BBS table — so the two can be tracked and worded
    independently for a station that appears in both."""
    return (f"<td style='text-align:center;white-space:nowrap'>"
            f"<span class='wlc-status' id='wlc-{kind}-{call}' data-call='{call}' data-kind='{kind}' "
            f"onclick=\"toggleWelcomed('{call}','{kind}')\" style='cursor:pointer'></span>"
            f"<button onclick=\"openWelcome('{call}','{kind}')\" title='Compose welcome message' "
            f"style='background:none;border:none;cursor:pointer;color:#64748b;padding:2px;margin-left:4px;"
            f"vertical-align:middle;opacity:.6' onmouseover=\"this.style.opacity=1\" onmouseout=\"this.style.opacity=.6\">"
            f"<svg xmlns='http://www.w3.org/2000/svg' width='13' height='13' viewBox='0 0 24 24' "
            f"fill='none' stroke='currentColor' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'>"
            f"<path d='M11 4H4a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-7'/>"
            f"<path d='M18.5 2.5a2.121 2.121 0 0 1 3 3L12 15l-4 1 1-4 9.5-9.5z'/></svg>"
            f"</button></td>")


def pct(a, b):
    return int(100 * a / b) if b else 0

def resolve_modes(modes, freqs=()) -> set:
    """Resolve the bare "VARA" that ConnectLog writes for BOTH the VARA HF and
    VARA FM ports into the specific mode, using the station's connect
    frequencies: HF-only → VARA HF, VHF/UHF-only → VARA FM. A bare VARA is
    dropped when a specific VARA-driver mode is already known (VARA HF,
    VARA FM, or Data2G — which the ConnectLog also calls "VARA"), and left as
    plain "VARA" when the frequencies are missing or span both (can't tell)."""
    modes = set(modes)
    if "VARA" not in modes:
        return modes
    modes.discard("VARA")
    if modes & VARA_FAMILY:
        return modes
    hf  = any(0 < hz <= 30_000_000 for hz in freqs)
    vhf = any(hz > 30_000_000 for hz in freqs)
    if hf and not vhf:
        modes.add("VARA HF")
    elif vhf and not hf:
        modes.add("VARA FM")
    else:
        modes.add("VARA")
    return modes

def _resolve_logged_mode(m: str, modes: set, freqs=()) -> str:
    """Turn one raw mode name from s.mode_connects into the name shown on the
    dashboard, using the caller's resolved all-time mode set and frequencies
    (see resolve_modes): bare "VARA" -> HF/FM from the frequencies; an "AX.25"
    the ConnectLog wrote for a soundmodem-only caller -> SoundModem."""
    if m == "VARA":
        return next(iter(resolve_modes({"VARA"}, freqs)))
    if m == "AX.25" and MODE_SOUNDMODEM in modes and "AX.25" not in modes:
        return MODE_SOUNDMODEM
    return m

def caller_daily_modes(s, call: str, cv: dict) -> dict:
    """{iso date: {mode: connects}} for one caller, modes already resolved —
    the data behind the BBS table's date-range-aware Mode column. Only days
    s.mode_connects covers appear; history from before per-mode tracking has no
    day to hang on, so it is absent here."""
    modes = resolve_modes(cv.get("modes", set()), cv.get("freqs", ()))
    out: dict = {}
    for (c, iso, m), n in s.mode_connects.items():
        if c != call:
            continue
        m = _resolve_logged_mode(m, modes, cv.get("freqs", ()))
        day = out.setdefault(iso, {})
        day[m] = day.get(m, 0) + n
    return out

def caller_mode_counts(s, call: str, cv: dict) -> dict:
    """One caller's inbound connects split by the mode each came in on, for the
    "Inbound connects by mode" bars. Exact for every day s.mode_connects covers
    (logs + the per-day DB table). Connects with no per-mode record — history
    from before per-day modes were tracked, only in the caller's total — are
    returned under MODE_UNKNOWN rather than guessed."""
    modes = resolve_modes(cv.get("modes", set()), cv.get("freqs", ()))
    counts: dict = {}
    for (c, _iso, m), n in s.mode_connects.items():
        if c != call:
            continue
        m = _resolve_logged_mode(m, modes, cv.get("freqs", ()))
        counts[m] = counts.get(m, 0) + n
    rest = cv.get("connects", 0) - sum(counts.values())
    if rest > 0:
        counts[MODE_UNKNOWN] = rest
    return counts


def mode_tags(modes: set, freqs=()) -> str:
    normalized = resolve_modes(modes, freqs)
    parts = []
    for m in sorted(normalized):
        cls = MODE_TAG_CLS.get(m, "tw")
        parts.append(f"<span class='tag {cls}'>{m}</span>")
    return " ".join(parts)


# Amateur band edges (MHz) — used to label a connect frequency with its band.
_BANDS = [
    (1.8, 2.0, "160m"), (3.5, 4.0, "80m"), (5.3, 5.5, "60m"), (7.0, 7.3, "40m"),
    (10.1, 10.15, "30m"), (14.0, 14.35, "20m"), (18.06, 18.17, "17m"),
    (21.0, 21.45, "15m"), (24.89, 24.99, "12m"), (28.0, 29.7, "10m"),
    (50.0, 54.0, "6m"), (144.0, 148.0, "2m"), (222.0, 225.0, "1.25m"),
    (420.0, 450.0, "70cm"),
]

def freq_to_band(mhz: float) -> str:
    for lo, hi, name in _BANDS:
        if lo <= mhz <= hi:
            return name
    return f"{mhz:.0f} MHz"

def band_tags(freqs) -> str:
    """Render a set of connect frequencies (Hz ints) as band tags, with the
    exact MHz value(s) shown on hover. Returns '—' when no frequency is known
    (e.g. NETROM node connects, which carry no RF frequency)."""
    if not freqs:
        return "—"
    band_freqs = {}   # band label → set of MHz floats
    for hz in freqs:
        if not hz:
            continue
        mhz = hz / 1_000_000
        band_freqs.setdefault(freq_to_band(mhz), set()).add(round(mhz, 4))
    if not band_freqs:
        return "—"
    parts = []
    for band in sorted(band_freqs, key=lambda b: min(band_freqs[b])):
        tip = ", ".join(f"{f:.4f} MHz" for f in sorted(band_freqs[band]))
        parts.append(f"<span class='tag tband' title='{tip}'>{band}</span>")
    return " ".join(parts)

def freqs_sort_val(freqs) -> int:
    """Lowest frequency (Hz) in the set, for numeric column sorting; 0 if none."""
    real = [hz for hz in freqs if hz]
    return min(real) if real else 0

def fmt_date(d6: str) -> str:
    """Convert 6-digit YYMMDD to 'Mar 31' style label."""
    try:
        return datetime.strptime("20" + d6, "%Y%m%d").strftime("%b %d")
    except ValueError:
        return d6

def fmt_bytes(n: int) -> str:
    if n == 0: return "—"
    if n < 1024: return f"{n} B"
    if n < 1_048_576: return f"{n/1024:.1f} KB"
    return f"{n/1_048_576:.1f} MB"

def haversine_mi(lat1: float, lng1: float, lat2: float, lng2: float) -> int:
    """Great-circle distance in miles between two lat/lng points."""
    from math import radians, sin, cos, sqrt, atan2
    R = 3958.8
    dlat = radians(lat2 - lat1)
    dlng = radians(lng2 - lng1)
    a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlng/2)**2
    return int(R * 2 * atan2(sqrt(a), sqrt(1-a)))

def _station_type(base: str, s: Stats) -> str:
    """Return map marker type for a station based on how they interacted."""
    is_guest   = base in {strip_ssid(c) for c in s.bbs_callers} and base not in s.inbound_b2_calls
    is_partner = base in s.inbound_b2_calls
    is_gw      = base in {strip_ssid(c) for c in s.gateway_users}
    roles = sum([is_guest, is_partner, is_gw])
    if roles > 1:    return "multi"
    if is_partner:   return "partner"
    if is_guest:     return "guest"
    return "gw"


def build_html(s: Stats, geo: dict, days: int, email_overrides: dict = None,
               node_stats: dict = None, node_ports: list = None,
               node_users: list = None,
               lists_meta: dict = None,
               node_state: dict = None,
               welcomed: dict = None,
               welcomed_bbs: dict = None) -> str:
    if email_overrides is None:
        email_overrides = {}
    if welcomed is None:
        welcomed = {}
    if welcomed_bbs is None:
        welcomed_bbs = {}
    # Baked into the page so the "welcomed" check marks render correctly even
    # when this HTML is opened with no dashboard server reachable (a synced
    # copy, another machine). The JS re-syncs from /api/welcomed when it can.
    # Two independent ledgers: the Winlink welcome and the BBS welcome are
    # different messages, so a station in both tables tracks them separately.
    welcomed_json = json.dumps({
        "winlink": {str(k).upper(): (v or True) for k, v in welcomed.items()},
        "bbs":     {str(k).upper(): (v or True) for k, v in welcomed_bbs.items()},
    })
    if node_stats is None:
        node_stats = {}
    if node_ports is None:
        node_ports = []
    if node_users is None:
        node_users = []
    if lists_meta is None:
        lists_meta = {"source": "none", "fetched_at": 0,
                      "partners_count": 0, "users_count": 0}
    if node_state is None:
        node_state = {"reachable": None, "last_success": None, "last_probe": None,
                      "recent_notify_failures": 0, "last_notify_error": None,
                      "last_notify_success": None}
    # Merge email overrides into geo — override takes precedence over QRZ
    for call, em in email_overrides.items():
        if call in geo and geo[call]:
            geo[call]["email"] = em
        else:
            geo[call] = geo.get(call) or {}
            geo[call]["email"] = em
    _now  = datetime.now()
    now   = f"{_now.strftime('%Y-%m-%d')} {_now.strftime('%I:%M %p').lstrip('0')}"
    dr    = s.date_range
    dlabel = (f"{fmt_date(dr[0])} \u2013 {fmt_date(dr[1])}, 20{dr[1][:2]}"
              if dr != (None, None) else "All available data")
    n_bbs_callers  = len(s.bbs_callers)   # overwritten below after interactive/forwarder split
    n_gw_users     = len(s.gateway_users)
    unique         = len(set(list(s.bbs_callers) + list(s.gateway_users)))
    n_crashes      = max(0, s.crashes - 1)
    crash_col      = "#f85149" if n_crashes else "#1a9e5c"

    # daily rows — with data-date for filtering and data-v for sorting
    daily_rows = ""
    for d, v in sorted(s.daily.items()):
        try:
            iso = datetime.strptime("20" + d, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            iso = d
        cms_c    = v['cms']
        inb_c    = v['inbound']
        msgs_c   = v['msgs']
        uniq_c   = len(v['unique'])
        daily_rows += (
            f"<tr data-date='{iso}'>"
            f"<td data-v='{iso}'>{fmt_date(d)}, {iso[:4]}</td>"
            f"<td data-v='{cms_c}' style='text-align:center'>{cms_c}</td>"
            f"<td data-v='{inb_c}' style='text-align:center'>{inb_c}</td>"
            f"<td data-v='{msgs_c}' style='text-align:center'>{msgs_c}</td>"
            f"<td data-v='{uniq_c}' style='text-align:center'>{uniq_c}</td>"
            f"</tr>"
        )

    # mode bars — each connect counted once, under the mode it came in on
    mc: dict = {}
    for call, cv in s.bbs_callers.items():
        for m, n in caller_mode_counts(s, call, cv).items():
            mc[m] = mc.get(m, 0) + n
    max_mc = max(mc.values()) if mc else 1
    mode_bars_parts = []
    # Unknown always last, whatever its size
    for m, cnt in sorted(mc.items(), key=lambda x: (x[0] == MODE_UNKNOWN, -x[1])):
        col = MODE_COLORS.get(m, "#8957e5")
        _click = ("" if m == MODE_UNKNOWN else
                  f" mode-click' data-mode='{m}' onclick=\"showModeDetail(this.dataset.mode)\" title='Click for the list of connects")
        mode_bars_parts.append(
            f"<div class='br{_click}'><div class='bl'>{m}</div>"
            f"<div class='bt'><div class='bf' style='width:{pct(cnt,max_mc)}%;background:{col}'></div></div>"
            f"<div class='bc'>{cnt}</div></div>"
        )
    mode_bars = "".join(mode_bars_parts)
    mode_note_all = (f"Unknown = {mc[MODE_UNKNOWN]} connects from before per-day modes were recorded "
                     f"(the ConnectLogs on disk only go back about two weeks); their mode can't be recovered."
                     if mc.get(MODE_UNKNOWN) else "")

    # Split bbs_callers into: interactive users (humans) vs inbound forwarders (peer BBSs)
    interactive_callers = {k:v for k,v in s.bbs_callers.items()
                           if strip_ssid(k) not in s.inbound_b2_calls}
    inbound_forwarders  = {k:v for k,v in s.bbs_callers.items()
                           if strip_ssid(k) in s.inbound_b2_calls}

    # Interactive user bars
    top_interactive = sorted(interactive_callers.items(), key=lambda x: x[1]["connects"], reverse=True)[:9]
    max_int = top_interactive[0][1]["connects"] if top_interactive else 1
    caller_rows = ""
    for call, cv in top_interactive:
        base  = strip_ssid(call)
        dot_c = "#8b5cf6" if base in s.gateway_users else "#3b82f6"
        w     = pct(cv["connects"], max_int)
        dates_str = ",".join(sorted(s.station_dates.get(base, set())))
        caller_rows += (
            f"<div class='br guest-bar' data-dates='{dates_str}'>"
            f"<div style='width:8px;height:8px;border-radius:50%;background:{dot_c};flex-shrink:0'></div>"
            f"<div class='bl'>{call}</div>"
            f"<div class='bt'><div class='bf' style='width:{w}%;background:#3b82f6'></div></div>"
            f"<div class='bc'>{cv['connects']}</div>"
            f"<div style='white-space:nowrap'>{mode_tags(cv['modes'], cv.get('freqs', ()))}</div></div>"
        )
    if not caller_rows:
        caller_rows = "<div style='color:#94a3b8;font-size:.8rem;padding:8px 0'>No guest users in this period.</div>"

    # Inbound forwarder rows
    # Configured partners we only reached by calling THEM (outbound forwards) never
    # appear in bbs_callers; list them too, counted by successful outbound connects.
    _inb_bases = {strip_ssid(k) for k in inbound_forwarders}
    _fwd_items = list(inbound_forwarders.items())
    _out_only  = set()
    for _peer, _pv in s.forward_peers.items():
        if _pv.get("successes", 0) > 0 and strip_ssid(_peer) in s.inbound_b2_calls and strip_ssid(_peer) not in _inb_bases:
            _fwd_items.append((_peer, {"connects": _pv["successes"], "modes": set(_pv.get("modes", ())), "freqs": ()}))
            _out_only.add(_peer)
    top_fwd = sorted(_fwd_items, key=lambda x: x[1]["connects"], reverse=True)[:9]
    max_fwd = top_fwd[0][1]["connects"] if top_fwd else 1
    inbound_fwd_rows = ""
    for call, cv in top_fwd:
        base  = strip_ssid(call)
        msgs  = s.inbound_b2_msgs.get(base, {})
        rx    = msgs.get("received", 0)
        tx    = msgs.get("sent", 0)
        w     = pct(cv["connects"], max_fwd)
        msg_str   = f"+{rx} rcvd / {tx} sent" if (rx or tx) else ("we called them" if call in _out_only else "")
        dates_str = ",".join(sorted(s.station_dates.get(base, set())))
        inbound_fwd_rows += (
            f"<div class='br partner-bar' data-dates='{dates_str}'>"
            f"<div style='width:8px;height:8px;border-radius:50%;background:#f97316;flex-shrink:0'></div>"
            f"<div class='bl'>{call}</div>"
            f"<div class='bt'><div class='bf' style='width:{w}%;background:#f97316'></div></div>"
            f"<div class='bc'>{cv['connects']}</div>"
            f"<div style='white-space:nowrap'>{mode_tags(cv['modes'], cv.get('freqs', ()))}</div>"
            f"{f'<div style=\"font-size:.72em;color:#94a3b8;margin-left:4px\">{msg_str}</div>' if msg_str else ''}"
            f"</div>"
        )
    if not inbound_fwd_rows:
        inbound_fwd_rows = "<div style='color:#94a3b8;font-size:.8rem;padding:8px 0'>No inbound BBS forwarding partners in this period.</div>"

    # Updated unique counts
    n_bbs_callers      = len(interactive_callers)
    n_inbound_forwarders = len(inbound_forwarders) + len(_out_only)

    # peer rows — with mode tags derived from RADIO frequency lines
    _peer_mode_cls = MODE_TAG_CLS
    peer_rows = ""
    for peer, pv in sorted(s.forward_peers.items(), key=lambda x: x[1]["attempts"], reverse=True)[:10]:
        pp    = pct(pv["successes"], pv["attempts"])
        bc    = "#22c55e" if pp >= 70 else ("#f59e0b" if pp >= 20 else "#ef4444")
        lc    = "#22c55e" if pp >= 70 else ("#f59e0b" if pp >= 20 else "#ef4444")
        gp    = geo.get(peer)
        loc   = ""
        if gp:
            raw = gp.get("location","") or gp.get("grid","")
            if raw: loc = f" <span style='color:#94a3b8;font-size:.75em'>({raw})</span>"
        modes = pv.get("modes", set())
        mode_tag_parts = [
            f"<span class='tag {_peer_mode_cls.get(m,'tw')}'>{m}</span>"
            for m in sorted(modes)
        ]
        mode_tags_html = " ".join(mode_tag_parts)
        fail_c = pv["attempts"] - pv["successes"]
        peer_rows += (
            f"<div style='margin:10px 0'>"
            f"<div style='display:flex;justify-content:space-between;align-items:center;margin-bottom:4px;flex-wrap:wrap;gap:4px'>"
            f"<span style='font-size:.85em;font-weight:600'>{peer}{loc}</span>"
            f"<span style='display:flex;align-items:center;gap:6px'>"
            f"{mode_tags_html}"
            f"<span style='font-size:.8em;color:{lc}'>{pv['successes']} ok / {fail_c} freq-attempts</span>"
            f"</span></div>"
            f"<div class='bt' style='height:8px'><div class='bf' style='width:{max(2,pp)}%;background:{bc}'></div></div>"
            f"</div>"
        )

    # BBS users table rows (all bbs_callers: guest + partner)
    bbs_table_rows = ""
    for call, cv in sorted(s.bbs_callers.items(), key=lambda x: x[1]["connects"], reverse=True):
        base       = strip_ssid(call)
        is_partner = base in s.inbound_b2_calls
        role_val   = "partner" if is_partner else "guest"
        role_tag   = ("<span class='tag' style='background:rgba(249,115,22,.12);color:#f97316;border:1px solid rgba(249,115,22,.3)'>Partner</span>"
                      if is_partner else
                      "<span class='tag' style='background:rgba(59,130,246,.12);color:#3b82f6;border:1px solid rgba(59,130,246,.3)'>Guest</span>")
        gc         = geo.get(base)
        loc        = (gc.get("location","") or cv.get("grid","") or "—") if gc else (cv.get("grid","") or "—")
        dist_h     = "—"
        dist_sort  = 99999
        if gc and gc.get("lat") is not None:
            try:
                mi = haversine_mi(HOME_LAT, HOME_LNG, gc["lat"], gc["lng"])
                dist_h    = f"{mi} mi"
                dist_sort = mi
            except Exception:
                pass
        modes_h      = mode_tags(cv.get("modes", set()), cv.get("freqs", ()))
        mode_sort_val = " ".join(sorted(resolve_modes(cv.get("modes", set()), cv.get("freqs", ()))))
        bands_h      = band_tags(cv.get("freqs", set()))
        band_sort_val = freqs_sort_val(cv.get("freqs", set()))
        msgs_d       = s.inbound_b2_msgs.get(base, {})
        msgs_str     = f"{msgs_d.get('received',0)} rcvd / {msgs_d.get('sent',0)} sent" if is_partner and msgs_d else "—"
        connects_val = cv["connects"] if cv["connects"] > 0 else "—"
        connects_sort = str(cv["connects"])
        last_con     = cv.get("last_connect", "")
        # Use actual station_dates — populated from logs AND from bbs_users.txt last_connect dates
        # If station_dates is empty for this user → dates_active=[] → JS shows them only under All Data
        all_dates    = sorted(s.station_dates.get(base, set()))
        dates_active = all_dates
        last_active  = all_dates[-1] if all_dates else (parse_bpq_date(last_con) if last_con else "")
        last_active_h = last_active if last_active else (f"<span style='color:#94a3b8;font-size:.8em'>{last_con}</span>" if last_con else "—")
        call_h = f"<a href='https://www.qrz.com/db/{call}' target='_blank' style='color:inherit;text-decoration:none' title='QRZ page'>{call}</a>" if gc else call
        # Access path: Node = connected to {HOME_CALL}-8 (node apps, NODES, etc.),
        # BBS = reached the BBS program. Empty for callers whose ConnectLog
        # rotated away before access tracking existed.
        access     = cv.get("access", set())
        access_val = " + ".join(a.capitalize() if a == "node" else a.upper()
                                for a in ("node", "bbs") if a in access)
        access_h   = " ".join(
            f"<span class='tag {'ta' if a == 'node' else 'tn'}'>{a.capitalize() if a == 'node' else a.upper()}</span>"
            for a in ("node", "bbs") if a in access
        ) or "<span style='color:#94a3b8' title='Connected before node/BBS tracking began'>&mdash;</span>"
        bbs_table_rows += (
            f"<tr data-call='{call}' data-dates='{','.join(dates_active)}'>"
            f"<td style='font-weight:600' data-v='{call}'>{call_h}</td>"
            f"<td data-v='{role_val}'>{role_tag}</td>"
            f"<td data-v='{access_val or 'zzz'}'>{access_h}</td>"
            f"<td style='color:#8b949e;font-size:.8em' data-v='{loc.lower()}'>{loc}</td>"
            f"<td style='color:#8b949e;font-size:.8em' data-v='{dist_sort}'>{dist_h}</td>"
            f"<td data-v='{mode_sort_val}'>{modes_h}</td>"
            f"<td data-v='{band_sort_val}'>{bands_h}</td>"
            f"<td style='text-align:center' data-v='{last_active}'>{last_active_h}</td>"
            f"<td style='text-align:center' data-v='{connects_sort}'>{connects_val}</td>"
            f"<td style='font-size:.8em' data-v='{msgs_str}'>{msgs_str}</td>"
            f"{winlink_cell(call)}"
            f"{welcome_cell(call, 'bbs')}</tr>"
        )

    # gateway rows — with distance
    _gw_mode_cls = MODE_TAG_CLS
    gw_rows = ""
    for call, gv in sorted(s.gateway_users.items(), key=lambda x: x[1]["sessions"], reverse=True):
        grid  = gv.get("grid","—") or "—"
        cli   = gv.get("client","") or ""
        cli_h = f"<span class='tag tw'>{cli.replace('RMS Express','RMS Exp')}</span>" if cli else "—"
        # Resolve ConnectLog's bare "VARA" to HF/FM from the session frequencies
        modes = resolve_modes(gv.get("modes", set()), gv.get("freqs", ()))
        mode_parts = []
        for m in sorted(modes):
            cls = _gw_mode_cls.get(m, "tw")
            mode_parts.append(f"<span class='tag {cls}'>{m}</span>")
        mode_h = " ".join(mode_parts) if mode_parts else "—"
        bands_h = band_tags(gv.get("freqs", set()))
        band_sort_val = freqs_sort_val(gv.get("freqs", set()))
        gc    = geo.get(call)
        loc   = (gc.get("location","") or grid) if gc else grid
        # Distance for sorting (numeric miles, or 99999 if unknown)
        dist_sort = 99999
        dist_h = "—"
        if gc and gc.get("lat") is not None:
            try:
                mi = haversine_mi(HOME_LAT, HOME_LNG, gc["lat"], gc["lng"])
                dist_h = f"{mi} mi"
                dist_sort = mi
            except Exception:
                pass
        # Dates active on the GATEWAY specifically (not this station's BBS
        # activity) — so the date-window filter only shows them as a gateway
        # user on days they actually used the gateway port as an RMS. For stations
        # whose CMS logs have rotated away we have no gateway-specific dates;
        # fall back to overall activity dates so they still filter sensibly
        # (an empty list would make the JS show them in every window).
        gw_dates    = sorted(set(gv.get("dates", [])))
        dates_active = gw_dates if gw_dates else sorted(s.station_dates.get(call, set()))
        sessions    = gv["sessions"]
        loc_sort    = loc.lower() if loc != "—" else "zzz"
        mode_sort = " ".join(sorted(modes)) if modes else "zzz"
        cli_sort  = cli.lower() if cli else "zzz"
        total_bytes = gv.get("bytes_sent",0) + gv.get("bytes_rcvd",0)
        msgs_count  = gv.get("msgs", 0)
        data_str    = fmt_bytes(total_bytes)
        gw_call_h = f"<a href='https://www.qrz.com/db/{call}' target='_blank' style='color:inherit;text-decoration:none' title='QRZ page'>{call}</a>" if gc else call
        # Cross-reference against the BBS User Detail table (s.bbs_callers,
        # same base-callsign keying) — flags stations that reach the gateway port
        # (Winlink) but also connect directly to the BBS, vs. pure Winlink-only clients.
        _is_bbs_user = call in s.bbs_callers
        _bbs_user_h = (
            "<span style='color:#22c55e;font-weight:600' title='Also connects to the node or BBS directly — see User Detail'>&#10003; Yes</span>"
            if _is_bbs_user else "<span style='color:#94a3b8'>&mdash;</span>"
        )
        gw_rows += (
            f"<tr data-call='{call}' data-dates='{','.join(dates_active)}'>"
            f"<td style='font-weight:600' data-v='{call}'>{gw_call_h}</td>"
            f"<td style='text-align:center' data-v='{1 if _is_bbs_user else 0}'>{_bbs_user_h}</td>"
            f"<td style='color:#8b949e;font-size:.8em' data-v='{loc_sort}'>{loc}</td>"
            f"<td style='color:#8b949e;font-size:.8em' data-v='{dist_sort}'>{dist_h}</td>"
            f"<td data-v='{mode_sort}'>{mode_h}</td>"
            f"<td data-v='{band_sort_val}'>{bands_h}</td>"
            f"<td data-v='{cli_sort}'>{cli_h}</td>"
            f"<td style='text-align:center' data-v='{sessions}'>{sessions}</td>"
            f"<td style='text-align:center' data-v='{msgs_count}'>{msgs_count if msgs_count else '—'}</td>"
            f"<td style='text-align:right;font-size:.8em' data-v='{total_bytes}'>{data_str}</td>"
            f"{winlink_cell(call)}"
            f"{welcome_cell(call, 'winlink')}</tr>"
        )

    # events as JS-filterable objects
    events_list = []
    # New guest BBS users — first time seen
    today_iso = datetime.now().strftime("%Y-%m-%d")
    for call in sorted(s.new_bbs_guests):
        # Get their most recent known date for context
        dates = sorted(s.station_dates.get(call, set()))
        last = dates[-1] if dates else today_iso
        cv   = s.bbs_callers.get(call, {})
        last_con = cv.get("last_connect","")
        body = f"First time seen on your node/BBS."
        if last_con:
            body += f" Last connect: {last_con}."
        events_list.append({
            "type":  "info",
            "date":  last,
            "title": f"New guest user: {call}",
            "body":  body
        })
    # Crashes — skip the very first (normal startup)
    # 'dt' is always "{iso} at {H:MM AM/PM} (local)" (built above, or loaded
    # verbatim from the crashes table for older entries whose log rotated
    # away) — parse it back into a sortable 'ts' so crash cards interleave
    # correctly with modem/outage cards instead of tying on date alone.
    _crash_dt_re = re.compile(r"^(\d{4}-\d{2}-\d{2}) at (\d{1,2}:\d{2} [AP]M) \(local\)$")
    for cd in s.crash_dates:
        if cd.get("startup"):
            continue
        ts = ""
        m = _crash_dt_re.match(cd.get("dt",""))
        if m:
            try:
                ts = datetime.strptime(f"{m.group(1)} {m.group(2)}", "%Y-%m-%d %I:%M %p").strftime("%Y-%m-%d %H:%M:%S")
            except ValueError:
                pass
        events_list.append({
            "type": "crash",
            "date": cd["iso"],
            "ts": ts,
            "title": f"Crash / restart — {cd['dt']}",
            "body": "BPQ32 terminated unexpectedly and auto-restarted. Check for mail loss around this time. MiniDump file present in log directory."
        })
    # Forwarding failures
    for peer, pv in s.forward_peers.items():
        if pv["attempts"] >= 10 and pv["successes"] == 0:
            events_list.append({
                "type": "warn",
                "date": "",   # no single date — covers full period
                "title": f"{peer}: complete forwarding failure",
                "body": f"{pv['attempts']} attempts, 0 successes \u2014 station may be off-air."
            })
    # Good news
    good = [(p,v) for p,v in s.forward_peers.items() if pct(v["successes"],v["attempts"]) >= 80]
    if good:
        best = sorted(good, key=lambda x: x[1]["successes"], reverse=True)[0]
        events_list.append({
            "type": "ok",
            "date": "",
            "title": f"{best[0]}: best forwarding partner",
            "body": f"{best[1]['successes']} successful forwards, {pct(best[1]['successes'],best[1]['attempts'])}% success rate."
        })
    # alerts/infos may be plain strings (legacy) or rich dicts with
    # type/date/title/body (e.g. outage cards from the reachability log).
    for a in s.alerts:
        if isinstance(a, dict):
            events_list.append({"type": a.get("type","warn"), "date": a.get("date",""),
                                "ts": a.get("ts",""),
                                "title": a.get("title",""), "body": a.get("body","")})
        else:
            events_list.append({"type":"warn","date":"","ts":"","title":a,"body":""})
    for i in s.infos:
        if isinstance(i, dict):
            events_list.append({"type": i.get("type","ok"), "date": i.get("date",""),
                                "title": i.get("title",""), "body": i.get("body","")})
        else:
            events_list.append({"type":"ok","date":"","title":i,"body":""})
    if not events_list:
        events_list.append({"type":"ok","date":"","title":"No significant issues detected","body":""})

    import json as _json
    events_json      = _json.dumps(events_list)
    peer_daily_json  = _json.dumps(s.forward_peers_daily)
    # Per-caller per-day modes (resolved) for the BBS table's date-aware Mode column
    bbs_mode_daily_json = _json.dumps({
        _c: _d for _c, _cv in s.bbs_callers.items()
        if (_d := caller_daily_modes(s, _c, _cv))
    }, separators=(",", ":"))
    # One row per inbound connect, newest data first in the page: local date,
    # local time, session, resolved mode, node/BBS, port, freq Hz, secs, rx, tx, rej
    # (0 / -1 = not known). Powers the click-through under the mode bars.
    _ev_rows = []
    for (_utc, _label), _ev in sorted(s.connect_events.items()):
        try:
            _loc = datetime.strptime(_utc, "%Y-%m-%d %H:%M:%S").replace(
                tzinfo=timezone.utc).astimezone()
        except ValueError:
            continue
        _cv = s.bbs_callers.get(strip_ssid(_label), {})
        _m = _resolve_logged_mode(_ev["mode"], resolve_modes(_cv.get("modes", set()), _cv.get("freqs", ())),
                                  _cv.get("freqs", ()))
        _ev_rows.append([_loc.strftime("%Y-%m-%d"), _loc.strftime("%H:%M:%S"), _label, _m,
                         "N" if _ev["dest"] == "node" else "B",
                         _ev["port"] or 0, _ev["freq"] or 0,
                         -1 if _ev["secs"] is None else _ev["secs"],
                         -1 if _ev["rx"] is None else _ev["rx"],
                         -1 if _ev["tx"] is None else _ev["tx"],
                         -1 if _ev["rej"] is None else _ev["rej"]])
    connect_events_json = _json.dumps(_ev_rows, separators=(",", ":"))
    port_modes_json = _json.dumps({str(k): v for k, v in PORT_MODES.items()})

    # map station data
    entries = [
        f"  {{call:{repr(HOME_CALL+'-8 / '+OP_CALL)},lat:{HOME_LAT},lng:{HOME_LNG},"
        f"type:'home',grid:{repr(HOME_GRID)},dates:[],"
        f"info:'Home station &mdash; {LOCATION}<br>BPQ32 BBS + Winlink Gateway<br>{OP_CALL}'}}"
    ]
    for call in sorted(set(list(s.bbs_callers) + list(s.gateway_users))):
        base = strip_ssid(call)
        if base.startswith(HOME_CALL):
            continue
        g = geo.get(base)
        if not g or g.get("lat") is None:
            continue
        stype  = _station_type(base, s)
        bbs_c  = s.bbs_callers.get(base, {}).get("connects", 0)
        gw_s   = s.gateway_users.get(base, {}).get("sessions", 0)
        name   = g.get("name", "")
        loc    = g.get("location", "") or g.get("grid", "")
        grid   = g.get("grid", "") or s.grids.get(base, "")
        src    = g.get("source", "")
        dates  = sorted(s.station_dates.get(base, set()))
        parts  = []
        if name:  parts.append(name)
        if loc:   parts.append(loc)
        if bbs_c: parts.append(f"BBS connects: {bbs_c}")
        if gw_s:  parts.append(f"GW sessions: {gw_s}")
        if src:   parts.append(f"via {src}")
        entries.append(
            f"  {{call:{repr(base)},lat:{round(g['lat'],4)},lng:{round(g['lng'],4)},"
            f"type:{repr(stype)},grid:{repr(grid)},info:{repr('<br>'.join(parts))},"
            f"dates:{repr(dates)}}}"
        )
    stations_js = "[\n" + ",\n".join(entries) + "\n]"

    # QRZ data for gateway users — used by welcome message modal
    _gw_qrz = {}
    for call in s.gateway_users:
        gc = geo.get(call)
        if gc:
            _gw_qrz[call] = {
                "name": gc.get("name", ""),
                "city": gc.get("city", ""),
                "state": gc.get("state", ""),
                "country": gc.get("country", ""),
                "grid": gc.get("grid", ""),
                "location": gc.get("location", ""),
            }
        else:
            _gw_qrz[call] = {}
    gw_qrz_json = _json.dumps(_gw_qrz)

    # Per-day data embedded as JSON so the client-side date filter can recompute KPIs
    daily_json_rows = []
    for d, v in sorted(s.daily.items()):
        # Build ISO date string from YYMMDD
        try:
            iso = datetime.strptime("20" + d, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            iso = d
        daily_json_rows.append(
            f"  {{date:{repr(iso)},label:{repr(fmt_date(d))},"
            f"cms:{v['cms']},inbound:{v['inbound']},msgs:{v['msgs']},"
            f"msg_p:{v['msg_p']},msg_b:{v['msg_b']},msg_t:{v['msg_t']},"
            f"bbs:{len(v['bbs'])},gw:{len(v['gw'])},unique:{len(v['unique'])}}}"
        )
    daily_json = "[\n" + ",\n".join(daily_json_rows) + "\n]"

    days_label = "all logs" if days == 0 else f"{days}-day window"
    crash_col  = "#f85149" if n_crashes else "#22c55e"
    crash_dates_json = _json.dumps([cd["iso"] for cd in s.crash_dates if not cd.get("startup")])

    # -- Build BPQ-list cache freshness pill --
    # Surfaces stale/failed list fetches that would otherwise be silently masked by
    # fallback-to-stale-cache. Color thresholds:
    #   live  + < 2h   -> green
    #   cache + < 24h  -> amber (yellow)
    #   cache + >= 24h -> red (STALE)
    #   none           -> red (UNAVAILABLE)
    _lm = lists_meta or {}
    _src = _lm.get("source", "none")
    _ts  = float(_lm.get("fetched_at", 0))
    _pcnt = int(_lm.get("partners_count", 0))
    _ucnt = int(_lm.get("users_count", 0))
    _age_s = (datetime.now().timestamp() - _ts) if _ts > 0 else None

    def _humanize_age(secs):
        if secs is None: return "never"
        m = int(secs // 60)
        if m < 60:   return f"{m} min ago" if m != 1 else "1 min ago"
        h = int(secs // 3600)
        if h < 24:   return f"{h} hr ago" if h != 1 else "1 hr ago"
        d = int(secs // 86400)
        return f"{d} days old" if d != 1 else "1 day old"

    # Pick label and color
    if _src == "none":
        _pill_label = "Lists: UNAVAILABLE"
        _pill_sub   = "classification degraded"
        _pill_color = "red"
    elif _src == "stale-cache" or (_src == "cache" and _age_s is not None and _age_s >= 86400):
        _pill_label = "Lists: STALE"
        _pill_sub   = _humanize_age(_age_s)
        _pill_color = "red"
    elif _src == "cache" or (_src == "live" and _age_s is not None and _age_s >= 7200):
        _pill_label = "Lists: cached"
        _pill_sub   = _humanize_age(_age_s)
        _pill_color = "amber"
    else:  # _src == "live" and < 2h
        _pill_label = "Lists: live"
        _pill_sub   = _humanize_age(_age_s)
        _pill_color = "green"

    # 12-hour AM/PM timestamp for tooltip
    if _ts > 0:
        _t = datetime.fromtimestamp(_ts)
        _tip_ts = f"{_t.strftime('%Y-%m-%d')} {_t.strftime('%I:%M %p').lstrip('0')}"
    else:
        _tip_ts = "never"
    _pill_tip = f"Last fetched {_tip_ts} \u00b7 partners={_pcnt} users={_ucnt} \u00b7 source={_src}"

    _pill_bg = {"green": "rgba(34,197,94,.12)",
                "amber": "rgba(249,115,22,.12)",
                "red":   "rgba(239,68,68,.12)"}[_pill_color]
    _pill_fg = {"green": "#22c55e",
                "amber": "#f97316",
                "red":   "#ef4444"}[_pill_color]
    _pill_bd = {"green": "rgba(34,197,94,.35)",
                "amber": "rgba(249,115,22,.35)",
                "red":   "rgba(239,68,68,.35)"}[_pill_color]
    # -- Notification-health chip (Fix 4): hidden unless 2+ recent send
    # failures. Surfaces a broken alert pipeline before an actual outage
    # would reveal it. Same red palette as a stale lists pill.
    _notify_health_chip = ""
    _ns_notify_fails = int(node_state.get("recent_notify_failures", 0) or 0)
    if _ns_notify_fails >= 2:
        _last_err = node_state.get("last_notify_error") or "unknown error"
        _last_ok  = node_state.get("last_notify_success") or "never succeeded"
        _nh_tip = f"{_last_err} · last successful send: {_last_ok}"
        _nh_tip = (_nh_tip.replace("&","&amp;").replace('"',"&quot;")
                          .replace("<","&lt;").replace(">","&gt;"))
        _notify_health_chip = (
            f'<span class="lists-pill" title="{_nh_tip}" '
            f'style="display:inline-flex;align-items:center;gap:6px;padding:3px 10px;'
            f'border-radius:999px;background:rgba(239,68,68,.12);color:#ef4444;'
            f'border:1px solid rgba(239,68,68,.35);font-size:.75rem;'
            f'font-weight:600;font-family:Inter,sans-serif">'
            f'⚠ Notifications failing</span>'
        )

    # -- Alert-pause toggle: lets the operator silence email/SMS outage and
    # modem alerts before deliberately powering the station off, without
    # disabling monitoring. Set/cleared by dashboard_server.py's
    # /api/pause-alerts and /api/resume-alerts; auto-expires server-side.
    _alerts_paused_until = node_state.get("alerts_paused_until")
    _alerts_paused_dt    = None
    if _alerts_paused_until:
        try:
            _apu = datetime.fromisoformat(_alerts_paused_until)
            if _apu > datetime.now():
                _alerts_paused_dt = _apu
        except Exception:
            pass
    if _alerts_paused_dt:
        _apu_rem_s = (_alerts_paused_dt - datetime.now()).total_seconds()
        if _apu_rem_s < 3600:
            _apu_rem_txt = f"{max(1, int(_apu_rem_s // 60))} min"
        else:
            _apu_rem_txt = f"{int(_apu_rem_s // 3600)} hr"
        _apu_until_txt = _alerts_paused_dt.strftime("%I:%M %p").lstrip("0")
        _alerts_pause_chip = (
            f'<button class="ports-chip" onclick="resumeAlerts(this)" '
            f'title="Auto-resumes at {_apu_until_txt} if not resumed sooner" '
            f'style="background:rgba(245,158,11,.12);color:#f59e0b;'
            f'border-color:rgba(245,158,11,.35)">'
            f'🔕 Alerts paused ({_apu_rem_txt} left) · Resume</button>'
        )
    else:
        _alerts_pause_chip = (
            '<button class="ports-chip" onclick="pauseAlerts(this)" '
            'title="Silence email/SMS alerts, e.g. before powering the station off">'
            '🔕 Pause Alerts</button>'
        )

    # -- Stack control: start / restart / shut down the whole BPQ stack.
    # Always available, not only when something is down — the dashboard is the
    # station's remote control, so the operator can take the stack off the air
    # deliberately (antenna work, rig off, travel) and bring it back the same
    # way. dashboard_server.py's /api/restart-node runs restart_node.ps1|sh in
    # the matching mode and sets stack_stopped_at while it is deliberately down;
    # alerts stay suppressed for as long as that is set.
    _stack_stopped_at  = node_state.get("stack_stopped_at")
    _stack_stopped_txt = ""
    if _stack_stopped_at:
        try:
            _stack_stopped_txt = (datetime.fromisoformat(_stack_stopped_at)
                                  .strftime("%I:%M %p").lstrip("0"))
        except Exception:
            _stack_stopped_txt = ""
    # Restart Direwolf alone — offered whenever a Direwolf modem is monitored,
    # not only when one is marked down, since a wedged Direwolf can still have a
    # live process. /api/restart-modem with force stops it first.
    _has_direwolf = any((_st or {}).get("type", "direwolf") == "direwolf"
                        for _st in (node_state.get("modems") or {}).values())
    _dw_menu_item = (
        '<div class="split-menu-item" role="menuitem" tabindex="0" '
        'onclick="restartDirewolfOnly()">'
          '<div class="split-menu-label">Restart Direwolf</div>'
          '<div class="split-menu-sub">Packet modem only · VARA and BPQ32 '
          'stay up · ~10 sec</div>'
        '</div>'
    ) if _has_direwolf else ""
    if _stack_stopped_at:
        _stack_ctl = (
            '<button class="ports-chip" id="stack-chip" '
            "onclick=\"stackAction('start', this)\" "
            'title="Launch BPQ32, the TNCs and the helper tabs again" '
            'style="background:rgba(34,197,94,.12);color:#16a34a;'
            'border-color:rgba(34,197,94,.35)">\u25b6 Start BPQ Stack</button>'
        )
    else:
        _stack_ctl = (
            '<div class="split-btn" id="stack-ctl">'
              '<button class="ports-chip" id="stack-chip" onclick="stackToggleMenu(event)" '
              'aria-haspopup="menu" aria-expanded="false" '
              'title="Restart or shut down the whole BPQ stack">'
              '\u23fb Stack<span class="caret">\u25b8</span></button>'
              '<div class="split-menu stack-menu" id="stack-menu" role="menu">'
                + _dw_menu_item +
                '<div class="split-menu-item" role="menuitem" tabindex="0" '
                "onclick=\"stackAction('restart')\">"
                  '<div class="split-menu-label">Restart BPQ Stack</div>'
                  '<div class="split-menu-sub">Closes everything, then relaunches '
                  '\u00b7 ~2 min</div>'
                '</div>'
                '<div class="split-menu-item" role="menuitem" tabindex="0" '
                "onclick=\"stackAction('stop')\">"
                  '<div class="split-menu-label">Shut Down BPQ Stack</div>'
                  '<div class="split-menu-sub">Closes everything and leaves it down'
                  '</div>'
                '</div>'
              '</div>'
            '</div>'
        )

    # -- Reachability state for unreachable banner (Fix 2) --
    _reachable = node_state.get("reachable")
    _is_unreachable = (_reachable is False)
    _last_success_iso = node_state.get("last_success")
    _banner_html = ""
    _stale_footer = ""
    _kpi_dim_attrs = ""
    if _is_unreachable:
        if _last_success_iso:
            try:
                _ls_dt   = datetime.fromisoformat(_last_success_iso)
                _ls_pretty = _ls_dt.strftime("%I:%M %p").lstrip("0")
                _elapsed_s = (datetime.now() - _ls_dt).total_seconds()
                if _elapsed_s < 60:
                    _elapsed = f"{int(_elapsed_s)} sec"
                elif _elapsed_s < 3600:
                    _elapsed = f"{int(_elapsed_s // 60)} min"
                elif _elapsed_s < 86400:
                    _hr = int(_elapsed_s // 3600)
                    _elapsed = f"{_hr} hr" if _hr != 1 else "1 hr"
                else:
                    _d = int(_elapsed_s // 86400)
                    _elapsed = f"{_d} days" if _d != 1 else "1 day"
                _sub_line = (f"Last successful contact: {_ls_pretty} "
                             f"({_elapsed} ago).<br>Numbers below are stale.")
                _footer_text = (f"Data from last successful fetch at {_ls_pretty} "
                                f"· Reconnecting automatically every 60 sec")
            except Exception:
                _sub_line = "Numbers below are stale."
                _footer_text = "Reconnecting automatically every 60 sec"
        else:
            _sub_line = "Node has not responded since dashboard started."
            _footer_text = "Reconnecting automatically every 60 sec"
        # Contained alert card — sits inline between the KPI row and the map,
        # alongside the modem alert (see _modem_banner below).
        _banner_html = (
            '<div role="alert" aria-live="polite" '
            'style="display:flex;align-items:flex-start;gap:14px;padding:12px 16px;'
            'background:#FCEBEB;border:1px solid #E24B4A;border-left:4px solid #A32D2D;'
            'border-radius:10px;margin:0 0 16px;">'
              '<div style="width:22px;height:22px;border-radius:50%;background:#A32D2D;'
              'color:#fff;font-weight:700;font-family:Inter,sans-serif;display:flex;'
              'align-items:center;justify-content:center;font-size:14px;line-height:1;'
              'flex-shrink:0;margin-top:1px">!</div>'
              '<div style="flex:1">'
                '<div style="font-size:14px;font-weight:500;color:#501313">'
                'Node unreachable — BPQ32 is not responding</div>'
                f'<div style="font-size:12px;font-weight:400;color:#791F1F;margin-top:3px">'
                f'{_sub_line}</div>'
              '</div>'
              '<div style="display:flex;gap:8px;flex-shrink:0">'
              '<button onclick="bannerRetry()" '
              'style="background:#fff;border:0.5px solid #A32D2D;color:#A32D2D;'
              'border-radius:6px;padding:5px 12px;font-size:11px;font-weight:500;'
              'font-family:inherit;cursor:pointer;white-space:nowrap">Retry</button>'
              '<button onclick="restartNode(this)" '
              'style="background:#fff;border:0.5px solid #A32D2D;color:#A32D2D;'
              'border-radius:6px;padding:5px 12px;font-size:11px;font-weight:500;'
              'font-family:inherit;cursor:pointer;white-space:nowrap">Restart BPQ Stack</button>'
              '</div>'
            '</div>'
        )
        _stale_footer = (
            f'<div style="font-size:11px;font-style:italic;color:#94a3b8;'
            f'text-align:center;margin-top:-12px;margin-bottom:18px">'
            f'{_footer_text}</div>'
        )
        _kpi_dim_attrs = ' style="opacity:0.55;pointer-events:none"'

    # -- Modem (Direwolf) status from the liveness probe --
    _modems_state = node_state.get("modems", {}) or {}
    _modem_vitals = ""
    _down_modems  = []
    for _mname, _mst in sorted(_modems_state.items()):
        _running = _mst.get("running")
        if _running is True:
            _modem_vitals += (f'<div class="vitals-item"><span class="lbl">{_mname}</span>'
                              f'<span class="dot dot-green"></span></div>')
        elif _running is False:
            _down_modems.append((_mname, _mst))
            _modem_vitals += (f'<div class="vitals-item"><span class="lbl">{_mname}</span>'
                              f'<span class="dot dot-red"></span>'
                              f'<strong style="color:#A32D2D">down</strong></div>')
        # _running None (never probed) → omit from vitals
    _modem_banner = ""
    if _down_modems:
        _items = ""
        _any_direwolf_down = False
        for _mname, _mst in _down_modems:
            try:
                _sd = datetime.fromisoformat(_mst.get("down_since") or "")
                _since_txt = f" since {_sd.strftime('%I:%M %p').lstrip('0')}"
            except Exception:
                _since_txt = ""
            _mtype = _mst.get("type") or "direwolf"
            if _mtype == "vara":
                _detail = ("soundcard missing or TNC not running — "
                           "needs a full BPQ stack restart")
            elif _mst.get("restart_failed"):
                _detail = ("auto-restart failed — it keeps exiting; try Restart BPQ Stack"
                           if _mtype == "process" else
                           "auto-restart failed — check the radio's USB soundcard / PTT port, then Restart BPQ Stack"
                           if _mtype == "soundmodem" else
                           "auto-restart failed — check the soundcard / USB connection and relaunch Direwolf")
            elif _mst.get("restart_attempts"):
                _detail = f"auto-restarting (attempt {_mst.get('restart_attempts')} of 3)"
            else:
                _detail = "not running" if _mtype == "process" else "not responding"
            if _mtype == "direwolf":
                _any_direwolf_down = True
            # [app:*] entries are BPQ32 programs (BPQMail, BPQChat), not modems.
            _what_down = "down" if _mtype == "process" else "modem down"
            _items += f"<div>{_mname} {_what_down}{_since_txt} — {_detail}.</div>"
        _mbtn_style = ('background:#fff;border:0.5px solid #A32D2D;color:#A32D2D;'
                       'border-radius:6px;padding:5px 12px;font-size:11px;font-weight:500;'
                       'font-family:inherit;cursor:pointer;white-space:nowrap')
        _mbtns = ""
        if _any_direwolf_down:
            _mbtns += (f'<button onclick="restartModem()" style="{_mbtn_style}">'
                       'Relaunch Direwolf</button>')
        _mbtns += (f'<button onclick="restartNode(this)" style="{_mbtn_style}">'
                   'Restart BPQ Stack</button>')
        # Contained alert card — sits inline between the KPI row and the map.
        _modem_banner = (
            '<div role="alert" aria-live="polite" '
            'style="display:flex;align-items:flex-start;gap:14px;padding:12px 16px;'
            'background:#FCEBEB;border:1px solid #E24B4A;border-left:4px solid #A32D2D;'
            'border-radius:10px;margin:0 0 16px;">'
              '<div style="width:22px;height:22px;border-radius:50%;background:#A32D2D;'
              'color:#fff;font-weight:700;font-family:Inter,sans-serif;display:flex;'
              'align-items:center;justify-content:center;font-size:14px;line-height:1;'
              'flex-shrink:0;margin-top:1px">!</div>'
              '<div style="flex:1">'
                '<div style="font-size:14px;font-weight:500;color:#501313">'
                'Modem not responding</div>'
                f'<div style="font-size:12px;font-weight:400;color:#791F1F;margin-top:3px">{_items}</div>'
              '</div>'
              '<div style="display:flex;gap:8px;flex-shrink:0;align-self:center">'
              f'{_mbtns}</div>'
            '</div>'
        )

    # A deliberate shutdown is not an outage: replace the red "node unreachable"
    # and "modem down" cards with one amber card that says so and offers the way
    # back. Alerts are already suppressed server-side while stack_stopped_at is
    # set, so the banner is the only thing that needs to say it out loud.
    if _stack_stopped_at:
        _sd_when = f" at {_stack_stopped_txt}" if _stack_stopped_txt else ""
        _banner_html = (
            '<div role="alert" aria-live="polite" '
            'style="display:flex;align-items:center;gap:14px;padding:12px 16px;'
            'background:#FEF6E7;border:1px solid #F59E0B;border-left:4px solid #B45309;'
            'border-radius:10px;margin:0 0 16px;">'
              '<div style="width:22px;height:22px;border-radius:50%;background:#B45309;'
              'color:#fff;font-weight:700;font-family:Inter,sans-serif;display:flex;'
              'align-items:center;justify-content:center;font-size:12px;line-height:1;'
              'flex-shrink:0">\u23fb</div>'
              '<div style="flex:1">'
                '<div style="font-size:14px;font-weight:500;color:#4A2E05">'
                f'BPQ stack shut down from the dashboard{_sd_when}</div>'
                '<div style="font-size:12px;font-weight:400;color:#7A4B08;margin-top:3px">'
                'Outage and modem alerts stay suppressed until it is started again. '
                'Numbers below are from the last time it ran.</div>'
              '</div>'
              '<div style="display:flex;gap:8px;flex-shrink:0">'
              "<button onclick=\"stackAction('start', this)\" "
              'style="background:#fff;border:0.5px solid #B45309;color:#B45309;'
              'border-radius:6px;padding:5px 12px;font-size:11px;font-weight:500;'
              'font-family:inherit;cursor:pointer;white-space:nowrap">'
              'Start BPQ Stack</button>'
              '</div>'
            '</div>'
        )
        _modem_banner = ""
        _stale_footer = ""

    _lists_pill = (
        f'<span class="lists-pill" title="{_pill_tip}" '
        f'style="display:inline-flex;align-items:center;gap:6px;padding:3px 10px;'
        f'border-radius:999px;background:{_pill_bg};color:{_pill_fg};'
        f'border:1px solid {_pill_bd};font-size:.75rem;font-weight:600;'
        f'font-family:Inter,sans-serif">'
        f'<span>{_pill_label}</span>'
        f'<span style="opacity:.75;font-weight:500">\u00b7 {_pill_sub}</span>'
        f'</span>'
    )

    # -- Build header chips (Row 1) and vitals/active/ports for Row 2 --
    # Only render chips when source data is present — never display literal
    # fallback strings like "unknown". Empty/missing values cause the chip
    # to be omitted entirely.
    _bpq_version = (node_stats or {}).get("version") or ""
    _city = LOCATION.split(",")[0].strip() if LOCATION else ""

    _chips_html = ""
    if _bpq_version:
        _chips_html += f'<span class="chip">BPQ32 v{_bpq_version}</span>'
    if HOME_GRID and _city:
        _chips_html += f'<span class="chip">{HOME_GRID} · {_city}</span>'
    elif HOME_GRID:
        _chips_html += f'<span class="chip">{HOME_GRID}</span>'
    elif _city:
        _chips_html += f'<span class="chip">{_city}</span>'
    if OP_CALL:
        _chips_html += f'<span class="chip">Op: {OP_CALL}</span>'

    # Info-icon tooltip: generated time, date range, auto-refresh state (set live by JS)
    _info_tooltip = f"Generated {now}"
    if dlabel:
        _info_tooltip += f" · Date range {dlabel}"

    # Vitals + active + ports (only render if we have node stats)
    _ns_ok = bool(node_stats and node_stats.get("ok"))
    if _ns_ok:
        _v_buf_max = node_stats.get("buffers_max", 0)
        _v_buf_cur = node_stats.get("buffers_cur", 0)
        _v_buf_pct = (_v_buf_cur / _v_buf_max * 100) if _v_buf_max else 0
        _v_buf_dot = "green" if _v_buf_pct > 50 else ("amber" if _v_buf_pct > 20 else "red")
        _v_uptime  = node_stats.get("uptime") or "—"
        _v_buf     = f'{_v_buf_cur}/{_v_buf_max}' if _v_buf_max else "—"
        _v_nodes   = node_stats.get("known_nodes")
        _v_nodes   = _v_nodes if _v_nodes is not None else "—"
        _n_ports   = len(node_ports)
    else:
        _v_uptime  = "—"
        _v_buf     = "—"
        _v_nodes   = "—"
        _v_buf_dot = "gray"
        _n_ports   = 0

    _port_chips_inner = ""
    for p in node_ports:
        _port_chips_inner += f'<span class="chip">{p["port"]} {p["driver"]}</span>'

    # Active stations chip + tooltip
    _n_active = len(node_users)
    if _n_active > 0:
        _active_class = "on"
        _active_dot   = "green"
        _active_label = f"{_n_active} active"
    else:
        _active_class = "off"
        _active_dot   = "gray"
        _active_label = "0 active"
    # Tooltip: list connected callsigns (with extra fields if BPQ exposed them)
    _active_lines = []
    for u in node_users:
        if not u: continue
        line = u[0]
        # Try to add mode/duration if subsequent cells look like them
        if len(u) > 1 and u[1]:
            line += f" via {u[1]}"
        if len(u) > 2 and u[2]:
            line += f" · {u[2]}"
        _active_lines.append(line)
    _active_tooltip = "\n".join(_active_lines) if _active_lines else "No stations connected"
    # HTML-escape for title attribute
    _active_tooltip_attr = (_active_tooltip
                            .replace("&", "&amp;").replace('"', "&quot;")
                            .replace("<", "&lt;").replace(">", "&gt;"))

    # Pre-compose the action-bar HTML so the f-string template stays readable
    _action_bar = (
        '<div class="action-bar">'
          '<div class="action-left">'
            '<div class="split-btn">'
              '<button class="split-main" onclick="splitDoFast()" title="Re-parse local logs against the cached partner/user lists">⟳ Refresh</button>'
              '<button class="split-caret" id="split-caret" onclick="splitToggleMenu(event)" '
              'aria-haspopup="menu" aria-expanded="false" aria-label="Refresh options">▾</button>'
              '<div class="split-menu" id="split-menu" role="menu">'
                '<div class="split-menu-item" role="menuitem" tabindex="0" onclick="splitDoFast()">'
                  '<div class="split-menu-label">Rebuild from logs</div>'
                  '<div class="split-menu-sub">Fast · re-parses local logs only</div>'
                '</div>'
                '<div class="split-menu-item" role="menuitem" tabindex="0" onclick="splitDoSlow()">'
                  '<div class="split-menu-label">Re-fetch from BPQ</div>'
                  '<div class="split-menu-sub">Slow · pulls live partner/user lists</div>'
                '</div>'
              '</div>'
            '</div>'
            '<select class="df-sel" id="df-sel" onchange="applyPreset(this.value)">'
              '<option value="all">All data</option>'
              '<option value="today" selected>Today</option>'
              '<option value="yesterday">Yesterday</option>'
              '<option value="week">Last 7 days</option>'
              '<option value="month">This month</option>'
              '<option value="year">This year</option>'
              '<option value="custom">Custom range…</option>'
            '</select>'
            '<div class="df-custom" id="df-custom">'
              '<input class="df-inp" type="date" id="df-from">'
              '<span class="df-sep">to</span>'
              '<input class="df-inp" type="date" id="df-to">'
              '<button class="df-apply" onclick="applyCustom()">Apply</button>'
            '</div>'
            '<span class="df-range" id="df-range"></span>'
          '</div>'
          '<div class="vitals">'
        + (
            f'<div class="vitals-item"><span class="dot dot-green"></span><span>Online</span></div>'
            f'<div class="vitals-item"><span class="lbl">Up</span><strong>{_v_uptime}</strong></div>'
            f'<div class="vitals-item"><span class="lbl">Buf</span><span class="dot dot-{_v_buf_dot}"></span><strong>{_v_buf}</strong></div>'
            f'<div class="vitals-item"><span class="lbl">Nodes</span><strong>{_v_nodes}</strong></div>'
            f'<button class="ports-chip" id="ports-chip" onclick="togglePorts()" aria-expanded="false">'
            f'<span>{_n_ports} ports</span><span class="caret">▸</span></button>'
            if _ns_ok else
            '<div class="vitals-item"><span class="dot dot-red"></span><span>Node unreachable</span></div>'
        ) + _modem_vitals +
          '</div>'
          '<div class="action-right">'
            f'<span class="status-chip {_active_class}" title="{_active_tooltip_attr}">'
            f'<span class="dot dot-{_active_dot}"></span>{_active_label}</span>'
            f'{_lists_pill}'
            f'{_notify_health_chip}'
            f'{_stack_ctl}'
            f'{_alerts_pause_chip}'
          '</div>'
        '</div>'
        f'<div class="ports-expanded" id="ports-expanded">'
          f'<div class="ports-expanded-inner">{_port_chips_inner}</div>'
        f'</div>'
    )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{HOME_CALL}-8 BBS Dashboard</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA2NCA2NCI+PHJlY3QgeD0iMCIgeT0iMCIgd2lkdGg9IjY0IiBoZWlnaHQ9IjY0IiByeD0iMTIiIGZpbGw9IiMwYjEyMjAiLz48cGF0aCBkPSJNNTMuNCAxNC4wQTI4IDI4IDAgMCAxIDUzLjQgNTAuME0xMC42IDE0LjBBMjggMjggMCAwIDAgMTAuNiA1MC4wIiBmaWxsPSJub25lIiBzdHJva2U9IiMyMmQzZWUiIHN0cm9rZS13aWR0aD0iNSIgc3Ryb2tlLWxpbmVjYXA9InJvdW5kIi8+PHRleHQgeD0iMzIiIHk9IjQ1IiB0ZXh0LWFuY2hvcj0ibWlkZGxlIiBmb250LWZhbWlseT0iQXJpYWwgQmxhY2ssQXJpYWwsSGVsdmV0aWNhLHNhbnMtc2VyaWYiIGZvbnQtd2VpZ2h0PSI5MDAiIGZvbnQtc2l6ZT0iMzgiIGZpbGw9IiMyMmQzZWUiPkQ8L3RleHQ+PC9zdmc+">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600;700&display=swap" rel="stylesheet">
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.css"/>
<script src="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.js"></script>
<style>
/* TODO: refactor 53 hardcoded color rules into :root CSS variables
   (--ok, --warn, --info, --bg, --card, --bdr) to enable single-point
   theme changes. Defer until after current feature work stabilizes. */
*{{box-sizing:border-box;margin:0;padding:0}}
html{{font-size:15px}}
body{{background:#f8fafc;color:#1e293b;font-family:'Inter',sans-serif;line-height:1.5;min-height:100vh}}
body.dark{{background:#0f172a;color:#e2e8f0}}

/* ── layout ── */
.wrap{{max-width:1280px;margin:0 auto;padding:24px 20px}}

/* ── header ── */
.hdr{{display:flex;align-items:flex-start;justify-content:space-between;gap:16px;margin-bottom:24px;flex-wrap:wrap}}
.hdr-icon{{width:44px;height:44px;background:rgba(20,184,166,.1);border:1px solid rgba(20,184,166,.25);border-radius:12px;display:flex;align-items:center;justify-content:center;font-size:22px;flex-shrink:0}}
.hdr-left{{display:flex;align-items:flex-start;gap:12px}}
.hdr-title{{font-size:1.35rem;font-weight:700;color:#0f172a;letter-spacing:-.3px;line-height:1.2}}
body.dark .hdr-title{{color:#f1f5f9}}
.tog{{cursor:pointer;background:#fff;border:1px solid #e2e8f0;border-radius:20px;padding:6px 14px;font-size:.78rem;color:#475569;font-family:inherit;font-weight:500;display:flex;align-items:center;gap:6px;box-shadow:0 1px 2px rgba(0,0,0,.05)}}
body.dark .tog{{background:#1e293b;border-color:#334155;color:#94a3b8}}

/* ── KPI cards ── */
.kpi-row{{display:grid;grid-template-columns:repeat(5,1fr);gap:14px;margin-bottom:24px}}
.kpi{{background:#fff;border:1px solid #e2e8f0;border-radius:14px;padding:20px;box-shadow:0 1px 3px rgba(0,0,0,.06)}}
body.dark .kpi{{background:#1e293b;border-color:#334155}}
.kpi-blue  {{background:rgba(59,130,246,.08) !important;border-color:rgba(59,130,246,.3) !important}}
.kpi-purple{{background:rgba(139,92,246,.08) !important;border-color:rgba(139,92,246,.3) !important}}
.kpi-orange{{background:rgba(249,115,22,.08) !important;border-color:rgba(249,115,22,.3) !important}}
.kpi-teal  {{background:rgba(13,148,136,.08) !important;border-color:rgba(13,148,136,.3) !important}}
.kpi-red   {{background:rgba(239,68,68,.08)  !important;border-color:rgba(239,68,68,.3)  !important}}
.kpi-green {{background:rgba(34,197,94,.08)  !important;border-color:rgba(34,197,94,.3)  !important}}
body.dark .kpi-blue  {{background:rgba(59,130,246,.1) !important;border-color:rgba(59,130,246,.3) !important}}
body.dark .kpi-purple{{background:rgba(139,92,246,.1) !important;border-color:rgba(139,92,246,.3) !important}}
body.dark .kpi-orange{{background:rgba(249,115,22,.1) !important;border-color:rgba(249,115,22,.3) !important}}
body.dark .kpi-teal  {{background:rgba(13,148,136,.1) !important;border-color:rgba(13,148,136,.3) !important}}
body.dark .kpi-red   {{background:rgba(239,68,68,.1)  !important;border-color:rgba(239,68,68,.3)  !important}}
body.dark .kpi-green {{background:rgba(34,197,94,.1)  !important;border-color:rgba(34,197,94,.3)  !important}}
.kpi-label{{font-size:.72rem;font-weight:600;text-transform:uppercase;letter-spacing:.06em;margin-bottom:8px}}
.kpi-blue   .kpi-label{{color:#3b82f6}}.kpi-blue   .kpi-value{{color:#3b82f6}}
.kpi-green  .kpi-label{{color:#22c55e}}.kpi-green  .kpi-value{{color:#22c55e}}
.kpi-orange .kpi-label{{color:#f97316}}.kpi-orange .kpi-value{{color:#f97316}}
.kpi-purple .kpi-label{{color:#8b5cf6}}.kpi-purple .kpi-value{{color:#8b5cf6}}
.kpi-teal   .kpi-label{{color:#0d9488}}.kpi-teal   .kpi-value{{color:#0d9488}}
.kpi-red    .kpi-label{{color:#ef4444}}.kpi-red    .kpi-value{{color:#ef4444}}
.kpi-value{{font-family:'JetBrains Mono',monospace;font-size:2.6rem;font-weight:700;line-height:1}}
.kpi-sub{{font-size:.75rem;color:#94a3b8;margin-top:6px;line-height:1.4}}

/* ── section label ── */
.sl{{font-size:.7rem;font-weight:600;text-transform:uppercase;letter-spacing:.1em;color:#94a3b8;margin-bottom:12px}}

/* ── cards ── */
.card{{background:#fff;border:1px solid #e2e8f0;border-radius:14px;padding:20px;margin-bottom:16px;box-shadow:0 1px 3px rgba(0,0,0,.06)}}
body.dark .card{{background:#1e293b;border-color:#334155}}

/* ── 2-col grid ── */
.g2{{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:16px}}

/* ── tables ── */
table{{width:100%;border-collapse:collapse;font-size:.82rem}}
th{{font-size:.72rem;font-weight:600;text-transform:uppercase;letter-spacing:.05em;color:#94a3b8;border-bottom:1px solid #f1f5f9;padding:6px 10px;text-align:left}}
body.dark th{{border-color:#334155}}
td{{padding:8px 10px;border-bottom:1px solid #f8fafc;vertical-align:middle}}
body.dark td{{border-color:#1e293b}}
tr:last-child td{{border-bottom:none}}
tr:hover td{{background:#f8fafc}}
body.dark tr:hover td{{background:#0f172a}}

/* ── tags ── */
.tag{{display:inline-block;padding:2px 8px;border-radius:6px;font-size:.7rem;font-weight:600;font-family:'JetBrains Mono',monospace}}
.tv{{background:#dcfce7;color:#166534;border:1px solid #bbf7d0}}
.tv2{{background:#ffedd5;color:#9a3412;border:1px solid #fed7aa}}
.tn{{background:#dbeafe;color:#1e40af;border:1px solid #bfdbfe}}
.tw{{background:#f3e8ff;color:#6b21a8;border:1px solid #e9d5ff}}
.ta{{background:#fef9c3;color:#854d0e;border:1px solid #fef08a}}
.tsm{{background:#ccfbf1;color:#115e59;border:1px solid #99f6e4}}
.td2{{background:#ffe4e6;color:#9f1239;border:1px solid #fecdd3}}
.tm{{background:#cffafe;color:#155e75;border:1px solid #a5f3fc}}
.tband{{background:#e2e8f0;color:#334155;border:1px solid #cbd5e1}}
body.dark .tv{{background:rgba(34,197,94,.15);color:#4ade80;border-color:rgba(34,197,94,.3)}}
body.dark .tv2{{background:rgba(249,115,22,.15);color:#fb923c;border-color:rgba(249,115,22,.3)}}
body.dark .tn{{background:rgba(59,130,246,.15);color:#60a5fa;border-color:rgba(59,130,246,.3)}}
body.dark .tw{{background:rgba(139,92,246,.15);color:#a78bfa;border-color:rgba(139,92,246,.3)}}
body.dark .ta{{background:rgba(234,179,8,.15);color:#facc15;border-color:rgba(234,179,8,.3)}}
body.dark .tsm{{background:rgba(20,184,166,.15);color:#2dd4bf;border-color:rgba(20,184,166,.3)}}
body.dark .td2{{background:rgba(244,63,94,.15);color:#fb7185;border-color:rgba(244,63,94,.3)}}
body.dark .tm{{background:rgba(6,182,212,.15);color:#22d3ee;border-color:rgba(6,182,212,.3)}}
body.dark .tband{{background:rgba(148,163,184,.15);color:#cbd5e1;border-color:rgba(148,163,184,.3)}}

/* ── callsign badge ── */
.cs{{display:inline-block;font-family:'JetBrains Mono',monospace;font-size:.75rem;font-weight:600;background:rgba(13,148,136,.1);color:#0d9488;border:1px solid rgba(13,148,136,.2);padding:2px 8px;border-radius:6px}}
body.dark .cs{{background:rgba(45,212,191,.1);color:#2dd4bf;border-color:rgba(45,212,191,.2)}}

/* ── bar charts ── */
.br{{display:flex;align-items:center;gap:10px;margin:7px 0}}
.mode-click{{cursor:pointer;border-radius:6px;padding:2px 4px;margin-left:-4px;margin-right:-4px}}
.mode-click:hover,.mode-click.sel{{background:rgba(139,92,246,.10)}}
#mode-detail{{margin-top:12px;border:1px solid #e2e8f0;border-radius:8px;padding:10px 12px;font-size:.78rem}}
body.dark #mode-detail{{border-color:#334155}}
#mode-detail table{{width:100%;border-collapse:collapse}}
#mode-detail th{{text-align:left;font-size:.68rem;text-transform:uppercase;letter-spacing:.04em;color:#94a3b8;padding:3px 6px;position:sticky;top:0;background:inherit}}
#mode-detail td{{padding:3px 6px;border-top:1px solid rgba(148,163,184,.2);white-space:nowrap}}
#mode-detail .md-scroll{{max-height:340px;overflow:auto;margin-top:6px}}
.bl{{min-width:86px;font-size:.8rem;font-weight:500;color:#475569;flex-shrink:0}}
body.dark .bl{{color:#94a3b8}}
.bc{{min-width:30px;text-align:right;font-size:.8rem;font-weight:700;font-family:'JetBrains Mono',monospace;color:#0f172a;flex-shrink:0}}
body.dark .bc{{color:#f1f5f9}}
.bt{{flex:1;background:#f1f5f9;border-radius:4px;height:10px;overflow:hidden}}
body.dark .bt{{background:#334155}}
.bf{{height:10px;border-radius:4px;transition:width .4s cubic-bezier(.4,0,.2,1)}}

/* ── events ── */
.ev{{border-radius:10px;padding:12px 16px;margin-bottom:10px;font-size:.8rem;line-height:1.55;border-left:3px solid transparent}}
.ev-warn{{background:#fff7ed;border-left-color:#f97316}}
.ev-ok{{background:#f0fdf4;border-left-color:#22c55e}}
.ev-info{{background:#eff6ff;border-left-color:#3b82f6}}
body.dark .ev-warn{{background:rgba(249,115,22,.08);border-left-color:#f97316}}
body.dark .ev-ok{{background:rgba(34,197,94,.08);border-left-color:#22c55e}}
body.dark .ev-info{{background:rgba(59,130,246,.08);border-left-color:#3b82f6}}
.ev-t{{font-weight:600;margin-bottom:3px;color:#0f172a}}
.ev-warn .ev-t{{color:#c2410c}}
.ev-ok  .ev-t{{color:#15803d}}
.ev-info .ev-t{{color:#1d4ed8}}
body.dark .ev-t{{color:#f1f5f9}}
body.dark .ev-warn .ev-t{{color:#fb923c}}
body.dark .ev-ok  .ev-t{{color:#4ade80}}
body.dark .ev-info .ev-t{{color:#60a5fa}}
.ev-b{{color:#64748b;font-size:.78rem}}
body.dark .ev-b{{color:#94a3b8}}

/* ── map ── */
.map-wrap{{background:#fff;border:1px solid #e2e8f0;border-radius:14px;overflow:hidden;margin-bottom:16px;box-shadow:0 1px 3px rgba(0,0,0,.06)}}
body.dark .map-wrap{{background:#1e293b;border-color:#334155}}
.map-tb{{display:flex;align-items:center;gap:8px;padding:12px 16px;border-bottom:1px solid #f1f5f9;flex-wrap:wrap}}
body.dark .map-tb{{border-color:#334155}}
.map-tb .sl{{margin:0;flex:1}}
.live-ind{{font-size:.75rem;color:#94a3b8;white-space:nowrap;max-width:40ch;overflow:hidden;text-overflow:ellipsis}}
.live-ind.on{{color:#22c55e;font-weight:600}}
.live-ind.err{{color:#f59e0b}}
.live-link{{animation:live-flow 1s linear infinite}}
@keyframes live-flow{{from{{stroke-dashoffset:18}}to{{stroke-dashoffset:0}}}}
.live-ring{{transform-box:fill-box;transform-origin:center;animation:live-pulse 1.6s ease-out infinite}}
@keyframes live-pulse{{0%{{transform:scale(.6);opacity:1}}100%{{transform:scale(2.2);opacity:0}}}}
@media (prefers-reduced-motion:reduce){{.live-link{{animation-duration:2.5s}}.live-ring{{animation:none}}}}
.fb{{cursor:pointer;padding:5px 14px;border-radius:20px;border:1px solid #e2e8f0;background:#f8fafc;color:#475569;font-family:inherit;font-size:.75rem;font-weight:600;transition:all .15s}}
.fb:hover{{border-color:#cbd5e1}}
body.dark .fb{{background:#334155;border-color:#475569;color:#94a3b8}}
.fa   {{background:#3b82f6;border-color:#3b82f6;color:#fff}}
.fb2  {{background:#3b82f6;border-color:#3b82f6;color:#fff}}
.fb-guest{{background:#3b82f6;border-color:#3b82f6;color:#fff}}
.fb-part {{background:#f97316;border-color:#f97316;color:#fff}}
.fb-gw   {{background:#8b5cf6;border-color:#8b5cf6;color:#fff}}
#map{{height:360px;width:100%}}
.map-wrap.expanded{{position:fixed;top:0;left:0;right:0;bottom:0;z-index:9998;margin:0;border-radius:0;display:flex;flex-direction:column}}
.map-wrap.expanded #map{{flex:1;height:auto}}
.map-wrap.expanded .map-tb,.map-wrap.expanded .map-leg{{flex-shrink:0}}
.map-leg{{display:flex;gap:16px;padding:10px 16px;border-top:1px solid #f1f5f9;flex-wrap:wrap;background:#f8fafc}}
body.dark .map-leg{{background:#0f172a;border-color:#334155}}
.li{{display:flex;align-items:center;gap:6px;font-size:.74rem;color:#64748b}}
body.dark .li{{color:#94a3b8}}
.ld{{width:11px;height:11px;border-radius:50%;flex-shrink:0}}

/* ── refresh notice ── */
.df-wrap{{display:flex;align-items:center;gap:8px;margin-bottom:20px;flex-wrap:wrap}}
.df-label{{font-size:.75rem;font-weight:600;color:#64748b;text-transform:uppercase;letter-spacing:.05em;margin-right:4px}}
body.dark .df-label{{color:#94a3b8}}
.df-sel{{font-family:'Inter',sans-serif;font-size:.82rem;font-weight:500;color:#1e293b;background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:6px 12px;cursor:pointer;box-shadow:0 1px 2px rgba(0,0,0,.05)}}
body.dark .df-sel{{background:#1e293b;border-color:#334155;color:#e2e8f0}}
.df-custom{{display:none;align-items:center;gap:6px}}
.df-custom.show{{display:flex}}
.df-inp{{font-family:'Inter',sans-serif;font-size:.82rem;color:#1e293b;background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:5px 10px;box-shadow:0 1px 2px rgba(0,0,0,.05)}}
body.dark .df-inp{{background:#1e293b;border-color:#334155;color:#e2e8f0}}
.df-sep{{color:#94a3b8;font-size:.8rem}}
.df-apply{{font-family:'Inter',sans-serif;font-size:.78rem;font-weight:600;color:#fff;background:#0d9488;border:none;border-radius:8px;padding:6px 14px;cursor:pointer}}
.df-range{{font-size:.75rem;color:#94a3b8;margin-left:8px}}
.df-sel{{width:auto !important}}

/* -- consolidated header (Row 1 chips, Row 2 action bar) -- */
.hdr{{align-items:center}}
.hdr-right{{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-left:auto}}
.hdr-title-sub{{color:#64748b;font-weight:500}}
body.dark .hdr-title-sub{{color:#94a3b8}}
.info-icon{{display:inline-block;margin-left:6px;color:#94a3b8;cursor:help;font-size:.85em;vertical-align:middle;line-height:1}}
.info-icon:hover{{color:#0d9488}}
.info-icon.warn{{color:#ef4444}}
.info-icon.warn:hover{{color:#dc2626}}
.chip{{display:inline-flex;align-items:center;gap:5px;padding:3px 10px;border-radius:999px;background:#f1f5f9;border:1px solid #e2e8f0;font-family:'JetBrains Mono',monospace;font-size:.72rem;font-weight:600;color:#475569;white-space:nowrap}}
body.dark .chip{{background:#1e293b;border-color:#334155;color:#cbd5e1}}

.action-bar{{display:flex;align-items:center;gap:10px;flex-wrap:wrap;padding:8px 12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;margin-bottom:14px;font-size:.8rem}}
body.dark .action-bar{{background:#1e293b;border-color:#334155}}
.action-left{{display:flex;align-items:center;gap:8px;flex-wrap:wrap}}
.action-right{{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-left:auto}}

/* Split button: main action + dropdown caret */
.split-btn{{position:relative;display:inline-flex;align-items:stretch}}
.split-main{{font-family:'Inter',sans-serif;font-size:.82rem;font-weight:600;color:#fff;background:#0d9488;border:none;border-radius:8px 0 0 8px;padding:6px 14px;cursor:pointer;white-space:nowrap}}
.split-main:hover{{background:#0f766e}}
.split-caret{{font-family:'Inter',sans-serif;font-size:.78rem;color:#fff;background:#0d9488;border:none;border-left:1px solid rgba(255,255,255,.25);border-radius:0 8px 8px 0;padding:6px 9px;cursor:pointer}}
.split-caret:hover{{background:#0f766e}}
.split-menu{{display:none;position:absolute;top:100%;left:0;margin-top:4px;min-width:240px;background:#fff;border:1px solid #e2e8f0;border-radius:10px;box-shadow:0 4px 12px rgba(0,0,0,.12);z-index:200;padding:4px;overflow:hidden}}
body.dark .split-menu{{background:#1e293b;border-color:#334155}}
.split-menu.show{{display:block}}
/* Stack menu lives at the right end of the action bar - open leftwards */
.stack-menu{{left:auto;right:0;min-width:260px}}
.split-menu-item{{padding:8px 12px;border-radius:6px;cursor:pointer}}
.split-menu-item:hover{{background:#f1f5f9}}
body.dark .split-menu-item:hover{{background:#334155}}
.split-menu-label{{font-size:.85rem;font-weight:600;color:#1e293b}}
body.dark .split-menu-label{{color:#e2e8f0}}
.split-menu-sub{{font-size:.72rem;color:#64748b;margin-top:2px}}
body.dark .split-menu-sub{{color:#94a3b8}}

/* Vitals strip (online / uptime / buffers / nodes / ports-chip) */
.vitals{{display:flex;align-items:center;gap:14px;flex-wrap:wrap}}
.vitals-item{{display:inline-flex;align-items:center;gap:5px;font-size:.8rem;color:#475569;white-space:nowrap}}
body.dark .vitals-item{{color:#cbd5e1}}
.vitals-item .lbl{{color:#94a3b8;font-size:.72rem;font-weight:600;text-transform:uppercase;letter-spacing:.04em}}
.vitals-item strong{{font-family:'JetBrains Mono',monospace;font-weight:600;color:#1e293b}}
body.dark .vitals-item strong{{color:#e2e8f0}}
.dot{{display:inline-block;width:8px;height:8px;border-radius:50%}}
.dot-green{{background:#22c55e}}
.dot-amber{{background:#f59e0b}}
.dot-red{{background:#ef4444}}
.dot-gray{{background:#94a3b8}}

/* Ports collapse/expand */
.ports-chip{{display:inline-flex;align-items:center;gap:4px;padding:6px 12px;min-height:28px;border-radius:999px;background:#f1f5f9;border:1px solid #e2e8f0;font-size:.72rem;font-weight:600;color:#475569;cursor:pointer;font-family:inherit}}
.ports-chip:hover{{background:#e2e8f0}}
body.dark .ports-chip{{background:#1e293b;border-color:#334155;color:#cbd5e1}}
body.dark .ports-chip:hover{{background:#334155}}
.ports-chip .caret{{transition:transform .15s ease-out}}
.ports-chip[aria-expanded="true"] .caret{{transform:rotate(90deg)}}
.ports-expanded{{max-height:0;overflow:hidden;transition:max-height .15s ease-out;margin-bottom:0}}
.ports-expanded.show{{max-height:200px;margin-bottom:14px}}
.ports-expanded-inner{{display:flex;flex-wrap:wrap;gap:6px;padding:10px 12px;background:#fff;border:1px solid #e2e8f0;border-radius:10px}}
body.dark .ports-expanded-inner{{background:#1e293b;border-color:#334155}}

/* Status chips on the right (active stations, lists pill) */
.status-chip{{display:inline-flex;align-items:center;gap:6px;padding:3px 10px;border-radius:999px;font-size:.75rem;font-weight:600;border:1px solid;white-space:nowrap}}
.status-chip.on{{background:rgba(34,197,94,.12);color:#22c55e;border-color:rgba(34,197,94,.35)}}
.status-chip.off{{background:#f1f5f9;color:#64748b;border-color:#e2e8f0}}
body.dark .status-chip.off{{background:#1e293b;color:#94a3b8;border-color:#334155}}


/* ── sortable table headers ── */
th.sort{{cursor:pointer;user-select:none;white-space:nowrap;transition:color .15s}}
th.sort:hover{{color:#0d9488}}
body.dark th.sort:hover{{color:#2dd4bf}}
th.sort::after{{content:' ⇅';opacity:.3;font-size:.75em}}
th.sort.asc::after{{content:' ↑';opacity:1;color:#0d9488}}
th.sort.desc::after{{content:' ↓';opacity:1;color:#0d9488}}
body.dark th.sort.asc::after,body.dark th.sort.desc::after{{color:#2dd4bf}}

.ft{{text-align:center;color:#94a3b8;font-size:.72rem;padding:14px 0 4px;border-top:1px solid #e2e8f0;margin-top:8px}}
body.dark .ft{{border-color:#334155}}
body.dark #wlc-modal>div,body.dark #em-modal>div,body.dark #settings-modal>div{{background:#1e293b;color:#e2e8f0}}
#settings-modal label{{font-size:.82rem;color:#475569}}
body.dark #settings-modal label{{color:#94a3b8}}
#settings-modal input{{padding:6px 10px;border:1.5px solid #e2e8f0;border-radius:6px;font-size:.85rem;font-family:inherit;outline:none;box-sizing:border-box;width:100%}}
#settings-modal input:focus{{border-color:#8b5cf6}}
body.dark #settings-modal input{{background:#0f172a;border-color:#334155;color:#e2e8f0}}
body.dark #wlc-text,body.dark #em-input{{background:#0f172a;border-color:#334155;color:#e2e8f0}}

/* ── responsive ── */
@media(max-width:1200px){{.kpi-row{{grid-template-columns:repeat(3,1fr)}}}}
@media(max-width:900px){{.kpi-row{{grid-template-columns:1fr 1fr}}.g2{{grid-template-columns:1fr}}}}
@media(max-width:500px){{.kpi-row{{grid-template-columns:1fr}}}}
</style>
<!-- HAM-DESIGN:BEGIN (generated by Ham-Design/tools/sync.py - do not edit by hand) -->
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600;700&family=Space+Grotesk:wght@400;500;600;700&display=swap" rel="stylesheet">
<script>
/* Ham-Design bridge for apps that flip  body.dark  themselves (the BPQ dashboard): mirrors it onto
   body.ham-dark / body.ham-light so the shared tokens follow the app's own theme button. */
(function () {{
  function sync() {{
    var b = document.body, d = b.classList.contains("dark");
    if (b.classList.contains("ham-dark") !== d) b.classList.toggle("ham-dark", d);
    if (b.classList.contains("ham-light") === d) b.classList.toggle("ham-light", !d);
  }}
  document.addEventListener("DOMContentLoaded", function () {{
    sync();
    new MutationObserver(sync).observe(document.body, {{ attributes: true, attributeFilter: ["class"] }});
  }});
}})();
</script>
<style>
/* ham-tokens.css */
/* Ham-Design tokens -- the N4SFL look.
   Dark theme: identical in BPQ-Console (5998) and the SFLDIGI site.
   Light theme: taken from the SFLDIGI site (Jason's preferred light look: normal text
   weight, softer borders). BPQ-Console's own light theme is slightly different and bolder;
   it is expected to be switched over to these values.
   Dark is the default; light is  <html data-theme="light">  (class "light" also works).
   Apps that cannot touch <html> (BPQ webmail) put class "ham-dark" / "ham-light" on <body>.

   Color meaning is FIXED across every app:
     green  (--signal) = packet / BPQ / online / TX
     cyan   (--cyan)   = VHF / links / info / RX / accent
     amber  (--amber)  = Winlink / HF / warnings
     rose   (--rose)   = MeshCore / LoRa / errors / down
   Edit values HERE only, then run  py -3 tools\sync.py  to push to every app. */

/* shared by both themes: shape, type, and shortcut names */
:root, .ham-dark, .ham-light {{
  --radius: 0.375rem;
  --sans: "Space Grotesk", ui-sans-serif, system-ui, "Segoe UI", sans-serif;
  --mono: "IBM Plex Mono", ui-monospace, Consolas, Menlo, monospace;
  --w: 400;                                              /* body text weight, both themes */
  --text: var(--foreground); --muted: var(--muted-foreground); --line: var(--border);
  --ok: var(--signal); --warn: var(--amber); --err: var(--rose); --info: var(--cyan);
  --rx: var(--cyan); --tx: var(--signal); --accent: var(--cyan); --bar: var(--secondary);
}}

/* DARK (default) */
:root, .ham-dark {{
  color-scheme: dark;

  /* surfaces */
  --background: oklch(0.15 0.035 262);
  --foreground: oklch(0.92 0.02 250);
  --card: oklch(0.195 0.035 262);
  --secondary: oklch(0.32 0.045 262);
  --muted-foreground: oklch(0.72 0.03 255);
  --border: oklch(0.31 0.045 262);
  --lcd: oklch(0.14 0.03 240);            /* log wells, inset areas, tiles */
  --lcd-text: oklch(0.86 0.025 250);
  --header-surface: oklch(0.24 0.05 256);
  --table-row: oklch(0.22 0.035 262);
  --idle: oklch(0.52 0.03 255);

  /* meaning colors */
  --signal: oklch(0.86 0.22 145);
  --amber: oklch(0.85 0.15 90);
  --cyan: oklch(0.78 0.13 220);
  --rose: oklch(0.71 0.18 10);

  /* page + effects */
  --gradient-page: linear-gradient(180deg, oklch(0.18 0.035 262), oklch(0.12 0.035 262));
  --shadow-card: inset 0 1px 0 oklch(1 0 0 / 0.04);
  --shadow-pop: 0 0.5rem 1.75rem rgba(0, 0, 0, .5);
  --scrim: rgba(5, 10, 20, .6);
  --pill-b: 45%; --pill-up-bg: 0%; --pill-live-bg: 8%;   /* pill border / tint strength */
  --map-filter: sepia(1) hue-rotate(172deg) saturate(1.7) brightness(.9);   /* tints Esri gray map tiles navy */
}}

/* LIGHT (SFLDIGI values) */
:root[data-theme="light"], :root.light, .ham-light {{
  color-scheme: light;
  --background: oklch(0.96 0.012 262);
  --foreground: oklch(0.28 0.045 262);
  --card: oklch(0.985 0.008 262);
  --secondary: oklch(0.9 0.02 262);
  --muted-foreground: oklch(0.52 0.03 255);
  --border: oklch(0.87 0.02 262);
  --lcd: oklch(0.945 0.015 250);
  --lcd-text: oklch(0.32 0.04 255);
  --header-surface: oklch(0.94 0.018 256);
  --table-row: oklch(0.955 0.012 262);
  --idle: oklch(0.62 0.03 255);

  --signal: oklch(0.62 0.17 145);
  --amber: oklch(0.62 0.13 80);
  --cyan: oklch(0.58 0.11 220);
  --rose: oklch(0.56 0.16 10);

  --gradient-page: linear-gradient(180deg, oklch(0.97 0.012 262), oklch(0.94 0.012 262));
  --shadow-card: 0 1px 2px oklch(0.28 0.045 262 / 0.12);
  --shadow-pop: 0 0.5rem 1.75rem rgba(30, 40, 70, .18);
  --scrim: rgba(30, 40, 70, .35);
  --pill-b: 55%; --pill-up-bg: 7%; --pill-live-bg: 10%;
  --map-filter: sepia(.45) hue-rotate(176deg) saturate(1.15) brightness(1.02);
}}
</style>
<style>
/* ham-components.css */
/* Ham-Design components. Every class is prefixed "ham-" so this file can be dropped into an
   app that already has its own CSS without collisions. Needs ham-tokens.css.
   Apps that only want the colors + fonts can skip this file and use an adapter instead. */

.ham-page {{
  margin: 0; background-color: var(--background); background-image: var(--gradient-page);
  background-attachment: fixed; color: var(--foreground);
  font: var(--w) 0.875rem/1.5 var(--sans); -webkit-font-smoothing: antialiased;
  font-variant-numeric: tabular-nums; min-height: 100vh;
}}
.ham-page *, .ham-page *::before, .ham-page *::after {{ box-sizing: border-box; }}
.ham-mono {{ font-family: var(--mono); }}

/* header bar: title left, controls right */
.ham-header {{ display: flex; align-items: center; gap: 1rem; flex-wrap: wrap;
  border-bottom: 1px solid var(--border); padding-bottom: 0.75rem; margin-bottom: 0.875rem; }}
.ham-title {{ font: 700 1.25rem/1 var(--sans); margin: 0; }}
.ham-title small {{ font-weight: 500; color: var(--muted-foreground); font-size: .75rem; margin-left: 0.5rem; }}
.ham-title small::before {{ content: "/ "; }}
.ham-spacer {{ margin-left: auto; }}

/* PAGE HEADER (Jason's standard): icon tile on the left, big bold title, small sub text UNDER the
   title; title + sub together are as tall as the icon. Optional round (i) info button after them.
   <div class="ham-pagehead"><span class="ham-pagehead-icon">&#128225;</span>
     <div class="ham-pagehead-text"><h1 class="ham-pagehead-title">N4SFL-8 BBS &amp; Winlink Gateway</h1>
     <p class="ham-pagehead-sub">Log Analysis</p></div><button class="ham-info" title="About">i</button></div>
   Add class "sm" for dense toolbars (2rem icon, smaller title). */
.ham-pagehead {{ display: flex; align-items: center; gap: 0.75rem; min-width: 0; }}
.ham-pagehead-icon {{ flex: none; width: 2.75rem; height: 2.75rem; display: grid; place-items: center;
  font-size: 1.4rem; line-height: 1; border-radius: 0.75rem; color: var(--cyan);
  background: color-mix(in oklab, var(--cyan) 12%, transparent);
  border: 1px solid color-mix(in oklab, var(--cyan) 30%, transparent); }}
.ham-pagehead-icon svg {{ width: 1.5rem; height: 1.5rem; fill: none; stroke: currentColor; stroke-width: 1.6; stroke-linecap: round; stroke-linejoin: round; }}
.ham-pagehead-text {{ display: flex; flex-direction: column; justify-content: center; min-width: 0; height: 2.75rem; }}
.ham-pagehead-title {{ margin: 0; font: 700 1.35rem/1.15 var(--sans); letter-spacing: 0;
  color: var(--foreground); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.ham-pagehead-sub {{ margin: 0.1rem 0 0; font: 400 0.72rem/1.2 var(--sans); color: var(--muted-foreground);
  white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.ham-info {{ flex: none; width: 1.15rem; height: 1.15rem; border-radius: 50%; display: grid; place-items: center;
  border: 1px solid var(--muted-foreground); background: transparent; color: var(--muted-foreground);
  font: italic 600 0.65rem/1 var(--mono); cursor: pointer; padding: 0; }}
.ham-info:hover {{ color: var(--cyan); border-color: var(--cyan); }}
.ham-pagehead.sm {{ gap: 0.55rem; }}
.ham-pagehead.sm .ham-pagehead-icon {{ width: 2rem; height: 2rem; font-size: 1.05rem; border-radius: 0.55rem; }}
.ham-pagehead.sm .ham-pagehead-icon svg {{ width: 1.15rem; height: 1.15rem; }}
.ham-pagehead.sm .ham-pagehead-text {{ height: 2rem; }}
.ham-pagehead.sm .ham-pagehead-title {{ font-size: 0.98rem; line-height: 1.1; }}
.ham-pagehead.sm .ham-pagehead-sub {{ font-size: 0.62rem; margin-top: 0.05rem; }}

/* section label with a rule after it */
.ham-section {{ font: 600 .65rem/1.2 var(--sans); color: var(--muted-foreground); text-transform: uppercase;
  margin: 0.875rem 0 0.5rem; display: flex; align-items: center; }}
.ham-section::after {{ content: ""; height: 1px; flex: 1; background: var(--border); margin-left: 0.5rem; }}

/* panel: card + header strip. Header style = the SFLDIGI site (Jason's standard):
   2px cyan top edge, flat header surface, cyan square marker, UPPERCASE title,
   mono UPPERCASE label on the right.
   <section class="ham-panel"><header class="ham-panel-head"><h2 class="ham-panel-title">N4SFL / Network</h2>
   <span class="ham-panel-right">VHF - HF</span></header><div class="ham-panel-body">...</div></section> */
.ham-panel {{ position: relative; border: 1px solid var(--border); border-radius: var(--radius);
  background: var(--card); box-shadow: var(--shadow-card); overflow: hidden; min-width: 0; }}
.ham-panel-head {{ display: flex; align-items: center; justify-content: space-between; gap: 0.5rem;
  padding: 0.7rem 1rem; border-bottom: 1px solid var(--border);
  border-top: 2px solid color-mix(in oklch, var(--cyan) 55%, transparent); background: var(--header-surface); }}
.ham-panel-title {{ font-size: 0.7rem; font-weight: 600; text-transform: uppercase; display: flex;
  align-items: center; gap: 0.4rem; margin: 0; font-family: var(--sans); color: var(--foreground); }}
.ham-panel-title::before {{ content: ""; width: 0.4rem; height: 0.4rem; background: var(--cyan); border-radius: 1px; flex: none; }}
.ham-panel-right {{ font-family: var(--mono); font-size: 0.65rem; color: var(--muted-foreground); text-transform: uppercase; }}
.ham-panel-body {{ padding: 1rem; display: grid; gap: 0.75rem; }}
.ham-panel-body.flush {{ padding: 0; gap: 0; }}
.ham-panel.is-up   {{ border-color: var(--signal); }}
.ham-panel.is-warn {{ border-color: color-mix(in oklab, var(--amber) 60%, var(--border)); }}
.ham-panel.is-down {{ border-color: color-mix(in oklab, var(--rose) 60%, var(--border)); }}
.ham-grid {{ display: grid; gap: 0.75rem; grid-template-columns: repeat(auto-fit, minmax(16.25rem, 1fr)); }}

/* status pill: .ham-badge  +  up | live | warn | down | rx | tx */
.ham-badge {{ display: inline-flex; align-items: center; gap: 0.3125rem; border: 1px solid var(--border);
  border-radius: 62.4375rem; padding: 1px 0.5rem; font: 400 .6rem/1.5 var(--mono);
  color: var(--muted-foreground); background: transparent; white-space: nowrap; }}
.ham-badge.up, .ham-badge.live, .ham-badge.tx {{ color: var(--signal); }}
.ham-badge.warn {{ color: var(--amber); }}
.ham-badge.down {{ color: var(--rose); }}
.ham-badge.rx {{ color: var(--cyan); }}
.ham-badge.up   {{ border-color: color-mix(in oklab, var(--signal) var(--pill-b), var(--border));
                  background: color-mix(in oklab, var(--signal) var(--pill-up-bg), transparent); }}
.ham-badge.live, .ham-badge.tx {{ border-color: color-mix(in oklab, var(--signal) var(--pill-b), var(--border));
                  background: color-mix(in oklab, var(--signal) var(--pill-live-bg), transparent); }}
.ham-badge.warn {{ border-color: color-mix(in oklab, var(--amber) var(--pill-b), var(--border));
                  background: color-mix(in oklab, var(--amber) var(--pill-live-bg), transparent); }}
.ham-badge.down {{ border-color: color-mix(in oklab, var(--rose) var(--pill-b), var(--border));
                  background: color-mix(in oklab, var(--rose) var(--pill-live-bg), transparent); }}
.ham-badge.rx   {{ border-color: color-mix(in oklab, var(--cyan) var(--pill-b), var(--border));
                  background: color-mix(in oklab, var(--cyan) var(--pill-live-bg), transparent); }}
.ham-badge.live::before {{ content: ""; width: 0.375rem; height: 0.375rem; border-radius: 62.4375rem; background: var(--signal); }}

/* buttons */
.ham-btn {{ border: 1px solid var(--border); border-radius: var(--radius);
  background: color-mix(in oklab, var(--secondary) 70%, transparent); color: var(--foreground);
  font: 500 .7rem var(--sans); padding: 0.3125rem 0.625rem; cursor: pointer; }}
.ham-btn:hover {{ border-color: var(--cyan); }}
.ham-btn.primary {{ border-color: var(--cyan); color: var(--cyan); background: transparent; }}

/* inputs */
.ham-input {{ background: var(--lcd); color: var(--lcd-text); border: 1px solid var(--border);
  border-radius: var(--radius); padding: 0.3125rem 0.5rem; font: .75rem var(--mono); }}
.ham-input:focus {{ outline: none; border-color: var(--cyan); }}

/* log well (monospace inset) */
.ham-feed {{ min-height: 8rem; overflow: auto; font: .72rem/1.5 var(--mono); padding: 0.375rem 0.5rem;
  background: var(--lcd); color: var(--lcd-text); border: 1px solid var(--border);
  border-radius: calc(var(--radius) - 0.125rem); }}
.ham-feed .t {{ margin-right: 0.5rem; color: var(--muted-foreground); }}
.ham-feed .warn, .ham-feed .err {{ color: var(--amber); }}
.ham-feed .cs {{ color: var(--cyan); font-weight: 600; }}
.ham-feed .cs2 {{ color: var(--signal); font-weight: 600; }}

/* key / value row and big frequency readout */
.ham-kv {{ display: flex; justify-content: space-between; align-items: baseline; font-size: .65rem; color: var(--muted-foreground); gap: 0.625rem; }}
.ham-kv b {{ font: 700 .7rem var(--mono); color: var(--foreground); text-align: right; white-space: nowrap; }}
.ham-kv b.callsign {{ color: var(--cyan); }}
.ham-readout {{ font: 600 1.4rem/1.1 var(--mono); color: var(--cyan); }}

/* tables: UPPERCASE mono headers, striped rows */
.ham-table {{ width: 100%; border-collapse: collapse; font: .62rem var(--mono); text-align: left; }}
.ham-table th {{ color: var(--muted-foreground); font: 500 .58rem var(--mono); text-transform: uppercase; padding: 0.3125rem 0.5rem; white-space: nowrap; }}
.ham-table td {{ padding: 0.3125rem 0.5rem; border-top: 1px solid var(--border); color: var(--lcd-text); }}
.ham-table tbody tr:nth-child(even) {{ background: var(--table-row); }}
.ham-table tr.bad td {{ color: var(--rose); font-weight: 600; }}

/* toast + modal */
.ham-toast {{ position: fixed; right: 0.875rem; bottom: 0.875rem; background: var(--card); border: 1px solid var(--border);
  border-radius: var(--radius); padding: 0.5rem 0.75rem; font-size: .8rem; box-shadow: var(--shadow-pop); max-width: 26rem; }}
.ham-scrim {{ position: fixed; inset: 0; z-index: 50; background: var(--scrim); display: flex; align-items: center; justify-content: center; }}
.ham-modal {{ background: var(--card); border: 1px solid var(--signal); border-radius: var(--radius);
  box-shadow: var(--shadow-pop); overflow: hidden; max-width: 94vw; max-height: 90vh; }}
</style>
<style>
/* ham-leaflet.css */
/* Ham-Design: Leaflet maps in the N4SFL look. Needs ham-tokens.css. The Esri gray tiles are tinted
   navy (dark) / pale blue (light) by --map-filter; controls, popups and attribution use the tokens. */
.leaflet-container {{ background: var(--lcd); font-family: var(--sans); color: var(--foreground); }}
.leaflet-tile-pane, .leaflet-shadow-pane {{ filter: var(--map-filter); }}
.leaflet-bar {{ border: 1px solid var(--border) !important; box-shadow: var(--shadow-card) !important; border-radius: var(--radius) !important; overflow: hidden; }}
.leaflet-bar a, .leaflet-bar a:hover {{ background-color: var(--card); color: var(--foreground); border-bottom-color: var(--border); }}
.leaflet-bar a:hover {{ background-color: var(--secondary); color: var(--cyan); }}
.leaflet-bar a.leaflet-disabled {{ background-color: var(--card); color: var(--idle); }}
.leaflet-popup-content-wrapper, .leaflet-popup-tip {{ background: var(--card); color: var(--foreground); border: 1px solid var(--border); box-shadow: var(--shadow-pop); }}
.leaflet-popup-content-wrapper {{ border-radius: var(--radius); }}
.leaflet-popup-content {{ font-family: var(--sans); }}
.leaflet-container a.leaflet-popup-close-button {{ color: var(--muted-foreground); }}
.leaflet-container a {{ color: var(--cyan); }}
.leaflet-control-attribution {{ background: color-mix(in oklab, var(--card) 80%, transparent) !important; color: var(--muted-foreground) !important; font-family: var(--mono); font-size: .6rem; }}
.leaflet-tooltip {{ background: var(--card); color: var(--foreground); border: 1px solid var(--border); box-shadow: var(--shadow-card); font-family: var(--mono); }}
</style>
<!-- HAM-DESIGN:END -->
</head>
<body>
<div class="wrap">

<div class="hdr">
  <div class="hdr-left">
    <div class="ham-pagehead"><span class="ham-pagehead-icon"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8 21 12 8l4 13"/><path d="M9.4 16.5h5.2M10.7 12.6h2.6M6 21h12"/><circle cx="12" cy="6.6" r="1.1"/><path d="M8.6 4.6a4.6 4.6 0 0 0 0 4M5.8 2.8a8 8 0 0 0 0 7.6M15.4 4.6a4.6 4.6 0 0 1 0 4M18.2 2.8a8 8 0 0 1 0 7.6"/></svg></span>
      <div class="ham-pagehead-text"><h1 class="ham-pagehead-title">{HOME_CALL}-8</h1><p class="ham-pagehead-sub">BPQ Dashboard</p></div>
      <span class="info-icon" id="info-icon" title="{_info_tooltip}">&#9432;</span>
    </div>
  </div>
  <div class="hdr-right">
    {_chips_html}
    <button class="tog" onclick="openSettings()">⚙ Settings</button>
    <button class="tog" onclick="toggleTheme()"><span id="ti">🌙</span><span id="tl">Dark mode</span></button>
  </div>
</div>

{_action_bar}

<div class="kpi-row"{_kpi_dim_attrs}>
  <div class="kpi kpi-green">
    <div class="kpi-label">New Messages Received</div>
    <div style="display:flex;justify-content:center;gap:18px;margin:4px 0 2px">
      <div style="text-align:center">
        <div style="font-size:.75rem;font-weight:700;color:#8b949e;letter-spacing:.05em">P</div>
        <div class="kpi-value" id="kv-msg-p" style="font-size:2rem">{s.msg_personal}</div>
      </div>
      <div style="text-align:center">
        <div style="font-size:.75rem;font-weight:700;color:#8b949e;letter-spacing:.05em">B</div>
        <div class="kpi-value" id="kv-msg-b" style="font-size:2rem">{s.msg_bulletin}</div>
      </div>
      <div style="text-align:center">
        <div style="font-size:.75rem;font-weight:700;color:#8b949e;letter-spacing:.05em">T</div>
        <div class="kpi-value" id="kv-msg-t" style="font-size:2rem">{s.msg_nts}</div>
      </div>
    </div>
    <div class="kpi-sub">Personal · Bulletins · NTS Traffic</div>
  </div>
  <div class="kpi kpi-blue">
    <div class="kpi-label">Guest Users</div>
    <div class="kpi-value" id="kv-bbs" data-total="{n_bbs_callers}">{n_bbs_callers}</div>
    <div class="kpi-sub">Humans using your node &amp; BBS</div>
  </div>
  <div class="kpi kpi-orange">
    <div class="kpi-label">Partner Users</div>
    <div class="kpi-value" id="kv-fwd" data-total="{n_inbound_forwarders}">{n_inbound_forwarders}</div>
    <div class="kpi-sub">Peer nodes &amp; BBSs exchanging mail with you</div>
  </div>
  <div class="kpi kpi-purple">
    <div class="kpi-label">Winlink Gateway Users</div>
    <div class="kpi-value" id="kv-gw" data-total="{n_gw_users}">{n_gw_users}</div>
    <div class="kpi-sub">Stations using {HOME_CALL}-10 as RMS</div>
  </div>
  <div class="kpi {'kpi-red' if n_crashes else 'kpi-green'}" id="kpi-crashes-card">
    <div class="kpi-label">Crashes / Restarts</div>
    <div class="kpi-value" id="kv-crashes">{n_crashes}</div>
    <div class="kpi-sub" id="kv-crashes-sub">{"MiniDump present \u2014 review" if n_crashes else "No crashes detected"}</div>
  </div>
</div>

{_banner_html}
{_stale_footer}

{_modem_banner}

<div class="map-wrap">
  <div class="map-tb">
    <span class="sl">Station map</span>
    <button class="fb fa"        id="ba" onclick="setF('all')">All stations</button>
    <button class="fb"           id="bb" onclick="setF('guest')">Guest</button>
    <button class="fb"           id="bc" onclick="setF('partner')">Partner</button>
    <button class="fb"           id="bd" onclick="setF('gw')">Gateway</button>
    <span id="live-ind" class="live-ind" title="Stations connected to {HOME_CALL} right now (BPQ32 Users page, checked every 5 s)"></span>
    <button class="fb"           id="map-exp-btn" onclick="toggleMapExpand()" style="margin-left:auto">&#x26F6; Expand</button>
  </div>
  <div id="map"></div>
  <div class="map-leg">
    <div class="li"><div class="ld" style="background:#e05a00;border:2px solid #ff9f43"></div>Home ({HOME_CALL}-8)</div>
    <div class="li"><div class="ld" style="background:#3b82f6;border:2px solid #93c5fd"></div>Guest User</div>
    <div class="li"><div class="ld" style="background:#f97316;border:2px solid #fed7aa"></div>Partner User</div>
    <div class="li"><div class="ld" style="background:#8b5cf6;border:2px solid #c4b5fd"></div>Winlink Gateway User</div>
    <div class="li"><div class="ld" style="background:#64748b;border:2px solid #cbd5e1"></div>Multiple roles</div>
    <div class="li"><svg width="22" height="6" style="margin-right:4px"><line x1="0" y1="3" x2="22" y2="3" stroke="#22c55e" stroke-width="2.5" stroke-dasharray="5 4"/></svg>Connected now</div>
    <div class="li" style="margin-left:auto;font-style:italic">Locations via QRZ XML API &middot; click markers for details</div>
  </div>
</div>

<div class="g2">
  <div class="card">
    <div class="sl">Activity by day</div>
    <table>
    <table id="daily-table">
      <tr>
        <th class="sort asc" data-col="0" onclick="sortDaily(this)">Date</th>
        <th class="sort" data-col="1" onclick="sortDaily(this)">CMS Polls</th>
        <th class="sort" data-col="2" onclick="sortDaily(this)">Inbound</th>
        <th class="sort" data-col="3" onclick="sortDaily(this)">Messages</th>
        <th class="sort" data-col="4" onclick="sortDaily(this)">Unique</th>
      </tr>
      <tbody id="daily-tbody">{daily_rows}</tbody>
    </table>
    <div style="margin-top:18px">
      <div class="sl">Inbound connects by mode</div>
      <div id="mode-bars">{mode_bars}</div>
      <div id="mode-note" style="font-size:.72rem;color:#94a3b8;margin-top:6px">{mode_note_all}</div>
      <div id="mode-detail" style="display:none"></div>
    </div>
  </div>
  <div class="card">
    <div class="sl">Notable events &amp; issues</div>
    <div id="events-container"></div>
  </div>
</div>

<div class="g2" style="align-items:stretch">
  <div class="card" style="display:flex;flex-direction:column">
    <div class="sl">Guest Users</div>
    <div style="font-size:.75rem;color:#94a3b8;margin-bottom:10px">Humans connecting to your node or BBS &mdash; no B2 mail forwarding protocol detected</div>
    <div id="caller-rows" style="flex:1">{caller_rows}</div>
  </div>
  <div class="card" style="display:flex;flex-direction:column">
    <div class="sl">Partner Users</div>
    <div style="font-size:.75rem;color:#94a3b8;margin-bottom:10px">Peer BBSs calling you to exchange mail via B2 protocol &mdash; msgs shown as rcvd / sent</div>
    <div style="flex:1">{inbound_fwd_rows}</div>
  </div>
</div>

<div class="card" style="margin-bottom:16px">
  <div class="sl">Outbound forwarding partner health</div>
  <div style="font-size:.75rem;color:#94a3b8;margin-bottom:12px">Your station calling out to peer BBSs &mdash; each bar represents one peer. Count is frequency-level attempts (BPQ cycles through all configured frequencies per session).</div>
  <div id="peer-container">{peer_rows}</div>
</div>

<div class="card" style="margin-bottom:16px">
  <div class="sl">User Detail</div>
  <div style="font-size:.75rem;color:#94a3b8;margin-bottom:10px">All stations that connected to your node or BBS &mdash; Guest = human user, Partner = peer BBS forwarding mail &middot; Access: Node = {HOME_CALL}-8 node, BBS = reached the BBS</div>
  <table id="bbs-table">
    <tr>
      <th class="sort" data-col="0" onclick="sortBbs(this)">Callsign</th>
      <th class="sort" data-col="1" onclick="sortBbs(this)">Role</th>
      <th class="sort" data-col="2" onclick="sortBbs(this)">Access</th>
      <th class="sort" data-col="3" onclick="sortBbs(this)">Location</th>
      <th class="sort" data-col="4" onclick="sortBbs(this)">Distance</th>
      <th class="sort" data-col="5" onclick="sortBbs(this)">Mode</th>
      <th class="sort" data-col="6" onclick="sortBbs(this)">Bands</th>
      <th class="sort" data-col="7" onclick="sortBbs(this)">Last Active</th>
      <th class="sort" data-col="8" onclick="sortBbs(this)">Connects</th>
      <th class="sort" data-col="9" onclick="sortBbs(this)">Messages</th>
      <th>Winlink</th>
      <th>Welcome</th>
    </tr>
    <tbody id="bbs-tbody">{bbs_table_rows}</tbody>
  </table>
</div>

<div class="card" style="margin-bottom:16px">
  <div class="sl">Winlink User Detail</div>
  <div style="font-size:.75rem;color:#94a3b8;margin-bottom:10px">External clients using {HOME_CALL}-10 as RMS</div>
  <table id="gw-table">
    <tr>
      <th class="sort" data-col="0" onclick="sortGw(this)">Callsign</th>
      <th class="sort" data-col="1" onclick="sortGw(this)">Node/BBS User</th>
      <th class="sort" data-col="2" onclick="sortGw(this)">Location</th>
      <th class="sort" data-col="3" onclick="sortGw(this)">Distance</th>
      <th class="sort" data-col="4" onclick="sortGw(this)">Mode</th>
      <th class="sort" data-col="5" onclick="sortGw(this)">Bands</th>
      <th class="sort" data-col="6" onclick="sortGw(this)">Client</th>
      <th class="sort" data-col="7" onclick="sortGw(this)">Sessions</th>
      <th class="sort" data-col="8" onclick="sortGw(this)">Messages</th>
      <th class="sort" data-col="9" onclick="sortGw(this)">Data</th>
      <th>Winlink</th>
      <th>Welcome</th>
    </tr>
    <tbody id="gw-tbody">{gw_rows}</tbody>
  </table>
</div>

<div class="ft">
  {HOME_CALL}-8 &nbsp;&middot;&nbsp; {OP_CALL} &nbsp;&middot;&nbsp; {LOCATION}
  &nbsp;&middot;&nbsp; {HOME_GRID} &nbsp;&middot;&nbsp; callsign locations via QRZ XML API
</div>

<!-- Email edit modal -->
<div id="em-modal" style="display:none;position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(0,0,0,.5);z-index:9999;align-items:center;justify-content:center">
  <div style="background:#fff;border-radius:14px;padding:28px 32px;min-width:340px;box-shadow:0 20px 60px rgba(0,0,0,.3)">
    <div style="font-weight:700;font-size:1rem;margin-bottom:4px">Edit email — <span id="em-call" style="color:#3b82f6;font-family:'JetBrains Mono',monospace"></span></div>
    <div style="font-size:.8rem;color:#64748b;margin-bottom:16px">Stored in database &middot; overrides QRZ data &middot; leave blank to remove</div>
    <input id="em-input" type="email" placeholder="callsign@example.com"
      style="width:100%;padding:10px 14px;border:1.5px solid #e2e8f0;border-radius:8px;font-size:.95rem;
             outline:none;box-sizing:border-box;margin-bottom:10px"
      onfocus="this.style.borderColor='#3b82f6'" onblur="this.style.borderColor='#e2e8f0'">
    <div id="em-status" style="font-size:.8rem;min-height:1.2em;margin-bottom:14px"></div>
    <div style="display:flex;gap:10px;justify-content:flex-end">
      <button onclick="closeEmailModal()" style="padding:8px 18px;border:1px solid #e2e8f0;border-radius:8px;background:#fff;cursor:pointer;font-size:.9rem">Cancel</button>
      <button onclick="saveEmail()" style="padding:8px 22px;border:none;border-radius:8px;background:#3b82f6;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Save</button>
    </div>
  </div>
</div>

<!-- Welcome message modal -->
<div id="wlc-modal" style="display:none;position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(0,0,0,.5);z-index:9999;align-items:center;justify-content:center">
  <div style="background:#fff;border-radius:14px;padding:28px 32px;min-width:440px;max-width:600px;box-shadow:0 20px 60px rgba(0,0,0,.3)">
    <div style="font-weight:700;font-size:1rem;margin-bottom:4px">Welcome message — <span id="wlc-call" style="color:#8b5cf6;font-family:'JetBrains Mono',monospace"></span></div>
    <div style="font-size:.8rem;color:#64748b;margin-bottom:12px">Editing the <b id="wlc-kind">Winlink</b> template &middot; edit and copy to send. Use <code>{{{{CALL}}}}</code> anywhere you want the recipient's callsign inserted. &ldquo;Save as template&rdquo; only changes this one &mdash; the Winlink and BBS templates are kept separately.</div>
    <textarea id="wlc-text" rows="20" style="width:100%;padding:12px 14px;border:1.5px solid #e2e8f0;border-radius:8px;font-size:.85rem;font-family:'JetBrains Mono',monospace;outline:none;box-sizing:border-box;margin-bottom:10px;resize:vertical;line-height:1.5" onfocus="this.style.borderColor='#8b5cf6'" onblur="this.style.borderColor='#e2e8f0'"></textarea>
    <div id="wlc-status" style="font-size:.8rem;min-height:1.2em;margin-bottom:14px;color:#22c55e"></div>
    <div style="display:flex;gap:10px;justify-content:flex-end;flex-wrap:wrap">
      <button onclick="closeWelcome()" style="padding:8px 18px;border:1px solid #e2e8f0;border-radius:8px;background:#fff;cursor:pointer;font-size:.9rem">Cancel</button>
      <button onclick="saveAsTemplate()" style="padding:8px 22px;border:1px solid #8b5cf6;border-radius:8px;background:#fff;color:#8b5cf6;cursor:pointer;font-size:.9rem;font-weight:600">Save as template</button>
      <button id="wlc-send-both" onclick="sendWelcomeBoth()" title="Send this message to the station's BBS mailbox and its Winlink inbox, and mark both welcomes as sent" style="padding:8px 22px;border:none;border-radius:8px;background:#0ea5e9;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Send to BBS + Winlink</button>
      <button onclick="sendViaWinlink()" style="padding:8px 22px;border:none;border-radius:8px;background:#8b5cf6;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Send via Winlink</button>
      <button onclick="copyWelcome()" style="padding:8px 22px;border:none;border-radius:8px;background:#6366f1;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Copy to clipboard</button>
      <button onclick="markWelcomed()" style="padding:8px 22px;border:none;border-radius:8px;background:#22c55e;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Mark as sent</button>
    </div>
  </div>
</div>

<!-- Settings modal -->
<div id="settings-modal" style="display:none;position:fixed;top:0;left:0;right:0;bottom:0;background:rgba(0,0,0,.5);z-index:9999;align-items:center;justify-content:center">
  <div style="background:#fff;border-radius:14px;padding:28px 32px;min-width:460px;max-width:640px;max-height:82vh;overflow-y:auto;box-shadow:0 20px 60px rgba(0,0,0,.3)">
    <div style="font-weight:700;font-size:1.05rem;margin-bottom:16px">⚙ Settings</div>

    <div style="font-weight:600;font-size:.85rem;color:#8b5cf6;margin-bottom:8px">Station</div>
    <div style="display:grid;grid-template-columns:110px 1fr;gap:8px 12px;align-items:center;margin-bottom:16px">
      <label for="set-home_call">Callsign</label><input id="set-home_call" placeholder="N0CALL">
      <label for="set-op_call">Operator</label><input id="set-op_call" placeholder="N0CALL">
      <label for="set-home_grid">Grid</label><input id="set-home_grid" placeholder="FN31pr">
      <label for="set-home_lat">Latitude</label><input id="set-home_lat" type="number" step="any" placeholder="41.0">
      <label for="set-home_lng">Longitude</label><input id="set-home_lng" type="number" step="any" placeholder="-74.0">
      <label for="set-location">Location</label><input id="set-location" placeholder="Anytown, ST">
      <label for="set-log_dir">Log directory</label><input id="set-log_dir" placeholder="C:\\Users\\YourUser\\AppData\\Roaming\\BPQ32\\Logs">
    </div>

    <div style="font-weight:600;font-size:.85rem;color:#8b5cf6;margin-bottom:8px">QRZ lookup</div>
    <div style="display:grid;grid-template-columns:110px 1fr;gap:8px 12px;align-items:center;margin-bottom:16px">
      <label for="set-qrz-user">Username</label><input id="set-qrz-user">
      <label for="set-qrz-pass">Password</label><input id="set-qrz-pass" type="password" placeholder="(unchanged)">
    </div>

    <div style="font-weight:600;font-size:.85rem;color:#8b5cf6;margin-bottom:8px">BPQ32 sysop credentials</div>
    <div style="font-size:.75rem;color:#64748b;margin-bottom:8px">From the USER= line in the Telnet port block of bpq32.cfg — used to fetch the partner/user lists.</div>
    <div style="display:grid;grid-template-columns:110px 1fr;gap:8px 12px;align-items:center;margin-bottom:16px">
      <label for="set-sysop-user">Username</label><input id="set-sysop-user">
      <label for="set-sysop-pass">Password</label><input id="set-sysop-pass" type="password" placeholder="(unchanged)">
    </div>

    <div style="font-weight:600;font-size:.85rem;color:#8b5cf6;margin-bottom:8px">
      <label style="font-weight:600;cursor:pointer"><input id="set-notif-enabled" type="checkbox" style="vertical-align:middle;margin-right:6px">Outage email/SMS notifications</label>
    </div>
    <div style="display:grid;grid-template-columns:110px 1fr;gap:8px 12px;align-items:center;margin-bottom:18px">
      <label for="set-smtp-host">SMTP host</label><input id="set-smtp-host" placeholder="smtp.example.com">
      <label for="set-smtp-port">SMTP port</label><input id="set-smtp-port" type="number" placeholder="465">
      <label for="set-smtp-user">SMTP user</label><input id="set-smtp-user">
      <label for="set-smtp-pass">SMTP password</label><input id="set-smtp-pass" type="password" placeholder="(unchanged)">
      <label for="set-from-addr">From address</label><input id="set-from-addr">
      <label for="set-email-to">Alert email to</label><input id="set-email-to">
      <label for="set-sms-to">Alert SMS to</label><input id="set-sms-to" placeholder="+15551234567">
      <label for="set-twilio-sid">Twilio SID</label><input id="set-twilio-sid" placeholder="AC… — leave blank to use a carrier gateway">
      <label for="set-twilio-token">Twilio token</label><input id="set-twilio-token" type="password" placeholder="(unchanged)">
      <label for="set-twilio-from">Twilio from</label><input id="set-twilio-from" placeholder="+15551234567">
      <label for="set-alert-after">Fails before alert</label><input id="set-alert-after" type="number" min="1" placeholder="3">
      <div style="grid-column:1/-1;font-size:.72rem;line-height:1.55;color:#64748b;background:#f8fafc;border:1px solid #e2e8f0;border-left:3px solid #8b5cf6;border-radius:6px;padding:10px 12px">
        <strong style="color:#334155">SMS alerts &mdash; consent</strong><br>
        By entering a mobile number above, you consent to receive automated SMS alerts from this
        packet radio node about node and modem outages and recoveries. Message frequency varies
        with node status &mdash; typically a few messages per week. Message and data rates may
        apply. Reply STOP to unsubscribe or HELP for help. Clear the number and save to stop alerts.
      </div>
      <div style="grid-column:1/-1;font-size:.72rem;line-height:1.5;color:#94a3b8">
        With all three Twilio values set, alerts are sent as real carrier SMS and
        <em>Alert SMS to</em> is a plain number such as +15551234567. Leave any of them blank and
        SMS falls back to a carrier email-to-SMS gateway, where <em>Alert SMS to</em> is an address
        such as 5551234567@vtext.com. Those gateways are being retired and fail silently &mdash;
        the sending server reports success and the carrier discards the message &mdash; so Twilio
        is strongly preferred for anything you actually rely on.
      </div>
    </div>

    <div style="font-size:.78rem;color:#64748b;margin-bottom:14px">Full-stack restart and modem-monitoring config are more advanced — edit <code>bpq_dashboard.cfg</code>'s <code>[restart]</code> / <code>[modem:*]</code> sections directly (see <code>bpq_dashboard.cfg.example</code>). Want to edit a default welcome message template &mdash; <a href="#" onclick="closeSettings();openWelcome('','winlink');return false" style="color:#8b5cf6">Winlink</a> or <a href="#" onclick="closeSettings();openWelcome('','bbs');return false" style="color:#3b82f6">BBS</a>?</div>

    <div id="settings-status" style="font-size:.8rem;min-height:1.2em;margin-bottom:10px"></div>
    <div style="display:flex;gap:10px;justify-content:flex-end">
      <button onclick="closeSettings()" style="padding:8px 18px;border:1px solid #e2e8f0;border-radius:8px;background:#fff;cursor:pointer;font-size:.9rem">Cancel</button>
      <button onclick="saveSettings()" style="padding:8px 22px;border:none;border-radius:8px;background:#8b5cf6;color:#fff;cursor:pointer;font-size:.9rem;font-weight:600">Save &amp; rebuild</button>
    </div>
  </div>
</div>

</div>

<script>
const stations={stations_js};
const COL={{home:'#e05a00',guest:'#3b82f6',partner:'#f97316',gw:'#8b5cf6',multi:'#64748b'}};
const BDR={{home:'#ff9f43',guest:'#93c5fd',partner:'#fed7aa',gw:'#c4b5fd',multi:'#cbd5e1'}};
function mkIcon(t){{
  const sz=t==='home'?16:11;
  return L.divIcon({{
    html:`<div style="width:${{sz}}px;height:${{sz}}px;border-radius:50%;background:${{COL[t]}};border:2.5px solid ${{BDR[t]}};box-shadow:0 0 6px rgba(0,0,0,.25)"></div>`,
    iconSize:[sz,sz],iconAnchor:[sz/2,sz/2],className:''
  }});
}}
const map=L.map('map').setView([30,-60],3);
// Keep the pan/zoom across the page's auto-reloads (new log data -> reload), per browser.
try{{
  const v=JSON.parse(localStorage.getItem('bpq-map-view')||'null');
  if(v&&isFinite(v.lat)&&isFinite(v.lng)&&isFinite(v.z)) map.setView([v.lat,v.lng],v.z,{{animate:false}});
}}catch(e){{ console.warn('map view restore failed',e); }}
map.on('moveend',()=>{{
  try{{ const c=map.getCenter(); localStorage.setItem('bpq-map-view',JSON.stringify({{lat:c.lat,lng:c.lng,z:map.getZoom()}})); }}
  catch(e){{ console.warn('map view save failed',e); }}
}});
// Esri gray canvas — keyless. CARTO's basemaps.cartocdn.com now bakes an
// "API KEY REQUIRED" watermark into unauthenticated tiles, so we left it.
// Esri splits the basemap into a label-free Base and a Reference (labels)
// overlay, so each theme is two layers stacked.
const ESRI  ='https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/';
const TLIGHT=ESRI+'World_Light_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}';
const TDARK =ESRI+'World_Dark_Gray_Base/MapServer/tile/{{z}}/{{y}}/{{x}}';
const LLIGHT=ESRI+'World_Light_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}';
const LDARK =ESRI+'World_Dark_Gray_Reference/MapServer/tile/{{z}}/{{y}}/{{x}}';
const TATTR ='Tiles &copy; <a href="https://www.esri.com/">Esri</a>';
// Canvas tiles stop at z16; maxNativeZoom lets Leaflet upscale to z19 so the
// map keeps the same zoom range it had on CARTO.
const TOPTS ={{maxZoom:19,maxNativeZoom:16,attribution:TATTR}};
const LOPTS ={{maxZoom:19,maxNativeZoom:16,pane:'shadowPane'}};
let tl=L.tileLayer(TLIGHT,TOPTS).addTo(map);
let tlab=L.tileLayer(LLIGHT,LOPTS).addTo(map);
const mkrs=[];
let liveBases=new Set();   // base calls connected right now: their pins stay visible whatever the date filter says
stations.forEach(st=>{{
  const m=L.marker([st.lat,st.lng],{{icon:mkIcon(st.type)}});
  m.bindPopup(`<div style="font-family:Inter,sans-serif;min-width:170px;font-size:13px">
    <div style="font-weight:700;font-size:1em;color:${{COL[st.type]}}">${{st.call}}</div>
    <div style="font-family:'JetBrains Mono',monospace;font-size:.8em;color:#64748b;margin-top:1px">${{st.grid}}</div>
    <div style="font-size:.82em;margin-top:6px;line-height:1.55;color:#334155">${{st.info}}</div>
    ${{st.dates&&st.dates.length?`<div style="font-size:.72em;color:#94a3b8;margin-top:6px">Active: ${{st.dates.join(', ')}}</div>`:''}}</div>`);
  m.stype=st.type;
  m.stData=st;   // keep reference for date filtering
  m.addTo(map);mkrs.push(m);
}});
// ── Live links: animated dashed line home <-> everyone connected right now ──
// dashboard_server.py reads BPQ32's Sessions table (/Node/Users.html), the
// VARA port pages, the Telnet log (mesh users) and the modems' AGW monitor,
// and serves the result at /api/live-sessions; we poll every 5 s. Lines flow toward home
// for inbound sessions and away from it for ones we started (Downlink).
(function(){{
  const SELF=new Set({json.dumps(sorted({HOME_CALL.upper(), OP_CALL.upper()}))});
  const HOME=stations.find(s=>s.type==='home');
  if(!HOME) return;
  const byCall={{}};
  stations.forEach(s=>{{ if(s.type!=='home') byCall[String(s.call).split('-')[0].toUpperCase()]=s; }});
  const ind=document.getElementById('live-ind');
  const live={{}};   // base call (or 'mesh:'+call) -> {{line, ring}}
  const MESH_COL='#e11d48';   // rose: MeshCore, as elsewhere on the dashboard
  // Great-circle points so long HF paths bend the way the signal really goes.
  function arc(a,b,n){{
    const R=Math.PI/180, la1=a[0]*R, lo1=a[1]*R, la2=b[0]*R, lo2=b[1]*R;
    const d=2*Math.asin(Math.sqrt(Math.sin((la2-la1)/2)**2+Math.cos(la1)*Math.cos(la2)*Math.sin((lo2-lo1)/2)**2));
    if(d<0.02) return [a,b];
    const out=[];
    for(let i=0;i<=n;i++){{
      const f=i/n, A=Math.sin((1-f)*d)/Math.sin(d), B=Math.sin(f*d)/Math.sin(d);
      const x=A*Math.cos(la1)*Math.cos(lo1)+B*Math.cos(la2)*Math.cos(lo2);
      const y=A*Math.cos(la1)*Math.sin(lo1)+B*Math.cos(la2)*Math.sin(lo2);
      const z=A*Math.sin(la1)+B*Math.sin(la2);
      out.push([Math.atan2(z,Math.sqrt(x*x+y*y))/R, Math.atan2(y,x)/R]);
    }}
    return out;
  }}
  function esc(t){{ return String(t??'').replace(/[&<>"]/g,c=>({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}})[c]); }}
  function setInd(calls,err){{
    if(!ind) return;
    if(err){{ ind.className='live-ind err'; ind.textContent='Live: unavailable'; ind.title='Live sessions: '+err; return; }}
    ind.className='live-ind'+(calls.length?' on':'');
    ind.textContent=calls.length?'● Live: '+calls.join(', '):'No one connected';
  }}
  async function pollLive(){{
    let d;
    try{{
      const r=await fetch('/api/live-sessions?_='+Date.now());
      if(!r.ok) throw new Error('HTTP '+r.status);
      d=await r.json();
    }}catch(e){{ setInd([], 'dashboard server not reachable'); return; }}
    if(!d.ok){{ setInd([], d.error||'BPQ32 not reachable'); }}
    const want={{}};
    (d.links||[]).forEach(l=>{{
      const base=String(l.base||'').toUpperCase();
      // Mesh users (MeshCore bridge) show even when the call is our own:
      // N8FLA on the mesh is a real session, drawn as a ring on home.
      const key=l.mesh?'mesh:'+String(l.call).toUpperCase():base;
      if(!base||want[key]||(!l.mesh&&SELF.has(base))) return;
      const st=byCall[base];
      const lat=st?st.lat:l.lat, lng=st?st.lng:l.lng;
      if(l.mesh&&(SELF.has(base)||lat==null||lng==null)){{ want[key]={{l,atHome:true,lat:HOME.lat,lng:HOME.lng,type:'mesh'}}; return; }}
      if(lat==null||lng==null){{ want[key]={{l,noGeo:true}}; return; }}
      want[key]={{l,lat,lng,type:l.mesh?'mesh':(st?st.type:'guest')}};
    }});
    Object.keys(live).forEach(b=>{{ if(!want[b]){{ if(live[b].line) map.removeLayer(live[b].line); map.removeLayer(live[b].ring); delete live[b]; }} }});
    Object.entries(want).forEach(([b,w])=>{{
      if(w.noGeo||live[b]) return;
      const col=w.type==='mesh'?MESH_COL:(COL[w.type]||'#22c55e');
      const tip=`<b>${{esc(w.l.call)}}</b> — ${{esc(w.l.kind)}} &harr; ${{esc(w.l.peer)}}`+
                (w.l.since?`<br><span style="color:#94a3b8">since ${{esc(w.l.since)}}</span>`:'')+
                (w.l.location&&!w.atHome?`<br><span style="color:#94a3b8">${{esc(w.l.location)}}</span>`:'');
      if(w.atHome){{
        // No distance to draw: a pulsing ring around home, with the tooltip.
        const ring=L.circleMarker([HOME.lat,HOME.lng],{{radius:16,color:col,weight:3,fill:false,dashArray:'4 4',className:'live-ring',interactive:true}}).addTo(map);
        ring.bindTooltip(tip,{{sticky:true}});
        live[b]={{line:null,ring}};
        return;
      }}
      const pts=arc([HOME.lat,HOME.lng],[w.lat,w.lng],48);
      const line=L.polyline(w.l.dir==='out'?pts:pts.slice().reverse(),
        {{color:col,weight:3,opacity:.95,dashArray:'8 10',className:'live-link',interactive:true}}).addTo(map);
      line.bindTooltip(tip,{{sticky:true}});
      const ring=L.circleMarker([w.lat,w.lng],{{radius:9,color:col,weight:2,fill:false,className:'live-ring',interactive:false}}).addTo(map);
      live[b]={{line,ring}};
    }});
    const nb=new Set(Object.keys(want).filter(k=>!k.startsWith('mesh:')));
    if([...nb].sort().join()!==[...liveBases].sort().join()){{ liveBases=nb; if(typeof applyMapFilter==='function') applyMapFilter(); }}
    if(d.ok) setInd(Object.values(want).map(w=>(w.l.mesh?'Mesh ':'')+w.l.call+(w.noGeo?' (no location)':'')));
  }}
  pollLive();
  setInterval(pollLive,5000);
}})();
// ── Date filter ──────────────────────────────────────────────────────────────
const DAILY      = {daily_json};
const EVENTS     = {events_json};
const PEER_DAILY = {peer_daily_json};
const GW_QRZ     = {gw_qrz_json};
// BBS caller -> {{iso day: {{mode: connects}}}}, modes already resolved (VARA HF/FM, SoundModem...)
const BBS_MODE_DAILY = {bbs_mode_daily_json};
const MODE_CLS   = {json.dumps(MODE_TAG_CLS)};
const MODE_COL   = {json.dumps(MODE_COLORS)};
// One row per inbound connect: [date, time, session, mode, N|B, port, freqHz, secs, rx, tx, rej]  (0 / -1 = unknown)
const CONNECT_EVENTS = {connect_events_json};
const PORT_MODES_JS  = {port_modes_json};

// ── Click a mode bar -> the connects behind it (in the selected date range) ──
let _modeSel=null;
function showModeDetail(m) {{
  _modeSel=(_modeSel===m)?null:m;   // click again to close
  renderModeDetail();
}}
function _fmtDur(sec) {{
  if(sec<0) return '—';
  if(sec<60) return sec+'s';
  const mn=Math.floor(sec/60), s=sec%60;
  return mn<60 ? mn+'m '+String(s).padStart(2,'0')+'s' : Math.floor(mn/60)+'h '+String(mn%60).padStart(2,'0')+'m';
}}
function _band(hz) {{
  if(!hz) return '—';
  const mhz=hz/1e6, B=[[1.8,2,'160m'],[3.5,4,'80m'],[5.3,5.5,'60m'],[7,7.3,'40m'],[10.1,10.15,'30m'],[14,14.35,'20m'],[18.06,18.17,'17m'],[21,21.45,'15m'],[24.89,24.99,'12m'],[28,29.7,'10m'],[50,54,'6m'],[144,148,'2m'],[222,225,'1.25m'],[420,450,'70cm']];
  const b=B.find(x=>mhz>=x[0]&&mhz<=x[1]);
  return (b?b[2]+' · ':'')+mhz.toFixed(4)+' MHz';
}}
function renderModeDetail() {{
  const box=document.getElementById('mode-detail');
  if(!box) return;
  document.querySelectorAll('#mode-bars .br').forEach(b=>b.classList.toggle('sel', b.dataset.mode===_modeSel));
  if(!_modeSel){{ box.style.display='none'; box.innerHTML=''; return; }}
  const rows=CONNECT_EVENTS.filter(e=>e[3]===_modeSel&&(_dfAll||(e[0]>=_dfFrom&&e[0]<=_dfTo)));
  rows.sort((a,b)=>(b[0]+b[1]).localeCompare(a[0]+a[1]));
  const callers=new Set(rows.map(e=>e[2].split('-')[0]));
  let counted=0;   // what the bar says: per-day records in range, which can include days with no per-connect detail
  for(const days of Object.values(BBS_MODE_DAILY)) for(const [d,mm] of Object.entries(days)) if((_dfAll||(d>=_dfFrom&&d<=_dfTo))&&mm[_modeSel]) counted+=mm[_modeSel];
  let secs=0, rx=0, tx=0, withDur=0;
  rows.forEach(e=>{{ if(e[7]>=0){{secs+=e[7];withDur++;}} if(e[8]>0) rx+=e[8]; if(e[9]>0) tx+=e[9]; }});
  const loc={{}};
  document.querySelectorAll('#bbs-tbody tr').forEach(tr=>{{ loc[tr.dataset.call]=[(tr.cells[3]?.textContent||'').trim(), (tr.cells[4]?.textContent||'').trim()]; }});
  const col=MODE_COL[_modeSel]||'#8957e5';
  const CAP=500, shown=rows.slice(0,CAP);
  const body=shown.map(e=>{{
    const base=e[2].split('-')[0], l=loc[e[2]]||loc[base]||['',''];
    const where=[l[0]&&l[0]!=='—'?l[0]:'', l[1]&&l[1]!=='—'?l[1]:''].filter(Boolean).join(' · ');
    const msgs=(e[8]<0&&e[9]<0)?'—':`${{Math.max(e[8],0)}} in / ${{Math.max(e[9],0)}} out`+(e[10]>0?` (${{e[10]}} rejected)`:'');
    const port=e[5]?`${{e[5]}}${{PORT_MODES_JS[e[5]]?' ('+PORT_MODES_JS[e[5]]+')':''}}`:'—';
    return `<tr><td>${{e[0]}} ${{e[1]}}</td><td><b>${{e[2]}}</b></td><td style='color:#94a3b8;white-space:normal'>${{where||'—'}}</td>`+
           `<td>${{e[4]==='N'?'Node':'BBS'}}</td><td>${{port}}</td><td>${{_band(e[6])}}</td><td>${{_fmtDur(e[7])}}</td><td>${{msgs}}</td></tr>`;
  }}).join('');
  const range=_dfAll?'all recorded data':(_dfFrom===_dfTo?_dfFrom:_dfFrom+' – '+_dfTo);
  box.style.display='';
  box.innerHTML=
    `<div style='display:flex;justify-content:space-between;align-items:center;gap:8px'>`+
    `<div><b style='color:${{col}}'>${{_modeSel}}</b> — ${{rows.length}} connect${{rows.length===1?'':'s'}} from ${{callers.size}} station${{callers.size===1?'':'s'}}, ${{range}}`+
    `<div style='color:#94a3b8;font-size:.72rem;margin-top:2px'>${{withDur?_fmtDur(secs)+' connected across '+withDur+' timed sessions':'no session lengths recorded'}}`+
    `${{(rx||tx)?` · ${{rx}} message${{rx===1?'':'s'}} in / ${{tx}} out`:''}}</div></div>`+
    `<button onclick='showModeDetail(_modeSel)' style='border:none;background:none;cursor:pointer;font-size:1rem;color:#94a3b8' title='Close'>&times;</button></div>`+
    (rows.length?`<div class='md-scroll'><table><tr><th>Local time</th><th>Station</th><th>Where</th><th>Reached</th><th>Port</th><th>Band / freq</th><th>Length</th><th>Messages</th></tr>${{body}}</table></div>`+
      (rows.length>CAP?`<div style='color:#94a3b8;margin-top:4px'>Showing the newest ${{CAP}} of ${{rows.length}}.</div>`:'')
      :`<div style='color:#94a3b8;margin-top:6px'>No connects with detail in this range.</div>`)+
    (counted>rows.length?`<div style='color:#94a3b8;font-size:.72rem;margin-top:6px'>The bar counts ${{counted}}; ${{counted-rows.length}} of them are from days recorded as counts only, before per-connect detail was kept.</div>`:'')+
    `<div style='color:#94a3b8;font-size:.7rem;margin-top:6px'>Port, band, length and messages come from the BBS log and exist only for sessions that reached the BBS; node-only sessions show time, station and mode.</div>`;
}}

// ── "Inbound connects by mode" bars: follow the date filter ──────────────────
// All Data keeps the server-rendered bars (exact + estimated older history).
// In a range, sum the per-day records inside it. Days whose connects have no
// mode record (before per-mode tracking) are counted in the note, not guessed.
let _modeBarsOrig=null, _modeNoteOrig='';
function renderModeBars(from, to, showAll) {{
  const box=document.getElementById('mode-bars'), note=document.getElementById('mode-note');
  if(!box) return;
  if(_modeBarsOrig===null){{ _modeBarsOrig=box.innerHTML; _modeNoteOrig=note?note.innerHTML:''; }}
  if(showAll){{ box.innerHTML=_modeBarsOrig; if(note) note.innerHTML=_modeNoteOrig; renderModeDetail(); return; }}
  const mc={{}}; let attributed=0, first='';
  for(const days of Object.values(BBS_MODE_DAILY)){{
    for(const [d,mm] of Object.entries(days)){{
      if(!first||d<first) first=d;
      if(d<from||d>to) continue;
      for(const [m,n] of Object.entries(mm)){{ mc[m]=(mc[m]||0)+n; attributed+=n; }}
    }}
  }}
  let inbound=0;
  document.querySelectorAll('#daily-tbody tr').forEach(tr=>{{
    const d=tr.dataset.date;
    if(d&&d>=from&&d<=to) inbound+=parseInt(tr.cells[2]?.dataset?.v||'0',10)||0;
  }});
  const rows=Object.entries(mc).sort((a,b)=>b[1]-a[1]);
  const mx=rows.length?rows[0][1]:1;
  box.innerHTML=rows.length?rows.map(([m,n])=>
    `<div class='br mode-click' data-mode='${{m}}' onclick="showModeDetail(this.dataset.mode)" title='Click for the list of connects'><div class='bl'>${{m}}</div><div class='bt'><div class='bf' style='width:${{Math.round(100*n/mx)}}%;background:${{MODE_COL[m]||'#8957e5'}}'></div></div><div class='bc'>${{n}}</div></div>`
  ).join(''):"<div style='color:#94a3b8;font-size:.8rem;padding:8px 0'>No inbound connects with a recorded mode in this date range.</div>";
  const missing=inbound-attributed;
  if(note) note.textContent=missing>0
    ? `${{missing}} of this range's ${{inbound}} inbound connects have no mode record, so they are not in the bars.`
    : (first&&from<first ? `Mode records begin ${{first}}; connects on earlier days are not broken down by mode.` : '');
  renderModeDetail();
}}

// ── BBS table Mode column: only the modes used inside the selected range ─────
// All Data keeps the server-rendered all-time modes. In a range, show the modes
// from per-day records in that range. A visible caller with no per-day record
// in the range (history from before per-mode tracking, or activity known only
// from the BBS log) can't be placed, so it keeps its all-time modes, dimmed.
const _bbsModeOrig = new Map();
function renderBbsModes(from, to, showAll) {{
  document.querySelectorAll('#bbs-tbody tr').forEach(tr=>{{
    const cell=tr.cells[5];
    if(!cell) return;
    if(!_bbsModeOrig.has(tr)) _bbsModeOrig.set(tr, {{html:cell.innerHTML, v:cell.dataset.v}});
    const o=_bbsModeOrig.get(tr);
    let html=o.html, v=o.v, est=false;
    if(!showAll){{
      const ms=new Set();
      for(const [d,mm] of Object.entries(BBS_MODE_DAILY[tr.dataset.call]||{{}})){{
        if(d>=from&&d<=to) Object.keys(mm).forEach(m=>ms.add(m));
      }}
      if(ms.size){{
        const sorted=[...ms].sort();
        html=sorted.map(m=>`<span class='tag ${{MODE_CLS[m]||'tw'}}'>${{m}}</span>`).join(' ');
        v=sorted.join(' ');
      }} else if(o.html.trim()){{
        est=true;
      }}
    }}
    cell.innerHTML=html;
    cell.dataset.v=v;
    cell.style.opacity=est?'.55':'';
    cell.title=est?'Mode for this period was not recorded - all-time modes shown':'';
  }});
}}

// ── Peer bar renderer ─────────────────────────────────────────────────────────
function renderPeers(from, to, showAll) {{
  // Aggregate per-peer totals for the selected date range
  const totals = {{}};
  for(const [peer, days] of Object.entries(PEER_DAILY)) {{
    let att=0, suc=0;
    for(const [date, v] of Object.entries(days)) {{
      if(showAll || (date>=from && date<=to)) {{
        att+=v.attempts; suc+=v.successes;
      }}
    }}
    if(att>0) totals[peer]={{att,suc}};
  }}

  // Sort by attempts desc
  const sorted=Object.entries(totals).sort((a,b)=>b[1].att-a[1].att);
  if(sorted.length===0) {{
    document.getElementById('peer-container').innerHTML=
      '<div style="color:#94a3b8;font-size:.8rem;padding:8px 0">No forwarding activity in this date range.</div>';
    return;
  }}

  const modeClsMap={json.dumps(MODE_TAG_CLS)};
  const html=sorted.map(([peer,v])=>{{
    const pp=v.att>0?Math.round(v.suc/v.att*100):0;
    const bc=pp>=70?'#22c55e':(pp>=20?'#f59e0b':'#ef4444');
    const lc=pp>=70?'#22c55e':(pp>=20?'#f59e0b':'#ef4444');
    const fail=v.att-v.suc;
    // Get modes from PEER_DAILY entries that match the range
    const peerModes=new Set();
    if(PEER_DAILY[peer]){{
      Object.entries(PEER_DAILY[peer]).forEach(([date,dv])=>{{
        if(showAll||(date>=from&&date<=to)){{
          (dv.modes||[]).forEach(m=>peerModes.add(m));
        }}
      }});
    }}
    const modeTags=[...peerModes].sort().map(m=>
      `<span class='tag ${{modeClsMap[m]||'tw'}}'>${{m}}</span>`
    ).join(' ');
    return `<div style="margin:10px 0">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px;flex-wrap:wrap;gap:4px">
        <span style="font-size:.85em;font-weight:600">${{peer}}</span>
        <span style="display:flex;align-items:center;gap:6px">${{modeTags}}
          <span style="font-size:.8em;color:${{lc}}">${{v.suc}} ok / ${{fail}} freq-attempts</span>
        </span>
      </div>
      <div class="bt" style="height:8px">
        <div class="bf" style="width:${{Math.max(2,pp)}}%;background:${{bc}}"></div>
      </div>
    </div>`;
  }}).join('');
  document.getElementById('peer-container').innerHTML=html;
}}
// ─────────────────────────────────────────────────────────────────────────────

// ── Activity by Day sort ──────────────────────────────────────────────────────
let _dailySortCol=0, _dailySortAsc=false;  // default: date descending (newest first)
function sortDaily(th) {{
  const col=parseInt(th.dataset.col);
  if(_dailySortCol===col){{_dailySortAsc=!_dailySortAsc;}}else{{_dailySortCol=col;_dailySortAsc=true;}}
  document.querySelectorAll('#daily-table th.sort').forEach(h=>h.classList.remove('asc','desc'));
  th.classList.add(_dailySortAsc?'asc':'desc');
  const tbody=document.getElementById('daily-tbody');
  const rows=Array.from(tbody.querySelectorAll('tr'));
  const num=col>0;  // all columns except Date are numeric
  rows.sort((a,b)=>{{
    const av=a.cells[col]?.dataset?.v??'';
    const bv=b.cells[col]?.dataset?.v??'';
    const cmp=num?(parseFloat(av)||0)-(parseFloat(bv)||0):av.localeCompare(bv);
    return _dailySortAsc?cmp:-cmp;
  }});
  rows.forEach(r=>tbody.appendChild(r));
}}

// ── Gateway table sort ────────────────────────────────────────────────────────
let _gwSortCol=-1,_gwSortAsc=true;
function sortGw(th){{
  const col=parseInt(th.dataset.col);
  if(_gwSortCol===col){{_gwSortAsc=!_gwSortAsc;}}else{{_gwSortCol=col;_gwSortAsc=true;}}
  document.querySelectorAll('#gw-table th.sort').forEach(h=>h.classList.remove('asc','desc'));
  th.classList.add(_gwSortAsc?'asc':'desc');
  const tbody=document.getElementById('gw-tbody');
  const rows=Array.from(tbody.querySelectorAll('tr'));
  const num=col===1||col===3||col===7||col===9;
  rows.sort((a,b)=>{{
    const av=a.cells[col]?.dataset?.v??a.cells[col]?.textContent??'';
    const bv=b.cells[col]?.dataset?.v??b.cells[col]?.textContent??'';
    const cmp=num?(parseFloat(av)||0)-(parseFloat(bv)||0):av.localeCompare(bv,undefined,{{sensitivity:'base'}});
    return _gwSortAsc?cmp:-cmp;
  }});
  rows.forEach(r=>tbody.appendChild(r));
}}

// ── BBS table sort ────────────────────────────────────────────────────────────
let _bbsSortCol=-1,_bbsSortAsc=true;
function sortBbs(th){{
  const col=parseInt(th.dataset.col);
  if(_bbsSortCol===col){{_bbsSortAsc=!_bbsSortAsc;}}else{{_bbsSortCol=col;_bbsSortAsc=true;}}
  document.querySelectorAll('#bbs-table th.sort').forEach(h=>h.classList.remove('asc','desc'));
  th.classList.add(_bbsSortAsc?'asc':'desc');
  const tbody=document.getElementById('bbs-tbody');
  const rows=Array.from(tbody.querySelectorAll('tr'));
  const num=col===4||col===6||col===8;  // Distance, Bands (min freq) and Connects numeric; Last Active sorts as ISO text
  rows.sort((a,b)=>{{
    const av=a.cells[col]?.dataset?.v??a.cells[col]?.textContent??'';
    const bv=b.cells[col]?.dataset?.v??b.cells[col]?.textContent??'';
    const cmp=num?(parseFloat(av)||0)-(parseFloat(bv)||0):av.localeCompare(bv,undefined,{{sensitivity:'base'}});
    return _bbsSortAsc?cmp:-cmp;
  }});
  rows.forEach(r=>tbody.appendChild(r));
}}
// ─────────────────────────────────────────────────────────────────────────────

// ── Events renderer ───────────────────────────────────────────────────────────
// ── Single source of truth for all KPI updates ────────────────────────────────
function syncAllKpis(from, to, showAll) {{

  // ── New messages received by type (from DAILY data) ──
  let mp=0,mb=0,mt=0;
  DAILY.forEach(row=>{{ if(showAll||(row.date>=from&&row.date<=to)){{ mp+=row.msg_p; mb+=row.msg_b; mt+=row.msg_t; }} }});
  document.getElementById('kv-msg-p').textContent=mp;
  document.getElementById('kv-msg-b').textContent=mb;
  document.getElementById('kv-msg-t').textContent=mt;

  // ── BBS guests and partners (count from BBS detail table — authoritative) ──
  let guests=0, partners=0;
  document.querySelectorAll('#bbs-tbody tr').forEach(tr=>{{
    if(tr.style.display==='none') return;
    const v=(tr.cells[1]?.dataset?.v||'').trim();
    if(v==='guest') guests++;
    else if(v==='partner') partners++;
  }});
  // Fallback: if table is empty but bar charts are present, count those
  if(guests===0&&partners===0){{
    document.querySelectorAll('.guest-bar').forEach(el=>{{
      if(el.style.display!=='none') guests++;
    }});
    document.querySelectorAll('.partner-bar').forEach(el=>{{
      if(el.style.display!=='none') partners++;
    }});
  }}
  document.getElementById('kv-bbs').textContent=guests;
  document.getElementById('kv-fwd').textContent=partners;

  // ── Gateway users (count visible table rows) ──
  let gw=0;
  document.querySelectorAll('#gw-tbody tr').forEach(tr=>{{
    if(tr.style.display!=='none') gw++;
  }});
  document.getElementById('kv-gw').textContent=gw;

  // ── Crashes (count crash-type events in range) ──
  const crashEvs=EVENTS.filter(e=>e.type==='crash'&&(showAll||!e.date||(e.date>=from&&e.date<=to)));
  const crashN=crashEvs.length;
  document.getElementById('kv-crashes').textContent=crashN;
  const card=document.getElementById('kpi-crashes-card');
  if(card){{
    card.className='kpi '+(crashN>0?'kpi-red':'kpi-green');
    const sub=document.getElementById('kv-crashes-sub');
    if(sub) sub.textContent=crashN>0?'MiniDump present — review':'No crashes detected';
  }}
}}
// ─────────────────────────────────────────────────────────────────────────────

function renderEvents(from, to, showAll) {{
  const c = document.getElementById('events-container');
  if(!c) return;
  const evs = EVENTS.filter(e=>{{
    if(showAll) return true;
    if(!e.date) return true;   // undated events always show (forwarding failures etc)
    return e.date>=from && e.date<=to;
  }}).sort((a,b)=>{{
    // most recent first; undated events sink to the bottom. Same-day events
    // tie on 'date' alone (it's day-only) so break ties with the full
    // timestamp when both sides have one, else preserve original order.
    if(!a.date && !b.date) return 0;
    if(!a.date) return 1;
    if(!b.date) return -1;
    if(a.date !== b.date) return b.date.localeCompare(a.date);
    if(a.ts && b.ts) return b.ts.localeCompare(a.ts);
    return 0;
  }});
  if(evs.length===0){{
    c.innerHTML="<div class='ev ev-ok'><div class='ev-t'>&#10003; No events in this date range</div></div>";
    return;
  }}
  c.innerHTML=evs.map(e=>{{
    const isCrash=e.type==='crash', isWarn=e.type==='warn', isInfo=e.type==='info';
    const cls=isCrash||isWarn?'ev-warn':isInfo?'ev-info':'ev-ok';
    const icon=isCrash||isWarn?'&#9888;':isInfo?'&#9733;':'&#10003;';
    return `<div class='ev ${{cls}}'>`+
           `<div class='ev-t'>${{icon}} ${{e.title}}</div>`+
           (e.body?`<div class='ev-b'>${{e.body}}</div>`:'')+
           `</div>`;
  }}).join('');
}}
renderEvents('','',true);
renderPeers('','',true);
filterGwTable('','',true);
filterBbsTable('','',true);
document.querySelectorAll('.guest-bar,.partner-bar').forEach(el=>{{el.style.display='';}});
syncAllKpis('','',true);

// ── Table row filters (DOM only — KPIs updated by syncAllKpis) ───────────────
function filterGwTable(from, to, showAll) {{
  document.querySelectorAll('#gw-tbody tr').forEach(tr=>{{
    const dates=(tr.dataset.dates||'').split(',').filter(Boolean);
    tr.style.display=(showAll||dates.some(d=>d>=from&&d<=to))?'':'none';
  }});
}}
function filterBbsTable(from, to, showAll) {{
  document.querySelectorAll('#bbs-tbody tr').forEach(tr=>{{
    const dates=(tr.dataset.dates||'').split(',').filter(Boolean);
    tr.style.display=(showAll||dates.some(d=>d>=from&&d<=to))?'':'none';
  }});
}}
// ─────────────────────────────────────────────────────────────────────────────

// Track current active date filter for map re-filtering
let _dfFrom = '', _dfTo = '', _dfAll = true;
// Track current map type filter
let _mf = 'all';

function isoLocal(d) {{
  // Returns YYYY-MM-DD in LOCAL time. NOTE: BPQ32 actually writes its log
  // timestamps in UTC (verified empirically — see parse_debug() in
  // bpq_dashboard.py). Date-only fields like Activity-by-Day are stored
  // post-conversion to local on the Python side, so the JS filter compares
  // local-day strings here. Time-of-day fields require explicit UTC->local
  // conversion in Python before reaching the dashboard.
  const y=d.getFullYear(), m=String(d.getMonth()+1).padStart(2,'0'), day=String(d.getDate()).padStart(2,'0');
  return y+'-'+m+'-'+day;
}}
function isoToday() {{ return isoLocal(new Date()); }}
function isoMondayOfWeek() {{
  const d=new Date(); const day=d.getDay()||7;
  d.setDate(d.getDate()-day+1); return isoLocal(d);
}}
function isoFirstOfMonth() {{
  const d=new Date(); return isoLocal(new Date(d.getFullYear(),d.getMonth(),1));
}}
function isoFirstOfYear() {{
  return new Date().getFullYear()+'-01-01';
}}

function applyPreset(val) {{
  const cust = document.getElementById('df-custom');
  if(val==='custom'){{ cust.classList.add('show'); return; }}
  cust.classList.remove('show');
  const today = isoToday();
  let from='', to=today;
  if(val==='today')         {{ from=today; }}
  else if(val==='yesterday'){{ const d=new Date(); d.setDate(d.getDate()-1); from=to=isoLocal(d); }}
  else if(val==='week')     {{ const d=new Date(); d.setDate(d.getDate()-6); from=isoLocal(d); }}
  else if(val==='month')    {{ from=isoFirstOfMonth(); }}
  else if(val==='year')     {{ from=isoFirstOfYear(); }}
  localStorage.setItem('df-state', JSON.stringify({{preset:val, from, to}}));
  filterByRange(from, to, val==='all');
}}

function applyCustom() {{
  const from=document.getElementById('df-from').value;
  const to  =document.getElementById('df-to').value;
  if(!from||!to){{ alert('Please enter both start and end dates.'); return; }}
  localStorage.setItem('df-state', JSON.stringify({{preset:'custom', from, to}}));
  filterByRange(from, to, false);
}}

function stationActiveInRange(st, from, to, showAll) {{
  // Home station is always visible
  if(st.type==='home') return true;
  // No date restriction
  if(showAll) return true;
  // Station has no date info → only shown under "All"
  if(!st.dates||st.dates.length===0) return false;
  return st.dates.some(d => d>=from && d<=to);
}}

function filterByRange(from, to, showAll) {{
  _dfFrom=from; _dfTo=to; _dfAll=showAll;

  // 1. Filter daily activity table
  document.querySelectorAll('#daily-tbody tr').forEach(tr=>{{
    const d=tr.dataset.date;
    tr.style.display=(showAll||!d||(d>=from&&d<=to))?'':'none';
  }});

  // 2. Filter BBS detail rows
  document.querySelectorAll('#bbs-tbody tr').forEach(tr=>{{
    const dates=(tr.dataset.dates||'').split(',').filter(Boolean);
    tr.style.display=(showAll||dates.some(d=>d>=from&&d<=to))?'':'none';
  }});

  renderBbsModes(from, to, showAll);
  renderModeBars(from, to, showAll);

  // 3. Filter gateway rows
  document.querySelectorAll('#gw-tbody tr').forEach(tr=>{{
    const dates=(tr.dataset.dates||'').split(',').filter(Boolean);
    tr.style.display=(showAll||dates.some(d=>d>=from&&d<=to))?'':'none';
  }});

  // 4. Filter bar chart rows (Guest BBS and Partner BBS sections)
  document.querySelectorAll('.guest-bar,.partner-bar').forEach(el=>{{
    const dates=(el.dataset.dates||'').split(',').filter(Boolean);
    el.style.display=(showAll||dates.some(d=>d>=from&&d<=to))?'':'none';
  }});

  // 4. Render dynamic content
  renderEvents(from, to, showAll);
  renderPeers(from, to, showAll);

  // 5. Sync ALL KPIs from DOM state — must be last
  syncAllKpis(from, to, showAll);

  // 6. Map filter
  applyMapFilter();

  // 7. Range label
  const lbl=document.getElementById('df-range');
  lbl.textContent=showAll?'':(from===to?from:from+' \u2013 '+to);
}}

function applyMapFilter() {{
  const f=_mf;
  mkrs.forEach(m=>{{
    const t=m.stype;
    const typeOk=f==='all'
      ||(f==='guest'   &&(t==='guest'  ||t==='home'||t==='multi'))
      ||(f==='partner' &&(t==='partner'||t==='home'||t==='multi'))
      ||(f==='gw'      &&(t==='gw'     ||t==='home'||t==='multi'));
    const isLive=liveBases.has(String(m.stData.call).split('-')[0].toUpperCase());
    const dateOk=isLive||stationActiveInRange(m.stData,_dfFrom,_dfTo,_dfAll);
    const show=(typeOk||isLive)&&dateOk;
    show?(map.hasLayer(m)||m.addTo(map)):(map.hasLayer(m)&&map.removeLayer(m));
  }});
}}

function toggleMapExpand(){{
  const w=document.querySelector('.map-wrap');
  const isExp=w.classList.toggle('expanded');
  document.getElementById('map-exp-btn').innerHTML=isExp?'&#10005; Close':'&#x26F6; Expand';
  document.body.style.overflow=isExp?'hidden':'';
  setTimeout(()=>map.invalidateSize(),200);
}}

function setF(f){{
  document.getElementById('ba').className='fb'+(f==='all'?     ' fa':'');
  document.getElementById('bb').className='fb'+(f==='guest'?   ' fb-guest':'');
  document.getElementById('bc').className='fb'+(f==='partner'? ' fb-part':'');
  document.getElementById('bd').className='fb'+(f==='gw'?      ' fb-gw':'');
  _mf=f;
  applyMapFilter();
}}
// ─────────────────────────────────────────────────────────────────────────────

function toggleTheme(){{
  const isDark=document.body.classList.toggle('dark');
  document.getElementById('ti').textContent=isDark?'☀️':'🌙';
  document.getElementById('tl').textContent=isDark?'Light mode':'Dark mode';
  map.removeLayer(tl); map.removeLayer(tlab);
  tl=L.tileLayer(isDark?TDARK:TLIGHT,TOPTS).addTo(map);
  tlab=L.tileLayer(isDark?LDARK:LLIGHT,LOPTS).addTo(map);
  // Remember the choice: the page auto-reloads on new log data and would
  // otherwise snap back to light.
  try {{ localStorage.setItem('bpq-theme', isDark?'dark':'light'); }}
  catch(e) {{ console.warn('Could not save theme choice', e); }}
}}

// ── Unreachable-banner Retry button ──────────────────────────────────────────
// Posts to /api/rebuild (which force-probes BPQ server-side per Fix 1.5)
// and reloads on response. State is whatever the fresh probe found.
async function bannerRetry(){{
  const btn = event && event.currentTarget;
  if(btn){{ btn.disabled = true; btn.textContent = 'Retrying...'; }}
  try{{
    const r = await fetch('/api/rebuild', {{method:'POST'}});
    if(r.ok){{ location.reload(); return; }}
  }}catch(e){{}}
  if(btn){{ btn.disabled = false; btn.textContent = 'Retry'; }}
}}

// Relaunches any currently-down Direwolf modem(s). The server launches
// Direwolf, waits a few seconds for it to come up, re-probes, and rebuilds
// the dashboard — so we reload after a short delay to show fresh state.
async function restartModem(){{
  const btn = event && event.currentTarget;
  if(btn){{ btn.disabled = true; btn.textContent = 'Relaunching...'; }}
  try{{
    const r = await fetch('/api/restart-modem', {{
      method:'POST', headers:{{'Content-Type':'application/json'}}, body:'{{}}'
    }});
    if(r.ok){{
      if(btn){{ btn.textContent = 'Launched — checking...'; }}
      setTimeout(()=>location.reload(), 8000);
      return;
    }}
  }}catch(e){{}}
  if(btn){{ btn.disabled = false; btn.textContent = 'Relaunch Direwolf'; }}
}}

// Stack menu: restart Direwolf even if it still looks up (stops it first).
async function restartDirewolfOnly(){{
  stackCloseMenu();
  if(!confirm('Restart Direwolf only?\\n\\nStops the packet modem and relaunches it. ' +
              'BPQ32, VARA and everything else stay up.')) return;
  const c = document.getElementById('stack-chip');
  const orig = c ? c.innerHTML : '';
  if(c){{ c.disabled = true; c.textContent = 'Restarting Direwolf...'; }}
  try{{
    const r = await fetch('/api/restart-modem', {{
      method:'POST', headers:{{'Content-Type':'application/json'}},
      body: JSON.stringify({{force: true}})
    }});
    if(r.ok){{
      if(c){{ c.textContent = 'Direwolf relaunched — checking...'; }}
      setTimeout(()=>location.reload(), 12000);
      return;
    }}
    const j = await r.json().catch(()=>({{}}));
    alert('Direwolf restart failed: ' + (j.error || r.status));
  }}catch(e){{ alert('Direwolf restart failed: ' + e); }}
  if(c){{ c.disabled = false; c.innerHTML = orig; }}
}}

// \u2500\u2500 Stack control: start / restart / shut down \u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
// The server runs restart_node.ps1/.sh detached in the requested mode: it closes
// BPQ32/BPQMail/BPQChat, kills VARA, Direwolf, Hamlib and the helper tabs, and
// (except for 'stop') relaunches the lot via the configured start script. A
// 'stop' also marks the stack as deliberately down, so outage alerts stay quiet
// until it is started again. The server re-probes and rebuilds afterwards; the
// page's last-refresh poll picks the new state up, plus a reload here.
const STACK_MODES = {{
  restart: {{
    confirm: 'Restart the full BPQ stack?\\n\\nThis closes BPQ32, BPQMail/Chat, ' +
             'VARA, Direwolf, Hamlib and the helper tabs, then relaunches ' +
             'everything in order.\\n\\nExpect about two minutes off the air.',
    busy: 'Restarting stack...', done: 'Restarting \u2014 back in ~2 min', wait: 150000
  }},
  stop: {{
    confirm: 'Shut the BPQ stack DOWN and leave it down?\\n\\nThis closes BPQ32, ' +
             'BPQMail/Chat, VARA, Direwolf, Hamlib and the helper tabs and does ' +
             'NOT restart them.\\n\\nThe node stays off the air until you start ' +
             'it again \u2014 from this dashboard or on the BPQ machine. Outage ' +
             'alerts are suppressed while it is off.',
    busy: 'Shutting down...', done: 'Stack shut down', wait: 40000
  }},
  start: {{
    confirm: 'Start the BPQ stack now?\\n\\nLaunches BPQ32, the TNCs and the ' +
             'helper tabs via the configured start script.',
    busy: 'Starting stack...', done: 'Starting \u2014 up in ~1 min', wait: 110000
  }}
}};

async function stackAction(mode, btn){{
  const spec = STACK_MODES[mode];
  if(!spec) return;
  stackCloseMenu();
  if(!confirm(spec.confirm)) return;
  const el   = btn || document.getElementById('stack-chip');
  const orig = el ? el.innerHTML : '';
  if(el){{ el.disabled = true; el.textContent = spec.busy; }}
  try{{
    const r = await fetch('/api/restart-node', {{
      method:'POST', headers:{{'Content-Type':'application/json'}},
      body: JSON.stringify({{mode: mode}})
    }});
    if(r.ok){{
      if(el){{ el.textContent = spec.done; }}
      setTimeout(()=>location.reload(), spec.wait);
      return;
    }}
  }}catch(e){{}}
  if(el){{ el.disabled = false; el.innerHTML = orig; }}
}}

// The alert banners' "Restart BPQ Stack" buttons still call this.
function restartNode(btn){{ return stackAction('restart', btn); }}

function stackToggleMenu(e){{
  if(e) e.stopPropagation();
  const m = document.getElementById('stack-menu');
  const c = document.getElementById('stack-chip');
  if(!m||!c) return;
  const open = m.classList.toggle('show');
  c.setAttribute('aria-expanded', open ? 'true' : 'false');
}}

function stackCloseMenu(){{
  const m = document.getElementById('stack-menu');
  const c = document.getElementById('stack-chip');
  if(m) m.classList.remove('show');
  if(c && m) c.setAttribute('aria-expanded', 'false');
}}

// Close the stack menu on outside click or Esc
document.addEventListener('click', e => {{
  const m = document.getElementById('stack-menu');
  if(!m || !m.classList.contains('show')) return;
  if(e.target.closest('#stack-ctl')) return;
  stackCloseMenu();
}});
document.addEventListener('keydown', e => {{
  if(e.key === 'Escape') stackCloseMenu();
}});

// Pause/resume email+SMS alerts (outage + modem), e.g. before deliberately
// powering the station off. Monitoring itself keeps running — only the
// alert-sending is suppressed server-side, with a safety auto-expiry.
async function pauseAlerts(btn){{
  if(btn){{ btn.disabled = true; }}
  try{{
    const r = await fetch('/api/pause-alerts', {{method:'POST'}});
    if(r.ok){{ location.reload(); return; }}
  }}catch(e){{}}
  if(btn){{ btn.disabled = false; }}
}}

async function resumeAlerts(btn){{
  if(btn){{ btn.disabled = true; }}
  try{{
    const r = await fetch('/api/resume-alerts', {{method:'POST'}});
    if(r.ok){{ location.reload(); return; }}
  }}catch(e){{}}
  if(btn){{ btn.disabled = false; }}
}}

// ── Header split button: fast rebuild vs slow re-fetch ───────────────────────
async function splitDoFast(){{
  // Fast path: POST /api/rebuild (server runs bpq_dashboard.py against the
  // cached partner/user lists), then reload to pick up the freshly-generated
  // HTML. Forces a rebuild even when logs haven't changed.
  splitCloseMenu();
  const main = document.querySelector('.split-main');
  const orig = main ? main.innerHTML : null;
  if(main){{ main.disabled = true; main.innerHTML = '⟳ Rebuilding...'; }}
  try{{
    const r = await fetch('/api/rebuild', {{method:'POST'}});
    if(r.ok){{
      location.reload();
    }}else if(main){{
      main.innerHTML = '✗ Rebuild failed';
      setTimeout(()=>{{ main.innerHTML = orig; main.disabled = false; }}, 3000);
    }}
  }}catch(e){{
    if(main){{
      main.innerHTML = '✗ Server unreachable';
      setTimeout(()=>{{ main.innerHTML = orig; main.disabled = false; }}, 3000);
    }}
  }}
}}

async function splitDoSlow(){{
  splitCloseMenu();
  const main = document.querySelector('.split-main');
  const orig = main ? main.innerHTML : null;
  if(main){{ main.disabled = true; main.innerHTML = '⟳ Re-fetching...'; }}
  try{{
    const r = await fetch('/api/refresh-lists', {{method:'POST'}});
    if(r.ok && main){{
      main.innerHTML = '✓ Lists invalidated, rebuilding...';
      setTimeout(()=>{{ main.innerHTML = orig; main.disabled = false; }}, 8000);
    }}else if(main){{
      main.innerHTML = '✗ Failed';
      setTimeout(()=>{{ main.innerHTML = orig; main.disabled = false; }}, 3000);
    }}
  }}catch(e){{
    if(main){{
      main.innerHTML = '✗ Server unreachable';
      setTimeout(()=>{{ main.innerHTML = orig; main.disabled = false; }}, 3000);
    }}
  }}
}}

function splitToggleMenu(e){{
  if(e) e.stopPropagation();
  const m = document.getElementById('split-menu');
  const c = document.getElementById('split-caret');
  if(!m||!c) return;
  const open = m.classList.toggle('show');
  c.setAttribute('aria-expanded', open ? 'true' : 'false');
}}

function splitCloseMenu(){{
  const m = document.getElementById('split-menu');
  const c = document.getElementById('split-caret');
  if(m) m.classList.remove('show');
  if(c) c.setAttribute('aria-expanded', 'false');
}}

// Close split menu on outside click or Esc
document.addEventListener('click', e => {{
  const m = document.getElementById('split-menu');
  if(!m || !m.classList.contains('show')) return;
  if(e.target.closest('.split-btn')) return;
  splitCloseMenu();
}});
document.addEventListener('keydown', e => {{
  if(e.key === 'Escape') splitCloseMenu();
}});

// ── Ports chip expand/collapse ───────────────────────────────────────────────
function togglePorts(){{
  const chip = document.getElementById('ports-chip');
  const exp  = document.getElementById('ports-expanded');
  if(!chip || !exp) return;
  const open = exp.classList.toggle('show');
  chip.setAttribute('aria-expanded', open ? 'true' : 'false');
}}
document.addEventListener('keydown', e => {{
  if(e.key === 'Escape'){{
    const exp = document.getElementById('ports-expanded');
    if(exp && exp.classList.contains('show')){{
      exp.classList.remove('show');
      const chip = document.getElementById('ports-chip');
      if(chip) chip.setAttribute('aria-expanded','false');
    }}
  }}
}});

// ── Email edit modal ──────────────────────────────────────────────────────────
// Talk to whichever server actually served this page — that way the dashboard
// works over the LAN from another machine, not just on the node itself. A copy
// opened straight off disk (file://) has no origin to use, so fall back to the
// node's loopback address.
const API = (location.protocol === 'http:' || location.protocol === 'https:')
  ? location.origin
  : 'http://127.0.0.1:5999';
let _emailCall = '';

function editEmail(call, currentEmail) {{
  _emailCall = call;
  document.getElementById('em-call').textContent = call;
  document.getElementById('em-input').value = currentEmail || '';
  document.getElementById('em-modal').style.display = 'flex';
  document.getElementById('em-input').focus();
  document.getElementById('em-status').textContent = '';
}}

function closeEmailModal() {{
  document.getElementById('em-modal').style.display = 'none';
}}

async function saveEmail() {{
  const email = document.getElementById('em-input').value.trim();
  const stat  = document.getElementById('em-status');
  stat.textContent = 'Saving…';
  try {{
    const r = await fetch(API + '/api/email', {{
      method: 'POST',
      headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{call: _emailCall, email}})
    }});
    if(r.ok) {{
      stat.textContent = '✓ Saved — will show on next refresh';
      stat.style.color = '#22c55e';
      setTimeout(closeEmailModal, 1800);
    }} else {{
      stat.textContent = '✗ Save failed — is the dashboard server running?';
      stat.style.color = '#ef4444';
    }}
  }} catch(e) {{
    stat.textContent = '✗ Cannot reach server (http://127.0.0.1:5999) — open via refresh.bat';
    stat.style.color = '#ef4444';
  }}
}}

document.addEventListener('keydown', e => {{
  if(e.key === 'Escape') {{ closeEmailModal(); closeWelcome(); }}
  if(e.key === 'Enter' && document.getElementById('em-modal').style.display === 'flex') saveEmail();
}});
// ─────────────────────────────────────────────────────────────────────────────

// ── Welcome message modal ────────────────────────────────────────────────────
let _wlcCall = '';
// Which ledger + template the modal is currently working with: 'winlink' (the
// Winlink User Detail table) or 'bbs' (the BBS User Detail table). The two are
// deliberately independent — same starting text, separately editable, and
// separately tracked — so a station that appears in both tables can be
// welcomed to each in turn without one marking the other as done.
let _wlcKind = 'winlink';

const WLC_KINDS = {{
  winlink: {{label: 'Winlink', color: '#8b5cf6', subject: 'Welcome to {HOME_CALL} gateway'}},
  bbs:     {{label: 'BBS',     color: '#3b82f6', subject: 'Welcome to the {HOME_CALL} BBS'}}
}};

function _wlcK(kind) {{ return WLC_KINDS[kind] ? kind : 'winlink'; }}

// Built-in default, used until the sysop saves their own template (or if
// the dashboard server is unreachable when the saved one would otherwise
// load). Kept generic on purpose — customize via the welcome-message editor.
const DEFAULT_WELCOME_TEMPLATE =
  'Hi {{{{CALL}}}},\\n\\n' +
  'Thanks for connecting through the {HOME_CALL} gateway — glad to have you on the system.\\n\\n' +
  'No need to reply — just wanted to make sure you knew this was here.\\n\\n' +
  '73,\\n{OP_CALL} {HOME_CALL}';

// One template per kind. Until the BBS template has been saved once, the
// server hands back the Winlink text for it, so the BBS composer opens with
// the message already written rather than blank — then they diverge.
let WELCOME_TEMPLATES = {{winlink: DEFAULT_WELCOME_TEMPLATE, bbs: DEFAULT_WELCOME_TEMPLATE}};

async function loadWelcomeTemplate() {{
  for (const kind of Object.keys(WLC_KINDS)) {{
    try {{
      const r = await fetch(API + '/api/welcome-template?kind=' + kind);
      if(r.ok) {{
        const d = await r.json();
        if(d.text && d.text.trim()) WELCOME_TEMPLATES[kind] = d.text;
      }}
    }} catch(e) {{ /* dashboard server not running — keep built-in default */ }}
  }}
}}
loadWelcomeTemplate();

function buildWelcomeMsg(call, kind) {{
  return WELCOME_TEMPLATES[_wlcK(kind)].split('{{{{CALL}}}}').join(call);
}}

async function saveAsTemplate() {{
  const ta   = document.getElementById('wlc-text');
  const stat = document.getElementById('wlc-status');
  if(!ta) return;
  const kind = _wlcK(_wlcKind);
  // The textarea currently shows the call already substituted in (that's
  // what openWelcome() puts there) — put the {{CALL}} placeholder back in
  // its place so the saved template still personalizes for future
  // recipients instead of hardcoding whoever this modal happened to be
  // open for.
  const text = _wlcCall ? ta.value.split(_wlcCall).join('{{{{CALL}}}}') : ta.value;
  stat.textContent = 'Saving ' + WLC_KINDS[kind].label + ' template…';
  stat.style.color = '#94a3b8';
  try {{
    const r = await fetch(API + '/api/welcome-template', {{
      method: 'POST',
      headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{text: text, kind: kind}})
    }});
    if(r.ok) {{
      WELCOME_TEMPLATES[kind] = text;
      ta.value = _wlcCall ? buildWelcomeMsg(_wlcCall, kind) : text;
      stat.textContent = '✓ Saved as the default ' + WLC_KINDS[kind].label + ' template for future messages';
      stat.style.color = '#22c55e';
    }} else {{
      let msg = '';
      try {{ msg = (await r.json()).error || ''; }} catch(e) {{}}
      stat.textContent = '✗ Save failed' + (msg ? ': ' + msg : '');
      stat.style.color = '#ef4444';
    }}
  }} catch(e) {{
    stat.textContent = '✗ Cannot reach server (http://127.0.0.1:5999) — open via refresh.bat';
    stat.style.color = '#ef4444';
  }}
}}

const _svgCheck = `<svg xmlns='http://www.w3.org/2000/svg' width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#22c55e' stroke-width='2.5' stroke-linecap='round' stroke-linejoin='round'><polyline points='20 6 9 17 4 12'/></svg>`;
const _svgX = `<svg xmlns='http://www.w3.org/2000/svg' width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#ef4444' stroke-width='2.5' stroke-linecap='round' stroke-linejoin='round'><line x1='18' y1='6' x2='6' y2='18'/><line x1='6' y1='6' x2='18' y2='18'/></svg>`;

// A station that came in through the gateway and already got the Winlink
// welcome has been contacted, so its BBS row shows the check too — the sysop
// doesn't need to send it a second, BBS-specific note. The ledgers themselves
// stay separate: this only changes what the BBS row displays.
function _wlcIcon(call, kind) {{
  kind = _wlcK(kind);
  const what = WLC_KINDS[kind].label;
  if (_wlcLedger(kind)[call])
    return `<span style="vertical-align:middle" title="${{what}} welcome sent \\u2014 click to unmark">${{_svgCheck}}</span>`;
  if (kind === 'bbs' && _wlcLedger('winlink')[call])
    return `<span style="vertical-align:middle;opacity:.75" title="Already welcomed as a Winlink user (clear it in the Winlink table) \\u2014 click to also mark a BBS welcome as sent">${{_svgCheck}}</span>`;
  return `<span style="vertical-align:middle" title="No ${{what}} welcome yet \\u2014 click to mark as sent">${{_svgX}}</span>`;
}}

// Who has already been welcomed, per kind. This lives in the server's SQLite
// DB, not in the browser — the old localStorage version silently lost the
// entire record the moment the dashboard was opened on a different machine or
// browser profile. WELCOMED is baked in at build time so the check marks are
// correct even for a copy of this file opened straight off disk with no server
// reachable; refreshWelcomed() then re-syncs it live, and every toggle is
// written back through the API.
let WELCOMED = {welcomed_json};

function _wlcLedger(kind) {{
  const k = _wlcK(kind);
  if (!WELCOMED[k]) WELCOMED[k] = {{}};
  return WELCOMED[k];
}}

function _wlcRender() {{
  document.querySelectorAll('.wlc-status').forEach(el => {{
    const kind = el.dataset.kind || 'winlink';
    const call = el.dataset.call || '';
    el.innerHTML = _wlcIcon(call, kind);
  }});
}}

async function refreshWelcomed() {{
  for (const kind of Object.keys(WLC_KINDS)) {{
    try {{
      const r = await fetch(API + '/api/welcomed?kind=' + kind);
      if(!r.ok) continue;
      WELCOMED[kind] = await r.json();
    }} catch(e) {{ /* server unreachable — keep the state baked into the page */ }}
  }}
  _wlcRender();
  migrateLocalWelcomed();
}}

// One-time rescue of the old per-browser ledger: any `wlc-sent-*` keys still
// sitting in this browser get pushed up to the server (which keeps whatever it
// already has and only adds calls it has never seen), then deleted locally so
// this runs exactly once per browser. Those keys predate the BBS column, so
// they belong to the Winlink ledger.
async function migrateLocalWelcomed() {{
  const legacy = {{}};
  for (let i = 0; i < localStorage.length; i++) {{
    const k = localStorage.key(i);
    if (k && k.indexOf('wlc-sent-') === 0) legacy[k.slice(9)] = localStorage.getItem(k) || '';
  }}
  if (!Object.keys(legacy).length) return;
  try {{
    const r = await fetch(API + '/api/welcomed', {{
      method: 'POST',
      headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{merge: legacy, kind: 'winlink'}})
    }});
    if(!r.ok) return;
    const d = await r.json();
    if (d.welcomed) {{ WELCOMED.winlink = d.welcomed; _wlcRender(); }}
    Object.keys(legacy).forEach(c => localStorage.removeItem('wlc-sent-' + c));
    console.log('Welcome ledger: imported ' + Object.keys(legacy).length +
                ' call(s) from this browser (' + (d.added || 0) + ' new to the server).');
  }} catch(e) {{ /* try again on the next load */ }}
}}

function initWelcomeStatus() {{
  _wlcRender();
  refreshWelcomed();
}}

// Writes through to the server. Returns true on success; on failure the icon is
// rolled back and the caller says so, rather than quietly persisting nowhere.
async function setWelcomed(call, sent, kind) {{
  kind = _wlcK(kind);
  const led  = _wlcLedger(kind);
  const prev = led[call];
  if (sent) led[call] = new Date().toISOString(); else delete led[call];
  _wlcRender();  // all rows: a Winlink change also flips that call's BBS row
  try {{
    const r = await fetch(API + '/api/welcomed', {{
      method: 'POST',
      headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{call: call, sent: sent, kind: kind}})
    }});
    if(!r.ok) throw new Error('http ' + r.status);
    return true;
  }} catch(e) {{
    if (prev === undefined) delete led[call]; else led[call] = prev;
    _wlcRender();
    return false;
  }}
}}

async function toggleWelcomed(call, kind) {{
  kind = _wlcK(kind);
  const ok = await setWelcomed(call, !_wlcLedger(kind)[call], kind);
  if (!ok) alert('Could not save \\u2014 the dashboard server is not reachable.\\n\\n' +
                 'Welcome status is stored on the node now, so open the dashboard ' +
                 'through it (refresh.bat, or http://<node-ip>:5999) to change it.');
}}

function openWelcome(call, kind) {{
  // call === '' (from the Settings page's template links) opens the raw
  // template for editing, with the {{{{CALL}}}} placeholder left intact
  // rather than substituted for a specific recipient.
  _wlcKind = _wlcK(kind);
  _wlcCall = call || '';
  const meta = WLC_KINDS[_wlcKind];
  const callEl = document.getElementById('wlc-call');
  callEl.textContent  = call || '(default template)';
  callEl.style.color  = meta.color;
  document.getElementById('wlc-kind').textContent = meta.label;
  // Send to BBS + Winlink is for User Detail (BBS) rows only — the
  // gateway users the Winlink table lists already have "Send via Winlink".
  document.getElementById('wlc-send-both').style.display =
    (call && _wlcKind === 'bbs') ? '' : 'none';
  document.getElementById('wlc-text').value =
    call ? buildWelcomeMsg(call, _wlcKind) : WELCOME_TEMPLATES[_wlcKind];
  document.getElementById('wlc-status').textContent = '';
  document.getElementById('wlc-modal').style.display = 'flex';
}}

function closeWelcome() {{
  document.getElementById('wlc-modal').style.display = 'none';
  _wlcCall = '';
}}

function copyWelcome() {{
  const ta = document.getElementById('wlc-text');
  navigator.clipboard.writeText(ta.value).then(() => {{
    document.getElementById('wlc-status').textContent = '\\u2713 Copied to clipboard';
    document.getElementById('wlc-status').style.color = '#22c55e';
  }}).catch(() => {{
    ta.select();
    document.execCommand('copy');
    document.getElementById('wlc-status').textContent = '\\u2713 Copied';
    document.getElementById('wlc-status').style.color = '#22c55e';
  }});
}}

function sendViaWinlink() {{
  if (!_wlcCall) return;
  const body = document.getElementById('wlc-text').value;
  const subj = WLC_KINDS[_wlcK(_wlcKind)].subject;
  // Same BPQ-Alt-Webmail compose deep link as the envelope icon in the
  // detail tables (see winlink_cell()) — opens/reuses the
  // 'bpq-alt-webmail' window with the compose form pre-filled, instead of
  // a mailto: link (which has no registered handler in this setup and
  // silently did nothing).
  const stat = document.getElementById('wlc-status');
  stat.textContent = 'Sending to BPQ Alt Webmail\\u2026';
  stat.style.color = '#8b5cf6';
  openWebmailCompose({{to: _wlcCall + '@winlink.org', subject: subj, body: body, type: 'P'}}, (msg, ok) => {{
    stat.textContent = msg;
    stat.style.color = ok ? '#8b5cf6' : '#f59e0b';
  }});
}}

// Open BPQ-Alt-Webmail's compose window pre-filled. The stack keeps the
// webmail open as its own Edge app window next to this one, and
// window.open() cannot reach a window it did not open (different port, too).
// So the request goes through dashboard_server.py, which the webmail polls
// every 2 s. If no webmail window is polling, or none takes it within 4 s,
// fall back to opening the compose link in a new window.
async function openWebmailCompose(req, report) {{
  report = report || ((msg, ok) => {{ if (!ok) console.warn(msg); }});
  const href = {WEBMAIL_URL!r} + '#compose?' + new URLSearchParams(req).toString();
  const fallback = (why) => {{
    const w = window.open(href, 'bpq-alt-webmail');
    if (w) report('\\u2713 Opened BPQ Alt Webmail in a new window (' + why + ')', true);
    else report('Could not open BPQ Alt Webmail: the browser blocked the window (' + why + ')', false);
  }};
  let r;
  try {{
    r = await (await fetch('/api/webmail-compose', {{method: 'POST',
      headers: {{'Content-Type': 'application/json'}}, body: JSON.stringify(req)}})).json();
  }} catch (e) {{
    console.error('webmail compose relay failed', e);
    return fallback('dashboard server not answering');
  }}
  if (!r.ok) {{ report('Webmail compose failed: ' + (r.error || 'unknown error'), false); return; }}
  if (!r.listening) return fallback('no webmail window open');
  for (let i = 0; i < 16; i++) {{
    await new Promise(res => setTimeout(res, 250));
    try {{
      const s = await (await fetch('/api/webmail-compose/status?id=' + r.id)).json();
      if (s.taken) {{ report('\\u2713 Opened in BPQ Alt Webmail', true); return; }}
    }} catch (e) {{ console.error('webmail compose status failed', e); }}
  }}
  fallback('the open webmail window did not pick it up');
}}

// Envelope icons in the detail tables (winlink_cell): same relay.
function wlCompose(a) {{
  const qs = a.getAttribute('href').split('#compose?')[1] || '';
  openWebmailCompose(Object.fromEntries(new URLSearchParams(qs)));
  return false;
}}

// One message, two copies: the server posts it through BPQ32's WebMail to
// CALL (held in the BBS mailbox) and CALL@WINLINK.ORG (forwarded to the
// station's Winlink inbox), checks each landed in My Sent, and marks the BBS
// and Winlink ledgers for whichever copies it could confirm.
async function sendWelcomeBoth() {{
  if (!_wlcCall) return;
  const call = _wlcCall;
  const body = document.getElementById('wlc-text').value;
  const subj = WLC_KINDS[_wlcK(_wlcKind)].subject;
  const stat = document.getElementById('wlc-status');
  const btn  = document.getElementById('wlc-send-both');
  if (!body.trim()) return;
  if (!confirm('Send this message to ' + call + ' on the BBS and to ' + call +
               '@WINLINK.ORG?\\n\\nSubject: ' + subj)) return;
  btn.disabled = true;
  stat.textContent = 'Sending\\u2026';
  stat.style.color = '#64748b';
  try {{
    const r = await fetch(API + '/api/send-welcome', {{
      method: 'POST',
      headers: {{'Content-Type': 'application/json'}},
      body: JSON.stringify({{call: call, subject: subj, body: body}})
    }});
    const d = await r.json();
    if (!r.ok) throw new Error(d.error || ('http ' + r.status));
    const now = new Date().toISOString();
    const lines = [];
    for (const kind of ['bbs', 'winlink']) {{
      const res = d.results[kind];
      if (res.ok) _wlcLedger(kind)[call] = now;
      lines.push(WLC_KINDS[kind].label + ': ' +
                 (res.ok ? '\\u2713 msg #' + res.msg : '\\u2717 ' + res.error));
    }}
    _wlcRender();
    stat.innerHTML = lines.map(l => l.replace(/</g, '&lt;')).join('<br>');
    stat.style.color = d.ok ? '#22c55e' : '#ef4444';
    if (d.ok) setTimeout(closeWelcome, 2000);
  }} catch(e) {{
    stat.textContent = '\\u2717 Not sent \\u2014 ' + e.message;
    stat.style.color = '#ef4444';
  }} finally {{
    btn.disabled = false;
  }}
}}

async function markWelcomed() {{
  if (!_wlcCall) return;
  const stat = document.getElementById('wlc-status');
  const ok = await setWelcomed(_wlcCall, true, _wlcKind);
  if (ok) {{
    stat.textContent = '\\u2713 Marked as sent';
    stat.style.color = '#22c55e';
    setTimeout(closeWelcome, 1200);
  }} else {{
    stat.textContent = '\\u2717 Not saved \\u2014 dashboard server unreachable';
    stat.style.color = '#ef4444';
  }}
}}

initWelcomeStatus();
// ─────────────────────────────────────────────────────────────────────────────

// ── Settings modal ────────────────────────────────────────────────────────────
async function openSettings() {{
  const stat = document.getElementById('settings-status');
  stat.textContent = '';
  document.getElementById('settings-modal').style.display = 'flex';
  try {{
    const r = await fetch(API + '/api/settings');
    if(!r.ok) throw new Error('server returned ' + r.status);
    const d = await r.json();
    const st = d.station || {{}}, qrz = d.qrz || {{}}, sysop = d.sysop || {{}}, notif = d.notifications || {{}};
    for(const k of ['home_call','home_grid','home_lat','home_lng','op_call','location','log_dir'])
      document.getElementById('set-' + k).value = st[k] ?? '';
    document.getElementById('set-qrz-user').value = qrz.username || '';
    document.getElementById('set-qrz-pass').placeholder = qrz.password_set ? '(unchanged)' : '';
    document.getElementById('set-sysop-user').value = sysop.username || '';
    document.getElementById('set-sysop-pass').placeholder = sysop.password_set ? '(unchanged)' : '';
    document.getElementById('set-notif-enabled').checked = !!notif.enabled;
    document.getElementById('set-smtp-host').value = notif.smtp_host || '';
    document.getElementById('set-smtp-port').value = notif.smtp_port || '';
    document.getElementById('set-smtp-user').value = notif.smtp_user || '';
    document.getElementById('set-smtp-pass').placeholder = notif.smtp_pass_set ? '(unchanged)' : '';
    document.getElementById('set-from-addr').value = notif.from_addr || '';
    document.getElementById('set-email-to').value = notif.email_to || '';
    document.getElementById('set-sms-to').value = notif.sms_to || '';
    document.getElementById('set-twilio-sid').value = notif.twilio_sid || '';
    document.getElementById('set-twilio-from').value = notif.twilio_from || '';
    document.getElementById('set-twilio-token').placeholder = notif.twilio_token_set ? '(unchanged)' : '';
    document.getElementById('set-alert-after').value = notif.alert_after_failures || '';
  }} catch(e) {{
    stat.textContent = '✗ Cannot reach server (http://127.0.0.1:5999) — open via refresh.bat';
    stat.style.color = '#ef4444';
  }}
}}

function closeSettings() {{
  document.getElementById('settings-modal').style.display = 'none';
}}

async function saveSettings() {{
  const stat = document.getElementById('settings-status');
  stat.textContent = 'Saving…';
  stat.style.color = '#94a3b8';
  const v = id => document.getElementById(id).value.trim();
  const body = {{
    station: {{
      home_call: v('set-home_call'), home_grid: v('set-home_grid'),
      home_lat: v('set-home_lat'), home_lng: v('set-home_lng'),
      op_call: v('set-op_call'), location: v('set-location'), log_dir: v('set-log_dir')
    }},
    qrz:   {{username: v('set-qrz-user'),   password: v('set-qrz-pass')}},
    sysop: {{username: v('set-sysop-user'), password: v('set-sysop-pass')}},
    notifications: {{
      enabled: document.getElementById('set-notif-enabled').checked,
      smtp_host: v('set-smtp-host'), smtp_port: v('set-smtp-port'),
      smtp_user: v('set-smtp-user'), smtp_pass: v('set-smtp-pass'),
      from_addr: v('set-from-addr'), email_to: v('set-email-to'),
      sms_to: v('set-sms-to'), alert_after_failures: v('set-alert-after'),
      twilio_sid: v('set-twilio-sid'), twilio_token: v('set-twilio-token'),
      twilio_from: v('set-twilio-from')
    }}
  }};
  try {{
    const r = await fetch(API + '/api/settings', {{
      method: 'POST', headers: {{'Content-Type': 'application/json'}}, body: JSON.stringify(body)
    }});
    if(r.ok) {{
      stat.textContent = '✓ Saved — rebuilding dashboard…';
      stat.style.color = '#22c55e';
      setTimeout(closeSettings, 1800);
    }} else {{
      let msg = '';
      try {{ msg = (await r.json()).error || ''; }} catch(e) {{}}
      stat.textContent = '✗ Save failed' + (msg ? ': ' + msg : '');
      stat.style.color = '#ef4444';
    }}
  }} catch(e) {{
    stat.textContent = '✗ Cannot reach server (http://127.0.0.1:5999) — open via refresh.bat';
    stat.style.color = '#ef4444';
  }}
}}
// ─────────────────────────────────────────────────────────────────────────────

// Apply newest-first sort on Activity by Day, then restore whatever date
// range was active before this load (falls back to Today if none saved —
// e.g. first-ever load, or a browser with localStorage disabled). This
// keeps the selected range across the auto-reloads triggered by new log
// data (see below) instead of always snapping back to Today.
sortDaily(document.querySelector('#daily-table th.sort[data-col="0"]'));
(function restoreTheme() {{
  let saved = null;
  try {{ saved = localStorage.getItem('bpq-theme'); }}
  catch(e) {{ console.warn('Could not read saved theme', e); }}
  if(saved === 'dark' && !document.body.classList.contains('dark')) toggleTheme();
}})();
(function restoreDateFilter() {{
  let state = null;
  try {{ state = JSON.parse(localStorage.getItem('df-state')); }} catch(e) {{}}
  if(state && state.preset === 'custom' && state.from && state.to) {{
    document.getElementById('df-sel').value = 'custom';
    document.getElementById('df-custom').classList.add('show');
    document.getElementById('df-from').value = state.from;
    document.getElementById('df-to').value = state.to;
    filterByRange(state.from, state.to, false);
  }} else if(state && state.preset && state.preset !== 'custom') {{
    document.getElementById('df-sel').value = state.preset;
    applyPreset(state.preset);
  }} else {{
    applyPreset('today');
  }}
}})();

// ── Auto-reload when dashboard server detects new log data ───────────────────
(function(){{
  let knownTs=0;
  // Base info-tooltip text (rendered by Python) — auto-refresh status is appended.
  const infoEl = document.getElementById('info-icon');
  const baseTip = infoEl ? (infoEl.getAttribute('title') || '') : '';
  function setInfo(state){{
    if(!infoEl) return;
    if(state === 'active'){{
      infoEl.classList.remove('warn');
      infoEl.setAttribute('title', baseTip + ' · Auto-refresh active');
      infoEl.innerHTML = '&#9432;';  // ⓘ
    }}else{{
      infoEl.classList.add('warn');
      infoEl.setAttribute('title', 'Auto-refresh stopped · ' + baseTip);
      infoEl.innerHTML = '&#9888;';  // ⚠
    }}
  }}
  async function poll(){{
    try{{
      const r=await fetch('/api/last-refresh?_='+Date.now());
      if(!r.ok){{ setInfo('stopped'); return; }}
      const d=await r.json();
      if(knownTs&&d.ts>knownTs) location.reload();
      knownTs=d.ts;
      setInfo('active');
    }}catch(e){{
      // Server not reachable (file opened directly, or server down)
      setInfo('stopped');
    }}
  }}
  poll();
  setInterval(poll,15000);
}})();
</script>
</body></html>"""


def parse_bpq_date(s: str) -> str:
    """Parse BPQ32 last-connect format 'DD-Mon HH:MMZ' → ISO date YYYY-MM-DD."""
    import re as _re
    from datetime import date as _date
    m = _re.match(r"(\d{1,2})-([A-Za-z]{3})", s.strip())
    if not m:
        return ""
    day = int(m.group(1))
    mon = {"jan":1,"feb":2,"mar":3,"apr":4,"may":5,"jun":6,
           "jul":7,"aug":8,"sep":9,"oct":10,"nov":11,"dec":12}.get(m.group(2).lower(), 0)
    if not mon:
        return ""
    today = _date.today()
    # If the month hasn't happened yet this year it must be last year
    year  = today.year if (mon, day) <= (today.month, today.day) else today.year - 1
    try:
        return _date(year, mon, day).strftime("%Y-%m-%d")
    except ValueError:
        return ""


def load_manual_bbs_users(script_dir: Path) -> dict:
    """
    Load manually specified BBS users from bbs_users.txt in the Dashboard folder.
    Format (one per line):
        CALLSIGN
        CALLSIGN  2025-12-02        (with optional ISO last-connect date)
        CALLSIGN  02-Dec 06:11Z     (or BPQ32 date format)
        # lines starting with # are comments
    """
    results = {}
    path = script_dir / "bbs_users.txt"
    if not path.exists():
        return results
    import re as _re
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        call = parts[0].upper()
        if not _re.match(r"^[A-Z0-9]{1,3}[0-9][A-Z]{1,4}(-\d+)?$", call):
            continue
        last_raw = " ".join(parts[1:]) if len(parts) > 1 else ""
        # Accept ISO format YYYY-MM-DD directly
        if _re.match(r"^\d{4}-\d{2}-\d{2}$", last_raw):
            last_iso = last_raw
        else:
            last_iso = parse_bpq_date(last_raw)
        results[call] = {"last_connect": last_raw, "last_iso": last_iso,
                         "home_bbs": "", "name": ""}
    if results:
        print(f"  Manual bbs_users.txt: {len(results)} users loaded")
    return results


def load_email_overrides(script_dir: Path) -> dict:
    """
    Load manual email addresses from emails.txt in the Dashboard folder.
    Format (one per line):
        CALLSIGN  email@example.com
        # lines starting with # are comments
    These override or supplement QRZ data.
    """
    overrides = {}
    path = script_dir / "emails.txt"
    if not path.exists():
        return overrides
    import re as _re
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) >= 2:
            call  = parts[0].upper()
            email = parts[1].lower()
            if "@" in email:
                overrides[call] = email
    if overrides:
        print(f"  Email overrides loaded: {len(overrides)} from emails.txt")
    return overrides


_BPQ_KEY_RE   = re.compile(r'/Mail/[A-Za-z]+\?(M[0-9A-Fa-f]+)')
_BPQ_LOGIN_RE = re.compile(r'type\s*=\s*["\']?password["\']?', re.IGNORECASE)
_CALL_RE      = re.compile(r"^[A-Z0-9]{1,3}[0-9][A-Z]{1,4}(-\d+)?$")


def _log_fetch(script_dir: Path, msg: str) -> None:
    """Append a timestamped entry to bpq_lists_fetch.log."""
    try:
        with open(script_dir / "bpq_lists_fetch.log", "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    except Exception:
        pass


def _bpq_make_opener(host: str, port: int, sysop_user: str, sysop_pass: str):
    """Build an HTTP opener with Basic Auth + cookie jar for the BPQ32 web interface."""
    import urllib.request, http.cookiejar
    pwmgr = urllib.request.HTTPPasswordMgrWithDefaultRealm()
    pwmgr.add_password(None, f"http://{host}:{port}/", sysop_user, sysop_pass)
    auth   = urllib.request.HTTPBasicAuthHandler(pwmgr)
    cookie = urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar())
    return urllib.request.build_opener(auth, cookie)


def _bpq_detect_key(opener, host: str, port: int) -> str:
    """Auto-detect the rotating BPQ session KEY by hitting Mail entry pages."""
    last = None
    for path in ("/Mail/Header", "/Mail/Status", "/Mail/Users"):
        try:
            with opener.open(f"http://{host}:{port}{path}", timeout=5) as r:
                final_url = r.geturl()
                html = r.read().decode("utf-8", errors="replace")
        except Exception as e:
            last = f"{path}: {e}"
            continue
        if _BPQ_LOGIN_RE.search(html):
            raise RuntimeError(
                "BPQ returned a login page — sysop credentials likely wrong "
                "(check USER= line in bpq32.cfg Telnet port block)"
            )
        m = _BPQ_KEY_RE.search(final_url) or _BPQ_KEY_RE.search(html)
        if m:
            return m.group(1)
        last = f"{path}: no KEY found"
    raise RuntimeError(f"could not detect BPQ session key ({last})")


def fetch_bpq_lists(script_dir: Path,
                    host: str = "127.0.0.1", port: int = 8010,
                    sysop_user: str = "", sysop_pass: str = "",
                    cache_ttl: int = 3600,
                    force_refresh: bool = False) -> dict:
    """Fetch FwdList (partners) and UserList (registered users) from BPQ32.

    Caches result to bpq_lists_cache.json with timestamp; refreshes if older
    than cache_ttl seconds (default 1 hour) or if force_refresh=True. Falls
    back to stale cache if a live fetch fails. Logs every attempt to
    bpq_lists_fetch.log.

    Returns: {'partners': set, 'users': set, 'fetched_at': float, 'source': str}
    where source is one of: 'cache', 'live', 'stale-cache', 'none'.
    """
    import urllib.request, json as _json
    cache_path = script_dir / "bpq_lists_cache.json"
    now = time.time()

    # 1. Try fresh cache
    if not force_refresh and cache_path.exists():
        try:
            with open(cache_path, encoding="utf-8") as f:
                cache = _json.load(f)
            age = now - float(cache.get("fetched_at", 0))
            if age < cache_ttl:
                _log_fetch(script_dir, f"cache hit (age {int(age)}s, partners={len(cache.get('partners',[]))}, users={len(cache.get('users',[]))})")
                return {
                    "partners":   set(cache.get("partners", [])),
                    "users":      set(cache.get("users", [])),
                    "fetched_at": float(cache.get("fetched_at", 0)),
                    "source":     "cache",
                }
        except Exception as e:
            _log_fetch(script_dir, f"cache read failed: {e}")

    # 2. Live fetch — needs sysop credentials
    if not sysop_user or not sysop_pass:
        _log_fetch(script_dir, "live fetch skipped: no sysop credentials configured")
        print("  BPQ lists: no sysop credentials in [sysop] section of bpq_dashboard.cfg, skipping")
        return _bpq_stale_or_empty(script_dir, cache_path)

    try:
        opener = _bpq_make_opener(host, port, sysop_user, sysop_pass)
        key    = _bpq_detect_key(opener, host, port)
    except Exception as e:
        _log_fetch(script_dir, f"live fetch failed at auth/key step: {e}")
        print(f"  BPQ lists: auth/key detection failed — {e}")
        return _bpq_stale_or_empty(script_dir, cache_path)

    def _ajax(parent_path: str, ajax_path: str) -> str:
        # Open the parent page first to establish the session, then POST the AJAX endpoint.
        try:
            opener.open(f"http://{host}:{port}{parent_path}?{key}", timeout=5).read()
        except Exception:
            pass
        req = urllib.request.Request(f"http://{host}:{port}{ajax_path}?{key}", data=b"", method="POST")
        with opener.open(req, timeout=5) as r:
            return r.read().decode("utf-8", errors="replace")

    partners, users = set(), set()
    try:
        for tok in _ajax("/Mail/FWD", "/Mail/FwdList.txt").replace('\r','').replace('\n','|').split('|'):
            tok = tok.strip().upper()
            if _CALL_RE.match(tok):
                partners.add(strip_ssid(tok))
    except Exception as e:
        _log_fetch(script_dir, f"FwdList fetch failed: {e}")
        print(f"  BPQ FwdList fetch failed: {e}")
    try:
        for tok in _ajax("/Mail/Users", "/Mail/UserList.txt").replace('\r','').replace('\n','|').split('|'):
            tok = tok.strip().upper()
            if _CALL_RE.match(tok):
                users.add(strip_ssid(tok))
    except Exception as e:
        _log_fetch(script_dir, f"UserList fetch failed: {e}")
        print(f"  BPQ UserList fetch failed: {e}")

    if not partners and not users:
        _log_fetch(script_dir, "live fetch returned no data")
        return _bpq_stale_or_empty(script_dir, cache_path)

    # 3. Persist cache
    try:
        with open(cache_path, "w", encoding="utf-8") as f:
            _json.dump({"partners": sorted(partners), "users": sorted(users),
                        "fetched_at": now}, f, indent=2)
    except Exception as e:
        _log_fetch(script_dir, f"cache write failed: {e}")

    _log_fetch(script_dir, f"live fetch ok: partners={len(partners)} users={len(users)}")
    print(f"  BPQ lists (live): partners={len(partners)}, users={len(users)}")
    return {"partners": partners, "users": users, "fetched_at": now, "source": "live"}


def _bpq_stale_or_empty(script_dir: Path, cache_path: Path) -> dict:
    """Return stale cache contents if available, else an empty result."""
    import json as _json
    if cache_path.exists():
        try:
            with open(cache_path, encoding="utf-8") as f:
                cache = _json.load(f)
            _log_fetch(script_dir, "falling back to stale cache")
            return {
                "partners":   set(cache.get("partners", [])),
                "users":      set(cache.get("users", [])),
                "fetched_at": float(cache.get("fetched_at", 0)),
                "source":     "stale-cache",
            }
        except Exception:
            pass
    return {"partners": set(), "users": set(), "fetched_at": 0, "source": "none"}


def classify_call(call: str, partners: set, users: set,
                  self_calls: set, system_calls: set) -> str:
    """Classify a callsign into one of 6 buckets based on the SSID-stripped base.

    Order of precedence (first match wins):
      self     — base in self_calls (your own callsigns: HOME_CALL, OP_CALL, ...)
      rms      — base == 'RMS' (Winlink RMS pseudonym)
      system   — base in system_calls (SWITCH, etc.)
      partner  — base in partners (configured forwarding peer in /Mail/FWD)
      user     — base in users (registered BBS user in /Mail/Users)
      external — none of the above (transient connect / unknown sender)
    """
    base = strip_ssid(call.upper())
    if base in self_calls:    return "self"
    if base == "RMS":         return "rms"
    if base in system_calls:  return "system"
    if base in partners:      return "partner"
    if base in users:         return "user"
    return "external"


# Backward-compatibility shims (so existing code keeps working).
# These now delegate to fetch_bpq_lists when invoked directly with no script_dir,
# but the main flow calls fetch_bpq_lists() once and passes data through explicitly.
def fetch_fwd_partners(host: str = "127.0.0.1", port: int = 8010, token: str = "") -> set:
    return set()


def fetch_bbs_users(host: str = "127.0.0.1", port: int = 8010, token: str = "") -> dict:
    return {}


def fetch_node_stats(host: str = "127.0.0.1", port: int = 8010) -> dict:
    """Fetch node stats from BPQ32 web interface /Node/Stats.html."""
    import urllib.request, re as _re
    result = {"version": "", "uptime": "", "uptime_raw": "",
              "buffers_max": 0, "buffers_cur": 0, "buffers_min": 0,
              "buffers_out": 0, "buffers_wait": 0,
              "known_nodes": 0, "max_nodes": 0,
              "l4_sent": 0, "l4_rcvd": 0,
              "l4_tx": 0, "l4_rx": 0, "l4_resent": 0, "l4_reseq": 0,
              "l3_relayed": 0, "ok": False}
    try:
        url = f"http://{host}:{port}/Node/Stats.html"
        with urllib.request.urlopen(url, timeout=5) as r:
            html = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        print(f"  Node stats fetch failed: {e}")
        return result

    # Parse table rows — each row has a label in first <td> and values in subsequent <td>s
    row_re  = _re.compile(r"<tr[^>]*>(.*?)</tr>", _re.I | _re.S)
    cell_re = _re.compile(r"<td[^>]*>(.*?)</td>", _re.I | _re.S)
    tag_re  = _re.compile(r"<[^>]+>")
    for row in row_re.finditer(html):
        cells = [tag_re.sub("", c.group(1)).strip() for c in cell_re.finditer(row.group(1))]
        if len(cells) < 2:
            continue
        label = cells[0].lower()
        vals  = cells[1:]
        if "version" in label:
            result["version"] = vals[0]
        elif "uptime" in label:
            result["uptime_raw"] = vals[0]
            # Parse DD:HH:MM format
            parts = vals[0].split(":")
            if len(parts) == 3:
                d, h, m = int(parts[0]), int(parts[1]), int(parts[2])
                pieces = []
                if d: pieces.append(f"{d}d")
                if h: pieces.append(f"{h}h")
                pieces.append(f"{m}m")
                result["uptime"] = " ".join(pieces)
            else:
                result["uptime"] = vals[0]
        elif "buffers" in label:
            nums = [int(v) for v in vals if v.isdigit()]
            if len(nums) >= 5:
                result["buffers_max"]  = nums[0]
                result["buffers_cur"]  = nums[1]
                result["buffers_min"]  = nums[2]
                result["buffers_out"]  = nums[3]
                result["buffers_wait"] = nums[4]
        elif "known nodes" in label:
            nums = [int(v) for v in vals if v.isdigit()]
            if len(nums) >= 2:
                result["known_nodes"] = nums[0]
                result["max_nodes"]   = nums[1]
        elif "connects" in label and "l4" in label:
            nums = [int(v) for v in vals if v.isdigit()]
            if len(nums) >= 2:
                result["l4_sent"] = nums[0]
                result["l4_rcvd"] = nums[1]
        elif "frames" in label and "l4" in label:
            nums = [int(v) for v in vals if v.isdigit()]
            if len(nums) >= 4:
                result["l4_tx"]     = nums[0]
                result["l4_rx"]     = nums[1]
                result["l4_resent"] = nums[2]
                result["l4_reseq"]  = nums[3]
        elif "relayed" in label:
            nums = [int(v) for v in vals if v.isdigit()]
            if nums:
                result["l3_relayed"] = nums[0]

    result["ok"] = bool(result["version"])
    return result


def fetch_node_ports(host: str = "127.0.0.1", port: int = 8010) -> list:
    """Fetch port list from BPQ32 web interface /Node/Ports.html."""
    import urllib.request, re as _re
    try:
        url = f"http://{host}:{port}/Node/Ports.html"
        with urllib.request.urlopen(url, timeout=5) as r:
            html = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        print(f"  Node ports fetch failed: {e}")
        return []

    ports = []
    row_re  = _re.compile(r"<tr[^>]*>(.*?)</tr>", _re.I | _re.S)
    cell_re = _re.compile(r"<td[^>]*>(.*?)</td>", _re.I | _re.S)
    tag_re  = _re.compile(r"<[^>]+>")
    for row in row_re.finditer(html):
        cells = [tag_re.sub("", c.group(1)).strip() for c in cell_re.finditer(row.group(1))]
        if len(cells) >= 3 and cells[0].isdigit():
            ports.append({
                "port":   int(cells[0]),
                "driver": cells[1].strip(),
                "desc":   cells[2].strip(),
            })
    return ports


def fetch_node_users(host: str = "127.0.0.1", port: int = 8010) -> list:
    """Fetch active sessions from BPQ32 web interface /Node/Users.html."""
    import urllib.request, re as _re
    try:
        url = f"http://{host}:{port}/Node/Users.html"
        with urllib.request.urlopen(url, timeout=5) as r:
            html = r.read().decode("utf-8", errors="replace")
    except Exception as e:
        print(f"  Node users fetch failed: {e}")
        return []

    users = []
    row_re  = _re.compile(r"<tr[^>]*>(.*?)</tr>", _re.I | _re.S)
    cell_re = _re.compile(r"<td[^>]*>(.*?)</td>", _re.I | _re.S)
    tag_re  = _re.compile(r"<[^>]+>")
    # Skip header row (contains <th>)
    for row in row_re.finditer(html):
        if "<th" in row.group(1).lower():
            continue
        cells = [tag_re.sub("", c.group(1)).strip() for c in cell_re.finditer(row.group(1))]
        if cells and cells[0]:
            users.append(cells)
    return users


def read_node_state(script_dir: Path) -> dict:
    """Read the shared node-state JSON file written by dashboard_server.py's
    liveness probe. Returns a dict with safe defaults if the file is missing
    or unreadable. The probe runs in the dashboard server process; bpq_dashboard.py
    only READS this file — it never writes it. See dashboard_server.py for the
    state-machine and notification logic."""
    import json as _json
    defaults = {
        "reachable":              None,
        "last_success":           None,
        "last_probe":             None,
        "consecutive_failures":   0,
        "downtime_start":         None,
        "notified_down":          False,
        "last_notify_attempt":    None,
        "last_notify_success":    None,
        "last_notify_error":      None,
        "recent_notify_failures": 0,
        "modems":                 {},
        "alerts_paused_until":    None,
    }
    p = script_dir / "bpq_node_state.json"
    if not p.exists():
        return defaults
    try:
        with open(p, encoding="utf-8") as f:
            data = _json.load(f)
        out = dict(defaults)
        out.update({k: data.get(k, defaults[k]) for k in defaults})
        return out
    except Exception:
        return defaults


def _humanize_outage(seconds: int) -> str:
    """Short human duration for outage cards: '4 min', '1 hr 12 min', '2 days 3 hr'."""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds} sec"
    m, s = divmod(seconds, 60)
    if m < 60:
        return f"{m} min"
    h, m = divmod(m, 60)
    if h < 24:
        return f"{h} hr {m} min" if m else f"{h} hr"
    d, h = divmod(h, 24)
    unit = "day" if d == 1 else "days"
    return f"{d} {unit} {h} hr" if h else f"{d} {unit}"


def parse_reachability_log(path, min_seconds: int = 180) -> list:
    """Parse the reachability log written by dashboard_server.py and return the
    list of *significant* node outages — those lasting at least min_seconds. The
    probe runs every 60s and the default alert threshold is 3 consecutive
    failures (~180s), so this filters out single-probe blips while keeping any
    outage long enough to have mattered. An in-progress outage is always kept.

    Each record: {"start": datetime, "end": datetime|None,
                  "duration_s": int, "ongoing": bool}. Most-recent first."""
    line_re = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s+(.*)$")
    outages, open_start = [], None
    try:
        if not path.exists():
            return []
        with open(path, encoding="utf-8") as f:
            for line in f:
                m = line_re.match(line.strip())
                if not m:
                    continue
                try:
                    ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    continue
                msg = m.group(2)
                if "-> unreachable" in msg or "probe: unreachable" in msg:
                    if open_start is None:
                        open_start = ts
                elif "-> reachable" in msg or "probe: reachable" in msg:
                    if open_start is not None:
                        outages.append({"start": open_start, "end": ts,
                                        "duration_s": int((ts - open_start).total_seconds()),
                                        "ongoing": False})
                        open_start = None
    except Exception:
        return []
    if open_start is not None:
        outages.append({"start": open_start, "end": None, "duration_s": 0, "ongoing": True})
    sig = [o for o in outages if o["ongoing"] or o["duration_s"] >= min_seconds]
    sig.sort(key=lambda o: o["start"], reverse=True)
    return sig


def parse_modem_log(path) -> list:
    """Parse bpq_modem.log (written by dashboard_server.py's modem monitor) into
    per-modem outage records. Unlike the BPQ probe, a TCP port either accepts or
    refuses — there are no single-probe blips — so every outage is a real Direwolf
    crash and we keep them all.

    Each record: {"name", "start": datetime, "end": datetime|None, "duration_s",
                  "restart_attempts": int, "gave_up": bool, "ongoing": bool}.
    Most-recent first."""
    line_re = re.compile(r"^\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\]\s+(.*?):\s+(.*)$")
    open_outage, records = {}, []
    try:
        if not path.exists():
            return []
        with open(path, encoding="utf-8") as f:
            for line in f:
                m = line_re.match(line.strip())
                if not m:
                    continue
                try:
                    ts = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    continue
                name, msg = m.group(2), m.group(3)
                if "-> down" in msg or msg.startswith("startup probe: down"):
                    open_outage.setdefault(name, {"start": ts, "restart_attempts": 0, "gave_up": False})
                elif "-> up" in msg or msg.startswith("startup probe: up"):
                    o = open_outage.pop(name, None)
                    if o:
                        records.append({"name": name, "start": o["start"], "end": ts,
                                        "duration_s": int((ts - o["start"]).total_seconds()),
                                        "restart_attempts": o["restart_attempts"],
                                        "gave_up": o["gave_up"], "ongoing": False})
                elif "auto-restart attempt" in msg and name in open_outage:
                    am = re.search(r"attempt (\d+)", msg)
                    if am:
                        open_outage[name]["restart_attempts"] = max(
                            open_outage[name]["restart_attempts"], int(am.group(1)))
                elif "gave up" in msg and name in open_outage:
                    open_outage[name]["gave_up"] = True
    except Exception:
        return []
    for name, o in open_outage.items():
        records.append({"name": name, "start": o["start"], "end": None, "duration_s": 0,
                        "restart_attempts": o["restart_attempts"],
                        "gave_up": o["gave_up"], "ongoing": True})
    records.sort(key=lambda r: r["start"], reverse=True)
    return records


# ─── HISTORY DATABASE ────────────────────────────────────────────────────────────
DB_FILE = "bpq_history.db"

def db_open(script_dir: Path):
    import sqlite3
    conn = sqlite3.connect(str(script_dir / DB_FILE))
    conn.row_factory = sqlite3.Row
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS bbs_callers(
            call TEXT PRIMARY KEY, connects INTEGER DEFAULT 0,
            is_partner INTEGER DEFAULT 0, modes TEXT DEFAULT '', grid TEXT DEFAULT '',
            first_seen TEXT DEFAULT '', last_seen TEXT DEFAULT '', freqs TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS bbs_msgs(
            call TEXT PRIMARY KEY, received INTEGER DEFAULT 0, sent INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS gateway_users(
            call TEXT PRIMARY KEY, sessions INTEGER DEFAULT 0,
            bytes_sent INTEGER DEFAULT 0, bytes_rcvd INTEGER DEFAULT 0,
            msgs INTEGER DEFAULT 0, grid TEXT DEFAULT '',
            client TEXT DEFAULT '', modes TEXT DEFAULT '', freqs TEXT DEFAULT '');
        CREATE TABLE IF NOT EXISTS station_dates(
            call TEXT, iso TEXT, PRIMARY KEY(call,iso));
        CREATE TABLE IF NOT EXISTS gateway_dates(
            call TEXT, iso TEXT, PRIMARY KEY(call,iso));
        CREATE TABLE IF NOT EXISTS forward_peers(
            peer TEXT, iso TEXT, attempts INTEGER DEFAULT 0,
            successes INTEGER DEFAULT 0, modes TEXT DEFAULT '',
            PRIMARY KEY(peer,iso));
        CREATE TABLE IF NOT EXISTS mode_connects(
            call TEXT, iso TEXT, mode TEXT, n INTEGER DEFAULT 0,
            PRIMARY KEY(call,iso,mode));
        CREATE TABLE IF NOT EXISTS connect_events(
            utc TEXT, call TEXT, mode TEXT, dest TEXT, port INTEGER, freq INTEGER,
            secs INTEGER, rx INTEGER, tx INTEGER, rej INTEGER,
            PRIMARY KEY(utc,call));
        CREATE TABLE IF NOT EXISTS crashes(
            iso TEXT, dt TEXT, startup INTEGER DEFAULT 0, PRIMARY KEY(iso,dt));
        CREATE TABLE IF NOT EXISTS daily_msgs(
            iso TEXT PRIMARY KEY,
            msg_p INTEGER DEFAULT 0,
            msg_b INTEGER DEFAULT 0,
            msg_t INTEGER DEFAULT 0);
    """)
    # Migrate existing DB: add columns if they didn't exist yet
    for table, col, defval in [("bbs_callers", "first_seen", "''"),
                               ("bbs_callers", "last_seen", "''"),
                               ("bbs_callers", "freqs", "''"),
                               ("bbs_callers", "access", "''"),
                               ("gateway_users", "freqs", "''")]:
        try:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} TEXT DEFAULT {defval}")
        except Exception:
            pass  # column already exists
    conn.commit()
    return conn


def db_load(conn, s: Stats):
    """Load historical data from DB into Stats, filling gaps where log files are gone."""
    c = conn.cursor()
    for row in c.execute("SELECT * FROM bbs_callers"):
        call = row["call"]
        db_freqs = {int(x) for x in (row["freqs"] or "").split(",") if x}
        db_access = set((row["access"] or "").split(",")) - {""}
        db_modes  = set((row["modes"] or "").split(",")) - {""}
        # Older rows hold only the bare "VARA" the ConnectLog writes. Pin it to
        # VARA HF / VARA FM from the row's own frequencies (leaving out any
        # this run saw on a Data2G port). Otherwise a station's VARA HF history
        # would vanish the day it first connects on Data2G, because a bare
        # VARA is dropped once any specific VARA-driver mode is known.
        if "VARA" in db_modes and not (db_modes & VARA_FAMILY):
            d2g_freqs = {f for p, fs in s.bbs_callers.get(call, {}).get("port_freqs", {}).items()
                         if PORT_MODES.get(p) == MODE_DATA2G for f in fs}
            db_modes |= resolve_modes(db_modes, db_freqs - d2g_freqs) & VARA_FAMILY
        if call not in s.bbs_callers:
            s.bbs_callers[call] = {
                "connects": row["connects"], "grid": row["grid"] or "",
                "modes": db_modes,
                "freqs": db_freqs, "access": db_access
            }
        else:
            e = s.bbs_callers[call]
            e["connects"] = max(e["connects"], row["connects"])
            e["modes"].update(db_modes)
            if not e.get("grid") and row["grid"]: e["grid"] = row["grid"]
            e.setdefault("freqs", set()).update(db_freqs)
            e.setdefault("access", set()).update(db_access)
        if row["is_partner"]: s.inbound_b2_calls.add(call)

    for row in c.execute("SELECT * FROM bbs_msgs"):
        call = row["call"]
        cur  = s.inbound_b2_msgs.get(call, {"received":0,"sent":0})
        s.inbound_b2_msgs[call] = {
            "received": max(cur["received"], row["received"]),
            "sent":     max(cur["sent"],     row["sent"])
        }

    for row in c.execute("SELECT * FROM gateway_users"):
        call = row["call"]
        db_freqs = {int(x) for x in (row["freqs"] or "").split(",") if x}
        if call not in s.gateway_users:
            s.gateway_users[call] = {
                "sessions": row["sessions"], "bytes_sent": row["bytes_sent"],
                "bytes_rcvd": row["bytes_rcvd"], "msgs": row["msgs"],
                "grid": row["grid"] or "", "client": row["client"] or "",
                "dates": [], "modes": set((row["modes"] or "").split(",")) - {""},
                "freqs": db_freqs
            }
        else:
            gv = s.gateway_users[call]
            gv["sessions"]   = max(gv["sessions"],   row["sessions"])
            gv["bytes_sent"] = max(gv["bytes_sent"], row["bytes_sent"])
            gv["bytes_rcvd"] = max(gv["bytes_rcvd"], row["bytes_rcvd"])
            gv["msgs"]       = max(gv["msgs"],        row["msgs"])
            if not gv.get("grid")   and row["grid"]:   gv["grid"]   = row["grid"]
            if not gv.get("client") and row["client"]: gv["client"] = row["client"]
            gv["modes"].update((row["modes"] or "").split(",")); gv["modes"].discard("")
            gv.setdefault("freqs", set()).update(db_freqs)

    for row in c.execute("SELECT * FROM gateway_dates"):
        call = row["call"]
        if call in s.gateway_users:
            d = s.gateway_users[call].setdefault("dates", [])
            if row["iso"] not in d:
                d.append(row["iso"])

    for row in c.execute("SELECT * FROM station_dates"):
        s.station_dates.setdefault(row["call"], set()).add(row["iso"])

    for row in c.execute("SELECT * FROM forward_peers"):
        peer = row["peer"]; iso = row["iso"]
        fp = s.forward_peers.setdefault(peer, {"attempts":0,"successes":0,"modes":set()})
        fp["attempts"]  = max(fp["attempts"],  row["attempts"])
        fp["successes"] = max(fp["successes"], row["successes"])
        fp["modes"].update((row["modes"] or "").split(",")); fp["modes"].discard("")
        s.forward_peers_daily.setdefault(peer, {}).setdefault(iso, {
            "attempts": row["attempts"], "successes": row["successes"],
            "modes": list((row["modes"] or "").split(","))
        })

    # Per-day, per-mode connect counts. A (caller, day) the logs just covered
    # is authoritative — skip the stored rows for it, since the same sessions
    # may have been filed under a different mode name by an earlier run (a
    # bare "VARA" before Data2G was recognised). Days whose logs are gone are
    # taken from the DB as they are.
    # Per-connect rows: the logs' own parse wins for a (time, session); the DB
    # supplies connects whose logs have rotated away.
    for row in c.execute("SELECT * FROM connect_events"):
        s.connect_events.setdefault((row["utc"], row["call"]), {
            k: row[k] for k in ("mode", "dest", "port", "freq", "secs", "rx", "tx", "rej")})

    covered = {(k[0], k[1]) for k in s.mode_connects}
    for row in c.execute("SELECT call, iso, mode, n FROM mode_connects"):
        if (row["call"], row["iso"]) not in covered:
            s.mode_connects[(row["call"], row["iso"], row["mode"])] = row["n"]

    seen = {(cd["iso"],cd["dt"]) for cd in s.crash_dates}
    for row in c.execute("SELECT * FROM crashes"):
        key = (row["iso"], row["dt"])
        if key not in seen:
            s.crash_dates.append({"iso":row["iso"],"dt":row["dt"],"startup":bool(row["startup"])})
            seen.add(key)

    # Daily message counts — survives BPQ32 log rotation. We use MAX so a
    # re-parse of current logs (which produces fresh numbers for recent days)
    # never loses data for older days whose log files are gone.
    for row in c.execute("SELECT iso, msg_p, msg_b, msg_t FROM daily_msgs"):
        iso = row["iso"]
        if not iso or len(iso) != 10: continue
        # Convert ISO YYYY-MM-DD to YYMMDD (s.daily key format)
        yymmdd = iso[2:4] + iso[5:7] + iso[8:10]
        s.daily[yymmdd]["msg_p"] = max(s.daily[yymmdd]["msg_p"], row["msg_p"] or 0)
        s.daily[yymmdd]["msg_b"] = max(s.daily[yymmdd]["msg_b"], row["msg_b"] or 0)
        s.daily[yymmdd]["msg_t"] = max(s.daily[yymmdd]["msg_t"], row["msg_t"] or 0)
    # Resync the all-time totals from the merged daily buckets so the KPI
    # initial render (before JS date filter runs) matches the sum of dailies.
    s.msg_personal = sum(d["msg_p"] for d in s.daily.values())
    s.msg_bulletin = sum(d["msg_b"] for d in s.daily.values())
    s.msg_nts      = sum(d["msg_t"] for d in s.daily.values())

    n = c.execute("SELECT COUNT(*) FROM station_dates").fetchone()[0]
    print(f"  History DB: {n} station-date records loaded")


def db_save(conn, s: Stats):
    """Write current Stats back to the database, merging with existing records."""
    c = conn.cursor()
    today = datetime.now().strftime("%Y-%m-%d")
    for call, cv in s.bbs_callers.items():
        is_p      = 1 if strip_ssid(call) in s.inbound_b2_calls else 0
        modes_str = ",".join(cv.get("modes", set()))
        dates     = sorted(s.station_dates.get(call, set()))
        last_seen = dates[-1] if dates else today
        freqs_str = ",".join(str(f) for f in sorted(cv.get("freqs", set())) if f)
        access_str = ",".join(sorted(cv.get("access", set())))
        c.execute("""INSERT INTO bbs_callers(call,connects,is_partner,modes,grid,first_seen,last_seen,freqs,access)
                     VALUES(?,?,?,?,?,?,?,?,?)
                     ON CONFLICT(call) DO UPDATE SET
                       connects=MAX(connects,excluded.connects),
                       is_partner=excluded.is_partner,
                       modes=CASE WHEN excluded.modes!='' THEN excluded.modes ELSE modes END,
                       grid=CASE WHEN excluded.grid!='' THEN excluded.grid ELSE grid END,
                       first_seen=CASE WHEN first_seen='' THEN excluded.first_seen ELSE first_seen END,
                       last_seen=MAX(last_seen,excluded.last_seen),
                       freqs=CASE WHEN excluded.freqs!='' THEN excluded.freqs ELSE freqs END,
                       access=CASE WHEN excluded.access!='' THEN excluded.access ELSE access END""",
                  (call, cv["connects"], is_p, modes_str, cv.get("grid",""),
                   today, last_seen, freqs_str, access_str))

    for call, md in s.inbound_b2_msgs.items():
        c.execute("""INSERT INTO bbs_msgs(call,received,sent) VALUES(?,?,?)
                     ON CONFLICT(call) DO UPDATE SET
                       received=MAX(received,excluded.received),
                       sent=MAX(sent,excluded.sent)""",
                  (call, md.get("received",0), md.get("sent",0)))

    for call, gv in s.gateway_users.items():
        gw_freqs_str = ",".join(str(f) for f in sorted(gv.get("freqs", set())) if f)
        c.execute("""INSERT INTO gateway_users(call,sessions,bytes_sent,bytes_rcvd,msgs,grid,client,modes,freqs)
                     VALUES(?,?,?,?,?,?,?,?,?)
                     ON CONFLICT(call) DO UPDATE SET
                       sessions=MAX(sessions,excluded.sessions),
                       bytes_sent=MAX(bytes_sent,excluded.bytes_sent),
                       bytes_rcvd=MAX(bytes_rcvd,excluded.bytes_rcvd),
                       msgs=MAX(msgs,excluded.msgs),
                       grid=CASE WHEN excluded.grid!='' THEN excluded.grid ELSE grid END,
                       client=CASE WHEN excluded.client!='' THEN excluded.client ELSE client END,
                       modes=CASE WHEN excluded.modes!='' THEN excluded.modes ELSE modes END,
                       freqs=CASE WHEN excluded.freqs!='' THEN excluded.freqs ELSE freqs END""",
                  (call, gv["sessions"], gv["bytes_sent"], gv["bytes_rcvd"],
                   gv.get("msgs",0), gv.get("grid",""), gv.get("client",""),
                   ",".join(gv.get("modes",set())), gw_freqs_str))

    for call, gv in s.gateway_users.items():
        for iso in gv.get("dates", []):
            c.execute("INSERT OR IGNORE INTO gateway_dates(call,iso) VALUES(?,?)", (call,iso))

    for call, dates in s.station_dates.items():
        for iso in dates:
            c.execute("INSERT OR IGNORE INTO station_dates(call,iso) VALUES(?,?)", (call,iso))

    for peer, days in s.forward_peers_daily.items():
        for iso, pv in days.items():
            c.execute("""INSERT INTO forward_peers(peer,iso,attempts,successes,modes) VALUES(?,?,?,?,?)
                         ON CONFLICT(peer,iso) DO UPDATE SET
                           attempts=MAX(attempts,excluded.attempts),
                           successes=MAX(successes,excluded.successes),
                           modes=CASE WHEN excluded.modes!='' THEN excluded.modes ELSE modes END""",
                      (peer, iso, pv["attempts"], pv["successes"], ",".join(pv.get("modes",[]))))

    # Replace each (caller, day)'s mode counts as a set, so a day re-parsed
    # with better mode names doesn't leave the old names' counts behind.
    for call, iso in {(k[0], k[1]) for k in s.mode_connects}:
        c.execute("DELETE FROM mode_connects WHERE call=? AND iso=?", (call, iso))
    for (call, iso, mode), n in s.mode_connects.items():
        c.execute("INSERT INTO mode_connects(call,iso,mode,n) VALUES(?,?,?,?)",
                  (call, iso, mode, n))

    for (utc, label), ev in s.connect_events.items():
        c.execute("""INSERT OR REPLACE INTO connect_events(utc,call,mode,dest,port,freq,secs,rx,tx,rej)
                     VALUES(?,?,?,?,?,?,?,?,?,?)""",
                  (utc, label, ev["mode"], ev["dest"], ev["port"], ev["freq"],
                   ev["secs"], ev["rx"], ev["tx"], ev["rej"]))

    for cd in s.crash_dates:
        c.execute("INSERT OR IGNORE INTO crashes(iso,dt,startup) VALUES(?,?,?)",
                  (cd["iso"], cd["dt"], 1 if cd.get("startup") else 0))

    # Daily P/B/T message counts. Skip days with all zeros so we don't
    # populate the DB with empty rows. MAX on conflict means a re-parse
    # never reduces a previously-recorded count even if the source log
    # file has since been rotated away.
    for d, v in s.daily.items():
        if v["msg_p"] == 0 and v["msg_b"] == 0 and v["msg_t"] == 0:
            continue
        if not (isinstance(d, str) and len(d) == 6 and d.isdigit()):
            continue
        iso = "20" + d[:2] + "-" + d[2:4] + "-" + d[4:6]
        c.execute("""INSERT INTO daily_msgs(iso, msg_p, msg_b, msg_t) VALUES(?,?,?,?)
                     ON CONFLICT(iso) DO UPDATE SET
                       msg_p=MAX(msg_p, excluded.msg_p),
                       msg_b=MAX(msg_b, excluded.msg_b),
                       msg_t=MAX(msg_t, excluded.msg_t)""",
                  (iso, v["msg_p"], v["msg_b"], v["msg_t"]))

    conn.commit()
    n = c.execute("SELECT COUNT(*) FROM station_dates").fetchone()[0]
    print(f"  History DB: {n} station-date records saved")


def main():
    script_dir = Path(__file__).parent
    cfg_path   = script_dir / "bpq_dashboard.cfg"
    cfg_user, cfg_pass, cfg_token, cfg_manual_users = "", "", "", []
    cfg_sysop_user, cfg_sysop_pass = "", ""

    cfg = configparser.ConfigParser()
    if os.path.exists(cfg_path):
        cfg.read(cfg_path)

    # Station identity overrides — must run before cfg_self_calls' default
    # below (that default reads HOME_CALL/OP_CALL), and before argparse
    # builds its --logdir/--out defaults from LOG_DIR/OUT_FILE.
    global LOG_DIR, OUT_FILE, HOME_CALL, HOME_GRID, HOME_LAT, HOME_LNG, OP_CALL, LOCATION
    global PORT_MODES, MESH_USER_RE
    if cfg.has_section("station"):
        st = cfg["station"]
        HOME_CALL = st.get("home_call", fallback=HOME_CALL).upper()
        HOME_GRID = st.get("home_grid", fallback=HOME_GRID)
        HOME_LAT  = st.getfloat("home_lat", fallback=HOME_LAT)
        HOME_LNG  = st.getfloat("home_lng", fallback=HOME_LNG)
        OP_CALL   = st.get("op_call", fallback=OP_CALL).upper()
        LOCATION  = st.get("location", fallback=LOCATION)
        LOG_DIR   = st.get("log_dir", fallback=LOG_DIR)
        OUT_FILE  = st.get("out_file", fallback=OUT_FILE)

    cfg_self_calls   = {HOME_CALL.upper(), OP_CALL.upper()}  # default: dashboard's own calls
    cfg_system_calls = {"SWITCH"}                             # default: known internal pseudonyms
    if os.path.exists(cfg_path):
        cfg_user  = cfg.get("qrz", "username", fallback="")
        cfg_pass  = cfg.get("qrz", "password", fallback="")
        cfg_token = cfg.get("bpq", "token", fallback="")
        # Manual BBS user list — comma-separated callsigns under [bbs_users] calls=
        cfg_manual_users = [c.strip().upper() for c in
                            cfg.get("bbs_users", "calls", fallback="").split(",")
                            if c.strip()]
        # Sysop credentials for BPQ32 web interface (HTTP Basic Auth)
        cfg_sysop_user = cfg.get("sysop", "username", fallback="")
        cfg_sysop_pass = cfg.get("sysop", "password", fallback="")
        # Classification overrides — comma-separated, applied via classify_call()
        more_self = [c.strip().upper() for c in
                     cfg.get("classification", "self_calls", fallback="").split(",") if c.strip()]
        if more_self:
            cfg_self_calls = set(more_self)
        more_sys = [c.strip().upper() for c in
                    cfg.get("classification", "system_calls", fallback="").split(",") if c.strip()]
        if more_sys:
            cfg_system_calls = set(more_sys)

    parser = argparse.ArgumentParser(description="BPQ32 log dashboard with QRZ callsign lookup")
    parser.add_argument("--days", type=int, default=DAYS_BACK,
                        help="Days of logs to include (0 = all, default: all)")
    parser.add_argument("--logdir",   default=LOG_DIR)
    parser.add_argument("--out",      default=OUT_FILE)
    parser.add_argument("--qrz-user", default=cfg_user)
    parser.add_argument("--qrz-pass", default=cfg_pass)
    parser.add_argument("--bpq-token", default=cfg_token,
                        help="BPQ32 web auth token (the M... part of your BPQ32 web URL)")
    parser.add_argument("--no-qrz",   action="store_true", help="Skip QRZ, use grids only")
    args = parser.parse_args()

    # Offer to save credentials on first use (skip when running non-interactively)
    if args.qrz_user and args.qrz_pass and not os.path.exists(cfg_path) and sys.stdin.isatty():
        save = input(f"\nSave QRZ credentials to {cfg_path}? [y/N] ").strip().lower()
        if save == "y":
            cfg = configparser.ConfigParser()
            cfg["qrz"] = {"username": args.qrz_user, "password": args.qrz_pass}
            if args.bpq_token:
                cfg["bpq"] = {"token": args.bpq_token}
            with open(cfg_path, "w") as f:
                cfg.write(f)
            print(f"Saved to {cfg_path}")

    # BPQ32 web token — prompt interactively if not in config
    bpq_token = getattr(args, "bpq_token", "") or cfg_token
    if not bpq_token and sys.stdin.isatty():
        print("\nBPQ32 web interface token not configured.")
        print("  Open http://127.0.0.1:8010/Mail/Users in your browser.")
        print("  Copy the part after the '?' in the URL (e.g. M000061557FE0)")
        tok = input("  Enter token (or press Enter to skip): ").strip()
        if tok:
            bpq_token = tok
            # Save to config
            cfg2 = configparser.ConfigParser()
            if os.path.exists(cfg_path):
                cfg2.read(cfg_path)
            if "bpq" not in cfg2:
                cfg2["bpq"] = {}
            cfg2["bpq"]["token"] = tok
            with open(cfg_path, "w") as f:
                cfg2.write(f)
            print(f"  Token saved to {cfg_path}")

    if not os.path.isdir(args.logdir):
        print(f"ERROR: Log directory not found: {args.logdir}")
        sys.exit(1)

    print(f"\nScanning logs: {args.logdir}  ({'all files' if args.days == 0 else f'last {args.days} day(s)'})")
    files = find_logs(args.logdir, args.days)
    for k, v in files.items():
        print(f"  {k:10s}: {len(v)} file(s)")

    # Which modem sits on which BPQ port — read from bpq32.cfg (one level above
    # the log directory), with [modes] port_N = Name overrides. This is what
    # lets a Data2G or soundmodem session be told apart from VARA / AX.25.
    bpq_cfg = (cfg.get("modes", "bpq_cfg", fallback="").strip()
               or str(Path(args.logdir).parent / "bpq32.cfg"))
    PORT_MODES = load_port_modes(bpq_cfg)
    if cfg.has_section("modes"):
        for key, val in cfg["modes"].items():
            pm = re.fullmatch(r"port_(\d+)", key)
            if pm and val.strip():
                PORT_MODES[int(pm.group(1))] = val.strip()
                if val.strip() not in ("AX.25", "TELNET", "NETROM", "VARA"):
                    PORT_SPECIFIC_MODES.add(val.strip())
        # Telnet login names the mesh bridge uses (default: any name containing "mesh")
        mesh_users = [u.strip() for u in
                      cfg.get("modes", "mesh_users", fallback="").split(",") if u.strip()]
        if mesh_users:
            MESH_USER_RE = re.compile(
                "^(?:" + "|".join(re.escape(u) for u in mesh_users) + ")$", re.IGNORECASE)
    print("  port modes: " + (", ".join(f"{p}={m}" for p, m in sorted(PORT_MODES.items()))
                              or "none found"))

    s = Stats()
    print("\nParsing...")
    parse_debug(files["debug"], s)
    parse_cms_access(files["cms"], s)
    mesh_logins = parse_telnet_log(files["telnet"])
    print(f"  mesh logins: {sum(len(v) for v in mesh_logins.values())}")
    vara_sessions = load_vara_sessions(bpq_cfg)
    for _p, _v in sorted(vara_sessions.items()):
        print(f"  VARA log, port {_p}: {_v['log']} ({_v['start']:%Y-%m-%d} to {_v['end']:%Y-%m-%d})")
    bbs_sessions = parse_bbs_sessions(files["bbs"])
    parse_connect_log(files["connect"], s, mesh_logins, vara_sessions, bbs_sessions)
    parse_bbs_log(files["bbs"], s)
    apply_port_modes(s)

    # Load history DB — adds data from log files that no longer exist on disk
    print("\nLoading history database...")
    db_conn = db_open(script_dir)
    # Snapshot who was known BEFORE this run — to detect new guests
    known_before = set(r[0] for r in db_conn.execute("SELECT call FROM bbs_callers WHERE is_partner=0"))
    db_load(db_conn, s)

    # Fetch authoritative partner + user lists from BPQ32 web interface
    # (uses sysop credentials + cookie session; cached on disk for 1 hour)
    print("\nFetching BPQ32 partner + user lists...")
    bpq_lists = fetch_bpq_lists(script_dir,
                                sysop_user=cfg_sysop_user,
                                sysop_pass=cfg_sysop_pass)
    fwd_partners = bpq_lists["partners"]
    bpq_users    = bpq_lists["users"]
    print(f"  Source: {bpq_lists['source']}  partners={len(fwd_partners)}  users={len(bpq_users)}")

    # Replace the B2-inferred partner set with the authoritative configured list.
    # Anyone who connects but isn't a configured partner is a Guest, even if they used B2.
    if fwd_partners:
        s.inbound_b2_calls = set(fwd_partners)

    # Build a synthetic bbs_web_users dict from the fetched user list so the
    # downstream merge code (which seeds s.bbs_callers from this dict) keeps working.
    bbs_web_users = {call: {"last_connect": "", "last_iso": "", "home_bbs": "", "name": ""}
                     for call in bpq_users}

    # Merge manually specified users from bbs_users.txt
    manual_users = load_manual_bbs_users(script_dir)
    for call, info in manual_users.items():
        if call not in bbs_web_users:
            bbs_web_users[call] = info

    # Merge manually listed callsigns from config [bbs_users] calls=
    if cfg_manual_users:
        added = 0
        for call in cfg_manual_users:
            if call and call not in s.bbs_callers:
                s.bbs_callers[call] = {"connects":0,"modes":set(),"grid":"",
                                       "last_connect":"manual","home_bbs":""}
                added += 1
        if added:
            print(f"  Manual BBS users added from config: {added}")
    for call, info in bbs_web_users.items():
        base = call
        last_iso = info.get("last_iso", "")
        if base not in s.bbs_callers:
            s.bbs_callers[base] = {"connects": 0, "modes": set(), "grid": "",
                                   "last_connect": info.get("last_connect",""),
                                   "home_bbs": info.get("home_bbs","")}
        else:
            if not s.bbs_callers[base].get("last_connect"):
                s.bbs_callers[base]["last_connect"] = info.get("last_connect","")
            s.bbs_callers[base]["home_bbs"] = info.get("home_bbs","")
        # Store the last connect date in station_dates so date filtering works
        if last_iso:
            s.station_dates.setdefault(base, set()).add(last_iso)

    # Scrub any non-callsign entries that leaked in from log parsers
    # Valid ham callsigns: prefix + digit + suffix, always contains at least one digit
    import re as _re
    _valid = _re.compile(r"^[A-Z0-9]{1,3}[0-9][A-Z]{1,4}(-\d+)?$")
    for d in [s.bbs_callers, s.gateway_users]:
        bad = [k for k in d if not _valid.match(strip_ssid(k))]
        for k in bad:
            del d[k]
            if bad:
                print(f"  Removed invalid callsign(s): {bad}")

    # Filter out self/rms/system callsigns from the BBS table — these are not
    # real BBS users (they're our own callsigns or BPQ-internal pseudonyms).
    # The operator's own call (OP_CALL) is kept: the sysop logging in from the
    # field is a real node/BBS session worth seeing, unlike the station's own
    # auto-connects under HOME_CALL.
    _filtered_out = []
    for call in list(s.bbs_callers.keys()):
        if strip_ssid(call) == OP_CALL:
            continue
        bucket = classify_call(call, fwd_partners, bpq_users,
                               cfg_self_calls, cfg_system_calls)
        if bucket in ("self", "rms", "system"):
            del s.bbs_callers[call]
            _filtered_out.append(f"{call}({bucket})")
    if _filtered_out:
        print(f"  Filtered out {len(_filtered_out)} non-user callsign(s): {_filtered_out}")

    # Detect new guest BBS users (not seen in any previous run)
    for call in list(s.bbs_callers.keys()):
        base = strip_ssid(call)
        if base not in s.inbound_b2_calls and base not in known_before and base != OP_CALL:
            s.new_bbs_guests.add(base)
    if s.new_bbs_guests:
        print(f"  New guest BBS users: {sorted(s.new_bbs_guests)}")

    all_calls = sorted({
        strip_ssid(c) for c in list(s.bbs_callers) + list(s.gateway_users)
        if not strip_ssid(c).startswith(HOME_CALL)
    })
    print(f"\nCallsigns to resolve: {len(all_calls)}")
    print(f"Grids from logs:      {len(s.grids)}")

    qrz = None
    if not args.no_qrz:
        if args.qrz_user and args.qrz_pass:
            print(f"\nQRZ: {args.qrz_user}")
            qrz = QRZClient(args.qrz_user, args.qrz_pass)
        else:
            print("\nNo QRZ credentials — grid fallback only.")
            print("Use --qrz-user / --qrz-pass or create bpq_dashboard.cfg")

    print("\nResolving locations...")
    geo = resolve_geo(all_calls, s, qrz)

    via_qrz  = sum(1 for v in geo.values() if v and v.get("source")=="qrz")
    via_grid = sum(1 for v in geo.values() if v and v.get("source")=="grid")
    resolved = via_qrz + via_grid
    print(f"\n  QRZ: {via_qrz}  grid: {via_grid}  unresolved: {len(all_calls)-resolved}")

    # Read shared node-state from the dashboard server's liveness probe.
    # When reachable=False we skip the (slow) per-page node fetches entirely
    # so the rebuild stays fast and the UI consistently shows stale-vs-live.
    node_state = read_node_state(script_dir)
    if node_state["reachable"] is False:
        print(f"\nNode marked unreachable (probe at {node_state.get('last_probe')}) — skipping node fetches")
        node_stats = {"ok": False}
        node_ports = []
        node_users = []
    else:
        print("\nFetching node status...")
        node_stats = fetch_node_stats()
        node_ports = fetch_node_ports()
        node_users = fetch_node_users()
        if node_stats.get("ok"):
            print(f"  Version: {node_stats['version']}  Uptime: {node_stats['uptime']}")
            print(f"  Buffers: {node_stats['buffers_cur']}/{node_stats['buffers_max']}")
            print(f"  Ports: {len(node_ports)}  Active sessions: {len(node_users)}")
        else:
            print("  Node fetch returned no data (probe state may be stale)")

    # Surface significant node outages (from the server's reachability log) as
    # dated cards in the events panel. Single-probe blips are filtered out.
    outages = parse_reachability_log(script_dir / "bpq_reachability.log")
    for o in outages:
        start_d = o["start"].strftime("%Y-%m-%d")
        start_t = o["start"].strftime("%I:%M %p").lstrip("0")
        start_ts = o["start"].strftime("%Y-%m-%d %H:%M:%S")
        if o["ongoing"]:
            s.alerts.append({
                "type": "warn", "date": start_d, "ts": start_ts,
                "title": "BBS outage in progress",
                "body": f"Node went unreachable at {start_t} on {start_d} and has not recovered."})
        else:
            end_d = o["end"].strftime("%Y-%m-%d")
            end_t = o["end"].strftime("%I:%M %p").lstrip("0")
            dur   = _humanize_outage(o["duration_s"])
            if end_d == start_d:
                body = f"Node unreachable from {start_t} to {end_t} on {start_d}."
            else:
                body = f"Node unreachable from {start_t} on {start_d} to {end_t} on {end_d}."
            s.alerts.append({
                "type": "warn", "date": start_d, "ts": start_ts,
                "title": f"BBS outage — unreachable for {dur}",
                "body": body})
    if outages:
        print(f"  Reachability log: {len(outages)} significant outage(s) surfaced")

    # Surface modem (Direwolf) crashes / auto-restarts as dated event cards.
    modem_outages = parse_modem_log(script_dir / "bpq_modem.log")
    for o in modem_outages:
        nm      = o["name"]
        _otype  = ((node_state.get("modems") or {}).get(nm) or {}).get("type")
        what    = ("BPQ32 program" if _otype == "process"
                   else "Soundmodem" if _otype == "soundmodem"
                   else "VARA" if "vara" in nm.lower() else "Direwolf")
        _noun   = "" if _otype == "process" else " modem"
        start_d = o["start"].strftime("%Y-%m-%d")
        start_t = o["start"].strftime("%I:%M %p").lstrip("0")
        if o["ongoing"]:
            if o["gave_up"]:
                title = f"{nm}{_noun} down — auto-restart failed"
                body  = (f"{what} stopped at {start_t} on {start_d}; {o['restart_attempts']} "
                         f"auto-restart attempt(s) failed." + ("" if _otype == "process" else " Check the soundcard / USB connection."))
            else:
                title = f"{nm}{_noun} down"
                body  = f"{what} stopped responding at {start_t} on {start_d}."
        else:
            dur   = _humanize_outage(o["duration_s"])
            end_d = o["end"].strftime("%Y-%m-%d")
            end_t = o["end"].strftime("%I:%M %p").lstrip("0")
            span  = (f"{start_t} to {end_t} on {start_d}" if end_d == start_d
                     else f"{start_t} on {start_d} to {end_t} on {end_d}")
            if o["gave_up"]:
                title = f"{nm}{_noun} outage — down {dur}"
                body  = (f"{what} down {span}. {o['restart_attempts']} auto-restart "
                         f"attempt(s) failed; recovered after manual intervention.")
            elif o["restart_attempts"]:
                title = f"{nm}{_noun} restarted — down {dur}"
                body  = (f"{what} stopped and was auto-restarted "
                         f"({o['restart_attempts']} attempt(s)); down {span}.")
            else:
                title = f"{nm}{_noun} outage — down {dur}"
                body  = f"{what} down {span}."
        start_ts = o["start"].strftime("%Y-%m-%d %H:%M:%S")
        s.alerts.append({"type": "warn", "date": start_d, "ts": start_ts, "title": title, "body": body})
    if modem_outages:
        print(f"  Modem log: {len(modem_outages)} modem event(s) surfaced")

    print("\nBuilding HTML...")
    # Load manually entered emails from DB
    email_overrides = {}
    try:
        import sqlite3 as _sq
        _conn = _sq.connect(str(script_dir / "bpq_history.db"))
        _conn.execute("CREATE TABLE IF NOT EXISTS emails(call TEXT PRIMARY KEY, email TEXT DEFAULT '')")
        for row in _conn.execute("SELECT call, email FROM emails WHERE email!=''"):
            email_overrides[row[0]] = row[1]
        _conn.close()
        if email_overrides:
            print(f"  DB emails loaded: {len(email_overrides)}")
    except Exception as e:
        print(f"  Could not load emails from DB: {e}")

    # Welcome-message ledger — which gateway users have already been sent the
    # welcome note. Server-side (SQLite) rather than per-browser localStorage,
    # so the record survives opening the dashboard on a different machine.
    welcomed = {}
    welcomed_bbs = {}
    try:
        import sqlite3 as _sq
        _conn = _sq.connect(str(script_dir / "bpq_history.db"))
        for _tbl, _dest in (("welcomed", welcomed), ("welcomed_bbs", welcomed_bbs)):
            _conn.execute(f"CREATE TABLE IF NOT EXISTS {_tbl}(call TEXT PRIMARY KEY, sent_at TEXT DEFAULT '')")
            for row in _conn.execute(f"SELECT call, sent_at FROM {_tbl}"):
                _dest[row[0]] = row[1] or ""
        _conn.close()
        if welcomed or welcomed_bbs:
            print(f"  Welcome ledger loaded: {len(welcomed)} Winlink, {len(welcomed_bbs)} BBS station(s)")
    except Exception as e:
        print(f"  Could not load welcome ledger from DB: {e}")
    # Build metadata about the list fetch for the freshness pill.
    # Also write a render-time WARNING if the fetch was fully unavailable so
    # the failure is captured in both the UI and the log.
    lists_meta = {
        "source":         bpq_lists.get("source", "none"),
        "fetched_at":     bpq_lists.get("fetched_at", 0),
        "partners_count": len(fwd_partners),
        "users_count":    len(bpq_users),
    }
    if lists_meta["source"] == "none":
        _log_fetch(script_dir, "WARNING: rendering dashboard with no list data (classification degraded)")

    html = build_html(s, geo, args.days, email_overrides,
                      node_stats=node_stats, node_ports=node_ports,
                      node_users=node_users,
                      lists_meta=lists_meta,
                      node_state=node_state,
                      welcomed=welcomed,
                      welcomed_bbs=welcomed_bbs)

    # Save updated history to DB before writing HTML
    print("\nSaving history database...")
    db_save(db_conn, s)
    db_conn.close()
    with open(args.out, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"\nDone: {os.path.abspath(args.out)}")
    print(f"    CMS polls:    {s.cms_polls}")
    print(f"    Inbound:      {s.inbound_total}")
    print(f"    GW users:     {len(s.gateway_users)}")
    print(f"    BBS callers:  {len(s.bbs_callers)}")
    print(f"    Crashes:      {max(0,s.crashes-1)}")
    print(f"    Map stations: {resolved+1}")
    print(f"\n-- Gateway users & dates ---------------------------")
    for call, gv in sorted(s.gateway_users.items()):
        dates = sorted(set(gv.get("dates", [])))
        print(f"  {call:12s}  sessions={gv['sessions']}  dates={dates}")
    print(f"\n-- BBS callers -------------------------------------")
    for call, cv in sorted(s.bbs_callers.items()):
        base  = strip_ssid(call)
        role  = "Partner" if base in s.inbound_b2_calls else "Guest"
        dates = sorted(s.station_dates.get(base, set()))
        print(f"  {call:12s}  [{role}]  connects={cv['connects']}  dates={dates}")


if __name__ == "__main__":
    _required = ['parse_debug','parse_cms_access','parse_connect_log','parse_bbs_log',
                 'parse_bpq_date','fetch_bbs_users','db_open','db_load','db_save','build_html']
    _missing = [f for f in _required if f not in globals()]
    if _missing:
        import sys as _sys
        print(f"FATAL: missing top-level functions: {_missing}")
        _sys.exit(1)
    main()
