"""
BPQ32 Dashboard Server — minimal local HTTP server.
Serves the dashboard HTML and provides an API endpoint for saving emails to the DB.
Runs on http://127.0.0.1:5999
"""

import json, os, sys, sqlite3, glob, subprocess, threading, time, configparser, smtplib
from pathlib import Path
from datetime import datetime, timedelta
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs
from urllib.request import urlopen, Request
from urllib.parse import urlencode
import base64
from email.mime.text import MIMEText

# Console prints must never kill the server: depending on how it's launched,
# stdout may be a cp1252 console that can't encode characters like '→'.
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

IS_WINDOWS = sys.platform.startswith("win")
# Console children spawned from this server must not pop a window: the server
# is usually orphaned from its launching console, so any console child would
# allocate its own visible window and steal focus. Windows-only flag.
_NO_WINDOW = subprocess.CREATE_NO_WINDOW if IS_WINDOWS else 0

if IS_WINDOWS:
    # Some launch contexts (e.g. dev tools) set this Windows security variable,
    # which stops cmd.exe from resolving bare exe names from the current
    # directory. start-bpq-wt.bat and the LAUNCH tab bats rely on exactly that
    # (bare `direwolf.exe` / `rigctld` after a cd), so scrub it here — otherwise
    # every child launched by this server silently fails with 'not recognized'.
    os.environ.pop("NoDefaultCurrentDirectoryInExePath", None)

    # Same idea for PATH: a dev-tool parent may prepend Unix lookalikes (GNU
    # timeout/find from Git's usr/bin), which hijack cmd builtins the bats rely
    # on (`timeout /t 60` → GNU timeout → "invalid time interval '/t'" → the WX
    # loop spins). Prepend the standard Windows dirs so the real tools always win
    # in every child this server launches. Windows-only: on Linux/Mac, PATH is
    # colon-separated and these Windows dirs don't exist — this block must not
    # run there, or it corrupts PATH for every subprocess this server launches.
    _sysroot = os.environ.get("SystemRoot", r"C:\Windows")
    os.environ["PATH"] = ";".join([
        os.path.join(_sysroot, "System32"),
        _sysroot,
        os.path.join(_sysroot, "System32", "Wbem"),
        os.path.join(_sysroot, "System32", "WindowsPowerShell", "v1.0"),
    ]) + ";" + os.environ.get("PATH", "")

SCRIPT_DIR = Path(__file__).parent
DB_FILE    = SCRIPT_DIR / "bpq_history.db"
HTML_FILE  = SCRIPT_DIR / "N4SFL_Dashboard.html"
PORT       = 5999

# ─── Welcome-message templates ────────────────────────────────────────────────
# Two independent templates: one for Winlink gateway users, one for BBS users.
# The BBS one starts life as a copy of the Winlink text (see
# _read_welcome_template) so the modal is never blank, but the moment the sysop
# saves it, the two diverge and can be edited separately.
WELCOME_TEMPLATE_FILE  = SCRIPT_DIR / "welcome_template.txt"
WELCOME_TEMPLATE_FILES = {
    "winlink": WELCOME_TEMPLATE_FILE,
    "bbs":     SCRIPT_DIR / "welcome_template_bbs.txt",
}

def _welcome_kind(v):
    """Normalize a ?kind= / body kind value. Anything unknown means Winlink,
    which is what every pre-BBS-column caller sent (i.e. nothing at all)."""
    return "bbs" if str(v or "").lower().strip() == "bbs" else "winlink"

# ─── Log watching ─────────────────────────────────────────────────────────────
LOG_DIR          = r"C:\Users\Jason\AppData\Roaming\BPQ32\Logs"
LOG_PATTERNS     = ["log_*_BBS.txt", "CMSAccess_*.log", "ConnectLog_*.log", "log_*_DEBUG.txt"]
CHECK_INTERVAL   = 30   # seconds between checking for log changes
REFRESH_COOLDOWN = 60   # minimum seconds between dashboard rebuilds

# ─── Liveness probe ───────────────────────────────────────────────────────────
PROBE_URL        = "http://127.0.0.1:8010/"
PROBE_TIMEOUT    = 2     # seconds — loopback, should be near-instant
PROBE_INTERVAL   = 60    # seconds between probes
NODE_STATE_FILE  = SCRIPT_DIR / "bpq_node_state.json"
REACHABILITY_LOG = SCRIPT_DIR / "bpq_reachability.log"
NOTIFY_LOG       = SCRIPT_DIR / "bpq_notifications.log"
CFG_FILE         = SCRIPT_DIR / "bpq_dashboard.cfg"

_last_refresh_ts = time.time()

# Shared node-state object. build_html reads it via the JSON file (separate
# process); handlers and probe thread access it directly via the lock.
_node_state = {
    "reachable":              None,    # None = not yet probed; True/False after
    "last_success":           None,    # ISO local datetime string
    "last_probe":             None,
    "consecutive_failures":   0,
    "downtime_start":         None,    # set when first failed probe of an outage
    "notified_down":          False,   # True after outage alert sent; reset on recovery
    "last_notify_attempt":    None,
    "last_notify_success":    None,
    "last_notify_error":      None,
    "recent_notify_failures": 0,
    "modems":                 {},    # name -> per-modem state (see _modem_state_default)
    "maintenance_until":      None,  # ISO ts — alerts suppressed until then (manual restart)
    "alerts_paused_until":    None,  # ISO ts — alerts suppressed until then (operator pause)
    "stack_stopped_at":       None,  # ISO ts — set while the operator has deliberately
                                     # shut the BPQ stack down from the dashboard
}
_node_state_lock = threading.Lock()
_notify_cfg      = {}     # populated at startup from [notifications] in cfg

# ─── Modem (Direwolf / VARA) monitoring ───────────────────────────────────────
MODEM_PROBE_TIMEOUT    = 2     # base seconds for the process-liveness probe
MODEM_FAIL_THRESHOLD   = 2     # consecutive failed probes before a modem is "down"
MODEM_RESTART_MAX      = 3     # give up + escalate after this many restarts per outage
MODEM_RESTART_COOLDOWN = 90    # min seconds between restart attempts (≥ one probe cycle)
MODEM_LOG              = SCRIPT_DIR / "bpq_modem.log"
_modems = []   # list of {name, type, host, port, exe, config, log, autorestart} from [modem:*] cfg

# ─── Full-stack restart ───────────────────────────────────────────────────────
# One-click "Restart BPQ Stack": a detached PowerShell script closes the whole
# BPQ32 stack (console, Mail, Chat, VARA, Direwolf, Hamlib, helper tabs) and
# relaunches start-bpq-wt.bat in the correct order. Detached so it survives
# regardless of what happens to this server's console.
RESTART_SCRIPT        = SCRIPT_DIR / ("restart_node.ps1" if IS_WINDOWS else "restart_node.sh")
RESTART_MAINTENANCE_S = 300   # suppress outage/modem alerts while the restart settles
STACK_STOP_SETTLE_S   = 90    # grace period after a shutdown before a successful
                              # probe is taken to mean "someone started it again"
                              # (the stack takes up to ~30s to actually close)

# ─── Alert pause (operator-initiated) ─────────────────────────────────────────
# "Pause Alerts" button on the dashboard: lets the operator silence email/SMS
# outage and modem alerts before deliberately powering the station off, without
# turning off monitoring itself. Auto-expires so a forgotten pause can't
# silence alerts forever.
ALERTS_PAUSE_HOURS = 1


def _ts_now_iso():
    """Local-time ISO timestamp string (seconds resolution)."""
    return datetime.now().strftime("%Y-%m-%dT%H:%M:%S")


def _ts_now_pretty():
    """Local 12-hour pretty time, e.g. '8:47 PM'."""
    return datetime.now().strftime("%I:%M %p").lstrip("0")


def _humanize_duration(seconds):
    """'8m 23s', '2 hr 13 min', '1 day 4 hr', etc."""
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    m, s = divmod(seconds, 60)
    if m < 60:
        return f"{m}m {s}s"
    h, m = divmod(m, 60)
    if h < 24:
        return f"{h} hr {m} min"
    d, h = divmod(h, 24)
    return f"{d} day {h} hr"


def _log_reachability(msg):
    try:
        with open(REACHABILITY_LOG, "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    except Exception:
        pass


def _log_notification(msg):
    try:
        with open(NOTIFY_LOG, "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    except Exception:
        pass


def _persist_node_state():
    """Write _node_state to disk so bpq_dashboard.py (separate process) can read it.
    Caller must hold _node_state_lock."""
    try:
        with open(NODE_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(_node_state, f, indent=2)
    except Exception as e:
        print(f"  Could not persist node state: {e}")


def _load_node_state_at_startup():
    """Restore last-known node state from disk if available — preserves
    notification gating and outage timing across server restarts."""
    if not NODE_STATE_FILE.exists():
        return
    try:
        with open(NODE_STATE_FILE, encoding="utf-8") as f:
            saved = json.load(f)
        with _node_state_lock:
            for k in _node_state:
                if k in saved:
                    _node_state[k] = saved[k]
        print(f"  Restored node state: reachable={_node_state['reachable']}, "
              f"notified_down={_node_state['notified_down']}")
    except Exception as e:
        print(f"  Could not restore node state: {e}")


def get_node_state():
    """Thread-safe snapshot of the current node state."""
    with _node_state_lock:
        return dict(_node_state)


def _in_maintenance():
    """True while a manual full-stack restart is settling. Caller must hold
    _node_state_lock. Suppresses outage/modem *alerts* (state tracking and the
    dashboard banner continue) so a deliberate restart doesn't page the operator."""
    mu = _node_state.get("maintenance_until")
    if not mu:
        return False
    try:
        return datetime.now() < datetime.fromisoformat(mu)
    except Exception:
        return False


def _alerts_paused():
    """True while the operator has manually paused alerts (e.g. before
    powering the station off on purpose). Caller must hold _node_state_lock.
    Auto-expires after ALERTS_PAUSE_HOURS so a forgotten pause can't silence
    alerts forever."""
    au = _node_state.get("alerts_paused_until")
    if not au:
        return False
    try:
        return datetime.now() < datetime.fromisoformat(au)
    except Exception:
        return False


def _stack_stopped():
    """True while the operator has deliberately shut the BPQ stack down from
    the dashboard (Stack > Shut Down). Caller must hold _node_state_lock.

    The node being unreachable is then expected, so outage and modem alerts
    stay suppressed — unlike the pause and maintenance windows this has NO
    auto-expiry, because a stack that was switched off stays off until someone
    switches it back on. Cleared by /api/restart-node in start/restart mode."""
    return bool(_node_state.get("stack_stopped_at"))


def liveness_probe():
    """Single GET against the BPQ32 loopback web port. No auth, no parsing.
    Returns True if BPQ responds with any HTTP status within timeout, else False."""
    try:
        with urlopen(PROBE_URL, timeout=PROBE_TIMEOUT) as r:
            r.read(1)   # touch the socket; status code presence alone is enough
        return True
    except Exception:
        return False


# ─── Notification helpers ────────────────────────────────────────────────────
_station_cfg = {"home_call": ""}


def _load_station_cfg():
    """Load [station] section from bpq_dashboard.cfg — overrides LOG_DIR/HTML_FILE
    and populates _station_cfg (home_call is used in notification text)."""
    global _station_cfg, LOG_DIR, HTML_FILE
    _station_cfg = {"home_call": ""}
    if not CFG_FILE.exists():
        return
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        if not cfg.has_section("station"):
            return
        st = cfg["station"]
        _station_cfg["home_call"] = st.get("home_call", fallback="").strip().upper()
        LOG_DIR   = st.get("log_dir", fallback=LOG_DIR)
        HTML_FILE = SCRIPT_DIR / st.get("out_file", fallback=HTML_FILE.name)
    except Exception as e:
        print(f"  Could not load station config: {e}")


def _gw_label():
    """'{HOME_CALL}-8' once configured, a generic fallback until then."""
    hc = _station_cfg.get("home_call") or ""
    return f"{hc}-8" if hc else "BPQ32 node"


def _call_prefix():
    """'{HOME_CALL} ' once configured, else no prefix at all."""
    hc = _station_cfg.get("home_call") or ""
    return f"{hc} " if hc else ""


def _load_notify_cfg():
    """Load [notifications] section from bpq_dashboard.cfg. Sets _notify_cfg."""
    global _notify_cfg
    _notify_cfg = {"enabled": False}
    if not CFG_FILE.exists():
        return
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        if not cfg.has_section("notifications"):
            return
        s = cfg["notifications"]
        _notify_cfg = {
            "enabled":              s.getboolean("enabled", fallback=False),
            "smtp_host":            s.get("smtp_host", fallback=""),
            "smtp_port":            s.getint("smtp_port", fallback=465),
            "smtp_user":            s.get("smtp_user", fallback=""),
            "smtp_pass":            s.get("smtp_pass", fallback=""),
            "from_addr":            s.get("from_addr", fallback=""),
            "email_to":             s.get("email_to", fallback=""),
            "sms_to":               s.get("sms_to", fallback="").strip(),
            # Twilio: when sid/token/from are all set, SMS goes out as a real
            # carrier message and sms_to is a plain phone number (+15551234567).
            # Left blank, SMS falls back to the old carrier email-to-SMS gateway
            # and sms_to stays an address like 5551234567@vtext.com.
            "twilio_sid":           s.get("twilio_sid", fallback="").strip(),
            "twilio_token":         s.get("twilio_token", fallback="").strip(),
            "twilio_from":          s.get("twilio_from", fallback="").strip(),
            # notify-hub: path to the shared notify-hub repo. When set, email and
            # SMS go out through it (its notify.toml decides recipients and
            # providers); email_to/sms_to still gate which channels are used.
            # Blank, or if the hub fails to load, the built-in senders are used.
            "notify_hub":           s.get("notify_hub", fallback="").strip(),
            "alert_after_failures": s.getint("alert_after_failures", fallback=3),
            # Text-message commands (see _run_sms_command). Off unless both set.
            "sms_commands":         s.getboolean("sms_commands", fallback=False),
            "command_pin":          s.get("command_pin", fallback="").strip(),
            "imap_host":            s.get("imap_host", fallback="").strip(),
            "imap_port":            s.getint("imap_port", fallback=993),
        }
        if _notify_cfg["enabled"]:
            print(f"  Notifications enabled (alert after "
                  f"{_notify_cfg['alert_after_failures']} consecutive failed probes)")
            _load_notify_hub()
            if _hub_cfg is not None:
                print(f"  Delivery: notify-hub ({_hub_cfg.path}), "
                      f"SMS via {_hub_cfg.sms.get('kind', 'twilio')}")
            else:
                print(f"  SMS channel: {'Twilio' if _twilio_ready() else 'carrier email gateway'}")
            if _notify_cfg["sms_commands"] and not _notify_cfg["command_pin"].isalnum():
                print("  Text commands NOT enabled: command_pin must be set (letters/digits)")
                _notify_cfg["command_pin"] = ""
    except Exception as e:
        print(f"  Could not load notification config: {e}")


def _send_email(to_addr, subject, body):
    """Send via SMTP_SSL. Returns (ok: bool, error_msg: str or '')."""
    if not to_addr:
        return (False, "no recipient configured")
    try:
        msg = MIMEText(body, _charset="utf-8")
        msg["Subject"] = subject
        msg["From"]    = _notify_cfg.get("from_addr", "")
        msg["To"]      = to_addr
        with smtplib.SMTP_SSL(_notify_cfg["smtp_host"],
                              _notify_cfg["smtp_port"], timeout=10) as smtp:
            smtp.login(_notify_cfg["smtp_user"], _notify_cfg["smtp_pass"])
            smtp.sendmail(_notify_cfg["from_addr"], [to_addr], msg.as_string())
        return (True, "")
    except Exception as e:
        return (False, f"{type(e).__name__}: {e}")


def _twilio_ready():
    """True when a real Twilio SMS can be sent. All three values are required;
    a half-filled config falls back to the carrier email gateway rather than
    failing every alert."""
    return all(_notify_cfg.get(k) for k in ("twilio_sid", "twilio_token", "twilio_from"))


def _send_twilio_sms(to_number, body):
    """Send a real carrier SMS via the Twilio REST API. Returns (ok, error).

    Deliberately urllib + basic auth rather than the twilio package: this
    project is standard-library-only so it runs on a bare BPQ32 host.

    This exists because the carrier email-to-SMS gateways died. Verizon's
    @vtext.com is scheduled to shut down 2027-03-31 and already drops much of
    its traffic to spam filtering, AT&T finished shutting down in June 2025,
    and T-Mobile's @tmomail.net is effectively gone. The failure mode is what
    makes them unusable for alerting: the sending SMTP server accepts the
    message and reports success, the carrier discards it silently, and nothing
    on this end can tell the difference. Twilio at least returns a status.
    """
    url = (f"https://api.twilio.com/2010-04-01/Accounts/"
           f"{_notify_cfg['twilio_sid']}/Messages.json")
    data = urlencode({"From": _notify_cfg["twilio_from"],
                      "To":   to_number,
                      "Body": body}).encode()
    auth = base64.b64encode(
        f"{_notify_cfg['twilio_sid']}:{_notify_cfg['twilio_token']}".encode()).decode()
    req = Request(url, data=data, method="POST")
    req.add_header("Authorization", f"Basic {auth}")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    try:
        with urlopen(req, timeout=15) as r:
            payload = json.loads(r.read().decode("utf-8", "replace"))
        # Twilio accepts with 201 and a status of queued/accepted. A message it
        # cannot deliver still 201s here and fails later, so log the sid to make
        # a delivery post-mortem possible in the Twilio console.
        return (True, "") if payload.get("sid") else (False, f"no sid in reply: {payload}")
    except Exception as e:
        detail = ""
        body_txt = getattr(e, "read", None)
        if body_txt:
            try:
                detail = " " + body_txt().decode("utf-8", "replace")[:200]
            except Exception:
                pass
        return (False, f"{type(e).__name__}: {e}{detail}")


_hub_cfg  = None    # notify_hub.Config when notify_hub is configured and loaded
_hub_send = None


def _load_notify_hub():
    """Import the shared notify-hub repo named by notify_hub in the cfg. Any
    failure is printed and the built-in senders stay in charge, so a broken hub
    can never silence alerts."""
    global _hub_cfg, _hub_send
    _hub_cfg = _hub_send = None
    hub_dir = _notify_cfg.get("notify_hub", "")
    if not hub_dir:
        return
    try:
        if hub_dir not in sys.path:
            sys.path.insert(0, hub_dir)
        from notify_hub import load_config, send
        cfg = load_config()
        if "bpq-dashboard" not in cfg.projects:
            raise ValueError("notify.toml has no [projects.bpq-dashboard]")
        _hub_cfg, _hub_send = cfg, send
    except Exception as e:
        print(f"  notify-hub NOT loaded ({type(e).__name__}: {e}); using built-in senders")


def _deliver_via_hub(kind, subject, body):
    """One channel through notify-hub. SMS bodies already carry the node label,
    so they go out verbatim as the hub's subject with no body."""
    try:
        if kind == "sms":
            result = _hub_send("bpq-dashboard", "alert", body, "",
                               config=_hub_cfg, channels_override=["sms"])
        else:
            result = _hub_send("bpq-dashboard", "alert", subject, body,
                               config=_hub_cfg, channels_override=["email"])
    except Exception as e:
        return (False, f"notify-hub {type(e).__name__}: {e}")
    return (True, "") if result.ok else (False, f"notify-hub: {result.summary()}")


def _deliver(kind, to_addr, subject, body):
    """Send one message on one channel. Single dispatch point so the alert
    senders and the retry queue always agree on how a channel is delivered."""
    if not to_addr:
        return (False, "no recipient configured")
    if _hub_cfg is not None:
        return _deliver_via_hub(kind, subject, body)
    if kind == "sms" and _twilio_ready():
        return _send_twilio_sms(to_addr, body)
    return _send_email(to_addr, subject, body)


def _record_notify_attempt(ok, error_msg):
    """Update notify-health fields. Caller must hold _node_state_lock."""
    _node_state["last_notify_attempt"] = _ts_now_iso()
    if ok:
        _node_state["last_notify_success"]    = _ts_now_iso()
        _node_state["recent_notify_failures"] = 0
        _node_state["last_notify_error"]      = None
    else:
        _node_state["recent_notify_failures"] += 1
        _node_state["last_notify_error"]      = error_msg


# --- Alert delivery retry queue ----------------------------------------------
# An SMTP send can fail for reasons that have nothing to do with the alert being
# correct. The same disruption that takes the modems down (a session lock, an
# adapter reset, an ISP blip) often takes DNS with it, and smtplib raises
# gaierror before the message ever reaches Gmail. Until this queue existed such
# an alert was logged as FAILED and dropped, while the state machine had already
# latched notified_down -- so the outage stayed unannounced until it recovered
# on its own.
#
# 2026-09-04 00:40 was exactly that: the "3 modems DOWN" email died on
# "getaddrinfo failed", and nothing further was sent for seven hours. Networking
# was fine again by 01:16 -- a single retry would have delivered it.
#
# Failed sends are parked here per-recipient and retried on the probe cadence
# with a widening backoff, so a batch where SMS got through and email did not
# re-sends only the email. Roughly an hour of attempts, then it gives up loudly
# rather than retrying forever.
ALERT_RETRY_BACKOFF_S = [60, 120, 300, 600, 900, 1800]
_pending_alerts       = []                  # list of dicts; see _queue_alert_retry
_pending_alerts_lock  = threading.Lock()


def _queue_alert_retry(to_addr, subject, body, kind, tag):
    """Park a failed send for a later attempt. Deduplicates on
    (recipient, subject) so one repeatedly-failing alert cannot pile up."""
    with _pending_alerts_lock:
        for pending in _pending_alerts:
            if pending["to"] == to_addr and pending["subject"] == subject:
                return
        _pending_alerts.append({
            "to": to_addr, "subject": subject, "body": body,
            "kind": kind, "tag": tag, "attempts": 0,
            "next_try": time.time() + ALERT_RETRY_BACKOFF_S[0],
        })


def _retry_pending_alerts():
    """Re-send anything on the queue whose backoff has elapsed. Called once per
    probe cycle. Every outcome is logged, so an alert that never arrived is
    always traceable in bpq_notifications.log."""
    now = time.time()
    with _pending_alerts_lock:
        due = [p for p in _pending_alerts if p["next_try"] <= now]
    for pending in due:
        ok, err = _deliver(pending["kind"], pending["to"],
                           pending["subject"], pending["body"])
        with _node_state_lock:
            _record_notify_attempt(ok, err)
            _persist_node_state()
        pending["attempts"] += 1
        done = ok or pending["attempts"] >= len(ALERT_RETRY_BACKOFF_S)
        if done:
            with _pending_alerts_lock:
                if pending in _pending_alerts:
                    _pending_alerts.remove(pending)
        if ok:
            _log_notification(f"{pending['tag']} retry OK ({pending['kind']}) to "
                              f"{pending['to']} on attempt {pending['attempts']} - "
                              f"{pending['subject']}")
        elif done:
            _log_notification(f"{pending['tag']} GAVE UP ({pending['kind']}) to "
                              f"{pending['to']} after {pending['attempts']} retries: "
                              f"{err} - {pending['subject']}")
        else:
            wait = ALERT_RETRY_BACKOFF_S[pending["attempts"]]
            pending["next_try"] = now + wait
            _log_notification(f"{pending['tag']} retry {pending['attempts']} failed "
                              f"({pending['kind']}) to {pending['to']}: {err} - "
                              f"next attempt in {wait}s")


def _send_alert(subject, email_body, sms_body, tag):
    """Send one alert to both configured channels, logging every attempt and
    queueing whatever failed. Single funnel for outage, recovery and modem
    alerts so all three get the same delivery guarantees."""
    for to_addr, body, kind in [(_notify_cfg.get("email_to"), email_body, "email"),
                                (_notify_cfg.get("sms_to"),   sms_body,   "sms")]:
        if not to_addr:
            continue
        ok, err = _deliver(kind, to_addr, subject, body)
        with _node_state_lock:
            _record_notify_attempt(ok, err)
            _persist_node_state()
        if ok:
            _log_notification(f"{tag} sent ({kind}) to {to_addr} - {subject}")
        else:
            _queue_alert_retry(to_addr, subject, body, kind, tag)
            _log_notification(f"{tag} FAILED ({kind}) to {to_addr}: {err} - "
                              f"queued for retry - {subject}")


def _fmt_iso_pretty(iso_str):
    """Convert an ISO local timestamp to '2026-04-21 8:47 PM' for display.
    Falls back to the raw string if parsing fails."""
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str)
        return f"{dt.strftime('%Y-%m-%d')} {dt.strftime('%I:%M %p').lstrip('0')}"
    except Exception:
        return iso_str


def _send_outage_alert():
    """Send outage email + SMS. Updates notify-health fields. Logs every attempt.
    All user-facing timestamps in the body are formatted as local 12-hour AM/PM
    for consistency with the dashboard's other timestamp displays."""
    if not _notify_cfg.get("enabled"):
        return
    last_success_pretty = (_fmt_iso_pretty(_node_state.get("last_success"))
                           or "never (since dashboard started)")
    downtime_iso        = _node_state.get("downtime_start") or _ts_now_iso()
    downtime_pretty     = _fmt_iso_pretty(downtime_iso)
    consec_fails        = _node_state.get("consecutive_failures", 0)
    if _node_state.get("last_success"):
        try:
            ls = datetime.fromisoformat(_node_state["last_success"])
            elapsed = _humanize_duration((datetime.now() - ls).total_seconds())
        except Exception:
            elapsed = "?"
    else:
        elapsed = "n/a"

    subj  = f"{_gw_label()} BBS unreachable"
    email_body = (
        f"BPQ32 is unreachable.\n"
        f"Last successful contact: {last_success_pretty} ({elapsed} ago).\n"
        f"Detected at: {downtime_pretty}.\n"
        f"Consecutive failed probes: {consec_fails}."
    )
    hhmm_now = datetime.now().strftime("%H:%M")
    if _node_state.get("last_success"):
        try:
            hhmm_last = datetime.fromisoformat(_node_state["last_success"]).strftime("%H:%M")
        except Exception:
            hhmm_last = "?"
    else:
        hhmm_last = "n/a"
    sms_body = f"{_gw_label()} DOWN {hhmm_now} last ok {hhmm_last}"
    if _sms_cmd_enabled() and _twilio_poll_creds():
        email_body += ("\n\nReply to the text with STACK <PIN> to restart the BPQ stack, "
                       "or STATUS <PIN>.")
        sms_body += ". Reply STACK + PIN to restart"

    _send_alert(subj, email_body, sms_body, "outage alert")


def _send_recovery_alert():
    """Send recovery email + SMS with outage duration. Caller has updated
    last_success but downtime_start is still populated. Timestamps formatted
    as local 12-hour AM/PM for consistency with the rest of the UI."""
    if not _notify_cfg.get("enabled"):
        return
    downtime_iso  = _node_state.get("downtime_start") or _ts_now_iso()
    recovery_iso  = _ts_now_iso()
    downtime_pretty = _fmt_iso_pretty(downtime_iso)
    recovery_pretty = _fmt_iso_pretty(recovery_iso)
    try:
        d_start = datetime.fromisoformat(downtime_iso)
        duration_s = (datetime.now() - d_start).total_seconds()
        duration   = _humanize_duration(duration_s)
    except Exception:
        duration_s = 0
        duration   = "?"

    subj = f"{_gw_label()} BBS recovered"
    email_body = (
        f"BPQ32 is reachable again.\n"
        f"Down from {downtime_pretty} to {recovery_pretty}.\n"
        f"Outage duration: {duration}."
    )
    hhmm_now = datetime.now().strftime("%H:%M")
    sms_body = f"{_gw_label()} UP {hhmm_now} down {duration}"

    _send_alert(subj, email_body, sms_body, "recovery alert")


def _apply_probe_result(reachable):
    """Single source of truth for state transitions. Caller must NOT hold the
    lock; this function takes it. Returns the previous reachable value so
    callers can detect transitions."""
    fired_outage = False
    fired_recovery = False
    need_rebuild = False
    duration_s = 0
    with _node_state_lock:
        prev = _node_state["reachable"]
        _node_state["last_probe"] = _ts_now_iso()
        if reachable:
            _node_state["consecutive_failures"] = 0
            _node_state["last_success"]         = _ts_now_iso()
            # BPQ answering again clears a deliberate shutdown, however it was
            # started — dashboard button, the start script, or by hand on the
            # BPQ machine. Without this, a manual start would leave alerts
            # suppressed and the "shut down" banner up indefinitely.
            if _node_state.get("stack_stopped_at"):
                try:
                    _stopped_age = (datetime.now() - datetime.fromisoformat(
                        _node_state["stack_stopped_at"])).total_seconds()
                except Exception:
                    _stopped_age = STACK_STOP_SETTLE_S + 1
                # Inside the grace period BPQ is simply still closing — only a
                # probe after it counts as the stack genuinely being back.
                if _stopped_age > STACK_STOP_SETTLE_S:
                    _node_state["stack_stopped_at"] = None
                    _log_reachability("stack is back up — clearing operator shutdown flag")
                    need_rebuild = True
            was_down = (prev is False) or _node_state.get("notified_down")
            downtime_start = _node_state.get("downtime_start")
            _node_state["downtime_start"] = None
            _node_state["reachable"]      = True
            if prev is False:
                # transition unreachable -> reachable
                if downtime_start:
                    try:
                        d_start = datetime.fromisoformat(downtime_start)
                        duration_s = (datetime.now() - d_start).total_seconds()
                    except Exception:
                        duration_s = 0
                    _log_reachability(
                        f"unreachable -> reachable (recovered after "
                        f"{_humanize_duration(duration_s)})"
                    )
                else:
                    _log_reachability("unreachable -> reachable")
            elif prev is None:
                _log_reachability("startup probe: reachable")
            if was_down and _node_state.get("notified_down"):
                fired_recovery = True
        else:
            _node_state["consecutive_failures"] += 1
            if _node_state["downtime_start"] is None:
                _node_state["downtime_start"] = _ts_now_iso()
            _node_state["reachable"] = False
            if prev is True:
                _log_reachability("reachable -> unreachable")
            elif prev is None:
                _log_reachability("startup probe: unreachable")
            threshold = _notify_cfg.get("alert_after_failures", 3)
            if (_node_state["consecutive_failures"] >= threshold
                    and not _node_state["notified_down"]
                    and not _in_maintenance()
                    and not _alerts_paused()
                    and not _stack_stopped()):
                fired_outage = True
        # The unreachable banner is baked into the static HTML at build time,
        # and the log-watcher can't fire during an outage (no new log lines).
        # Flag a rebuild whenever the reachable state flips so the banner
        # appears/clears and open browsers auto-reload (they poll
        # /api/last-refresh). These conditions are each true only on the
        # transition probe, so this fires once per outage onset/recovery.
        if reachable and prev is False:
            need_rebuild = True
        elif (not reachable) and prev is not False:
            need_rebuild = True
        _persist_node_state()

    # Send notifications outside the lock (SMTP can be slow).
    if fired_outage:
        _send_outage_alert()
        with _node_state_lock:
            _node_state["notified_down"] = True
            _persist_node_state()
    if fired_recovery:
        _send_recovery_alert()
        with _node_state_lock:
            _node_state["notified_down"] = False
            _persist_node_state()

    # Rebuild the dashboard off-thread so the probe cadence isn't blocked by
    # the (multi-second) rebuild. _trigger_rebuild advances _last_refresh_ts,
    # which the browser's poll uses to auto-reload into the new banner state.
    if need_rebuild:
        threading.Thread(target=_trigger_rebuild, daemon=True).start()


def _probe_thread():
    """Daemon: probe BPQ32 every PROBE_INTERVAL seconds. Fires immediately
    on startup, then on a fixed cadence."""
    while True:
        try:
            _apply_probe_result(liveness_probe())
        except Exception as e:
            print(f"  Probe thread error: {e}")
        _probe_all_modems()
        # Anything that could not be delivered this cycle (or an earlier one)
        # gets another go here -- see the alert retry queue above.
        try:
            _retry_pending_alerts()
        except Exception as e:
            print(f"  Alert retry error: {e}")
        time.sleep(PROBE_INTERVAL)


def force_probe():
    """Trigger an immediate liveness probe (used by manual rebuild / refresh
    handlers so manual actions always reflect current reality)."""
    try:
        _apply_probe_result(liveness_probe())
    except Exception as e:
        print(f"  Force-probe error: {e}")
    _probe_all_modems()


def _load_modem_cfg():
    """Load [modem:NAME] sections from bpq_dashboard.cfg into _modems."""
    global _modems
    _modems = []
    if not CFG_FILE.exists():
        return
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        for sec in cfg.sections():
            # [app:NAME] = a BPQ32 program (BPQMail, BPQChat) watched the same
            # way: alive = its exe is running, restart = launch the exe again.
            # BPQ32's web server stays up when BPQMail crashes, so without this
            # a dead BBS goes unnoticed (2026-11-05: crashed 16:00, nobody knew).
            is_app = sec.lower().startswith("app:")
            if not (is_app or sec.lower().startswith("modem:")):
                continue
            s = cfg[sec]
            if not s.getboolean("enabled", fallback=False):
                continue
            _modems.append({
                "name":        sec.split(":", 1)[1].strip() or sec,
                "type":        "process" if is_app else s.get("type", fallback="direwolf").strip().lower(),
                "host":        s.get("host", fallback="127.0.0.1"),
                "port":        s.getint("port", fallback=8001),
                "bpq_port":    s.getint("bpq_port", fallback=0) or None,
                "exe":         s.get("exe", fallback=""),
                "config":      s.get("config", fallback=""),
                "log":         s.get("log", fallback=""),
                "autorestart": s.getboolean("autorestart", fallback=False),
                # [app:BPQMail] only: its Mail folder, scanned for crash-trigger
                # messages before each relaunch (see _quarantine_bad_mail).
                "mail_dir":    s.get("mail_dir", fallback="").strip(),
            })
        if _modems:
            print(f"  Modem monitoring: {', '.join(m['name'] for m in _modems)}")
    except Exception as e:
        print(f"  Could not load modem config: {e}")


def _modem_state_default():
    return {"running": None, "last_up": None, "last_probe": None,
            "down_since": None, "notified_down": False, "consecutive_failures": 0,
            "restart_attempts": 0, "last_restart": None, "restart_failed": False,
            "type": "direwolf"}


def _log_modem(name, msg):
    try:
        with open(MODEM_LOG, "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {name}: {msg}\n")
    except Exception:
        pass


def _probe_modem_proc(m):
    """True if a Direwolf process for this modem is running.

    We deliberately do NOT open a TCP socket to the KISS port. Direwolf treats
    every connection to its KISS TCP port (e.g. 8001) as a client application
    "attaching", and the disconnect as that client "going away". Probing the
    port therefore steals/juggles Direwolf's limited KISS client slots and
    eventually knocks BPQ32's own attachment loose — which only recovers with a
    full BPQ32 reboot. Instead, ask the OS whether the process is alive
    (Get-CimInstance/tasklist on Windows, pgrep on Linux/Mac).

    When a config path is set we match it (by basename) on the process command
    line so multiple Direwolf instances are told apart; otherwise we fall back
    to a plain image-name check. On probe *error* (couldn't determine) we return
    True to avoid false 'down' → spurious restarts; the debounce threshold
    handles genuine transient failures."""
    timeout = MODEM_PROBE_TIMEOUT + 8
    config  = (m.get("config") or "").strip()
    if m.get("type") in ("process", "soundmodem"):
        return _probe_app_proc(m, timeout)
    try:
        if IS_WINDOWS:
            if config:
                needle = os.path.basename(config).lower()
                ps = ("Get-CimInstance Win32_Process -Filter \"Name='direwolf.exe'\" "
                      "| Select-Object -ExpandProperty CommandLine")
                out = subprocess.run(
                    ["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                    capture_output=True, text=True, timeout=timeout,
                    creationflags=_NO_WINDOW)
                return needle in (out.stdout or "").lower()
            out = subprocess.run(
                ["tasklist", "/FI", "IMAGENAME eq direwolf.exe", "/NH"],
                capture_output=True, text=True, timeout=timeout,
                creationflags=_NO_WINDOW)
            return "direwolf.exe" in (out.stdout or "").lower()
        else:
            if config:
                needle = os.path.basename(config).lower()
                out = subprocess.run(["pgrep", "-af", "direwolf"],
                                      capture_output=True, text=True, timeout=timeout)
                return needle in (out.stdout or "").lower()
            out = subprocess.run(["pgrep", "-x", "direwolf"],
                                  capture_output=True, text=True, timeout=timeout)
            return out.returncode == 0
    except Exception as e:
        _log_modem(m.get("name", "?"), f"probe error (treating as up): {e}")
        return True


def _probe_app_proc(m, timeout):
    """True if an [app:*] program's exe (by image name) is running. Like the
    Direwolf probe, an error counts as up so a flaky check can't trigger a
    relaunch of a second copy."""
    image = os.path.basename(m.get("exe") or "")
    if not image:
        _log_modem(m.get("name", "?"), "app probe skipped: exe not set in cfg (treating as up)")
        return True
    try:
        if IS_WINDOWS:
            out = subprocess.run(["tasklist", "/FI", f"IMAGENAME eq {image}", "/NH"],
                                 capture_output=True, text=True, timeout=timeout,
                                 creationflags=_NO_WINDOW)
            return image.lower() in (out.stdout or "").lower()
        stem = os.path.splitext(image)[0]
        return subprocess.run(["pgrep", "-x", stem], capture_output=True,
                              timeout=timeout).returncode == 0
    except Exception as e:
        _log_modem(m.get("name", "?"), f"app probe error (treating as up): {e}")
        return True


# ─── UZ7HO Soundmodem: stale audio after a console <-> RDP switch ─────────────
# Soundmodem opens its soundcard once, at launch. When the Windows session it
# runs in moves between the local console and Remote Desktop, Windows rebuilds
# the session's audio devices and Soundmodem's open handles go dead: it keeps
# running and stays attached to BPQ32 on AGW 8020, but hears nothing and sends
# nothing. Nothing in BPQ32 shows it. 2026-12-02: started 17:10 at the console,
# session moved to RDP at 17:13, no frames in or out (beacons included) until
# the 12-04 07:35 stack restart. A Soundmodem started INSIDE the RDP session
# works (12-04), so the fix is simply to restart it after every such switch.
# VARA reopens its card by itself and Direwolf exits (so its autorestart fires);
# Soundmodem is the one that needs this.
SOUNDMODEM_SWITCH_SETTLE = 45    # s after a session switch before restarting
SOUNDMODEM_RESTART_GAP   = 300   # s between audio restarts, so a bad clock or a
                                 # flapping session can't cause a restart loop


def _soundmodem_audio_stale(m):
    """(stale, detail). stale is True when the running Soundmodem was started
    before the latest disconnect/reconnect (LocalSessionManager events 24/25)
    of the Windows session it runs in, that session is attached now (not
    Disc), and the switch is at least SOUNDMODEM_SWITCH_SETTLE seconds old.
    (False, reason) when it can't be told; errors are logged, never raised."""
    if not IS_WINDOWS:
        return (False, "not Windows")
    image = os.path.basename(m.get("exe") or "")
    if not image:
        return (False, "exe not set in cfg")
    # One PowerShell call: the process's start time and session, then the
    # newest 24/25 event for that session after it started.
    ps = (
        f"$p = Get-CimInstance Win32_Process -Filter \"Name='{image}'\" | "
        "Sort-Object CreationDate | Select-Object -First 1; "
        "if (-not $p) { 'NOPROC'; exit }; "
        "$ev = Get-WinEvent -FilterHashtable @{LogName='Microsoft-Windows-TerminalServices-"
        "LocalSessionManager/Operational'; Id=24,25; StartTime=$p.CreationDate} "
        "-ErrorAction SilentlyContinue | Where-Object { $_.Message -match "
        "('Session ID:\\s*' + $p.SessionId + '\\s') } | Select-Object -First 1; "
        "ConvertTo-Json -Compress @{pid=$p.ProcessId; sid=$p.SessionId; "
        "started=$p.CreationDate.ToString('s'); "
        "switch=$(if ($ev) { $ev.TimeCreated.ToString('s') } else { '' }); "
        "evid=$(if ($ev) { $ev.Id } else { 0 })}")
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                             capture_output=True, text=True, timeout=40,
                             creationflags=_NO_WINDOW)
        txt = (out.stdout or "").strip()
        if txt == "NOPROC":
            return (False, "not running")
        d = json.loads(txt)
    except Exception as e:
        _log_modem(m.get("name", "?"), f"audio check failed: {type(e).__name__}: {e} "
                                       f"{(out.stderr or '')[:200] if 'out' in locals() else ''}")
        return (False, "check failed")
    if not d.get("switch"):
        return (False, f"no session switch since it started {d.get('started')}")
    try:
        age = (datetime.now() - datetime.fromisoformat(d["switch"])).total_seconds()
    except Exception as e:
        _log_modem(m.get("name", "?"), f"audio check: bad event time {d.get('switch')!r}: {e}")
        return (False, "check failed")
    if age < SOUNDMODEM_SWITCH_SETTLE:
        return (False, f"session switch {int(age)} s ago, settling")
    sess_id, state = _stack_session()
    if sess_id == d.get("sid") and (state or "").lower() == "disc":
        return (False, "session disconnected, no audio to reopen yet")
    kind = "disconnect" if d.get("evid") == 24 else "reconnect"
    return (True, f"pid {d.get('pid')} started {d.get('started')}, session {d.get('sid')} "
                  f"{kind} at {d.get('switch')}")


def _soundmodem_pids(image):
    """PIDs of running processes with this image name ([] on error, logged)."""
    try:
        out = subprocess.run(["tasklist", "/FI", f"IMAGENAME eq {image}", "/FO", "CSV", "/NH"],
                             capture_output=True, text=True, timeout=15,
                             creationflags=_NO_WINDOW)
        pids = []
        for line in (out.stdout or "").splitlines():
            cols = [c.strip('"') for c in line.split('","')]
            if len(cols) > 1 and cols[0].lower() == image.lower() and cols[1].isdigit():
                pids.append(int(cols[1]))
        return pids
    except Exception as e:
        _log_modem("SoundModem", f"could not list {image}: {type(e).__name__}: {e}")
        return []


def _restart_soundmodem(m):
    """Stop Soundmodem and start it again. BPQ32 launches it at stack start
    (PATH on the UZ7HO port) and may relaunch it by itself once it is gone,
    so wait and only launch our own copy if none has appeared: two copies
    would fight over AGW 8020, the soundcard and the PTT port.
    Returns (ok, error_msg)."""
    exe   = m.get("exe") or ""
    image = os.path.basename(exe)
    if not image:
        return (False, "exe not set in cfg")
    name = m.get("name", "?")
    old = _soundmodem_pids(image)
    for pid in old:
        try:
            r = subprocess.run(["taskkill", "/PID", str(pid), "/F"], capture_output=True,
                               text=True, timeout=15, creationflags=_NO_WINDOW)
            _log_modem(name, f"stopped pid {pid}" if r.returncode == 0 else
                             f"taskkill pid {pid} rc={r.returncode}: "
                             f"{((r.stdout or '') + (r.stderr or '')).strip()}")
        except Exception as e:
            _log_modem(name, f"could not stop pid {pid}: {type(e).__name__}: {e}")
    time.sleep(10)   # release the soundcard / COM port; give BPQ32 its chance
    now = [p for p in _soundmodem_pids(image) if p not in old]
    if now:
        _log_modem(name, f"BPQ32 relaunched it by itself (pid {', '.join(map(str, now))})")
        return (True, "")
    left = [p for p in _soundmodem_pids(image) if p in old]
    if left:
        return (False, f"old copy still running (pid {', '.join(map(str, left))})")
    try:
        subprocess.Popen([exe], cwd=(os.path.dirname(exe) or None))
        return (True, "")
    except Exception as e:
        return (False, f"{type(e).__name__}: {e}")


def _check_soundmodem_audio(m):
    """Restart a running Soundmodem whose audio went stale (see above). Quiet:
    logged to the modem log and the notification log, no text or email, since
    every console <-> RDP switch triggers it. A Soundmodem that is not running
    at all goes through the normal down/alert/autorestart path instead."""
    name = m["name"]
    with _node_state_lock:
        st = _node_state.setdefault("modems", {}).setdefault(name, _modem_state_default())
        last = st.get("last_audio_restart")
        if _in_maintenance() or _alerts_paused() or _stack_stopped():
            return
    if last:
        try:
            if (datetime.now() - datetime.fromisoformat(last)).total_seconds() < SOUNDMODEM_RESTART_GAP:
                return
        except Exception as e:
            _log_modem(name, f"bad last_audio_restart {last!r}: {e}")
    stale, detail = _soundmodem_audio_stale(m)
    if not stale:
        return
    _log_modem(name, f"audio stale after session switch ({detail}); restarting")
    with _node_state_lock:
        st["last_audio_restart"] = _ts_now_iso()
        _persist_node_state()
    ok, err = _restart_soundmodem(m)
    msg = "restarted" if ok else f"restart FAILED: {err}"
    _log_modem(name, f"audio restart {msg}")
    _log_notification(f"{name}: {msg} after a console/RDP session switch (stale audio)")


def _probe_vara(m):
    """True if a VARA TNC (HF or FM) appears healthy.

    Reads the same BPQ32 "VARA Status" driver-window page a sysop would look
    at (http://127.0.0.1:8010/Node/Port?N — the page behind BPQ32's own
    per-port status window). VARA fails silently from BPQ32's point of view:
    when an RDP disconnect yanks the soundcards, VARA.exe keeps running and
    stays connected to BPQ32, so "Comms State" never changes. BPQ32 does log
    'MISSING SOUNDCARD' lines into that window's scrolling event feed though.
    A modem is down when:
      - BPQ32 itself has lost the VARA TNC link (Comms State isn't
        "Connected to VARA TNC"), OR
      - the newest soundcard event is a 'MISSING SOUNDCARD' line with no
        later CONNECTED session — i.e. nothing has proven the soundcard is
        back yet.
    Unlike watching VARA's own log file for a fresh process start, this
    recovers as soon as a real over-the-air session succeeds, without
    requiring VARA.exe to restart — a VARA soundcard blip can and does clear
    itself while the process keeps running.
    On probe error we return True to avoid false 'down' alarms."""
    import re
    name     = m.get("name", "?")
    bpq_port = m.get("bpq_port")
    if not bpq_port:
        _log_modem(name, "vara probe skipped: bpq_port not set in cfg (treating as up)")
        return True
    timeout = MODEM_PROBE_TIMEOUT + 8
    try:
        url = f"http://127.0.0.1:8010/Node/Port?{bpq_port}"
        with urlopen(url, timeout=timeout) as r:
            html = r.read().decode("utf-8", errors="ignore")
    except Exception as e:
        _log_modem(name, f"vara probe error (treating as up): {e}")
        return True
    if "Connected to VARA TNC" not in html:
        return False               # BPQ32 itself has lost the link to VARA
    ta = re.search(r"<textarea[^>]*>(.*?)</textarea>", html, re.S)
    if not ta:
        return True                 # nothing to inspect — link alone is a good sign
    lines = [l.strip() for l in ta.group(1).splitlines() if l.strip()]
    last_missing = last_connect = -1
    for i, line in enumerate(lines):
        if "MISSING SOUNDCARD" in line:
            last_missing = i
        elif "CONNECTED" in line.upper():
            last_connect = i
    if last_missing == -1:
        return True                 # never logged a soundcard problem this session
    if last_connect > last_missing:
        return True
    # BPQ32 logs MISSING SOUNDCARD but never a "soundcard back" line, so on a
    # rarely-used port (VARA FM) the last word stayed MISSING for hours after
    # VARA had quietly reopened its card. VARA does reopen it by itself once
    # audio returns: 2026-10-31 VARA HF logged MISSING at 21:01 and ran a real
    # forward with N4SD at 21:18 with no restart. So once the session is
    # connected again and the card is present in Windows, call it up.
    _, sess = _stack_session()
    if (sess or "").lower() != "disc" and _diagnose_modem(m, _present_hw_cached()) == "card OK":
        return True
    return False


def _kill_direwolf(m):
    """Stop the running Direwolf instance for this modem's config (matched by
    config basename on the command line, like _probe_modem_proc), or every
    direwolf process when no config is set. Never raises; failures are logged."""
    config = (m.get("config") or "").strip()
    needle = os.path.basename(config).lower() if config else ""
    try:
        if IS_WINDOWS:
            ps = ("Get-CimInstance Win32_Process -Filter \"Name='direwolf.exe'\" | "
                  f"Where-Object {{ $_.CommandLine -and $_.CommandLine.ToLower().Contains('{needle}') }} | "
                  "ForEach-Object { Stop-Process -Id $_.ProcessId -Force; $_.ProcessId }")
            out = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                                 capture_output=True, text=True, timeout=20,
                                 creationflags=_NO_WINDOW)
            pids = " ".join((out.stdout or "").split())
        else:
            args = ["pkill", "-f", needle] if needle else ["pkill", "-x", "direwolf"]
            subprocess.run(args, capture_output=True, timeout=10)
            pids = "?"
        _log_modem(m.get("name", "?"), f"stopped running Direwolf (pid {pids or 'none'})")
        time.sleep(2)   # let the soundcard / PTT COM port be released
    except Exception as e:
        _log_modem(m.get("name", "?"), f"could not stop Direwolf: {type(e).__name__}: {e}")


MAIL_QUARANTINE_DIR  = SCRIPT_DIR / "backups" / "quarantine-auto"
MAIL_SCAN_MAX_AGE_S  = 3 * 86400   # only recent arrivals can be the new trigger


def _quarantine_bad_mail(m):
    """Move recently received BPQMail message files that use bare-CR line
    endings out of the Mail folder, before BPQMail is relaunched.

    BPQMail 6.0.25.1 crashes (access violation at offset 0x35c09) on such a
    message at its next forward run and again ~10-20 s after every relaunch,
    so relaunching alone can't recover it. Seen 2026-11-05 (m_005135) and
    2026-11-09 (m_005220/5221): HP2DFA's daily bulletins relayed through a
    non-BPQ hop, every other message being CRLF. Moving the file out fixed it
    both times; BPQMail then drops the message's index entry by itself. Only
    runs while BPQMail is down, so a running BPQMail never loses a file it has
    open. Files are moved, never deleted. Returns the names moved."""
    name = m.get("name", "?")
    mail_dir = Path(m["mail_dir"])
    moved = []
    try:
        cutoff = time.time() - MAIL_SCAN_MAX_AGE_S
        for f in mail_dir.glob("*.mes"):
            try:
                if f.stat().st_mtime < cutoff:
                    continue
                data = f.read_bytes()
            except OSError as e:
                _log_modem(name, f"mail scan: could not read {f.name}: {e}")
                continue
            bare_cr = data.count(b"\r") - data.count(b"\r\n")
            if bare_cr <= 2:
                continue
            MAIL_QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)
            dest = MAIL_QUARANTINE_DIR / f"{f.name}.{datetime.now():%Y%m%d-%H%M%S}"
            try:
                f.replace(dest)
                moved.append(f.name)
                _log_modem(name, f"quarantined {f.name} ({bare_cr} bare-CR line endings) "
                                 f"to {dest}")
            except OSError as e:
                _log_modem(name, f"could not quarantine {f.name}: {e}")
    except Exception as e:
        _log_modem(name, f"mail scan failed: {type(e).__name__}: {e}")
    if moved:
        _log_notification(f"{name}: quarantined {', '.join(moved)} before relaunch "
                          f"(bare-CR messages crash BPQMail)")
    return moved


def _restart_modem(m, kill_first=False):
    """Relaunch Direwolf for this modem's config — in its own console window
    on Windows, detached (own session, output discarded) on Linux/Mac.
    Returns (ok, error_msg). By default we do not kill a pre-existing instance —
    the observed failure is Direwolf *exiting*, so the process is already gone.
    kill_first=True (the always-available "Restart Direwolf" and the DW text
    command) stops a running-but-wedged instance first, so the relaunch can
    open the soundcard and PTT port it was holding."""
    if m.get("type") == "vara":
        return (False, "VARA is launched by BPQ32 — use Restart BPQ Stack instead")
    if m.get("type") == "soundmodem":
        return _restart_soundmodem(m)
    if m.get("type") == "process":
        # Same as start-bpq-wt.bat's `start "" BPQMail.exe`: it attaches to the
        # already-running BPQ32 by itself.
        exe = m.get("exe")
        if not exe:
            return (False, "exe not set in cfg")
        if m.get("mail_dir"):
            _quarantine_bad_mail(m)
        try:
            subprocess.Popen([exe], cwd=(os.path.dirname(exe) or None),
                             **({} if IS_WINDOWS else {"start_new_session": True,
                                                       "stdout": subprocess.DEVNULL,
                                                       "stderr": subprocess.DEVNULL,
                                                       "stdin": subprocess.DEVNULL}))
            return (True, "")
        except Exception as e:
            return (False, f"{type(e).__name__}: {e}")
    exe, config = m.get("exe"), m.get("config")
    if not exe or not config:
        return (False, "exe/config not set in cfg")
    if kill_first:
        _kill_direwolf(m)
    try:
        if IS_WINDOWS:
            subprocess.Popen([exe, "-c", config],
                             cwd=(os.path.dirname(exe) or None),
                             creationflags=subprocess.CREATE_NEW_CONSOLE)
        else:
            subprocess.Popen([exe, "-c", config],
                             cwd=(os.path.dirname(exe) or None),
                             start_new_session=True,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             stdin=subprocess.DEVNULL)
        return (True, "")
    except Exception as e:
        return (False, f"{type(e).__name__}: {e}")


# ─── Why is it down? ──────────────────────────────────────────────────────────
# A modem going down has three common causes that need different fixes:
#   - the Windows session the stack runs in was disconnected (RDP window closed
#     instead of return_to_console.bat): audio vanishes for every app in the
#     session at once, so Direwolf exits and VARA reports MISSING SOUNDCARD.
#     This was the 2026-10-30 19:03 outage (RDP session 2 dropped at 19:01).
#   - the radio's USB soundcard / Digirig PTT port dropped off the bus: no
#     restart helps until the USB side is fixed.
#   - Direwolf alone exited with its hardware still present: relaunching
#     Direwolf is the whole fix.
# A radio that is merely switched off looks healthy to all of this (Digirig is
# USB-powered, Direwolf keeps running), so it is not diagnosed here.

def _stack_session():
    """(session_id, state) of the Windows session this server runs in — the
    same one the BPQ stack runs in, since both are launched from the desktop.
    state is qwinsta's word: Active, Conn (console), Disc. (None, None) off
    Windows or on any error (logged)."""
    if not IS_WINDOWS:
        return (None, None)
    try:
        import ctypes
        sid = ctypes.c_ulong()
        if not ctypes.windll.kernel32.ProcessIdToSessionId(os.getpid(), ctypes.byref(sid)):
            return (None, None)
        qwinsta = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32", "qwinsta.exe")
        out = subprocess.run([qwinsta], capture_output=True, text=True, timeout=10,
                             creationflags=_NO_WINDOW)
        for line in (out.stdout or "").splitlines():
            toks = line.strip(" >").split()
            for i, t in enumerate(toks[:-1]):
                if t == str(sid.value):
                    return (sid.value, toks[i + 1])
        return (sid.value, None)
    except Exception as e:
        _log_modem("session", f"session check failed: {type(e).__name__}: {e}")
        return (None, None)


def _ensure_console_session(source):
    """If the stack's session is disconnected, reattach it to the physical
    console (what return_to_console.bat does) so restarted modems can open
    their soundcards again. Returns a short note for the reply text, or ''.
    Needed for text-message restarts: they usually arrive exactly when the RDP
    window has been closed, and a Direwolf relaunched into a disconnected
    session just exits again."""
    sess_id, state = _stack_session()
    if sess_id is None or (state or "").lower() != "disc":
        return ""
    tscon = os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32", "tscon.exe")
    try:
        out = subprocess.run([tscon, str(sess_id), "/dest:console"],
                             capture_output=True, text=True, timeout=15,
                             creationflags=_NO_WINDOW)
        ok = out.returncode == 0
        _log_modem("session", f"{source}: reattach session {sess_id} to console "
                              + ("ok" if ok else f"FAILED rc={out.returncode} "
                                 f"{(out.stdout or '') + (out.stderr or '')}".strip()))
        time.sleep(5)   # let the audio devices re-enumerate for the session
        return "session moved to console" if ok else "console reattach FAILED"
    except Exception as e:
        _log_modem("session", f"{source}: tscon error: {type(e).__name__}: {e}")
        return "console reattach FAILED"


def _modem_hw_names(m):
    """(soundcard names, PTT COM port or '') this modem is configured to use,
    read from its Direwolf config or VARA's ini next to its exe."""
    import shlex
    cards, com = [], ""
    try:
        if m.get("type") == "vara":
            ini = Path(m.get("exe") or "").with_suffix(".ini")
            if ini.is_file():
                cp = configparser.ConfigParser(strict=False, interpolation=None)
                cp.read(ini, encoding="utf-8-sig")
                if cp.has_section("Soundcard"):
                    cards = [cp["Soundcard"].get(k, "").strip()
                             for k in ("Input Device Name", "Output Device Name")]
                if cp.has_section("PTT"):
                    com = cp["PTT"].get("PTTPort", "").strip()
        elif m.get("config") and os.path.isfile(m["config"]):
            with open(m["config"], encoding="utf-8", errors="ignore") as f:
                for line in f:
                    toks = shlex.split(line, comments=True, posix=True) if line.strip() else []
                    if not toks:
                        continue
                    if toks[0].upper() == "ADEVICE":
                        cards = toks[1:3]
                    elif toks[0].upper() == "PTT" and len(toks) > 1:
                        com = toks[1]
    except Exception as e:
        _log_modem(m.get("name", "?"), f"could not read hardware names: {type(e).__name__}: {e}")
    # Direwolf also accepts a numeric device index — nothing to look up for those.
    cards = [c for c in cards if c and not c.isdigit()]
    return cards, (com.upper() if com.upper().startswith("COM") else "")


def _present_hw():
    """(present audio endpoint names, lowercased; present COM ports) or
    (None, None) when this can't be determined (non-Windows, error)."""
    if not IS_WINDOWS:
        return (None, None)
    ps = ("$a = @(Get-PnpDevice -PresentOnly -Class AudioEndpoint | ForEach-Object FriendlyName); "
          "$c = @([System.IO.Ports.SerialPort]::GetPortNames()); "
          "ConvertTo-Json @{audio=$a; com=$c} -Compress")
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                             capture_output=True, text=True, timeout=30,
                             creationflags=_NO_WINDOW)
        d = json.loads(out.stdout)
        return ([str(a).lower() for a in (d.get("audio") or [])],
                [str(c).upper() for c in (d.get("com") or [])])
    except Exception as e:
        _log_modem("hw", f"device check failed: {type(e).__name__}: {e}")
        return (None, None)


_present_hw_cache = [0.0, None]   # [taken_at, result] — shared by the VARA probes

def _present_hw_cached(max_age=50):
    """_present_hw, reused for up to max_age seconds so several VARA probes
    in one cycle cost one PowerShell call."""
    if _present_hw_cache[1] is None or time.time() - _present_hw_cache[0] > max_age:
        _present_hw_cache[:] = [time.time(), _present_hw()]
    return _present_hw_cache[1]


def _diagnose_modem(m, present=None):
    """Short hardware verdict for a down modem: 'soundcard missing',
    'PTT COM3 missing', 'card OK', or '' when it can't be told."""
    audio, coms = present if present else _present_hw()
    if audio is None:
        return ""
    cards, com = _modem_hw_names(m)
    missing = [c for c in cards if not any(c.lower() in a for a in audio)]
    if missing:
        _log_modem(m["name"], f"diagnosis: soundcard not present: {', '.join(missing)}")
        return "soundcard missing"
    if com and com not in coms:
        _log_modem(m["name"], f"diagnosis: PTT port {com} not present")
        return f"PTT {com} missing"
    return "card OK" if cards else ""


def _modem_alert_text(name, kind, attempt_no, mtype, reason=""):
    """(headline, email_paragraph, sms_word) for one modem's state change.
    Shared by the single- and combined-alert paths so wording is identical
    either way — see _send_modem_alerts_batch. `reason` is _diagnose_modem's
    verdict, added to down-type alerts."""
    now  = _ts_now_pretty()
    what = {"vara": "VARA", "process": "BPQ32 program",
            "soundmodem": "UZ7HO Soundmodem"}.get(mtype, "Direwolf")
    sms_reason = f" ({reason})" if reason else ""
    if reason.endswith(" missing"):
        hw_line = (f" Diagnosis: its radio interface ({reason}) is not present in "
                   f"Windows — check the USB cable / Digirig / hub. A restart will "
                   f"not help until it is back.")
    elif reason == "card OK":
        hw_line = (" Diagnosis: its soundcard and PTT port are present, so this is "
                   "software, not the radio interface.")
    else:
        hw_line = ""
    if kind == "restart":
        headline = f"{name} DOWN — auto-restarting"
        email = (f"{name} ({what}) stopped responding and was auto-restarted "
                 f"at {now} (attempt {attempt_no} of {MODEM_RESTART_MAX}).")
        sms   = f"{name} DOWN-restarting"
    elif kind == "failed":
        headline = f"{name} DOWN — auto-restart FAILED"
        email = (f"{name} ({what}) is still down after {MODEM_RESTART_MAX} restart "
                 f"attempts as of {now}. Manual intervention needed — "
                 + ("it keeps exiting after launch; check the Windows Application "
                    "log for its crash, then try Restart BPQ Stack."
                    if mtype == "process" else
                    "check the radio's USB soundcard and PTT port, then use Restart BPQ Stack."
                    if mtype == "soundmodem" else
                    "check the USB soundcard / Digirig connection, then relaunch Direwolf."))
        sms   = f"{name} STILL DOWN"
    elif kind == "recovery":
        headline = f"{name} recovered"
        email = f"{name} ({what}) is responding again as of {now}."
        sms   = f"{name} UP"
    else:  # "down" — autorestart disabled
        headline = f"{name} DOWN"
        if mtype == "vara":
            email = (f"{name} TNC (VARA) is down as of {now} — soundcard missing or "
                     f"process not running. Use the dashboard's Restart BPQ Stack "
                     f"button to recover the full node.")
        elif mtype == "process":
            email = (f"{name} is not running as of {now} (crashed or closed). "
                     f"BPQ32 itself may still answer, so the node can look up "
                     f"while this is down.")
        else:
            email = (f"{name} ({what}) stopped responding as of {now} — the "
                     f"{'Soundmodem' if mtype == 'soundmodem' else 'Direwolf'} "
                     f"process is not running.")
        sms = f"{name} DOWN"
    if kind != "recovery":
        email += hw_line
        sms   += sms_reason
    return headline, email, sms


def _send_modem_alerts_batch(events):
    """Email + SMS for every modem state change from ONE probe cycle, combined
    into a single message instead of one per modem. Several modems often flip
    together (shared soundcard, RDP disconnect, full-stack restart) and Jason
    asked not to get paged once per modem for what is really one incident.
    `events` is a list of (name, kind, attempt_no, mtype, reason) tuples."""
    if not _notify_cfg.get("enabled") or not events:
        return
    headlines, email_lines, sms_words = [], [], []
    for name, kind, attempt_no, mtype, reason in events:
        headline, email, sms = _modem_alert_text(name, kind, attempt_no, mtype, reason)
        headlines.append(headline)
        email_lines.append(f"- {email}")
        sms_words.append(sms)
    subj = headlines[0] if len(events) == 1 else f"{len(events)} modems: " + "; ".join(headlines)
    email_body = "\n".join(email_lines)
    sms_body   = _call_prefix() + "; ".join(sms_words)
    any_down = any(kind != "recovery" for _, kind, _, _, _ in events)
    if any_down:
        # One session-level cause for the whole batch — it hits every modem at once.
        # Audio loss explains modems, not a crashed BPQMail — only blame the
        # session when a modem is among the casualties.
        modem_down = any(kind != "recovery" and mtype != "process"
                         for _, kind, _, mtype, _ in events)
        _, sess_state = _stack_session() if modem_down else (None, None)
        if (sess_state or "").lower() == "disc":
            email_body += ("\n\nLikely cause: the node's Windows session is DISCONNECTED "
                           "(Remote Desktop closed without return_to_console.bat), so no "
                           "app in it can reach its soundcard. A restart only sticks once "
                           "the session is reattached — the STACK and DW text commands "
                           "do that first.")
            sms_body += ". RDP session disconnected"
        # Only advertise replies where they can come back: Verizon's gateway
        # delivers our texts but did not pass Jason's reply back as email
        # (tested 2026-10-31 20:30), so the IMAP path can't be relied on.
        if _sms_cmd_enabled() and _twilio_poll_creds():
            email_body +=("\n\nReply to the text with DW <PIN> to restart Direwolf only, "
                           "STACK <PIN> for the full BPQ stack, or STATUS <PIN>.")
            sms_body += ". Reply DW/STACK/STATUS + PIN"
    _send_alert(subj, email_body, sms_body, "modem alert batch")


def _apply_modem_result(m):
    """State machine for one modem. Probes the port, then under the lock decides
    whether to restart, alert, and/or rebuild the dashboard. Slow actions (launch,
    SMTP, rebuild) run outside the lock. Restart/alert each fire once per outage."""
    name  = m["name"]
    mtype = m.get("type", "direwolf")
    up    = _probe_vara(m) if mtype == "vara" else _probe_modem_proc(m)
    now_iso = _ts_now_iso()
    do_restart = do_rebuild = False
    alert = None
    with _node_state_lock:
        st   = _node_state.setdefault("modems", {}).setdefault(name, _modem_state_default())
        prev = st["running"]
        st["type"]       = mtype   # persisted so build_html can render type-aware UI
        st["last_probe"] = now_iso
        maint = _in_maintenance() or _alerts_paused() or _stack_stopped()
        if up:
            st["consecutive_failures"] = 0
            st["last_up"]  = now_iso
            st["running"]  = True
            if prev is False:
                _log_modem(name, "down -> up")
                do_rebuild = True
                if st["notified_down"]:
                    alert = "recovery"
                st.update({"down_since": None, "notified_down": False,
                           "restart_attempts": 0, "restart_failed": False, "last_restart": None})
            elif prev is None:
                _log_modem(name, "startup probe: up")
        else:
            st["consecutive_failures"] = st.get("consecutive_failures", 0) + 1
            # Debounce: a single failed connect (Direwolf momentarily busy, or a
            # transient loopback hiccup) must not trigger a restart — that could
            # spawn a duplicate instance fighting over the soundcard/PTT if the
            # process is actually alive. Only treat the modem as down after
            # MODEM_FAIL_THRESHOLD consecutive failures, like the BPQ probe.
            if st["consecutive_failures"] >= MODEM_FAIL_THRESHOLD:
                if prev is not False:           # first confirmed-down transition
                    _log_modem(name, "up -> down")
                    do_rebuild = True
                st["running"] = False
                if st["down_since"] is None:
                    st["down_since"] = now_iso
                if maint:
                    pass   # deliberate full-stack restart settling, or operator has
                           # paused alerts — no alerts, no auto-restarts; state/banner
                           # tracking continues
                elif m.get("autorestart") and not st["restart_failed"]:
                    cooled = True
                    if st["last_restart"]:
                        try:
                            cooled = (datetime.now() - datetime.fromisoformat(st["last_restart"])
                                      ).total_seconds() >= MODEM_RESTART_COOLDOWN
                        except Exception:
                            cooled = True
                    if st["restart_attempts"] < MODEM_RESTART_MAX and cooled:
                        do_restart = True
                        st["restart_attempts"] += 1
                        st["last_restart"] = now_iso
                        if not st["notified_down"]:
                            st["notified_down"] = True
                            alert = "restart"
                            do_rebuild = True
                    elif st["restart_attempts"] >= MODEM_RESTART_MAX:
                        st["restart_failed"] = True
                        alert = "failed"
                        do_rebuild = True
                        _log_modem(name, f"auto-restart gave up after {MODEM_RESTART_MAX} attempts")
                elif not st["notified_down"]:    # autorestart off → alert once
                    st["notified_down"] = True
                    alert = "down"
                    do_rebuild = True
            # else: below threshold → transient, leave running state unchanged
        attempt_no = st["restart_attempts"]
        _persist_node_state()

    if do_restart:
        ok, err = _restart_modem(m)
        _log_modem(name, f"auto-restart attempt {attempt_no} " + ("launched" if ok else f"FAILED: {err}"))
    if do_rebuild:
        threading.Thread(target=_trigger_rebuild, daemon=True).start()
    return (name, alert, attempt_no, mtype) if alert else None


def _probe_all_modems():
    """Probe every modem, then send at most ONE combined alert for whatever
    fired this pass — see _send_modem_alerts_batch. Down-type events get a
    hardware diagnosis first (one device listing shared by the batch)."""
    events = []
    for m in _modems:
        try:
            ev = _apply_modem_result(m)
            if ev:
                events.append((ev, m))
            elif m.get("type") == "soundmodem" and m.get("autorestart"):
                _check_soundmodem_audio(m)
        except Exception as e:
            print(f"  Modem probe error ({m.get('name')}): {e}")
            _log_modem(m.get("name", "?"), f"probe error: {type(e).__name__}: {e}")
    if events:
        present = None
        if any(ev[1] != "recovery" for ev, _ in events):
            present = _present_hw()
        out = []
        for ev, m in events:
            reason = _diagnose_modem(m, present) if ev[1] != "recovery" else ""
            out.append(ev + (reason,))
        _send_modem_alerts_batch(out)


def _relaunch_direwolf(req_name="", force=False, source="dashboard"):
    """Relaunch Direwolf modems: the named one, else every one marked down, or
    with force=True every Direwolf modem (stopping a running instance first).
    Clears escalation flags so the auto-monitor resumes cleanly, then re-probes
    + rebuilds once Direwolf has had time to open its soundcard. Returns a list
    of {name, ok, error} — empty when nothing matched."""
    targets = []
    with _node_state_lock:
        states = _node_state.get("modems", {}) or {}
        for m in _modems:
            nm = m["name"]
            if m.get("type", "direwolf") != "direwolf":
                continue   # VARA needs the stack; [app:*] programs aren't Direwolf
            if req_name:
                if nm == req_name:
                    targets.append(m)
            elif force or states.get(nm, {}).get("running") is False:
                targets.append(m)
    results = []
    for m in targets:
        nm = m["name"]
        ok, err = _restart_modem(m, kill_first=force)
        _log_modem(nm, f"manual relaunch ({source}) " + ("launched" if ok else f"FAILED: {err}"))
        if ok:
            with _node_state_lock:
                st = _node_state.setdefault("modems", {}).setdefault(nm, _modem_state_default())
                st["restart_failed"]   = False
                st["restart_attempts"] = 0
                st["last_restart"]     = _ts_now_iso()
                _persist_node_state()
        results.append({"name": nm, "ok": ok, "error": err})
    if results:
        # Give Direwolf a few seconds to bind the soundcard, then re-probe
        # so the rebuilt dashboard reflects the new state.
        def _delayed_modem_refresh():
            time.sleep(6)
            force_probe()
            _trigger_rebuild()
        threading.Thread(target=_delayed_modem_refresh, daemon=True).start()
        print(f"  Manual modem relaunch ({source}): {', '.join(r['name'] for r in results)}")
    return results


def _launch_stack(mode, source="dashboard"):
    """Run restart_node.ps1/.sh DETACHED in restart/stop/start mode. Returns
    (ok, message). Closing means: gracefully close BPQMail/BPQChat/BPQ32,
    force-kill VARA, Direwolf, rigctld and the helper-tab processes (matched by
    command line — it can never touch this server's python). Alerts are
    suppressed while the stack settles; after a "stop" they stay suppressed
    until the stack is started again, since being down is then the intended
    state. A delayed re-probe + rebuild refreshes the dashboard once the new
    state should have settled."""
    if not RESTART_SCRIPT.exists():
        return (False, f"{RESTART_SCRIPT.name} not found")
    with _node_state_lock:
        _node_state["maintenance_until"] = (
            datetime.now() + timedelta(seconds=RESTART_MAINTENANCE_S)
        ).strftime("%Y-%m-%dT%H:%M:%S")
        # A shutdown is open-ended: mark it so alerts stay quiet and
        # the dashboard shows "shut down by operator" rather than a
        # red "node unreachable". start/restart clears the mark.
        _node_state["stack_stopped_at"] = (_ts_now_iso() if mode == "stop"
                                           else None)
        for st in (_node_state.get("modems") or {}).values():
            st["restart_failed"]   = False
            st["restart_attempts"] = 0
        _persist_node_state()
    # stdout/stderr go to a launcher log so failures are visible.
    _launcher_log = open(SCRIPT_DIR / "bpq_restart_launcher.log", "a")
    if IS_WINDOWS:
        # CREATE_NO_WINDOW (not DETACHED_PROCESS): PowerShell is a
        # console app and dies instantly with no console at all; a
        # hidden console keeps it alive and independent of this server.
        subprocess.Popen(
            ["powershell", "-NoProfile", "-NonInteractive",
             "-ExecutionPolicy", "Bypass", "-File", str(RESTART_SCRIPT),
             "-Mode", mode],
            stdin=subprocess.DEVNULL, stdout=_launcher_log,
            stderr=subprocess.STDOUT,
            creationflags=(subprocess.CREATE_NO_WINDOW
                           | subprocess.CREATE_NEW_PROCESS_GROUP),
            close_fds=True)
    else:
        # start_new_session detaches it into its own process group,
        # same intent as CREATE_NEW_PROCESS_GROUP above — it survives
        # regardless of what happens to this server.
        subprocess.Popen(
            ["bash", str(RESTART_SCRIPT), mode],
            stdin=subprocess.DEVNULL, stdout=_launcher_log,
            stderr=subprocess.STDOUT,
            start_new_session=True, close_fds=True)
    _what = {"restart": "full-stack restart", "stop": "stack shutdown",
             "start": "stack start"}[mode]
    _log_reachability(f"manual {_what} triggered from {source}")
    _log_modem("stack", f"manual {_what} triggered from {source}")
    print(f"  Manual {_what} triggered from {source}")

    # How long before the new state should have settled: a shutdown
    # is quick, a start skips the shutdown half, a restart does both.
    _delays = {"restart": (150, 90), "start": (110, 90), "stop": (35, 30)}[mode]

    def _post_restart_refresh():
        # Re-probe once the script should be done, then again in
        # case something was slow.
        for delay in _delays:
            time.sleep(delay)
            force_probe()
            _trigger_rebuild()
    threading.Thread(target=_post_restart_refresh, daemon=True).start()
    return (True, f"{_what} launched")


# ─── Text-message commands ────────────────────────────────────────────────────
# Reply to an alert text to act on the node without opening the dashboard:
#   DW <PIN>      restart Direwolf only (stops a wedged instance first)
#   STACK <PIN>   full BPQ stack restart
#   STATUS <PIN>  node + modem + session state
#   HELP          (PIN still required) the list above
# Both restart commands first reattach a disconnected Windows session to the
# console (_ensure_console_session) — otherwise the relaunched modems still
# have no soundcard. The node has no public address, so nothing is pushed to
# it; instead it polls for the reply:
#   - carrier email gateway (sms_to like 4135551234@vtext.com): the reply
#     arrives as an email from that address in the from_addr mailbox → IMAP.
#   - Twilio: the reply is an inbound message on twilio_from → Twilio's
#     Messages list API. No webhook or port-forward needed.
# The sender must be the configured sms_to number AND the text must contain
# command_pin: the From of an email is trivially forged, the PIN is the real
# guard. Commands older than SMS_CMD_MAX_AGE_S are ignored so a reply read
# hours late (server down, phone offline) can't restart the stack by surprise.
SMS_CMD_POLL_S    = 30
SMS_CMD_MAX_AGE_S = 15 * 60
_sms_cmd_seen     = set()    # Twilio SIDs / email Message-IDs already handled
_sms_poll_errors  = {}       # source label -> last error text (log only on change)


def _sms_cmd_enabled():
    return bool(_notify_cfg.get("enabled") and _notify_cfg.get("sms_commands")
                and _notify_cfg.get("command_pin") and _notify_cfg.get("sms_to"))


def _sms_number():
    """Last 10 digits of sms_to — matches both '+14135551234' and
    '4135551234@vtext.com' (and the @vzwpix.com form a reply can come from)."""
    import re
    return re.sub(r"\D", "", (_notify_cfg.get("sms_to") or "").split("@")[0])[-10:]


def _sms_reply(body):
    """Text the operator back on the configured SMS channel. Logged either way."""
    body = _call_prefix() + body
    ok, err = _deliver("sms", _notify_cfg.get("sms_to"), f"{_gw_label()} command", body)
    _log_notification(f"command reply {'sent' if ok else 'FAILED: ' + err} - {body}")


def _status_text():
    with _node_state_lock:
        reach  = _node_state.get("reachable")
        modems = dict(_node_state.get("modems") or {})
        paused = _alerts_paused()
    parts = ["node " + ("UP" if reach else "DOWN" if reach is False else "?")]
    for m in _modems:
        r = (modems.get(m["name"]) or {}).get("running")
        parts.append(f"{m['name']} " + ("up" if r else "DOWN" if r is False else "?"))
    _, sess = _stack_session()
    if sess:
        parts.append(f"session {sess}")
    if paused:
        parts.append("alerts paused")
    return "; ".join(parts)


def _delayed_status_reply(delay, label):
    def _run():
        time.sleep(delay)
        force_probe()
        _sms_reply(f"after {label}: {_status_text()}")
    threading.Thread(target=_run, daemon=True).start()


def _run_sms_command(text, source):
    """Parse and execute one inbound command text. Never raises."""
    import re
    toks = re.findall(r"[A-Z0-9]+", (text or "").upper())
    pin  = str(_notify_cfg.get("command_pin") or "")
    cmd  = next((t for t in toks if t in ("DW", "DIREWOLF", "STACK", "STATUS", "HELP")), None)
    _log_notification(f"command received via {source}: {cmd or '(none)'}"
                      f" pin {'ok' if pin in toks else 'missing/wrong'}")
    # The Twilio number is shared (TPRFN YES/STOP, bookstore answers), so every
    # text from the operator shows up here. Only a text that starts with one of
    # our command words gets a reply; anything else is someone else's reply.
    # "STATUS1234" (no space) counts, so it gets the hint; "STACKS" does not.
    first = toks[0] if toks else ""
    m = re.match(r"^(DIREWOLF|DW|STACK|STATUS)(.*)$", first)
    if not (m and (not m.group(2) or re.search(r"\d", m.group(2)))) \
            and not (first == "HELP" and len(toks) > 1):
        return
    if pin not in toks:
        _sms_reply("command ignored - PIN missing or wrong (send e.g. STATUS 1234, "
                   "with a space)" if cmd is None else "command ignored - PIN missing or wrong")
        return
    try:
        if cmd in ("DW", "DIREWOLF"):
            note = _ensure_console_session("text DW")
            res  = _relaunch_direwolf(force=True, source="text")
            if not res:
                _sms_reply("no Direwolf modem configured")
                return
            done = ", ".join(f"{r['name']} {'relaunched' if r['ok'] else 'FAILED ' + r['error']}"
                             for r in res)
            _sms_reply(f"{done}{'; ' + note if note else ''}. Status in 30s")
            _delayed_status_reply(30, "DW")
        elif cmd == "STACK":
            with _node_state_lock:
                busy = _in_maintenance()   # a restart launched < 5 min ago is settling
            if busy:
                _sms_reply("a stack restart is already in progress - ignored")
                return
            note = _ensure_console_session("text STACK")
            ok, msg = _launch_stack("restart", source="text message")
            _sms_reply(f"{msg if ok else 'stack restart FAILED: ' + msg}"
                       f"{'; ' + note if note else ''}. Status in ~3 min")
            if ok:
                _delayed_status_reply(180, "STACK")
        elif cmd == "STATUS":
            _sms_reply(_status_text())
        else:
            _sms_reply("commands (add PIN): DW = restart Direwolf, STACK = restart "
                       "BPQ stack, STATUS")
    except Exception as e:
        _log_notification(f"command {cmd} error: {type(e).__name__}: {e}")
        _sms_reply(f"{cmd} error: {type(e).__name__}")


def _poll_imap_commands():
    """Unread mail from the operator's phone number in the from_addr mailbox
    (replies to carrier-gateway alert texts). Returns [(id, age_s, text)]."""
    import imaplib, email, re
    from email.utils import parsedate_to_datetime
    num = _sms_number()
    if not num:
        return []
    host = (_notify_cfg.get("imap_host") or
            re.sub(r"^smtp\.", "imap.", _notify_cfg.get("smtp_host") or ""))
    found = []
    M = imaplib.IMAP4_SSL(host, _notify_cfg.get("imap_port") or 993, timeout=20)
    try:
        M.login(_notify_cfg["smtp_user"], _notify_cfg["smtp_pass"])
        M.select("INBOX")
        _, data = M.search(None, "UNSEEN", "FROM", num)
        for i in (data[0] or b"").split():
            _, d = M.fetch(i, "(RFC822)")      # fetching marks it \Seen
            msg = email.message_from_bytes(d[0][1])
            sender = (msg.get("From") or "")
            if num not in re.sub(r"\D", "", sender.split("@")[0]):
                continue
            try:
                when = parsedate_to_datetime(msg.get("Date"))
                age  = (datetime.now(when.tzinfo) - when).total_seconds()
            except Exception:
                age = 0
            text = ""
            for part in msg.walk():
                if part.get_content_type() == "text/plain":
                    payload = part.get_payload(decode=True) or b""
                    text = payload.decode(part.get_content_charset() or "utf-8", "replace")
                    if text.strip():
                        break
            # Only the reply itself, not any quoted original below it.
            first = next((l for l in text.splitlines() if l.strip()), "")
            found.append((msg.get("Message-ID") or f"imap-{i.decode()}", age, first))
    finally:
        try:
            M.logout()
        except Exception:
            pass
    return found


def _twilio_poll_creds():
    """(account_sid, auth_token, our_number, operator_number) for reading the
    operator's replies from Twilio, or None. Uses this cfg's own twilio_* values
    when set; otherwise, when alerts go out through notify-hub with a Twilio SMS
    provider, the hub's keys, sending number and the bpq-dashboard contact's
    phone -- the alert texts then come from that number, so replies land there."""
    if _twilio_ready():
        num = _sms_number()
        return (_notify_cfg["twilio_sid"], _notify_cfg["twilio_token"],
                _notify_cfg["twilio_from"],
                "+1" + num if len(num) == 10 else _notify_cfg["sms_to"])
    if _hub_cfg is None or (_hub_cfg.sms or {}).get("kind") != "twilio":
        return None
    try:
        proj  = _hub_cfg.projects["bpq-dashboard"]
        phone = next((_hub_cfg.contacts[c].phone for c in proj.to
                      if c in _hub_cfg.contacts and _hub_cfg.contacts[c].phone), "")
        ours  = (_hub_cfg.sms or {}).get("from", "")
        if not (phone and ours):
            return None
        return (_hub_cfg.secret("TWILIO_ACCOUNT_SID"),
                _hub_cfg.secret("TWILIO_AUTH_TOKEN"), ours, phone)
    except Exception as e:
        if _sms_poll_errors.get("hub creds") != str(e):
            _sms_poll_errors["hub creds"] = str(e)
            _log_notification(f"command poll: notify-hub Twilio keys unavailable: "
                              f"{type(e).__name__}: {e}")
        return None


def _poll_twilio_commands():
    """Inbound texts from the operator's number to our Twilio number, via the
    Messages list API. Returns [(sid, age_s, text)]."""
    from email.utils import parsedate_to_datetime
    creds = _twilio_poll_creds()
    if not creds:
        return []
    sid, token, ours, operator = creds
    q = urlencode({"To": ours, "From": operator, "PageSize": 20})
    url = f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json?{q}"
    auth = base64.b64encode(f"{sid}:{token}".encode()).decode()
    req = Request(url)
    req.add_header("Authorization", f"Basic {auth}")
    with urlopen(req, timeout=15) as r:
        payload = json.loads(r.read().decode("utf-8", "replace"))
    found = []
    for msg in payload.get("messages") or []:
        if msg.get("direction") != "inbound":
            continue
        try:
            when = parsedate_to_datetime(msg.get("date_sent") or msg.get("date_created"))
            age  = (datetime.now(when.tzinfo) - when).total_seconds()
        except Exception:
            age = SMS_CMD_MAX_AGE_S + 1   # undatable: never act on it
        found.append((msg.get("sid"), age, msg.get("body") or ""))
    return found


def _sms_command_thread():
    """Daemon: poll for command replies every SMS_CMD_POLL_S seconds."""
    first = True
    while True:
        sources = [("email reply", _poll_imap_commands)]
        if _twilio_poll_creds():
            sources.append(("Twilio", _poll_twilio_commands))
        for label, poll in sources:
            try:
                for mid, age, text in poll():
                    if mid in _sms_cmd_seen:
                        continue
                    _sms_cmd_seen.add(mid)
                    # Twilio keeps history, so everything already there at startup
                    # is old news; IMAP only returns unread mail.
                    if first and label == "Twilio":
                        continue
                    if age > SMS_CMD_MAX_AGE_S:
                        _log_notification(f"command via {label} ignored - "
                                          f"{int(age // 60)} min old: {text[:40]!r}")
                        continue
                    _run_sms_command(text, label)
                if _sms_poll_errors.pop(label, None):
                    _log_notification(f"command poll ({label}) working again")
            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                if _sms_poll_errors.get(label) != err:   # don't log the same failure every 30s
                    _sms_poll_errors[label] = err
                    _log_notification(f"command poll ({label}) error: {err}")
        first = False
        time.sleep(SMS_CMD_POLL_S)


def _log_newest_mtime(log_dir):
    """Return the newest mtime across all BPQ32 log files."""
    newest = 0
    for pat in LOG_PATTERNS:
        for fp in glob.glob(os.path.join(log_dir, pat)):
            try:
                mt = os.path.getmtime(fp)
                if mt > newest:
                    newest = mt
            except OSError:
                pass
    return newest


def _trigger_rebuild():
    """Run bpq_dashboard.py once and update the last-refresh timestamp on success.
    Used by the manual /api/refresh-lists endpoint to skip the watcher poll wait."""
    global _last_refresh_ts
    try:
        r = subprocess.run(
            [sys.executable, str(SCRIPT_DIR / "bpq_dashboard.py")],
            cwd=str(SCRIPT_DIR),
            capture_output=True, text=True, timeout=300,
            creationflags=_NO_WINDOW)
        if r.returncode == 0:
            _last_refresh_ts = time.time()
            print(f"  Manual rebuild done at {time.strftime('%H:%M:%S')}")
        else:
            print(f"  Manual rebuild failed: {r.stderr[:500]}")
    except Exception as e:
        print(f"  Manual rebuild error: {e}")


def _watcher(log_dir):
    """Background thread: poll log directory and rebuild dashboard on changes."""
    global _last_refresh_ts
    last_mtime = _log_newest_mtime(log_dir)
    last_run   = time.time()
    while True:
        time.sleep(CHECK_INTERVAL)
        try:
            now_mtime = _log_newest_mtime(log_dir)
            now       = time.time()
            if now_mtime > last_mtime and (now - last_run) >= REFRESH_COOLDOWN:
                print(f"  Log changes detected — refreshing dashboard...")
                last_mtime = now_mtime
                last_run   = now
                try:
                    r = subprocess.run(
                        [sys.executable, str(SCRIPT_DIR / "bpq_dashboard.py")],
                        cwd=str(SCRIPT_DIR),
                        capture_output=True, text=True, timeout=300,
                        creationflags=_NO_WINDOW)
                    if r.returncode == 0:
                        _last_refresh_ts = time.time()
                        print(f"  Dashboard refreshed at {time.strftime('%H:%M:%S')}")
                    else:
                        print(f"  Refresh failed: {r.stderr[:500]}")
                except Exception as e:
                    print(f"  Refresh error: {e}")
            elif now_mtime > last_mtime:
                last_mtime = now_mtime
        except Exception as e:
            print(f"  Watcher error: {e}")

def db_get_emails():
    if not DB_FILE.exists(): return {}
    try:
        conn = sqlite3.connect(str(DB_FILE))
        conn.execute("CREATE TABLE IF NOT EXISTS emails(call TEXT PRIMARY KEY, email TEXT DEFAULT '')")
        rows = conn.execute("SELECT call, email FROM emails").fetchall()
        conn.close()
        return {r[0]: r[1] for r in rows if r[1]}
    except Exception: return {}

def db_save_email(call, email):
    conn = sqlite3.connect(str(DB_FILE))
    conn.execute("CREATE TABLE IF NOT EXISTS emails(call TEXT PRIMARY KEY, email TEXT DEFAULT '')")
    conn.execute("INSERT INTO emails(call,email) VALUES(?,?) ON CONFLICT(call) DO UPDATE SET email=excluded.email",
                 (call.upper().strip(), email.lower().strip()))
    conn.commit(); conn.close()

def db_delete_email(call):
    if not DB_FILE.exists(): return
    conn = sqlite3.connect(str(DB_FILE))
    conn.execute("DELETE FROM emails WHERE call=?", (call.upper().strip(),))
    conn.commit(); conn.close()


# ── Winlink welcome-message "sent" ledger ────────────────────────────────────
# Which gateway users have already been sent the welcome message. This used to
# live in the browser's localStorage, which meant the record was lost the
# moment the dashboard was opened from a different machine or browser profile.
# It now lives in the same SQLite DB as the email overrides, so it survives
# machine moves and is shared by every browser that talks to this server.
# Winlink and BBS welcomes are two different messages sent to two different
# audiences, so they get two independent ledgers rather than one shared flag —
# a station that appears in both tables can be welcomed to the gateway without
# its BBS row falsely claiming a BBS welcome went out. 'welcomed' keeps its
# original name and contents so no migration is needed for existing data.
_WELCOMED_TABLES = {"winlink": "welcomed", "bbs": "welcomed_bbs"}

def _welcomed_table(kind):
    return _WELCOMED_TABLES.get(_welcome_kind(kind), "welcomed")

def _welcomed_ddl(kind):
    return (f"CREATE TABLE IF NOT EXISTS {_welcomed_table(kind)}"
            "(call TEXT PRIMARY KEY, sent_at TEXT DEFAULT '')")

_WELCOMED_DDL = _welcomed_ddl("winlink")

def db_get_welcomed(kind="winlink"):
    """{CALL: iso8601-timestamp} for every station marked as welcomed."""
    if not DB_FILE.exists(): return {}
    try:
        conn = sqlite3.connect(str(DB_FILE))
        conn.execute(_welcomed_ddl(kind))
        rows = conn.execute(f"SELECT call, sent_at FROM {_welcomed_table(kind)}").fetchall()
        conn.close()
        return {r[0]: (r[1] or "") for r in rows}
    except Exception: return {}

def db_set_welcomed(call, sent_at=None, kind="winlink"):
    conn = sqlite3.connect(str(DB_FILE))
    conn.execute(_welcomed_ddl(kind))
    conn.execute(f"INSERT INTO {_welcomed_table(kind)}(call,sent_at) VALUES(?,?) "
                 "ON CONFLICT(call) DO UPDATE SET sent_at=excluded.sent_at",
                 (call.upper().strip(), sent_at or _ts_now_iso()))
    conn.commit(); conn.close()

def db_clear_welcomed(call, kind="winlink"):
    if not DB_FILE.exists(): return
    conn = sqlite3.connect(str(DB_FILE))
    conn.execute(_welcomed_ddl(kind))
    conn.execute(f"DELETE FROM {_welcomed_table(kind)} WHERE call=?", (call.upper().strip(),))
    conn.commit(); conn.close()

def db_merge_welcomed(entries, kind="winlink"):
    """Bulk import (used by the one-time localStorage migration). Never
    overwrites an existing row - the earliest known send date wins, and a
    stale browser can't resurrect an entry the sysop deliberately cleared
    on the server... but it CAN add calls the server has never seen."""
    if not entries: return 0
    conn = sqlite3.connect(str(DB_FILE))
    conn.execute(_welcomed_ddl(kind))
    added = 0
    for call, ts in entries.items():
        call = (call or "").upper().strip()
        if not call: continue
        cur = conn.execute(f"INSERT OR IGNORE INTO {_welcomed_table(kind)}(call,sent_at) VALUES(?,?)",
                           (call, ts or _ts_now_iso()))
        added += cur.rowcount or 0
    conn.commit(); conn.close()
    return added


def _read_welcome_template(kind="winlink"):
    """The saved welcome-message template for `kind` (plain text, {{CALL}}
    placeholder for the recipient's callsign). The BBS template falls back to
    the Winlink one until it has been saved once, so the BBS modal opens
    pre-filled with the message the sysop already wrote instead of blank.
    Returns '' if neither exists — the dashboard's JS falls back to its own
    built-in default in that case."""
    kind = _welcome_kind(kind)
    for f in [WELCOME_TEMPLATE_FILES[kind]] + ([WELCOME_TEMPLATE_FILE] if kind == "bbs" else []):
        try:
            text = f.read_text(encoding="utf-8")
        except Exception:
            continue
        if text.strip():
            return text
    return ""


def _write_welcome_template(text, kind="winlink"):
    """Persist a welcome-message template verbatim. Returns (ok, error_msg)."""
    f = WELCOME_TEMPLATE_FILES[_welcome_kind(kind)]
    try:
        f.write_text(text, encoding="utf-8")
    except Exception as e:
        return (False, f"couldn't write {f.name}: {e}")
    return (True, "")


# ── Sending a welcome through BPQ32's own WebMail ────────────────────────────
# The welcome composer can drop the same message into a station's BBS mailbox
# (addressed to plain CALL) and its Winlink inbox (CALL@WINLINK.ORG, which the
# BBS hands to its RMS forwarding partner) in one click. Both go through the
# WebMail form at /WebMail/NewMsg, exactly as if typed in by hand. From
# 127.0.0.1 BPQ32 signs WebMail straight in as the BBS sysop call, so no
# credentials are needed; every GET of /WebMail opens a new session key.
WEBMAIL_BASE   = "http://127.0.0.1:8010"
_WM_KEY_RE     = None
_WM_SENT_RE    = None
_WM_CALL_RE    = None

def _wm_res():
    global _WM_KEY_RE, _WM_SENT_RE, _WM_CALL_RE
    import re
    if _WM_KEY_RE is None:
        _WM_KEY_RE  = re.compile(r"/WebMail/\w+\?(W[0-9A-F]{8})")
        # One row of a WebMail message list: "<a href=/WebMail/WM?Wkey&4721>  4721</a> 23-Oct PF ..."
        _WM_SENT_RE = re.compile(r"<a href=/WebMail/WM\?W[0-9A-F]{8}&(\d+)>\s*\d+</a>([^\r\n<]*)")
        _WM_CALL_RE = re.compile(r"^[A-Z0-9]{3,7}(-\d{1,2})?$")
    return _WM_KEY_RE, _WM_SENT_RE, _WM_CALL_RE

def _wm_session():
    """Open a WebMail session and return its key, or raise with a reason."""
    key_re, _, _ = _wm_res()
    html = urlopen(WEBMAIL_BASE + "/WebMail", timeout=5).read().decode("utf-8", errors="replace")
    m = key_re.search(html)
    if not m:
        raise RuntimeError("BPQ32 WebMail did not open a session (login page? "
                           "it only auto-signs-in from 127.0.0.1)")
    return m.group(1)

def _wm_sent(key):
    """{msg_number: list-row text} for the sysop's 'My Sent' list."""
    _, sent_re, _ = _wm_res()
    html = urlopen(f"{WEBMAIL_BASE}/WebMail/WMfromMe?{key}", timeout=5).read().decode("utf-8", errors="replace")
    return {int(n): row for n, row in sent_re.findall(html)}

def _wm_post_message(key, to, subject, body):
    """POST one personal message through the WebMail input form. The form is
    multipart (it has attachment inputs), so it is rebuilt field for field,
    empty file inputs included, the way a browser submits it."""
    boundary = "----bpqdash" + base64.b16encode(os.urandom(8)).decode()
    parts = []
    for name, value in (("To", to), ("Subj", subject), ("Type", "P"), ("BID", ""),
                        ("Msg", body.replace("\r\n", "\n").replace("\n", "\r\n")),
                        ("Send", "Send")):
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n')
    for name in ("myFile[]", "myFile2[]", "myFile3[]"):
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"; filename=""\r\n'
                     f'Content-Type: application/octet-stream\r\n\r\n\r\n')
    data = ("".join(parts) + f"--{boundary}--\r\n").encode("utf-8")
    req = Request(f"{WEBMAIL_BASE}/WebMail/EMSave?{key}", data=data, method="POST",
                  headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
    urlopen(req, timeout=10).read()

def send_welcome_both(call, subject, body):
    """Send `body` to CALL on the BBS and CALL@WINLINK.ORG. Each copy is
    confirmed by finding a new message to that call in 'My Sent' afterwards —
    BPQ32 answers the form with the same redirect whether it saved anything
    or not, so the HTTP status alone proves nothing.

    Returns {"bbs": {...}, "winlink": {...}}, each {"ok", "to", "msg"|"error"}.
    """
    import re
    results = {}
    key = _wm_session()
    for kind, to in (("bbs", call), ("winlink", f"{call}@WINLINK.ORG")):
        res = {"to": to, "ok": False}
        try:
            before = _wm_sent(key)
            _wm_post_message(key, to, subject, body)
            after  = _wm_sent(_wm_session())
            word   = re.compile(r"(?<![A-Z0-9-])" + re.escape(call) + r"(?![A-Z0-9-])")
            new    = [n for n, row in after.items()
                      if n not in before and word.search(row.upper())
                      and (("@WINLINK" in row.upper()) == (kind == "winlink"))]
            if new:
                res.update(ok=True, msg=max(new))
            else:
                res["error"] = "BPQ32 accepted the form but no new message to " + to + " appeared in My Sent"
        except Exception as e:
            res["error"] = f"{type(e).__name__}: {e}"
        print(f"  Welcome send ({kind}) to {to}: "
              + (f"ok, msg #{res['msg']}" if res["ok"] else f"FAILED - {res['error']}"))
        results[kind] = res
    return results


def _read_settings_masked():
    """Current bpq_dashboard.cfg contents for the Settings page. Station
    fields are returned plaintext; password fields are reduced to a
    '*_set' boolean so a secret already on disk is never echoed back to
    the browser."""
    cfg = configparser.ConfigParser()
    if CFG_FILE.exists():
        cfg.read(CFG_FILE)

    def sec(name):
        return cfg[name] if cfg.has_section(name) else {}
    st, qrz, sysop, notif = sec("station"), sec("qrz"), sec("sysop"), sec("notifications")
    return {
        "station": {
            "home_call": st.get("home_call", ""), "home_grid": st.get("home_grid", ""),
            "home_lat": st.get("home_lat", ""), "home_lng": st.get("home_lng", ""),
            "op_call": st.get("op_call", ""), "location": st.get("location", ""),
            "log_dir": st.get("log_dir", ""),
        },
        "qrz": {"username": qrz.get("username", ""), "password_set": bool(qrz.get("password", ""))},
        "sysop": {"username": sysop.get("username", ""), "password_set": bool(sysop.get("password", ""))},
        "notifications": {
            "enabled": str(notif.get("enabled", "false")).strip().lower() == "true",
            "smtp_host": notif.get("smtp_host", ""), "smtp_port": notif.get("smtp_port", ""),
            "smtp_user": notif.get("smtp_user", ""), "smtp_pass_set": bool(notif.get("smtp_pass", "")),
            "from_addr": notif.get("from_addr", ""), "email_to": notif.get("email_to", ""),
            "sms_to": notif.get("sms_to", ""), "alert_after_failures": notif.get("alert_after_failures", ""),
            "twilio_sid": notif.get("twilio_sid", ""), "twilio_from": notif.get("twilio_from", ""),
            "twilio_token_set": bool(notif.get("twilio_token", "")),
        },
    }


def _write_settings(data):
    """Merge posted Settings-page fields into bpq_dashboard.cfg. Blank text
    fields and blank password fields both mean 'leave unchanged' — this
    never destructively clears a saved value. Returns (ok, error_msg)."""
    try:
        cfg = configparser.ConfigParser()
        if CFG_FILE.exists():
            cfg.read(CFG_FILE)

        if not cfg.has_section("station"):
            cfg.add_section("station")
        st_in = data.get("station", {})
        for k in ("home_call", "home_grid", "home_lat", "home_lng", "op_call", "location", "log_dir"):
            v = str(st_in.get(k, "")).strip()
            if v:
                cfg.set("station", k, v)

        def _merge_creds(section, in_data):
            if not cfg.has_section(section):
                cfg.add_section(section)
            user = str(in_data.get("username", "")).strip()
            if user:
                cfg.set(section, "username", user)
            pw = str(in_data.get("password", ""))
            if pw:
                cfg.set(section, "password", pw)

        _merge_creds("qrz", data.get("qrz", {}))
        _merge_creds("sysop", data.get("sysop", {}))

        if not cfg.has_section("notifications"):
            cfg.add_section("notifications")
        notif_in = data.get("notifications", {})
        cfg.set("notifications", "enabled", "true" if notif_in.get("enabled") else "false")
        for k in ("smtp_host", "smtp_port", "smtp_user", "from_addr", "email_to",
                  "sms_to", "alert_after_failures", "twilio_sid", "twilio_from"):
            v = str(notif_in.get(k, "")).strip()
            if v:
                cfg.set("notifications", k, v)
        smtp_pass = str(notif_in.get("smtp_pass", ""))
        if smtp_pass:
            cfg.set("notifications", "smtp_pass", smtp_pass)
        # Secrets are write-only from the settings page: an empty field means
        # "leave what is already in the cfg alone", never "clear it".
        twilio_token = str(notif_in.get("twilio_token", ""))
        if twilio_token:
            cfg.set("notifications", "twilio_token", twilio_token)

        with open(CFG_FILE, "w", encoding="utf-8") as f:
            cfg.write(f)
        return (True, "")
    except Exception as e:
        return (False, f"{type(e).__name__}: {e}")


# ─── Live sessions (animated links on the map) ───────────────────────────────
# The dashboard map polls /api/live-sessions every few seconds and draws a
# moving dashed line from the home station to everyone connected right now.
# Source: the Sessions table at the foot of BPQ32's /Node/Users.html — the
# same table BPQ-Console reads (parse_node_sessions there). Each row pairs two
# ends, e.g. 'Uplink(KD4ABC)' <--> 'BBS(N4SFL-1)', 'Circuit(N4SD:N4SD-7)',
# 'TNC Uplink Port 7/1(N8FLA-12)' <--> 'Attached to Port 2/0'. Every callsign
# on either end is reported; the page drops its own calls (home/op).
LIVE_SESS_URL   = "http://127.0.0.1:8010/Node/Users.html"
LIVE_SESS_TTL   = 3.0          # seconds; several open tabs share one BPQ32 fetch
LIVE_SESS_LOG   = SCRIPT_DIR / "bpq_live_sessions.log"
_live_lock      = threading.Lock()
_live_cache     = {"t": 0.0, "data": None}
_live_last_err  = {"msg": ""}
_qrz_geo        = {"mtime": None, "data": {}}

import re as _re
_SESS_ROW_RE = _re.compile(r"<tr><td>([^<]*)</td><td>.*?</td><td>([^<]*)</td></tr>", _re.I | _re.S)
# Callsign: 1-2 letter / digit+letter / letter+digit prefix, a digit, 1-4 letter suffix, optional SSID.
_CALL_RE = _re.compile(r"\b((?:[A-Z]{1,2}|[0-9][A-Z]|[A-Z][0-9])[0-9][A-Z]{1,4})(-\d{1,2})?\b")


def _log_live(msg):
    try:
        with open(LIVE_SESS_LOG, "a", encoding="utf-8") as f:
            f.write(f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n")
    except Exception as e:
        print(f"  live-sessions log write failed: {e}")


_qrz_tried = set()


def _qrz_fetch_async(base):
    """One background QRZ lookup per new call (a station connected right now
    that the dashboard has never resolved). bpq_dashboard.QRZClient writes the
    answer into qrz_cache.json, where the next poll picks it up."""
    if base in _qrz_tried:
        return
    _qrz_tried.add(base)

    def run():
        try:
            cfg = configparser.ConfigParser()
            cfg.read(CFG_FILE)
            user = cfg.get("qrz", "username", fallback="")
            pw = cfg.get("qrz", "password", fallback="")
            if not (user and pw):
                _log_live(f"QRZ lookup of {base} skipped: no [qrz] credentials")
                return
            import bpq_dashboard as bd
            res = bd.QRZClient(user, pw, str(SCRIPT_DIR / "qrz_cache.json")).lookup(base)
            _log_live(f"QRZ lookup of {base}: {'found' if res else 'no result'}")
        except Exception as e:
            _log_live(f"QRZ lookup of {base} failed: {type(e).__name__}: {e}")
    threading.Thread(target=run, daemon=True, name=f"qrz-{base}").start()


def _qrz_geo_lookup(base):
    """lat/lng/name for a base call from qrz_cache.json (reloaded when it changes),
    so a first-time caller still gets a line before the next dashboard rebuild."""
    p = SCRIPT_DIR / "qrz_cache.json"
    try:
        mt = p.stat().st_mtime
        if mt != _qrz_geo["mtime"]:
            _qrz_geo["data"] = json.loads(p.read_text(encoding="utf-8"))
            _qrz_geo["mtime"] = mt
    except FileNotFoundError:
        return None
    except Exception as e:
        _log_live(f"qrz_cache.json read failed: {e}")
        return None
    g = _qrz_geo["data"].get(base) or {}
    if g.get("lat") is None or g.get("lng") is None:
        if base not in _qrz_geo["data"]:
            _qrz_fetch_async(base)
        return None
    return {"lat": g["lat"], "lng": g["lng"], "name": g.get("name", ""),
            "location": g.get("location", "") or g.get("grid", "")}


def parse_live_sessions(page, hidden=()):
    """Sessions table of /Node/Users.html -> [{call, base, kind, dir, left, right}],
    one entry per callsign seen in a row (deduped by call). A row that names
    any call in `hidden` (chat-server node links, see _hidden_calls) is skipped."""
    tail = page.rsplit("Sessions</h2>", 1)[-1] if "Sessions</h2>" in page else ""
    import html as _html
    out, seen = [], set()
    for left, right in _SESS_ROW_RE.findall(tail):
        left, right = _html.unescape(left).strip(), _html.unescape(right).strip()
        row_calls = {m.group(1) + (m.group(2) or "")
                     for m in _CALL_RE.finditer((left + " " + right).upper())}
        if hidden and row_calls & hidden:
            continue
        for side, other in ((left, right), (right, left)):
            kind = side.split("(", 1)[0].strip() or "Session"
            inner = " ".join(_re.findall(r"\(([^)]*)\)", side))
            for m in _CALL_RE.finditer(inner.upper()):
                call = m.group(1) + (m.group(2) or "")
                if call in seen:
                    continue
                seen.add(call)
                out.append({"call": call, "base": m.group(1), "kind": kind,
                            "dir": "out" if kind.lower().startswith("downlink") else "in",
                            "peer": other, "left": left, "right": right})
    return out


# Every distinct Sessions-table row is written to bpq_live_sessions.log once
# while it lasts, so when a connection fails to show on the map we can see
# exactly how BPQ32 listed it (2026-12-13: a BBS forward to N4SD-11 over VARA
# HF never appeared and nothing recorded what the table said).
_rows_logged = set()


def _log_new_rows(page):
    tail = page.rsplit("Sessions</h2>", 1)[-1] if "Sessions</h2>" in page else ""
    import html as _html
    rows = {(_html.unescape(l).strip(), _html.unescape(r).strip())
            for l, r in _SESS_ROW_RE.findall(tail)}
    for left, right in sorted(rows - _rows_logged):
        _log_live(f"session row: {left} <--> {right}")
    _rows_logged.clear()
    _rows_logged.update(rows)


# ── BPQ32 config files next to the logs (bpq32.cfg, chatconfig.cfg) ─────────
_bpq_files = {"t": 0.0, "vara_ports": {}, "chat_nodes": set()}


def _bpq_dir():
    return Path(_bpq_log_dir()).parent


def _bpq_files_info():
    """{vara_ports: {port: mode}, chat_nodes: {call}}, re-read every 5 min.
    VARA-driver ports (VARA HF, VARA FM, Data2G) come from bpq32.cfg; the
    chat-server node partners (OtherChatNodes = "MOZCHT:WB4MOZ-11") from
    chatconfig.cfg. [live] vara_ports / hide_calls in bpq_dashboard.cfg
    override / add to them."""
    now = time.time()
    if now - _bpq_files["t"] < 300:
        return _bpq_files
    d = _bpq_dir()
    vara, chat = {}, set()
    try:
        import bpq_dashboard as bd
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        bpq_cfg = cfg.get("modes", "bpq_cfg", fallback="").strip() or str(d / "bpq32.cfg")
        if Path(bpq_cfg).exists():
            vara = {p: m for p, m in bd.load_port_modes(bpq_cfg).items()
                    if m in ("VARA HF", "VARA FM", bd.MODE_DATA2G)}
        override = cfg.get("live", "vara_ports", fallback="").strip()
        if override:
            vara = {int(x): vara.get(int(x), "VARA") for x in _re.findall(r"\d+", override)}
        chat |= {c.strip().upper() for c in
                 cfg.get("live", "hide_calls", fallback="").split(",") if c.strip()}
    except Exception as e:
        _log_live(f"bpq32.cfg / [live] read failed: {type(e).__name__}: {e}")
    try:
        txt = (d / "chatconfig.cfg").read_text(encoding="latin-1")
        m = _re.search(r'OtherChatNodes\s*=\s*"([^"]*)"', txt)
        if m:
            for part in _re.split(r"(?:\\r|\\n|\s)+", m.group(1)):
                call = part.split(":", 1)[-1].strip().upper()
                if _CALL_RE.fullmatch(call):
                    chat.add(call)
    except FileNotFoundError:
        pass
    except Exception as e:
        _log_live(f"chatconfig.cfg read failed: {type(e).__name__}: {e}")
    _bpq_files.update(t=now, vara_ports=vara, chat_nodes=chat)
    return _bpq_files


def _hidden_calls():
    return _bpq_files_info()["chat_nodes"]


# ── Mesh users (MeshCore bridge logged in over BPQ32 telnet) ────────────────
# The bridge signs each mesh user in with their own telnet account
# (n8fla-mesh -> N8FLA, ke4jq-mesh -> KE4JQ ...). The Sessions table only says
# 'Telnet(N8FLA)', and N8FLA is our own call, so the map hid it. The Telnet
# log (LOCAL time, dd/mm/yyyy) names the login, so we follow it: a stream is a
# mesh session from 'User=<name with mesh>' + 'Call Accepted Callsign=CALL'
# until that stream logs 'Disconnected' or is reused for a new connect.
_TEL_RE = _re.compile(r"^\d{2}/\d{2}/\d{4} (\d{2}:\d{2}:\d{2})\s+(\d+)\s+(.*)$")
_mesh = {"file": None, "pos": 0, "pending": {}, "open": {}}
_mesh_lock = threading.Lock()


def _mesh_user_re():
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        names = [u.strip() for u in cfg.get("modes", "mesh_users", fallback="").split(",") if u.strip()]
        if names:
            return _re.compile("^(?:" + "|".join(_re.escape(u) for u in names) + ")$", _re.I)
    except Exception:
        pass
    return _re.compile(r"mesh", _re.I)


def mesh_feed(lines, user_re):
    """Update _mesh['open'] (stream -> {call, user, since}) from Telnet log lines."""
    pend, open_ = _mesh["pending"], _mesh["open"]
    for line in lines:
        m = _TEL_RE.match(line.strip())
        if not m:
            continue
        hms, stream, rest = m.groups()
        if rest.startswith("Disconnected") or "Incoming Connect" in rest:
            pend.pop(stream, None)
            open_.pop(stream, None)
            continue
        um = _re.search(r"\bUser=(\S+)", rest)
        if um:
            pend[stream] = um.group(1)
            continue
        cm = _re.search(r"Call Accepted Callsign=(\S+)", rest)
        if cm:
            user = pend.pop(stream, "")
            if user_re.search(user):
                open_[stream] = {"call": cm.group(1).upper(), "user": user, "since": hms}


def mesh_current():
    """Open mesh sessions [{call, user, since}], reading new Telnet log lines."""
    with _mesh_lock:
        try:
            fp = Path(_bpq_log_dir()) / f"Telnet_{datetime.now():%y%m%d}.log"
            if _mesh["file"] != str(fp):
                # New day's file (or first call): sessions open at midnight carry
                # over; on the first call read only the last 4 MB (the file
                # grows ~17 MB a day, mostly HTTP connects).
                first = _mesh["file"] is None
                _mesh["file"], _mesh["pos"] = str(fp), 0
                if first and fp.exists():
                    _mesh["pos"] = max(0, fp.stat().st_size - 4 * 1024 * 1024)
            if fp.exists():
                size = fp.stat().st_size
                if size < _mesh["pos"]:
                    _mesh["pos"] = 0
                if size > _mesh["pos"]:
                    with open(fp, "rb") as f:
                        f.seek(_mesh["pos"])
                        data = f.read(size - _mesh["pos"])
                    cut = data.rfind(b"\n") + 1      # leave a half-written line for next time
                    _mesh["pos"] += cut
                    mesh_feed(data[:cut].decode("latin-1").splitlines(), _mesh_user_re())
        except Exception as e:
            _log_live(f"Telnet log read failed: {type(e).__name__}: {e}")
        return list(_mesh["open"].values())


def _bpq_log_dir():
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        return cfg.get("station", "log_dir", fallback=LOG_DIR)
    except Exception:
        return LOG_DIR


# ── AX.25 links seen on the air (Direwolf / soundmodem AGW monitor) ──────────
# BPQ32's Sessions table only lists connections that go through BPQ32. Apps
# that drive Direwolf directly over KISS (GrayBAT, a terminal program as
# N8FLA...) never show up there: 2026-11-27 N8FLA -> K4PKT-1 via GrayBAT was
# invisible. So we also watch the modems' AGW monitor feed (receive-only, the
# same way BPQ-Console does) and track layer-2 links between one of our calls
# and anyone else: UA / I / RR / RNR / REJ = up, DISC / DM = down, and a link
# with no frames for AGW_LINK_IDLE_S is dropped.
AGW_DEFAULT      = "127.0.0.1:8000, 127.0.0.1:8020"   # VHF Direwolf, HF soundmodem
AGW_LINK_IDLE_S  = 600
_ax25_links      = {}      # (ours, far) -> {"t", "dir", "port", "addr", "closing"}
_ax25_lock       = threading.Lock()
_AGW_HDR = __import__("struct").Struct("<B3xBxBx10s10sI4x")      # 36 bytes
_AGW_MON_RE = _re.compile(r"^\s*(\d+):Fm (\S+) To (\S+)(?: Via (\S+))?\s*<([^>]*)>", _re.S)


def _self_bases():
    """Base calls that count as 'us' (home + operator), from [station]."""
    calls = {"N4SFL", "N8FLA"}
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        if cfg.has_section("station"):
            hc = cfg["station"].get("home_call", "").strip().upper()
            oc = cfg["station"].get("op_call", "").strip().upper()
            if hc or oc:
                calls = {c for c in (hc, oc) if c}
    except Exception as e:
        _log_live(f"[station] read failed, using N4SFL/N8FLA: {e}")
    return calls


def _agw_endpoints():
    raw = AGW_DEFAULT
    try:
        cfg = configparser.ConfigParser()
        cfg.read(CFG_FILE)
        raw = cfg.get("live", "agw", fallback=AGW_DEFAULT)
    except Exception as e:
        _log_live(f"[live] agw read failed, using default: {e}")
    out = []
    for part in raw.split(","):
        part = part.strip()
        if ":" in part:
            h, p = part.rsplit(":", 1)
            try:
                out.append((h.strip(), int(p)))
            except ValueError:
                _log_live(f"[live] agw: bad entry {part!r} ignored")
    return out


def ax25_frame(src, dst, ctl, port, addr, selfs, now=None):
    """Update _ax25_links from one monitored frame (src -> dst, ctl text)."""
    now = time.time() if now is None else now
    sb, db = src.split("-")[0].upper(), dst.split("-")[0].upper()
    if (sb in selfs) == (db in selfs):
        return                              # not one of ours, or ours to ours
    ours, far = (src, dst) if sb in selfs else (dst, src)
    key = (ours.upper(), far.upper())
    op = (ctl.split() or [""])[0].upper()
    with _ax25_lock:
        link = _ax25_links.get(key)
        if op in ("DISC", "DM"):
            if link:
                link["closing"] = now
            else:
                _ax25_links[key] = {"t": now, "dir": "in", "port": port, "addr": addr, "closing": now}
            return
        if op in ("SABM", "SABME"):
            if link and not link.get("closing"):
                link["t"] = now
            else:   # whoever sends SABM started it; it's only up once a UA comes back
                _ax25_links[key] = {"t": now, "dir": "out" if sb in selfs else "in",
                                    "port": port, "addr": addr, "closing": None, "pending": True}
            return
        if op == "UA":
            if link and link.get("closing") and now - link["closing"] < 30:
                return                      # the UA answering a DISC
            if (link and not link.get("closing") and not link.get("pending")
                    and now - link["t"] <= AGW_LINK_IDLE_S and db in selfs):
                # A UA to us on a link that is already up answers our DISC.
                # GrayBAT's own transmissions don't reach Direwolf's AGW monitor
                # (2026-11-27: only K4PKT-1's side of the N8FLA session was
                # seen), so that DISC is invisible and this UA is the only sign
                # the session ended.
                link["closing"] = now
                return
            # UA comes from the side that was called
            d = link["dir"] if link and link.get("pending") else ("in" if sb in selfs else "out")
            _ax25_links[key] = {"t": now, "dir": d, "port": port, "addr": addr, "closing": None}
            return
        if op in ("I", "RR", "RNR", "REJ", "SREJ"):
            if link and not link.get("closing"):
                link["t"] = now
                link.pop("pending", None)
            elif not link or now - (link.get("closing") or 0) > 30:
                # joined mid-session (server restarted while connected)
                _ax25_links[key] = {"t": now, "dir": link["dir"] if link else "in",
                                    "port": port, "addr": addr, "closing": None}


def ax25_current(now=None):
    now = time.time() if now is None else now
    out = []
    with _ax25_lock:
        for key, l in list(_ax25_links.items()):
            if l.get("closing") and now - l["closing"] > 30:
                del _ax25_links[key]
            elif now - l["t"] > AGW_LINK_IDLE_S:
                del _ax25_links[key]
            elif not l.get("closing") and not l.get("pending"):
                out.append((key, l))
    return out


def _agw_monitor_thread(host, port):
    import socket
    addr = f"{host}:{port}"
    last_err = ""
    while True:
        try:
            with socket.create_connection((host, port), timeout=5) as sock:
                sock.settimeout(60)
                sock.sendall(_AGW_HDR.pack(0, ord("m"), 0, b"", b"", 0))
                if last_err:
                    _log_live(f"AGW monitor {addr}: connected again")
                last_err = ""
                selfs, selfs_t = _self_bases(), time.time()

                def recv(n):
                    buf = b""
                    while len(buf) < n:
                        try:
                            chunk = sock.recv(n - len(buf))
                        except socket.timeout:
                            continue
                        if not chunk:
                            raise ConnectionError("modem closed the monitor connection")
                        buf += chunk
                    return buf
                while True:
                    rport, kind, _pid, cfrom, cto, dlen = _AGW_HDR.unpack(recv(_AGW_HDR.size))
                    if dlen > 65536:
                        raise ValueError(f"implausible AGW frame length {dlen}")
                    data = recv(dlen) if dlen else b""
                    if chr(kind) not in "UIST":
                        continue
                    m = _AGW_MON_RE.match(data.decode("latin-1", "replace").replace("\0", ""))
                    if not m:
                        continue
                    if time.time() - selfs_t > 300:
                        selfs, selfs_t = _self_bases(), time.time()
                    ax25_frame(m.group(2), m.group(3), m.group(5), rport, addr, selfs)
        except Exception as e:
            msg = f"{type(e).__name__}: {e}"
            if msg != last_err:
                _log_live(f"AGW monitor {addr}: {msg} (retrying every 15 s)")
                last_err = msg
        time.sleep(15)


def start_agw_monitors():
    for host, port in _agw_endpoints():
        threading.Thread(target=_agw_monitor_thread, args=(host, port), daemon=True,
                         name=f"agw-{host}:{port}").start()


# A sysop session that ATTACHes a port (BPQ Terminal: ATTACH 3, C KD4WLE-3)
# shows in the Sessions table only as 'TNC Uplink Port 7/1(N8FLA-12)' <-->
# 'Attached to Port 3/0': the far station is not named there, and N8FLA-12 is
# our own call, so the map had no line (2026-11-27, N8FLA-12 -> KD4WLE-3 over
# VARA). The port's driver page (/Node/Port?N, VARA/Data2G driver) does name
# it: 'TNC State N8FLA-12 Connected to KD4WLE-3 Outbound Freq 3.596 ... S/N -9.1'.
_ATTACHED_RE  = _re.compile(r"Attached to Port (\d+)", _re.I)
_PORT_CONN_RE = _re.compile(r"TNC State\s+(\S+)\s+Connected to\s+(\S+)\s*(Outbound|Inbound)?", _re.I)
_PORT_FREQ_RE = _re.compile(r"\bFreq\s+([\d.]+)", _re.I)
_PORT_SN_RE   = _re.compile(r"S/N\s+(-?[\d.]+)", _re.I)


def parse_port_status(page):
    """/Node/Port?N driver page -> {ours, far, dir, freq, snr} or None when idle."""
    import html as _html
    text = " ".join(_html.unescape(_re.sub(r"<[^>]*>", " ", page)).split())
    m = _PORT_CONN_RE.search(text)
    if not m:
        return None
    far = m.group(2).upper()
    if not _CALL_RE.fullmatch(far):
        return None
    f, s = _PORT_FREQ_RE.search(text), _PORT_SN_RE.search(text)
    return {"ours": m.group(1).upper(), "far": far,
            "dir": "in" if (m.group(3) or "").lower() == "inbound" else "out",
            "freq": f.group(1) if f else "", "snr": s.group(1) if s else ""}


def _port_links(links, hidden=()):
    """Far stations connected on the VARA-driver ports (VARA HF, VARA FM,
    Data2G), read from each port's own page. Every such port from bpq32.cfg is
    read on every poll, plus any port an 'Attached to Port N' row names: the
    Sessions table does not always name the far station of a VARA session
    (sysop ATTACH sessions, 2026-11-27; a BBS forward to N4SD-11, 2026-12-13,
    never reached the map), but the port page always does while it is up."""
    out, seen = [], {l["call"] for l in links}
    modes = dict(_bpq_files_info()["vara_ports"])
    for l in links:
        for m in _ATTACHED_RE.finditer(l.get("left", "") + " " + l.get("right", "")):
            modes.setdefault(int(m.group(1)), "")
    for port in sorted(modes):
        try:
            with urlopen(f"http://127.0.0.1:8010/Node/Port?{port}", timeout=3) as r:
                st = parse_port_status(r.read().decode("utf-8", errors="ignore"))
        except Exception as e:
            key = f"port{port}"
            msg = f"{type(e).__name__}: {e}"
            if _port_errs.get(key) != msg:
                _log_live(f"BPQ32 Port?{port} status fetch failed: {msg}")
                _port_errs[key] = msg
            continue
        _port_errs.pop(f"port{port}", None)
        if not st or st["far"] in seen or st["far"] in hidden:
            continue
        seen.add(st["far"])
        detail = " ".join(x for x in (st["freq"] and f"{st['freq']} MHz",
                                      st["snr"] and f"S/N {st['snr']}") if x)
        mode = modes[port]
        out.append({"call": st["far"], "base": st["far"].split("-")[0],
                    "kind": f"{mode} (Port {port})" if mode else f"Port {port}",
                    "dir": st["dir"], "peer": st["ours"],
                    "left": st["ours"], "right": st["far"] + (f" ({detail})" if detail else ""),
                    "port": port, "freq": st["freq"], "snr": st["snr"]})
    return out


_port_errs = {}


def get_live_sessions():
    with _live_lock:
        now = time.time()
        if _live_cache["data"] is not None and now - _live_cache["t"] < LIVE_SESS_TTL:
            return _live_cache["data"]
        hidden = _hidden_calls()
        try:
            with urlopen(LIVE_SESS_URL, timeout=4) as r:
                page = r.read().decode("utf-8", errors="ignore")
            _log_new_rows(page)
            links = parse_live_sessions(page, hidden)
            data = {"ok": True, "ts": now, "links": links}
            _live_last_err["msg"] = ""
        except Exception as e:
            msg = f"{type(e).__name__}: {e}"
            if msg != _live_last_err["msg"]:      # log each distinct failure once, not every poll
                _log_live(f"BPQ32 Users.html fetch failed: {msg}")
                _live_last_err["msg"] = msg
            links = []
            data = {"ok": False, "ts": now, "links": links, "error": msg}
        if data["ok"]:
            links += _port_links(links, hidden)
        # Mesh users: re-label their Telnet row, or add one if the table
        # did not name them. Flagged so the page shows them even when the
        # call is our own (N8FLA on the mesh).
        for ms in mesh_current():
            row = next((l for l in links if l["call"] == ms["call"]), None)
            if row is None:
                row = {"call": ms["call"], "base": ms["call"].split("-")[0], "dir": "in",
                       "left": ms["user"], "right": "Telnet"}
                links.append(row)
            row.update(kind="Mesh", mesh=True, peer=f"mesh login {ms['user']}",
                       since=ms["since"])
        # On-air AX.25 links (apps that bypass BPQ32, e.g. GrayBAT) — still
        # shown when BPQ32 itself is down.
        seen = {l["call"] for l in links}
        for (ours, far), l in ax25_current(now):
            if far in seen or far in hidden:
                continue
            seen.add(far)
            links.append({"call": far, "base": far.split("-")[0], "kind": "AX.25 link",
                          "dir": l["dir"], "peer": ours, "left": ours, "right": far,
                          "source": "air", "idle_s": int(now - l["t"])})
        for l in links:
            g = _qrz_geo_lookup(l["base"])
            if g:
                l.update(g)
        if links and not data["ok"]:
            data["ok"] = True                    # we still have something real to show
        _live_cache.update(t=now, data=data)
        return data


# ─── Compose relay to the Alt webmail window ────────────────────────────────
# The stack opens the dashboard and BPQ-Alt-Webmail as two separate Edge app
# windows side by side (BPQ-Node\open-stack-windows.ps1). The dashboard's
# window.open(url, 'bpq-alt-webmail') cannot reach a window it did not open,
# and the pages are on different ports (5999 / 8010), so they cannot message
# each other directly. Instead the dashboard POSTs the compose request here,
# and the webmail page (which polls GET /api/webmail-compose every 2 s) takes
# it and opens its compose window pre-filled. The dashboard then checks
# /api/webmail-compose/status?id=N; if no webmail took it within a few seconds
# (no webmail window open), it falls back to opening one itself.
COMPOSE_TTL_S     = 15     # a request nobody takes in this long is dropped
COMPOSE_FRESH_S   = 6      # a webmail that polled this recently counts as open
_compose_lock     = threading.Lock()
_compose          = {"seq": 0, "pending": None, "taken": set(), "last_poll": 0.0}


def _log_compose(msg):
    # stdout goes to dashboard_server.log (run_server_hidden.cmd)
    print(f"  [{datetime.now().strftime('%H:%M:%S')}] webmail compose: {msg}", flush=True)


def compose_post(data):
    """Queue one compose request for the webmail window."""
    req = {k: str(data.get(k, ""))[:20000] for k in ("to", "subject", "body", "type")}
    if not req["to"].strip():
        return {"ok": False, "error": "to is required"}
    with _compose_lock:
        _compose["seq"] += 1
        req["id"], req["t"] = _compose["seq"], time.time()
        _compose["pending"] = req
        listening = time.time() - _compose["last_poll"] < COMPOSE_FRESH_S
    _log_compose(f"#{req['id']} to {req['to']} queued "
                 f"({'webmail window is polling' if listening else 'no webmail window polling'})")
    return {"ok": True, "id": req["id"], "listening": listening}


def compose_take():
    """Webmail poll: hand over the waiting request (once), or {id: 0}."""
    now = time.time()
    with _compose_lock:
        _compose["last_poll"] = now
        req = _compose["pending"]
        if not req:
            return {"id": 0}
        _compose["pending"] = None
        if now - req["t"] > COMPOSE_TTL_S:
            _log_compose(f"#{req['id']} expired before a webmail window took it")
            return {"id": 0}
        _compose["taken"].add(req["id"])
    _log_compose(f"#{req['id']} taken by the webmail window")
    return {k: req[k] for k in ("id", "to", "subject", "body", "type")}


def compose_status(rid):
    with _compose_lock:
        taken = rid in _compose["taken"]
        listening = time.time() - _compose["last_poll"] < COMPOSE_FRESH_S
    return {"id": rid, "taken": taken, "listening": listening}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass

    def _send(self, code, body, ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self): self._send(200, b"")

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/dashboard"):
            if HTML_FILE.exists():
                self._send(200, HTML_FILE.read_bytes(), "text/html; charset=utf-8")
            else:
                self._send(404, b'{"error":"Run refresh.bat first"}')
        elif path == "/api/emails":
            self._send(200, json.dumps(db_get_emails()).encode())
        elif path == "/api/last-refresh":
            self._send(200, json.dumps({"ts": _last_refresh_ts}).encode())
        elif path == "/api/status":
            self._send(200, json.dumps({"ok": True, "port": PORT}).encode())
        elif path == "/api/welcome-template":
            kind = _welcome_kind(parse_qs(urlparse(self.path).query).get("kind", [""])[0])
            self._send(200, json.dumps({"kind": kind,
                                        "text": _read_welcome_template(kind)}).encode())
        elif path == "/api/welcomed":
            kind = _welcome_kind(parse_qs(urlparse(self.path).query).get("kind", [""])[0])
            self._send(200, json.dumps(db_get_welcomed(kind)).encode())
        elif path == "/api/settings":
            self._send(200, json.dumps(_read_settings_masked()).encode())
        elif path == "/api/live-sessions":
            self._send(200, json.dumps(get_live_sessions()).encode())
        elif path == "/api/webmail-compose":
            # Polled by the Alt webmail window (it takes the waiting request).
            self._send(200, json.dumps(compose_take()).encode())
        elif path == "/api/webmail-compose/status":
            q = parse_qs(urlparse(self.path).query)
            try:
                rid = int(q.get("id", ["0"])[0])
            except ValueError:
                rid = 0
            self._send(200, json.dumps(compose_status(rid)).encode())
        else:
            self._send(404, b'{"error":"not found"}')

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/webmail-compose":
            try:
                data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                self._send(200, json.dumps(compose_post(data)).encode())
            except Exception as e:
                _log_compose(f"compose request failed: {type(e).__name__}: {e}")
                self._send(500, json.dumps({"ok": False, "error": str(e)}).encode())
        elif path == "/api/email":
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                data  = json.loads(body)
                call  = data.get("call","").upper().strip()
                email = data.get("email","").lower().strip()
                if not call:
                    self._send(400, b'{"error":"call required"}'); return
                if email: db_save_email(call, email)
                else:     db_delete_email(call)
                print(f"  {'Saved' if email else 'Removed'}: {call} → {email}")
                self._send(200, json.dumps({"ok": True, "call": call, "email": email}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/refresh-lists":
            # Invalidate the cached partner/user lists and trigger a dashboard rebuild.
            # Next bpq_dashboard.py run will do a live fetch (no cache file → live fetch).
            # Force-probe first so manual actions reflect current reality.
            cache_file = SCRIPT_DIR / "bpq_lists_cache.json"
            try:
                force_probe()
                if cache_file.exists():
                    cache_file.unlink()
                print(f"  Manual list refresh requested — cache invalidated, rebuilding...")
                # Trigger a rebuild in the same process (don't wait for the watcher poll)
                threading.Thread(target=_trigger_rebuild, daemon=True).start()
                self._send(200, json.dumps({"ok": True, "msg": "lists invalidated; rebuilding"}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/restart-modem":
            # Manually relaunch Direwolf for a named modem, or for every modem
            # currently confirmed down. Wired to the alert banner's "Relaunch
            # Direwolf" button. Clears escalation flags so the auto-monitor
            # resumes cleanly, then re-probes + rebuilds after Direwolf starts.
            # {"force": true} (the Stack menu's "Restart Direwolf") restarts every
            # Direwolf modem whether or not it is marked down, stopping a running
            # instance first — for a Direwolf that is alive but wedged.
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                data    = json.loads(body) if body else {}
                results = _relaunch_direwolf((data.get("name") or "").strip(),
                                             force=bool(data.get("force")), source="dashboard")
                if not results:
                    self._send(404, json.dumps({"error": "no matching down modem"}).encode()); return
                self._send(200, json.dumps({"ok": all(r["ok"] for r in results),
                                            "results": results}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/restart-node":
            # One-click stack control. Launches restart_node.ps1/.sh DETACHED in
            # one of three modes, taken from the JSON body ({"mode": "..."},
            # default "restart"):
            #   restart  close the whole stack, pause, relaunch it
            #   stop     close it and leave it down (deliberate shutdown)
            #   start    launch it without closing anything first
            # Closing means: gracefully close BPQMail/BPQChat/BPQ32, force-kill
            # VARA, Direwolf, rigctld and the helper-tab processes (matched by
            # command line — it can never touch this server's python).
            # Alerts are suppressed while the stack settles; after a "stop" they
            # stay suppressed until the stack is started again, since being down
            # is then the intended state. A delayed re-probe + rebuild refreshes
            # the dashboard once the new state should have settled.
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                try:
                    mode = (json.loads(body).get("mode") or "restart") if body else "restart"
                except Exception:
                    mode = "restart"
                if mode not in ("restart", "stop", "start"):
                    self._send(400, json.dumps({"error": f"bad mode {mode!r}"}).encode())
                    return
                ok, msg = _launch_stack(mode, source="dashboard")
                if not ok:
                    self._send(500, json.dumps({"error": msg}).encode())
                    return
                self._send(200, json.dumps({"ok": True, "mode": mode, "msg": msg}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/pause-alerts":
            # Operator-initiated pause — e.g. before deliberately powering the
            # station off. Suppresses outage/recovery/modem email+SMS alerts
            # and modem auto-restart (see _alerts_paused) without touching
            # monitoring itself. Auto-expires after ALERTS_PAUSE_HOURS.
            try:
                with _node_state_lock:
                    until = (datetime.now() + timedelta(hours=ALERTS_PAUSE_HOURS)
                              ).strftime("%Y-%m-%dT%H:%M:%S")
                    _node_state["alerts_paused_until"] = until
                    _persist_node_state()
                _log_notification(f"alerts paused by operator until {until}")
                print(f"  Alerts paused until {until}")
                threading.Thread(target=_trigger_rebuild, daemon=True).start()
                self._send(200, json.dumps({"ok": True, "paused_until": until}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/test-alert":
            # End-to-end check of the notification path: same _send_alert funnel
            # the real outage/modem alerts use, so a success here means SMTP,
            # credentials, and both recipients are genuinely working. Ignores
            # the pause/maintenance suppressions on purpose -- the point is to
            # prove delivery, and it is only ever fired by hand.
            #   curl -X POST http://127.0.0.1:5999/api/test-alert
            try:
                stamp = datetime.now().strftime("%Y-%m-%d %I:%M %p").replace(" 0", " ")
                subj  = f"{_gw_label()} alert test"
                _send_alert(
                    subj,
                    (f"This is a test of the {_gw_label()} alerting path, sent "
                     f"{stamp}.\n"
                     f"If you are reading this, outage and modem alerts can reach "
                     f"this address.\n"
                     f"No action needed."),
                    f"{_call_prefix()}alert test {datetime.now().strftime('%H:%M')}",
                    "test alert")
                with _node_state_lock:
                    err = _node_state.get("last_notify_error")
                    fails = _node_state.get("recent_notify_failures", 0)
                    queued = len(_pending_alerts)
                self._send(200, json.dumps({"ok": True, "subject": subj,
                                            "email_to": _notify_cfg.get("email_to", ""),
                                            "sms_to": _notify_cfg.get("sms_to", ""),
                                            "sms_via": "twilio" if _twilio_ready() else "carrier email gateway",
                                            "recent_failures": fails,
                                            "queued_for_retry": queued,
                                            "last_error": err}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/resume-alerts":
            try:
                with _node_state_lock:
                    _node_state["alerts_paused_until"] = None
                    _persist_node_state()
                _log_notification("alerts resumed by operator")
                print("  Alerts resumed")
                threading.Thread(target=_trigger_rebuild, daemon=True).start()
                self._send(200, json.dumps({"ok": True}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/rebuild":
            # Synchronous rebuild — runs bpq_dashboard.py and returns when complete.
            # Wired to the split button's "Refresh" action so the user always
            # sees a freshly-generated dashboard, not whatever the watcher last
            # produced. Force-probe first so reachable state is current.
            print(f"  Manual rebuild requested...")
            try:
                force_probe()
                _trigger_rebuild()
                self._send(200, json.dumps({"ok": True, "msg": "rebuild complete"}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/welcome-template":
            # Save the Winlink welcome-message template shown when opening
            # the "Welcome" modal for a guest/gateway user. Whatever's in
            # the textarea at Save time becomes the new default for next time.
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                data = json.loads(body) if body else {}
                text = data.get("text", "")
                kind = _welcome_kind(data.get("kind"))
                if not text.strip():
                    self._send(400, json.dumps({"error": "text required"}).encode()); return
                ok, err = _write_welcome_template(text, kind)
                if ok:
                    print(f"  Welcome template updated ({kind}, {len(text)} chars)")
                    self._send(200, json.dumps({"ok": True, "kind": kind}).encode())
                else:
                    self._send(500, json.dumps({"error": err}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/send-welcome":
            # Send one welcome to both the station's BBS mailbox and its
            # Winlink inbox, then mark each ledger for the copy that was
            # confirmed sent. Body: {call, subject, body}.
            raw = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            data = {}
            try:
                data = json.loads(raw) if raw else {}
                call = (data.get("call") or "").upper().strip()
                subj = (data.get("subject") or "").strip()
                text = data.get("body") or ""
                if not _wm_res()[2].match(call):
                    self._send(400, json.dumps({"error": f"not a callsign: {call!r}"}).encode()); return
                if not subj or not text.strip():
                    self._send(400, b'{"error":"subject and body required"}'); return
                results = send_welcome_both(call, subj, text)
                for kind, res in results.items():
                    if res["ok"]:
                        db_set_welcomed(call, None, kind)
                        print(f"  Welcome ledger ({kind}): {call} marked sent")
                self._send(200, json.dumps({"ok": all(r["ok"] for r in results.values()),
                                            "call": call, "results": results}).encode())
            except Exception as e:
                print(f"  Welcome send to {data.get('call', '?') if isinstance(data, dict) else '?'} failed: {e}")
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/welcomed":
            # Mark/unmark a gateway user as having been sent the welcome
            # message. Body is either {call, sent} for a single toggle, or
            # {merge: {CALL: iso, ...}} for the one-time import of a browser's
            # legacy localStorage ledger.
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                data = json.loads(body) if body else {}
                kind = _welcome_kind(data.get("kind"))
                if isinstance(data.get("merge"), dict):
                    added = db_merge_welcomed(data["merge"], kind)
                    if added:
                        print(f"  Welcome ledger ({kind}): imported {added} call(s) from a browser")
                    self._send(200, json.dumps({"ok": True, "added": added, "kind": kind,
                                                "welcomed": db_get_welcomed(kind)}).encode())
                    return
                call = (data.get("call") or "").upper().strip()
                if not call:
                    self._send(400, b'{"error":"call required"}'); return
                sent = bool(data.get("sent", True))
                if sent: db_set_welcomed(call, data.get("sent_at"), kind)
                else:    db_clear_welcomed(call, kind)
                print(f"  Welcome ledger ({kind}): {call} {'marked sent' if sent else 'cleared'}")
                self._send(200, json.dumps({"ok": True, "call": call, "sent": sent,
                                            "kind": kind}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        elif path == "/api/settings":
            # Saves station/QRZ/sysop/notification settings, then reloads the
            # in-process config and kicks off a rebuild so the change is
            # visible without a manual server restart.
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                data = json.loads(body) if body else {}
                ok, err = _write_settings(data)
                if ok:
                    _load_station_cfg()
                    _load_notify_cfg()
                    _load_modem_cfg()
                    print("  Settings updated — rebuilding dashboard")
                    threading.Thread(target=_trigger_rebuild, daemon=True).start()
                    self._send(200, json.dumps({"ok": True}).encode())
                else:
                    self._send(500, json.dumps({"error": err}).encode())
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)}).encode())
        else:
            self._send(404, b'{"error":"not found"}')

    def do_DELETE(self):
        path = urlparse(self.path).path
        if path.startswith("/api/email/"):
            db_delete_email(path.split("/")[-1])
            self._send(200, json.dumps({"ok": True}).encode())
        elif path.startswith("/api/welcomed/"):
            kind = _welcome_kind(parse_qs(urlparse(self.path).query).get("kind", [""])[0])
            db_clear_welcomed(path.split("/")[-1], kind)
            self._send(200, json.dumps({"ok": True, "kind": kind}).encode())
        else:
            self._send(404, b'{"error":"not found"}')

def is_running():
    import socket
    try:
        with socket.create_connection(("127.0.0.1", PORT), timeout=0.5): return True
    except Exception: return False

if __name__ == "__main__":
    if is_running():
        print(f"Server already running on http://127.0.0.1:{PORT}")
    else:
        # Station identity first — LOG_DIR/HTML_FILE must resolve before the
        # watcher thread below reads LOG_DIR. Notification config + last-known
        # node state restored before any thread starts.
        _load_station_cfg()
        _load_notify_cfg()
        _load_modem_cfg()
        _load_node_state_at_startup()

        if os.path.isdir(LOG_DIR):
            t = threading.Thread(target=_watcher, args=(LOG_DIR,), daemon=True)
            t.start()
            print(f"  Log watcher active — checking every {CHECK_INTERVAL}s")
        else:
            print(f"  Log watcher skipped — directory not found: {LOG_DIR}")

        # Liveness probe: fires immediately, then every PROBE_INTERVAL seconds.
        threading.Thread(target=_probe_thread, daemon=True).start()
        print(f"  Liveness probe active — {PROBE_URL} every {PROBE_INTERVAL}s")

        start_agw_monitors()
        print(f"  On-air link monitor — AGW {', '.join(f'{h}:{p}' for h, p in _agw_endpoints())}")

        if _sms_cmd_enabled():
            threading.Thread(target=_sms_command_thread, daemon=True).start()
            print(f"  Text commands active — polling every {SMS_CMD_POLL_S}s")

        server = HTTPServer(("127.0.0.1", PORT), Handler)
        hc = _station_cfg.get("home_call") or "BPQ32"
        print(f"{hc} Dashboard Server  →  http://127.0.0.1:{PORT}")
        try: server.serve_forever()
        except KeyboardInterrupt: print("\nStopped.")
