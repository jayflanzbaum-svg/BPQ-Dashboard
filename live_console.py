#!/usr/bin/env python3
"""live_console.py -- one live page for the whole BPQ32 stack.

Replaces a desktop full of modem and status windows with a single browser
page (default http://127.0.0.1:5998). It only READS: nothing here sends a
command to BPQ32, a modem or the radio. The one exception is the Mail envelope
on the page, which presses "Start Forwarding" in BPQMail for a station (or all
stations) with mail waiting, when you click it.

Where the numbers come from
  * BPQ32's own web server (bpq_url): /api/ports, /api/links, /api/users,
    /api/mheard/N, the driver pages /Node/Port?N (TNC state, channel state,
    S/N, traffic counters, modem command log, rig frequency) and /Mail/Status.
  * VARA's session log (VARAHF.log / VARAFM.log): incoming call, outgoing
    call attempts, connected station, end-of-session summary. Times are UTC.
  * An AGW monitor connection to a packet modem (Direwolf, UZ7HO Soundmodem):
    every decoded and transmitted frame. Monitoring is per connection, so it
    does not disturb BPQ32's own link to the same modem.
  * Plain log files to follow (the MeshCore bridge).
  * tasklist / netstat for "is it running" indicators.

Deliberately NOT used: the VARA command ports (one client only, BPQ32 owns
them) and rigctld (extra CAT traffic). VARA's waterfall and gauges exist only
in its own window and cannot be read.

Every source reports its own health. A card whose source has stopped
answering says so instead of quietly showing old numbers.

Standard library only, like the rest of this project.
Settings: live_console.cfg beside this file (see load_config for the keys).
Run:      python live_console.py
"""

import calendar
import configparser
import html
import json
import logging
import logging.handlers
import os
import re
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
log = logging.getLogger("liveconsole")

CALLSIGN_LINE = re.compile(r"[A-Z0-9]{1,3}[0-9][A-Z0-9]{0,3}[A-Z](?:-\d{1,2})?")
RESTARTABLE = {}         # health label -> terminal tab key, from live_console.cfg [restart]
RESTART_GAP = 20         # seconds before the same item may be restarted again
_restart_last = {}

FEED_KEEP = 300          # feed lines kept per card
FEED_SEND = 100          # feed lines sent to the page
HIST_KEEP = 300          # meter samples kept per card (about 5 minutes)
INCOMING_EXPIRY = 25     # seconds an "incoming call" stays up with no follow-up
RETRY_WINDOW = 150       # a held, idle-looking port that dialled this recently is a forwarder retrying
CALLING_EXPIRY = 45     # same for an outgoing call attempt


# ───────────────────────── parsers (pure functions) ─────────────────────────

_ROW_RE = re.compile(r"<tr><td[^>]*>([^<]*)</td><td>([^<]*)</td></tr>", re.I)
_TEXTAREA_RE = re.compile(r"<textarea[^>]*>(.*?)</textarea>", re.I | re.S)
_CELL_RE = re.compile(r"<td[^>]*>([^<]*)</td>", re.I)
_TRAFFIC_RE = re.compile(r"Sent\s+(\d+)\s+RXed\s+(\d+)\s+Queued\s+(\d+)", re.I)


def parse_port_page(page):
    """Parse BPQ32's /Node/Port?N driver page.

    Returns {"status": {label: value}, "log": [lines], "rig": [cells]}.
    """
    status = {}
    for label, value in _ROW_RE.findall(page):
        status[html.unescape(label).strip()] = html.unescape(value).strip()
    lines = []
    m = _TEXTAREA_RE.search(page)
    if m:
        # The modem's own replies end with a literal "<cr>"; drop it.
        text = html.unescape(m.group(1)).replace("<cr>", "\n").replace("\r", "\n")
        for ln in text.split("\n"):
            ln = ln.strip()
            if ln:
                lines.append(ln)
    rig = []
    tail = page.split("</textarea>", 1)
    if len(tail) == 2:
        rig = [html.unescape(c).strip() for c in _CELL_RE.findall(tail[1])]
    return {"status": status, "log": lines, "rig": rig}


def parse_traffic(text):
    """'Sent 211 RXed 77 Queued 0' -> (211, 77, 0), or None."""
    m = _TRAFFIC_RE.search(text or "")
    return tuple(int(x) for x in m.groups()) if m else None


def parse_float(text):
    try:
        return float(str(text).strip())
    except (TypeError, ValueError):
        return None


def new_lines(prev, cur):
    """Lines appended to a rolling log since the last look.

    The driver page shows a rolling window, so old lines can fall off the top
    while new ones are added at the bottom. Find the smallest shift that lines
    the two snapshots up and return what follows the overlap.
    """
    for shift in range(len(prev) + 1):
        keep = len(prev) - shift
        if keep <= len(cur) and cur[:keep] == prev[shift:]:
            return cur[keep:]
    return list(cur)


_DRV_LINE_RE = re.compile(r"^(\d\d):(\d\d)\s+(.*)$")


def driver_log_epochs(lines, now):
    """Give each 'HH:MM text' driver-log line a UTC epoch time.

    The lines are in order but carry no date. Walk backwards from now: each
    earlier line is at or before the one after it, stepping back a day when
    the clock time jumps forward. Returns [(epoch, text)].
    """
    out = []
    day = calendar.timegm(time.gmtime(now)[:3] + (0, 0, 0))
    limit = now + 90
    for ln in reversed(lines):
        m = _DRV_LINE_RE.match(ln)
        if not m:
            continue
        t = day + int(m.group(1)) * 3600 + int(m.group(2)) * 60
        while t > limit:
            t -= 86400
            day -= 86400
        limit = t + 59
        out.append((t, m.group(3).strip()))
    out.reverse()
    return out


_DRV_CONNECTED_RE = re.compile(r"^CONNECTED\s+(\S+)\s+(\S+)(?:\s+(\S+))?", re.I)


def classify_driver_line(text):
    """Classify one modem command line from the BPQ32 driver log.

    Returns (kind, data). kind is one of: connected, disconnected, pending,
    cancelpending, noise, other.
    """
    m = _DRV_CONNECTED_RE.match(text)
    if m:
        return "connected", {"caller": m.group(1), "called": m.group(2),
                             "bw": m.group(3) or ""}
    up = text.upper()
    if up.startswith("DISCONNECTED"):
        return "disconnected", {}
    if up.startswith("CANCELPENDING"):
        return "cancelpending", {}
    if up.startswith("PENDING"):
        return "pending", {}
    if up.startswith(("ENCRYPTION", "UNENCRYPTED LINK", "ENCRYPTED LINK",
                      "LINK REGISTERED", "LINK UNREGISTERED")):
        return "noise", {}
    return "other", {}


_VARA_TS_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\s+(.*\S)\s*$")
_VARA_CALLING_RE = re.compile(r"^Connecting to (\S+?)\.\.\.\s*(\d+)/(\d+)")
_VARA_CONNECTED_RE = re.compile(r"^(\S+) connected\b\s*(.*)$")
_VARA_CONNECTED_TO_RE = re.compile(r"^Connected to (\S+)\s*(.*)$")     # "Connected to N5MDT-4  VARA HF v4.9.0"
_VARA_AVGSN_RE =re.compile(r"^(\S+) Average S/N:\s*(-?[\d.]+)\s*dB")
_VARA_DISC_RE = re.compile(
    r"^Disconnected\s+TX:\s*(\d+)\s*Bytes\s*\(Max:\s*(\d+)\s*bps\)\s+"
    r"RX:\s*(\d+)\s*Bytes\s*\(Max:\s*(\d+)\s*bps\)\s+Session Time:\s*(\S+)")
_VARA_DISC2_RE = re.compile(      # VARA FM: "N8FLA disconnected (Timeout)   TX: ..."
    r"^(\S+) disconnected\s*(?:\(([^)]*)\))?\s*TX:\s*(\d+)\s*Bytes\s*\(Max:\s*(\d+)\s*bps\)\s+"
    r"RX:\s*(\d+)\s*Bytes\s*\(Max:\s*(\d+)\s*bps\)\s+Session Time:\s*(\S+)", re.I)
_VARA_WARN_RE = re.compile(r"MISSING|WARNING|missing in action|Timeout|Poor conditions|Error|Failed", re.I)


def parse_vara_log_line(line):
    """Parse one VARAHF.log / VARAFM.log line (timestamps are UTC).

    Returns (epoch, kind, data, text) or None for blank/unknown-format lines.
    kind: incoming, calling, connected, avg_sn, disconnected, warn, info.
    """
    m = _VARA_TS_RE.match(line.strip("\ufeff\r\n "))
    if not m:
        return None
    try:
        t = calendar.timegm(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
    except ValueError:
        return None
    text = m.group(2)
    if text.startswith("Incoming connection"):
        return t, "incoming", {}, text
    c = _VARA_CALLING_RE.match(text)
    if c:
        return t, "calling", {"peer": c.group(1), "attempt": int(c.group(2)),
                              "of": int(c.group(3))}, text
    c = _VARA_AVGSN_RE.match(text)
    if c:
        return t, "avg_sn", {"peer": c.group(1), "sn": float(c.group(2))}, text
    c = _VARA_DISC_RE.match(text)
    if c:
        return t, "disconnected", {
            "tx": int(c.group(1)), "max_tx_bps": int(c.group(2)),
            "rx": int(c.group(3)), "max_rx_bps": int(c.group(4)),
            "dur": c.group(5)}, text
    if text.startswith("Disconnected"):
        return t, "disconnected", {}, text
    c = _VARA_DISC2_RE.match(text)
    if c:
        return t, "disconnected", {
            "peer": c.group(1), "reason": c.group(2) or "",
            "tx": int(c.group(3)), "max_tx_bps": int(c.group(4)),
            "rx": int(c.group(5)), "max_rx_bps": int(c.group(6)),
            "dur": c.group(7)}, text
    c = _VARA_CONNECTED_RE.match(text)
    if c:
        return t, "connected", {"peer": c.group(1), "detail": c.group(2).strip()}, text
    c = _VARA_CONNECTED_TO_RE.match(text)       # our outgoing call was answered
    if c:
        return t, "connected", {"peer": c.group(1), "detail": c.group(2).strip()}, text
    if _VARA_WARN_RE.search(text):
        return t, "warn", {}, text
    return t, "info", {}, text


_AGW_HDR = struct.Struct("<B3xBxBx10s10sI4x")       # 36 bytes
_AGW_MON_RE = re.compile(
    r"^\s*(\d+):Fm (\S+) To (\S+)(?: Via (\S+))?\s*<([^>]*)>\s*(?:\[([\d:]+)\])?\s*(.*)$",
    re.S)


def agw_header(kind, port=0):
    """Build a 36-byte AGW header with no data (e.g. kind 'm' = monitor)."""
    return _AGW_HDR.pack(port, ord(kind), 0, b"", b"", 0)


def parse_agw_header(raw):
    """-> (port, kind_char, callfrom, callto, datalen)."""
    port, kind, _pid, cfrom, cto, dlen = _AGW_HDR.unpack(raw)
    return (port, chr(kind), cfrom.split(b"\0")[0].decode("latin-1").strip(),
            cto.split(b"\0")[0].decode("latin-1").strip(), dlen)


def parse_agw_monitor(data):
    """Parse the text of an AGW monitor frame (kinds U, I, S, T).

    Returns {"src", "dst", "via", "ctl", "payload"}; on text that does not
    look like a monitor header, src/dst are empty and payload holds it all.
    """
    text = data.decode("latin-1", "replace").replace("\0", "")
    m = _AGW_MON_RE.match(text)
    if not m:
        return {"src": "", "dst": "", "via": "", "ctl": "",
                "payload": " ".join(text.split())}
    payload = " ".join(m.group(7).replace("\r", "\n").split())
    return {"src": m.group(2), "dst": m.group(3), "via": m.group(4) or "",
            "ctl": " ".join(m.group(5).split()), "payload": payload}


_MESH_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+\s+(\w+)\s+(.*)$")
_MESH_OPEN_RE = re.compile(r"^\[(.+?)\] node session open as (\S+)")
MESH_IDLE_S = 600                # the bridge closes a session after 10 minutes idle
_MESH_USER_RE = re.compile(r"^\[(.+?)\] (?:<-|->|node session open|app \S+ open)")
_MESH_VIA_RE = re.compile(r"(?:via (\w+)(?: \(guest\))?|-> \d+ chars \((\w+)\))\s*$")
_MESH_IDLE_RE = re.compile(r"^\[(?:dm:(\w+)|(.+?))\] idle \d+s, closing")
_MESH_CLOSE_RE = re.compile(r"^\[(.+?)\] .*(closing|closed|disconnect)", re.I)


def parse_meshcore_line(line):
    """Parse one bpq_meshcore.log line (local time).

    Returns (epoch, cls, text, event) or None. event is ("open", who, call),
    ("close", who) or None.
    """
    m = _MESH_RE.match(line.strip("\ufeff\r\n "))
    if not m:
        return None
    try:
        t = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
    except (ValueError, OverflowError):
        return None
    level, text = m.group(2).upper(), m.group(3)
    cls = "err" if level in ("ERROR", "CRITICAL") else "warn" if level == "WARNING" else ""
    if not cls:
        if "] <- " in text:
            cls = "rx"
        elif "] -> " in text:
            cls = "tx"
    event = None
    o = _MESH_OPEN_RE.match(text)
    if o:
        event = ("open", o.group(1), o.group(2))
    else:
        c = _MESH_CLOSE_RE.match(text)
        if c:
            event = ("close", c.group(1))
    return t, cls, text, event


_OPTION_RE = re.compile(r"<option[^>]*>(.*?)</option>", re.I | re.S)


def parse_mail_status(page):
    """Parse BPQMail's /Mail/Status page.

    Returns {"sessions": [text], "counters": {label: int}}. Sessions are the
    non-idle rows of the user list. Counters are whatever 'Label  number'
    pairs follow the list (Msgs, Sysop Msgs, Held Msgs, SMTP Msgs).
    """
    sessions = []
    for opt in _OPTION_RE.findall(page):
        text = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", opt)).split())
        if text and text.lower() != "idle":
            sessions.append(text)
    counters = {}
    after = page.rsplit("</select>", 1)[-1].replace("&nbsp;", " ")
    # Each counter is a label followed by <input readonly value=N>.
    for label, num in re.findall(
            r"((?:Sysop |Held |SMTP )?Msgs)\s*<input[^>]*value=(\d+)", after, re.I):
        counters[label] = int(num)
    return {"sessions": sessions, "counters": counters}


def base_call(call):
    return (call or "").upper().split("-")[0]


_CHAT_ROW_RE = re.compile(r"<tr><td[^>]*id=cell_\d+>([^<]*)</td>((?:<td>[^<]*</td>)*)</tr>", re.I)


_CHAT_USER_RE = re.compile(r"<tr><td>([^<]*)</td><td>([^<]*)</td><td>([^<]*)</td><td>([^<]*)</td>"
                           r"<td>([^<]*)</td><td>([^<]*)</td></tr>", re.I)


def parse_chat_status(page, local_node=""):
    """BPQChat's /Chat/ChatStatus page. Returns {"sessions": [text]}, who is in chat.

    Two tables list people. The stream table (one row per connection stream, first
    cell 'Idle' when free) only shows callers who connected straight to BPQChat; a
    caller who joins through the node (a MeshCore guest, a node user typing CHAT)
    stays 'Idle' there and appears only in the users table (Callsign, Node, Name,
    Topic, Idle, QTH). Both are read. If local_node is given, users whose Node is a
    different chat node (people linked in from elsewhere) are not counted."""
    sessions, calls = [], set()
    users_html = page.split('<div id="users">', 1)[-1].split('<div id="links">', 1)[0] \
        if '<div id="users">' in page else ""
    for call, node, name, topic, _idle, _qth in _CHAT_USER_RE.findall(users_html):
        call, node, topic = (html.unescape(x).strip() for x in (call, node, topic))
        if not call or (local_node and node.upper() != local_node.upper()):
            continue
        calls.add(call.upper())
        sessions.append(" ".join(x for x in (call, topic) if x))
    for first, rest in _CHAT_ROW_RE.findall(page):
        user = html.unescape(first).strip()
        if user and user.lower() != "idle" and user.upper() not in calls:
            cells = [html.unescape(c).strip() for c in re.findall(r"<td>([^<]*)</td>", rest)]
            sessions.append(" ".join([user] + [c for c in cells if c]))
    return {"sessions": sessions}


def mail_token(status_page):
    """BPQMail gives the local machine a session token in the links of its
    status page (…/Mail/FWD?M000039EF1D00). Returns it, or ''."""
    m = re.search(r"/Mail/FWD\?(M[0-9A-Fa-f]+)", status_page)
    return m.group(1) if m else ""


def parse_fwd_list(text):
    """FwdList.txt: partner calls separated by |, ending in the page's closing tags."""
    return [c.strip() for c in text.split("<", 1)[0].split("|") if c.strip()]


_QUEUED_RE = re.compile(r"Forwarding Config for (\S+) - (\d+) Messages? Queued", re.I)


def parse_fwd_queued(details_html):
    """FwdDetails for one partner -> (call, messages queued), or None."""
    text = re.sub(r"<[^>]+>", " ", details_html).replace("&nbsp;", " ")
    m = _QUEUED_RE.search(" ".join(text.split()))
    return (m.group(1), int(m.group(2))) if m else None


def start_forwarding(url, tok, call, post):
    """Press 'Start Forwarding' for one partner on BPQMail's forwarding page.

    That page picks a partner by posting its call to FwdDetails and then posts
    'StartForward' to FWDSave, which acts on the partner picked last. So the
    two requests must go out back to back (the caller holds the mail lock so
    the queue poll cannot pick another partner in between), and the first
    reply is checked to be the partner asked for before anything starts.
    Returns (ok, message).
    """
    got = parse_fwd_queued(post(f"{url}/Mail/FwdDetails?{tok}", call))
    if not got or got[0].upper() != call.upper():
        return False, f"BPQMail did not show the forwarding setup for {call}"
    post(f"{url}/Mail/FWDSave?{tok}", "StartForward")
    return True, f"started forwarding to {got[0]}"


_SESS_RE = re.compile(r"<tr><td>([^<]*)</td><td>.*?</td><td>([^<]*)</td></tr>", re.I | re.S)


def parse_node_sessions(page):
    """The Sessions table at the foot of BPQ32's /Node/Users.html.

    Each row pairs two ends, e.g. 'TNC Uplink Port 7/1(N8FLA-12)' and
    'Attached to Port 2/0'. A session attached to a port is holding it (this
    is how GrayBAT or a BBS forward parks the HF radio). Returns
    [{"left", "right", "who", "attached"}], attached = port number or None.
    """
    tail = page.rsplit("Sessions</h2>", 1)[-1] if "Sessions</h2>" in page else ""
    out = []
    for left, right in _SESS_RE.findall(tail):
        left, right = html.unescape(left).strip(), html.unescape(right).strip()
        att = re.search(r"Attached to Port (\d+)", right)
        who = re.search(r"\(([^)]+)\)", left)
        out.append({"left": left, "right": right, "who": who.group(1) if who else "",
                    "attached": int(att.group(1)) if att else None})
    return out


def mesh_message_line(d):
    """One messages.jsonl record from the MeshCore bridge -> (cls, text), or
    None. dir 'in' came from a radio user, 'out' was sent by the bridge."""
    if not isinstance(d, dict) or "text" not in d:
        return None
    who = d.get("name") or str(d.get("peer", "?"))[:8]
    where = f"ch{d['ch']} " if d.get("ch") is not None else ""
    text = str(d["text"]).replace("\r", "").replace("\n", " ⏎ ")
    if d.get("dir") == "out":
        return "tx", f"→ {where}{who}: {text}" + ("" if d.get("acked", True) else "  (no ack)")
    return "rx", f"← {where}{who}: {text}"


def mesh_is_gateway(d, gw_channel=None):
    """Is this messages.jsonl record gateway activity, as opposed to public
    mesh chatter? Direct messages are (they are sessions with the bridge), and
    so is anything on the channel the bridge itself listens and answers on
    (gw_channel). Messages on every other channel are chatter."""
    if not isinstance(d, dict):
        return True
    if d.get("kind") != "chan":
        return True
    return gw_channel is not None and d.get("ch") == gw_channel


def format_dial(hz):
    """Radio dial in Hz -> MHz text: 14105000 -> '14.105', 14106500 -> '14.1065'."""
    try:
        v = int(str(hz).strip())
    except ValueError:
        return None
    whole, _, frac = f"{v / 1e6:.6f}".rstrip("0").partition(".")
    return f"{whole}.{frac.ljust(3, '0')}"


_BANDS = [(1.8, 2.0, "160M"), (3.5, 4.0, "80M"), (5.3, 5.5, "60M"), (7.0, 7.3, "40M"),
          (10.1, 10.15, "30M"), (14.0, 14.35, "20M"), (18.068, 18.168, "17M"),
          (21.0, 21.45, "15M"), (24.89, 24.99, "12M"), (28.0, 29.7, "10M"), (50.0, 54.0, "6M"),
          (144.0, 148.0, "2M"), (420.0, 450.0, "70cm")]


def band_of(mhz):
    """Dial in MHz (number or text such as '7.104') -> amateur band name ('40M'), or ''."""
    try:
        f = float(mhz)
    except (TypeError, ValueError):
        return ""
    for lo, hi, name in _BANDS:
        if lo <= f <= hi:
            return name
    return ""


_APPLOG_RE = re.compile(r"^(\d{6}) (\d\d:\d\d:\d\d) (.)(\S*)\s+(.*)$")


def parse_bpq_app_log_line(line):
    """A BPQMail or BPQChat log line: 'YYMMDD HH:MM:SS <sym><call>  text' (UTC).

    sym: > sent to the user, < received from the user, | session status,
    ! program event, ? debug. Returns (epoch, cls, text) or None (also for
    debug lines, which are noise here).
    """
    m = _APPLOG_RE.match(line.strip("\ufeff\r\n "))
    if not m:
        return None
    try:
        t = calendar.timegm(time.strptime(m.group(1) + " " + m.group(2), "%y%m%d %H:%M:%S"))
    except ValueError:
        return None
    sym, call, text = m.group(3), m.group(4), m.group(5).strip()
    if sym == ">":
        return t, "tx", f"to {call}: {text}"
    if sym == "<":
        return t, "rx", f"from {call}: {text}"
    if sym == "|":
        return t, ("ok" if re.search(r"\bConnected\b", text) else ""), text
    if sym == "!":
        return t, "warn", text
    return None


_CONNECT_RE = re.compile(r"^(\d\d:\d\d:\d\d) Call from (\S+) to (\S+) Mode (\S+)")


def parse_connect_line(line, day_epoch):
    """A ConnectLog line: 'HH:MM:SS Call from X to Y Mode M' (UTC; the date
    comes from the file name). Returns (epoch, caller, called, mode) or None."""
    m = _CONNECT_RE.match(line.strip("\ufeff\r\n "))
    if not m:
        return None
    h, mi, s = (int(x) for x in m.group(1).split(":"))
    return day_epoch + h * 3600 + mi * 60 + s, m.group(2), m.group(3), m.group(4)


def connect_log_day(name):
    """'ConnectLog_261122.log' -> epoch of 2026-11-22 00:00 UTC, or None."""
    m = re.search(r"(\d{6})", name)
    if not m:
        return None
    try:
        return calendar.timegm(time.strptime(m.group(1), "%y%m%d"))
    except ValueError:
        return None


def beacon_label(t, caller, beacons):
    """A login that is really a scheduled beacon, or ''.

    GrayBAT beacons through its own login to the node (N8FLA-12), every half
    hour on the half hour. Seen in the ConnectLog: 06:00:00, 06:30:00, 07:00:00
    and so on to the second, while a person logging in with the same call lands
    on a random second. Only a login at exactly hh:00:00 or hh:30:00 UTC counts.
    beacons maps CALLSIGN -> label.
    """
    label = beacons.get((caller or "").upper(), "")
    return label if label and int(t) % 1800 == 0 else ""


def listening_ports(netstat_text):
    """Local TCP ports something is serving on: LISTENING, or ESTABLISHED to a
    local client. A single-client server such as VARA stops listening while
    BPQ32 is connected to it, so a connected port counts as answering too."""
    out = set()
    for ln in netstat_text.splitlines():
        c = ln.split()
        if len(c) < 4 or c[0].upper() != "TCP":
            continue
        try:
            lp = int(c[1].rsplit(":", 1)[1])
        except (IndexError, ValueError):
            continue
        st = c[3].upper()
        if st == "LISTENING":
            out.add(lp)
        elif st == "ESTABLISHED" and c[2].startswith(("127.", "[::1]")):
            out.add(lp)
    return out


def app_sockets(netstat_text, ports):
    """What each app's port looks like in netstat.

    -> {port: {"listen_pid", "clients": [pid of each connected client],
               "outbound": [remote ports of the app's own non-local connections]}}
    A client's own socket line has the app's port as its REMOTE port; those
    lines say who is connected (BPQ32, or the MeshCore bridge).
    """
    rows = []
    for ln in netstat_text.splitlines():
        c = ln.split()
        if len(c) >= 5 and c[0].upper() == "TCP":
            try:
                rows.append((c[1], c[2], c[3].upper(), int(c[4])))
            except ValueError:
                pass

    def port(addr):
        return int(addr.rsplit(":", 1)[1])

    out = {p: {"listen_pid": None, "clients": [], "outbound": []} for p in ports}
    for local, remote, state, pid in rows:
        try:
            lp = port(local)
        except ValueError:
            continue
        if state == "LISTENING" and lp in out:
            out[lp]["listen_pid"] = pid
    for local, remote, state, pid in rows:
        if state != "ESTABLISHED":
            continue
        try:
            lp, rp = port(local), port(remote)
        except ValueError:
            continue
        if rp in out and lp not in out:
            out[rp]["clients"].append(pid)
    for d in out.values():
        if d["listen_pid"]:
            for local, remote, state, pid in rows:
                if state == "ESTABLISHED" and pid == d["listen_pid"] and not remote.startswith(("127.", "[::1]")):
                    try:
                        d["outbound"].append(port(remote))
                    except ValueError:
                        pass
    return out


OUTBOUND_LABELS = {1883: "Receiving a live data feed", 8883: "Receiving a live data feed"}


def doing_from_outbound(ports_):
    """What an idle app is doing, judged from its internet connections."""
    if not ports_:
        return ""
    for p in ports_:
        if p in OUTBOUND_LABELS:
            return OUTBOUND_LABELS[p]
    return "Fetching data online"


def classify_client(image, cmdline):
    """Who is on the other end of an app connection: 'mesh' (the MeshCore
    bridge), 'bpq' (BPQ32 passing a node user through), or the image name."""
    if "bpq_meshcore" in (cmdline or "").lower():
        return "mesh"
    if (image or "").lower() == "bpq32.exe":
        return "bpq"
    return image or "unknown"


def count_sessions(netstat_text, ports):
    """Count ESTABLISHED TCP connections whose local port is one of ports
    (BPQ32 connecting to an app's listening port). -> {port: count}."""
    counts = {p: 0 for p in ports}
    for ln in netstat_text.splitlines():
        c = ln.split()
        if len(c) >= 4 and c[0].upper() == "TCP" and c[3].upper() == "ESTABLISHED":
            try:
                port = int(c[1].rsplit(":", 1)[1])
            except (IndexError, ValueError):
                continue
            if port in counts:
                counts[port] += 1
    return counts


# ───────────────────────────── shared state ─────────────────────────────────

class Source:
    """Health of one data source, shown on the page when it is failing."""

    def __init__(self, name):
        self.name = name
        self.ok = None           # None = not tried yet
        self.last_ok = 0.0
        self.error = ""
        self._last_logged = ""
        self._last_log_t = 0.0

    def good(self):
        if self.ok is False:
            log.info("%s: answering again", self.name)
        self.ok = True
        self.last_ok = time.time()
        self.error = ""
        self._last_logged = ""

    def bad(self, err):
        self.ok = False
        self.error = str(err)[:200]
        now = time.time()
        # Log on change, and again every 5 minutes while it stays broken.
        if self.error != self._last_logged or now - self._last_log_t > 300:
            log.warning("%s: %s", self.name, self.error)
            self._last_logged = self.error
            self._last_log_t = now

    def snap(self, now):
        return {"name": self.name, "ok": self.ok, "error": self.error,
                "age": round(now - self.last_ok) if self.last_ok else None}


class FeedHistory:
    """Keeps a card's feed on disk so it survives a restart of the console.

    The packet boxes fill from a live modem connection that has no past, so
    without this every restart (or crash) emptied them. One JSON line per feed
    entry; on start the last `keep` lines no older than `max_age` are loaded and
    the file is rewritten without the rest.
    """

    def __init__(self, path, keep=FEED_KEEP, max_age=7 * 86400):
        self.path, self.keep, self.max_age = Path(path), keep, max_age
        self._err = ""
        self._n = 0

    def _fail(self, what, e):
        msg = f"{what} {self.path}: {e}"
        if msg != self._err:                  # once per distinct problem, not per frame
            self._err = msg
            log.warning("feed history: %s", msg)

    def load(self, now=None):
        now = now or time.time()
        keep = []
        try:
            with open(self.path, encoding="utf-8") as f:
                for line in f:
                    try:
                        e = json.loads(line)
                        if now - float(e["t"]) <= self.max_age:
                            keep.append({"t": float(e["t"]), "cls": str(e.get("cls", "")),
                                         "text": str(e["text"])[:400], "key": None})
                    except (ValueError, KeyError, TypeError):
                        continue              # a half-written last line
        except FileNotFoundError:
            return []
        except OSError as e:
            self._fail("cannot read", e)
            return []
        keep.sort(key=lambda e: e["t"])
        keep = keep[-self.keep:]
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "w", encoding="utf-8") as f:
                for e in keep:
                    f.write(json.dumps({k: e[k] for k in ("t", "cls", "text")}) + "\n")
        except OSError as e:
            self._fail("cannot trim", e)
        return keep

    def save(self, entry):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(json.dumps({k: entry[k] for k in ("t", "cls", "text")}) + "\n")
        except OSError as e:
            self._fail("cannot write", e)
            return
        self._n += 1
        if self._n % 2000 == 0:               # a busy channel: keep the file from growing for ever
            self.load()


def history_dir(cfg):
    """Where feed histories live: [console] history_dir, else the local app-data
    folder (not Dropbox: a modem's frames would be synced every few seconds)."""
    import os
    d = cfg.get("console", "history_dir", fallback="").strip()
    if d:
        return Path(d)
    base = os.environ.get("LOCALAPPDATA")
    return (Path(base) / "live_console") if base else HERE / "history"


class Card:
    """One channel card: a BPQ port or a followed log."""

    def __init__(self, cid, name, kind):
        self.id = cid
        self.name = name
        self.kind = kind             # vara | packet | tail
        self.port = None
        self.modem = ""
        self.feed = deque(maxlen=FEED_KEEP)
        self.history = None          # FeedHistory: keeps the feed across restarts
        self.sources = []
        self.heard = []
        self.links = []
        # vara-style state
        self.state = "idle"          # idle | incoming | calling | connected
        self.state_t = 0.0
        self.session = None
        self.last_session = None
        self.calling = None          # {"peer", "attempt", "of"}
        self.last_calling = None     # same, plus "t"; kept after the attempt ends
        self.status = {}             # raw rows from the BPQ driver page
        self.sn = None
        self.traffic = None          # (sent, rxed, queued)
        self.rate_bps = 0
        self.hist = deque(maxlen=HIST_KEEP)     # (t, sn, rate_bps)
        self._rate_win = deque()
        self._drv_prev = None
        self.verify_replay = False
        self.has_vara_log = False
        self.health_label = ""       # health-strip item that says this program runs
        self.link_key = ""           # label of the window/page the header opens
        self.role = ""               # mail | chat | connections (log cards)
        self.order = 99              # position on the page (smaller = earlier)
        self.interlocked = False     # BPQ32 says TNC State Interlocked (another port has the radio)
        self.unlocked_t = None       # when it last went from interlocked to free
        self.users_fn = None         # MeshCore card: now -> users active right now
        self.held_by = ""            # a session attached to this port (it is parking the radio)
        # packet-style state
        self.rx_frames = 0
        self.tx_frames = 0
        self.last_rx_t = 0.0
        self.last_tx_t = 0.0
        self.last_heard = None       # {"call", "t"}

    def add_feed(self, t, cls, text, key=None, gw=None, drv=None):
        """Append a feed line. With a key, replace the previous line if it
        carries the same key (repeating 'Connecting to X 3/15' updates).
        gw=False marks a MeshCore line that is not gateway activity.
        drv='connected' etc. marks a stand-in line made from BPQ32's driver log
        until the modem's own log reports the same event (see drop_drv).
        A line older than the newest one (a log that was written late) goes in
        at its place in time, not at the end."""
        entry = {"t": round(t, 1), "cls": cls, "text": text[:400], "key": key}
        if gw is False:
            entry["gw"] = False
        if drv:
            entry["drv"] = drv
        feed = self.feed
        if key and feed and feed[-1].get("key") == key:
            feed[-1] = entry
            return
        if feed and entry["t"] < feed[-1]["t"] - 1.0:
            if len(feed) == feed.maxlen:
                if entry["t"] < feed[0]["t"]:
                    return                    # older than everything kept
                feed.popleft()
            i = len(feed)
            while i > 0 and feed[i - 1]["t"] > entry["t"]:
                i -= 1
            feed.insert(i, entry)
        else:
            feed.append(entry)
        if self.history is not None:
            self.history.save(entry)

    def drop_drv(self, grp, t, window=120):
        """The modem's own log has now reported an event of kind grp at time t:
        remove the nearest stand-in line for it made from the driver log."""
        best, gap = None, window + 1
        for e in self.feed:
            if e.get("drv") == grp and abs(e["t"] - t) < gap:
                best, gap = e, abs(e["t"] - t)
        if best is not None:
            self.feed.remove(best)

    # ---- call state (vara-style cards) ----

    def set_state(self, state, t):
        if state != self.state:
            self.state = state
            self.state_t = t

    def on_incoming(self, t):
        if self.state != "connected":
            self.set_state("incoming", t)
            self.state_t = t            # refresh on every repeat

    def on_calling(self, t, peer, attempt, of):
        if self.state != "connected":
            self.calling = {"peer": peer, "attempt": attempt, "of": of}
            self.last_calling = dict(self.calling, t=t)
            self.set_state("calling", t)
            self.state_t = t

    def on_connect(self, t, peer, direction=None, bw="", role=""):
        s = self.session
        same = s and (s["peer"] == peer or base_call(s["peer"]) == base_call(peer))
        if self.state == "connected" and same:
            # Second source describing the same call: fill in what was missing.
            if direction and not s.get("direction"):
                s["direction"] = direction
            if bw and not s.get("bw"):
                s["bw"] = bw
            if role and not s.get("role"):
                s["role"] = role
            if len(peer) > len(s["peer"]):
                s["peer"] = peer
            return
        if direction is None:
            direction = {"incoming": "in", "calling": "out"}.get(self.state)
        tr = self.traffic or (0, 0, 0)
        self.session = {"peer": peer, "direction": direction, "bw": bw, "role": role,
                        "start": t, "tx0": tr[0], "rx0": tr[1]}
        self.calling = None
        self.hist.clear()
        self._rate_win.clear()
        self.set_state("connected", t)

    def on_disconnect(self, t, summary=None):
        s = self.session
        if s:
            tr = self.traffic or (s["tx0"], s["rx0"], 0)
            last = {"peer": s["peer"], "direction": s.get("direction"),
                    "bw": s.get("bw", ""), "role": s.get("role", ""), "start": s["start"], "end": t,
                    "tx": max(0, tr[0] - s["tx0"]), "rx": max(0, tr[1] - s["rx0"]),
                    "avg_sn": s.get("avg_sn")}
            if summary:
                last.update({k: summary[k] for k in
                             ("tx", "rx", "max_tx_bps", "max_rx_bps", "dur")
                             if k in summary})
            self.last_session = last
        elif summary and self.last_session and t - self.last_session.get("end", 0) < 15:
            # The other source closed the call a moment ago; add VARA's totals.
            self.last_session.update({k: summary[k] for k in
                                      ("tx", "rx", "max_tx_bps", "max_rx_bps", "dur")
                                      if k in summary})
        self.session = None
        self.calling = None
        self.rate_bps = 0
        self.set_state("idle", t)

    def settle_after_replay(self):
        """History has been read. A call left open at the end of history may
        really be in progress, or may have ended with no log line (VARA closed
        or crashed). Calls being set up are history by now. An open connection
        is kept only if BPQ32's port page says the modem is busy."""
        if self.state in ("incoming", "calling"):
            self.calling = None
            self.set_state("idle", self.state_t)
        elif self.state == "connected":
            self.verify_replay = True

    def verify_against_driver(self, tnc_state, now):
        """BPQ32's page shows 'TNC State' Free when no session is attached."""
        if not self.verify_replay or not tnc_state:
            return
        self.verify_replay = False
        if tnc_state.strip().lower() == "free" and self.session:
            s = self.session
            self.last_session = {"peer": s["peer"], "direction": s.get("direction"),
                                 "bw": s.get("bw", ""), "start": s["start"],
                                 "end": s["start"], "unseen_end": True,
                                 "avg_sn": s.get("avg_sn")}
            self.session = None
            self.set_state("idle", now)

    def expire(self, now):
        if self.state == "incoming" and now - self.state_t > INCOMING_EXPIRY:
            self.set_state("idle", now)
        elif self.state == "calling" and now - self.state_t > CALLING_EXPIRY:
            self.calling = None
            self.set_state("idle", now)

    def active(self):
        return self.state != "idle"

    def sample(self, now):
        """Record S/N and throughput while a call is up or being set up."""
        tr = self.traffic
        if tr:
            total = tr[0] + tr[1]
            win = self._rate_win
            win.append((now, total))
            while win and now - win[0][0] > 8:
                win.popleft()
            if len(win) >= 2 and win[-1][0] > win[0][0] and win[-1][1] >= win[0][1]:
                self.rate_bps = round((win[-1][1] - win[0][1]) * 8 /
                                      (win[-1][0] - win[0][0]))
            else:
                self.rate_bps = 0
        if self.active():
            self.hist.append((round(now, 1), self.sn, self.rate_bps))

    def down_reasons(self, hm, hwhy=None):
        """Why this channel counts as down (empty list = up). hm maps health
        labels to running/not running."""
        why = []
        if self.health_label and hm and self.health_label in hm and not hm[self.health_label]:
            why.append((hwhy or {}).get(self.health_label) or f"{self.health_label} is not running")
        comms = self.status.get("Comms State") if self.kind == "vara" else None
        if comms and not comms.startswith("Connected"):
            why.append("BPQ32 says: " + comms)
        if self.sources and all(s.ok is False for s in self.sources):
            why.append("no data: " + self.sources[0].error)
        return why

    def forwarding_retry(self, now):
        """A session (the BBS forwarder) holds this port while the modem shows no call, and
        it was dialling a station a moment ago: VARA logs only the first and last of a
        station's 15 attempts, so between them the console sees an idle modem. That is the
        forwarder retrying, not a stuck session (2026-11-24: KD4WLE-3 and KK4DIV-1 for 20+
        minutes, then KD4WLE-3 answered). Returns the last call attempt or None."""
        lc = self.last_calling
        if self.kind == "vara" and self.held_by and self.state == "idle" and lc \
                and now - lc["t"] < RETRY_WINDOW:
            return dict(lc)
        return None

    def snap(self, now, hm=None, hwhy=None):
        why = self.down_reasons(hm, hwhy)
        d = {"id": self.id, "name": self.name, "kind": self.kind,
             "port": self.port, "modem": self.modem, "role": self.role,
             "up": not why, "why": why, "link": self.link_key,
             "rs": self.health_label if self.health_label in RESTARTABLE else "",
             "interlocked": self.interlocked, "unlocked_t": self.unlocked_t,
             "held_by": self.held_by,
             "feed": [{k: e[k] for k in ("t", "cls", "text", "gw") if k in e}
                      # The MeshCore box can hide whole channels on the page, so it
                      # gets everything kept, and the page still shows 100.
                      for e in list(self.feed)[-(FEED_KEEP if self.users_fn else FEED_SEND):]],
             "sources": [s.snap(now) for s in self.sources],
             "heard": self.heard[:4], "links": self.links}
        if self.kind in ("vara", "tail"):
            d.update({"state": self.state, "state_t": self.state_t,
                      "session": self.session, "last_session": self.last_session,
                      "calling": self.calling,
                      "retry": self.forwarding_retry(now)})
        if self.users_fn:
            users = self.users_fn(now)
            d["mesh_users"] = users
            if users:
                d["state"] = "connected"
                d["state_t"] = min(u["since"] for u in users)
                d["session"] = {"peer": ", ".join(dict.fromkeys(u["label"] for u in users)),
                                "who": "", "direction": "in", "bw": "",
                                "start": d["state_t"], "tx0": 0, "rx0": 0}
            else:
                d["state"] = "idle"
                d["session"] = None
        if self.kind == "vara":
            d.update({"status": self.status, "sn": self.sn,
                      "traffic": self.traffic, "rate_bps": self.rate_bps,
                      "hist": list(self.hist)})
        if self.kind == "packet":
            d.update({"rx_frames": self.rx_frames, "tx_frames": self.tx_frames,
                      "last_rx_t": self.last_rx_t, "last_tx_t": self.last_tx_t,
                      "last_heard": self.last_heard})
        return d


class State:
    def __init__(self):
        self.lock = threading.RLock()
        self.started = time.time()
        self.node = {}
        self.own_base = ""
        self.cards = {}              # id -> Card, insertion ordered
        self.rig = {}
        self.rig_name = ""
        self.rig_ports = []          # BPQ ports that share the rig
        self.chat_node = ""          # this node's chat alias: only its users count as connected
        self.health = {}             # name -> {"ok", "group", "detail"}
        self.users = []
        self.links = []
        self.mail = {"sessions": [], "counters": {}}
        self.chat = {"sessions": []}
        self.node_sessions = []      # BPQ32 sessions table (who is attached to which port)
        self.mail_queue = []         # [{"call", "n"}]: messages waiting to forward, per partner
        self.mail_lock = threading.Lock()   # one conversation with BPQMail's forwarding page at a time
        self.mail_tok = ""           # BPQMail session token for that page
        self.bpq_url = ""
        self.app_who = {}            # app name -> who is using it now (callsigns)
        self.app_doing = {}          # app name -> what it is doing while nobody uses it
        self.scripts_text = ""       # command lines of running python scripts, lower case
        self.mesh_active = {}        # MeshCore session name -> last message time
        self.mesh_calls = {}         # MeshCore session name -> callsign it acts as
        self.mesh_guest = set()      # MeshCore session names that are guests (no callsign)
        self.mesh_kp = {}            # MeshCore session name -> radio key prefix (DM sessions)
        self.mesh_since = {}         # MeshCore session name -> when this stretch of activity began
        self.sources = {}            # global sources (not tied to a card)
        self.cat = {}                # radio name -> last CAT reading
        self.radios = []             # [radio:*] settings
        self.apps = []               # [app:*] settings
        self.app_sessions = {}       # app name -> sessions open right now
        self.app_last = {}           # app name -> {"t", "who", "mode"}
        self.focus_links = {}        # label -> "window:..." | "wt:N" | "url:..."
        self.call_names = {}         # callsign -> friendly name for the feed
        self.beacons = {}            # callsign -> label for its on-the-half-hour beacon login
        self.popovers = {}           # link label -> "frame:URL" | "console" | "app:NAME"
        self.frame_ok = {}           # URL -> True if FrameChecker found it can be framed

    def popover_view(self):
        """link label -> what a plain click opens over the page (only for labels
        that also have a [links] entry, whose action the popover's 'open' button
        repeats). A frame page that cannot be framed is left out: the click then
        does what it always did."""
        out = {}
        for label, spec in self.popovers.items():
            kind, _, arg = spec.partition(":")
            if label not in self.focus_links:
                continue
            if kind == "frame":
                if self.frame_ok.get(arg.strip()):
                    out[label] = {"type": "frame", "src": arg.strip()}
            elif kind in ("console", "app"):
                out[label] = {"type": kind}
        return out

    def go_view(self):
        """What the page may do when a name is clicked: open a page, raise a
        window, and (pop) open a popover instead."""
        pops = self.popover_view()
        out = {}
        for k, v in self.focus_links.items():
            g = {"kind": "url", "href": v[4:]} if v.startswith("url:") else {"kind": "window"}
            if k in pops:
                g["pop"] = pops[k]
            out[k] = g
        return out

    def panel(self, label, sid=None):
        """Data for a console or app popover, or None for an unknown label.
        For an app: its users (live first) and the conversation of the one named
        by sid (default: the first live user, else the latest)."""
        kind, _, arg = self.popovers.get(label, "").partition(":")
        if kind == "console":
            lines, err = read_console_lines()
            return {"title": "BPQ32 console", "ok": not err, "msg": err,
                    "lines": [{"text": t, "cls": classify_console_line(t)} for t in lines]}
        if kind != "app":
            return None
        name = arg.strip()
        with self.lock:
            hm = {k: v["ok"] for k, v in self.health.items()}
            view = next((v for v in self.app_view(hm) if v["name"] == name), None)
            conn = next((c for c in self.cards.values() if c.role == "connections"), None)
            feed = list(conn.feed) if conn else []
        if view is None:
            return None
        mine = [e for e in feed if e["text"].startswith(name + " session")
                or f"→ {name} (" in e["text"]]
        output, note = read_app_output(app_log_path(name))
        now = time.time()
        events, conv_err = read_session_events(session_log_path(name))
        sessions = build_sessions(events, now, view["sessions"])
        live = [s for s in sessions if s["end"] is None]
        who_now = view["who"]
        for s in live:                           # apps that are not told the callsign: borrow BPQ's
            if not s["who"] and len(live) == 1 and len(who_now) == 1:
                s["who"] = who_now[0]
        chosen = next((s for s in sessions if s["sid"] == sid), None) or \
            (live[0] if live else (sessions[0] if sessions else None))
        return {"title": name, "ok": True, "app": view,
                "port": next((a.get("port") for a in self.apps if a["name"] == name), None),
                "activity": [{"t": e["t"], "cls": e["cls"], "text": e["text"]} for e in mine[-60:]],
                "output": output, "output_note": note, "now": now,
                "tapped": bool(events), "conv_error": conv_err,
                "sessions": [{k: s[k] for k in ("sid", "who", "start", "end", "last", "n_in", "n_out")}
                             for s in sessions],
                "sel": chosen["sid"] if chosen else "",
                "msgs": shape_messages(chosen["msgs"]) if chosen else []}

    def source(self, name):
        with self.lock:
            if name not in self.sources:
                self.sources[name] = Source(name)
            return self.sources[name]

    def snapshot(self):
        now = time.time()
        with self.lock:
            for c in self.cards.values():
                c.expire(now)
            self.derive_packet_interlock(now)
            hm = {k: v["ok"] for k, v in self.health.items()}
            hwhy = {k: v["why"] for k, v in self.health.items() if v.get("why")}
            cards = [c.snap(now, hm, hwhy) for c in sorted(self.cards.values(), key=lambda c: c.order)]
            return {"now": now, "started": self.started, "node": self.node,
                    "rig": dict(self.rig, name=self.rig_name, ports=self.rig_ports),
                    "health": [dict(v, name=k) for k, v in self.health.items()],
                    "cards": cards, "radios": self.radio_view(now, cards),
                    "apps": self.app_view(hm),
                    "go": self.go_view(),
                    "users": self.users, "links": self.links,
                    "mail": dict(self.mail, queue=self.mail_queue),
                    "chat": self.chat,
                    "sources": [s.snap(now) for s in self.sources.values()]}

    def derive_packet_interlock(self, now):
        """A packet port (the UZ7HO / Soundmodem port) on a shared radio is interlocked
        while another port on that radio is in a call. BPQ32 does not say so itself:
        only the VARA and Data2G status pages carry 'TNC State Interlocked', the
        UZ7HO page has no such line, so the console works it out from the radio's
        port list (the same INTERLOCK group in BPQ32.cfg). Caller holds the lock."""
        for r in self.radios:
            members = [c for c in self.cards.values() if c.port in r["ports"]]
            for c in members:
                if c.kind == "vara":
                    continue                      # these read it from BPQ32's own page
                # another port in a call, or holding a session that is attached to it
                # (BPQ's own window shows Interlocked then too, 2026-11-24)
                inter = any(o is not c and (o.state in ("connected", "incoming", "calling") or o.held_by)
                            for o in members)
                if c.interlocked and not inter:
                    c.unlocked_t = now            # just went from interlocked to free
                c.interlocked = inter

    def radio_view(self, now, cards):
        """One entry per radio: frequency, up/down, and whether it is in a call."""
        by_port = {c["port"]: c for c in cards if c["port"]}
        out = []
        for r in self.radios:
            mine = [by_port[p] for p in r["ports"] if p in by_port]
            why = [f"{c['name']}: {w}" for c in mine for w in c["why"]]
            live = [c["name"] for c in mine if c.get("state") == "connected"]
            ring = [c["name"] for c in mine if c.get("state") in ("incoming", "calling")]
            rx = any(c.get("last_rx_t") and now - c["last_rx_t"] < 3 for c in mine)
            tx = any(c.get("last_tx_t") and now - c["last_tx_t"] < 3 for c in mine)
            # BPQ32's rig row carries an 'S' while its scan is running.
            scan = None
            if r.get("scan") == "bpq":
                rg = self.rig
                if rg.get("freq") and now - rg.get("t", 0) < 15:
                    scan = "on" if (rg.get("flag") or "").strip() == "S" else "stopped"
            holds = ([f"{c['name']}: held by {c['held_by']}" for c in mine if c.get("held_by")] +
                     [f"{c['name']}: call with {c['session']['peer']}" for c in mine
                      if c.get("state") == "connected" and c.get("session")])
            freq, mode, src = r.get("freq", ""), r.get("mode", ""), "config"
            if r.get("cat"):
                cat = self.cat.get(r["name"])
                if cat and now - cat["t"] < 10:
                    freq, mode, src = cat["freq"], cat["mode"], "radio"
                else:
                    why.append("radio is not answering CAT queries")
                    if self.rig.get("freq"):
                        freq, mode, src = self.rig["freq"], self.rig.get("mode", ""), "bpq"
            # A normal call (VARA or Data2G connected) is LIVE. Scanning stopped
            # for any other reason (a packet session or GrayBAT parking the
            # radio) is flagged as stopped: the node is not answering other modes.
            state = ("down" if why else "ring" if ring else "live" if live
                     else "stopped" if scan == "stopped" else "up")
            out.append({"name": r["name"], "role": r.get("role", ""), "freq": freq,
                        "mode": mode, "src": src, "state": state, "why": why,
                        "scan": scan, "holds": holds,
                        "live": live, "ring": ring, "rx": rx, "tx": tx,
                        "note": r.get("note", ""), "link": r.get("link", ""),
                        "ports": [c["name"] for c in mine]})
        return out

    def app_view(self, hm):
        out = []
        for a in self.apps:
            n = self.app_sessions.get(a["name"], 0)
            doing = self.app_doing.get(a["name"], "")
            if not n and a.get("busy_script") and a["busy_script"].lower() in self.scripts_text:
                doing = a.get("busy_text") or "Working"
            out.append({"name": a["name"], "call": a.get("call", ""),
                        "up": hm.get(a["health"]) if a.get("health") else None,
                        "sessions": n, "who": self.app_who.get(a["name"], []) if n else [],
                        "doing": "" if n else doing,
                        "last": self.app_last.get(a["name"]),
                        "rs": a.get("health") if a.get("health") in RESTARTABLE else "",
                        "link": a.get("link", a["name"])})
        return out

    def forward_mail(self, call=None, post=None):
        """Start BPQMail forwarding to one station that has mail waiting
        (call) or to every such station (call None). Only stations in the
        current queue are accepted. Returns (ok, message, started, failed)."""
        post = post or http_post
        with self.lock:
            queue = [q["call"] for q in self.mail_queue]
            tok, url = self.mail_tok, self.bpq_url
        calls = queue if call is None else [c for c in queue if c.upper() == str(call).upper()]
        if not calls:
            return False, ("no mail is waiting to forward" if call is None else
                           f"no mail is waiting for {call}"), [], []
        if not tok or not url:
            return False, "BPQMail's forwarding page is not available yet", [], []
        started, failed = [], []
        with self.mail_lock:
            for c in calls:
                try:
                    ok, msg = start_forwarding(url, tok, c, post)
                except Exception as e:
                    log.warning("start forwarding to %s failed: %s", c, e)
                    ok, msg = False, str(e)
                log.info("start forwarding to %s: %s (%s)", c, "ok" if ok else "FAILED", msg)
                (started if ok else failed).append(c)
        parts = []
        if started:
            parts.append("started forwarding to " + ", ".join(started))
        if failed:
            parts.append("could not start for " + ", ".join(failed))
        return not failed, "; ".join(parts), started, failed

    def mesh_prune(self, now):
        """Forget MeshCore users idle past the bridge's 10-minute limit."""
        for n in [n for n, t in self.mesh_active.items() if now - t >= MESH_IDLE_S]:
            self.mesh_drop(n)

    def mesh_drop(self, name):
        t = self.mesh_active.pop(name, None)
        since = self.mesh_since.pop(name, t)
        if t is not None:
            card = self.cards.get("t-meshcore-bridge")
            if card:
                card.last_session = {"peer": self.mesh_label(name), "who": name,
                                     "start": since, "end": t}

    def mesh_label(self, name):
        """What to call a MeshCore user: their callsign if the bridge gave one,
        'Guest' for a guest, else the name their radio advertises."""
        if name in self.mesh_guest or name.upper().startswith("GUEST"):
            return "Guest"
        return self.mesh_calls.get(name, name)

    def mesh_users(self, now):
        """MeshCore users active now: [{"label", "guest", "since"}], newest first."""
        self.mesh_prune(now)
        out = []
        for n, t in sorted(self.mesh_active.items(), key=lambda kv: kv[1], reverse=True):
            lab = self.mesh_label(n)
            out.append({"label": lab, "guest": lab == "Guest",
                        "since": self.mesh_since.get(n, t), "last": t})
        return out

    def mesh_who(self, now, k):
        """The k MeshCore users most recently active, as callsigns, or
        'Guest' where the bridge knows no callsign."""
        return [u["label"] for u in self.mesh_users(now)[:k]]


# ───────────────────────────── collectors ───────────────────────────────────

def http_get(url, timeout=4):
    req = urllib.request.Request(url, headers={"User-Agent": "live-console"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("latin-1", "replace")


def http_post(url, body, timeout=4):
    req = urllib.request.Request(url, data=body.encode("latin-1"),
                                 headers={"User-Agent": "live-console"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("latin-1", "replace")


def http_json(url, timeout=4):
    return json.loads(http_get(url, timeout))


class Tail:
    """Follow a text file that another program appends to.

    Some programs cap their log by dropping the oldest lines (VARA HF keeps
    VARAHF.log at about 500 KB), so once the cap is reached the size stops
    growing even though new lines keep arriving. A size comparison alone then
    misses every new line. So besides the size, the bytes just before our
    position are remembered and checked; if they changed, the file was
    trimmed and the new lines are found by locating those bytes again."""

    MARK = 400                              # bytes remembered before the position
    RESCAN = 256_000                        # how far back to look after a trim

    def __init__(self, path, backlog=48_000):
        self.path = Path(path)
        self.pos = None
        self.backlog = backlog
        self.partial = b""
        self.mark = b""

    def _remember(self, data):
        self.mark = (self.mark + data)[-self.MARK:]

    def read(self):
        """Return (lines, replay). replay is True for the first read, which
        returns the tail of the existing file rather than fresh lines."""
        size = self.path.stat().st_size
        replay = self.pos is None
        skip_first = False
        if replay:
            self.pos = max(0, size - self.backlog)
            skip_first = self.pos > 0
        else:
            trimmed = size < self.pos
            if not trimmed and self.mark and size >= len(self.mark):
                with open(self.path, "rb") as f:
                    f.seek(self.pos - len(self.mark))
                    trimmed = f.read(len(self.mark)) != self.mark
            if trimmed:
                self.relocate(size)
                size = self.path.stat().st_size
        if size == self.pos:
            return [], replay
        with open(self.path, "rb") as f:
            f.seek(self.pos)
            data = self.partial + f.read(size - self.pos)
        self.pos = size
        self._remember(data)
        parts = data.split(b"\n")
        self.partial = parts.pop()
        if skip_first and parts:
            parts.pop(0)                     # first line is cut mid-way
        return [p.decode("latin-1", "replace").rstrip("\r") for p in parts], replay

    def relocate(self, size):
        """The file was trimmed or replaced: find where we were reading."""
        start = max(0, size - self.RESCAN)
        with open(self.path, "rb") as f:
            f.seek(start)
            blob = f.read()
        i = blob.rfind(self.mark) if self.mark else -1
        if i >= 0:
            self.pos = start + i + len(self.mark)       # resume right after what we had seen
        else:
            self.pos = 0                                # a different file: start over
            self.partial = b""
            self.mark = b""


def direction_of(state, caller, called):
    """(peer, 'in' | 'out') for a CONNECTED caller called line."""
    if base_call(caller) == state.own_base:
        return called, "out"
    return caller, "in"


def apply_driver_lines(state, card, timed_lines, replay):
    """Feed BPQ driver-log lines into a vara-style card."""
    for t, text in timed_lines:
        kind, data = classify_driver_line(text)
        if kind == "connected":
            peer, direction = direction_of(state, data["caller"], data["called"])
            # Which of the node's calls was dialled says what the caller wants:
            # N4SFL-8 is the node, N4SFL-10 the Winlink gateway, N4SFL-1 the BBS.
            role = state.call_names.get(data["called"].upper(), data["called"]) if direction == "in" else ""
            card.on_connect(t, peer, direction, data["bw"], role)
            # VARA writes its session log in batches, often only when the call
            # ends (seen 2026-11-22: a live call showed 'Disconnected' from the
            # call before as the newest line). With a VARA log, live events are
            # shown from BPQ32's driver log meanwhile, and replaced by VARA's own
            # line when it arrives (Card.drop_drv).
            arrow = "from" if direction == "in" else "to"
            msg = f"Connected {arrow} {peer}" + (f" ({data['bw']})" if data["bw"] else "")
            if not card.has_vara_log:
                card.add_feed(t, "ok", msg)
            elif not replay:
                card.add_feed(t, "ok", msg, drv="connected")
        elif kind == "disconnected":
            was = card.session
            card.on_disconnect(t)
            msg = "Disconnected" + (f" from {was['peer']}" if was else "")
            if not card.has_vara_log:
                card.add_feed(t, "", msg)
            elif not replay:
                card.add_feed(t, "", msg, drv="disconnected")
        elif kind == "pending":
            if not card.has_vara_log:
                if not replay:
                    card.on_incoming(t)
                card.add_feed(t, "warn", "Incoming call", key="pending")
            elif not replay:
                card.add_feed(t, "warn", "Incoming call", key="pending", drv="incoming")
        elif kind == "cancelpending":
            if not card.has_vara_log:
                if card.state == "incoming":
                    card.set_state("idle", t)
                card.add_feed(t, "", "Call heard, not completed")
        elif kind == "other" and not card.has_vara_log:
            card.add_feed(t, "", text)


def apply_vara_lines(card, lines, replay):
    """Feed VARA session-log lines into a card."""
    for line in lines:
        parsed = parse_vara_log_line(line)
        if not parsed:
            continue
        t, kind, data, text = parsed
        if kind in ("incoming", "connected", "disconnected"):
            card.drop_drv(kind, t)               # the stand-in made from BPQ32's driver log
        if kind == "incoming":
            card.on_incoming(t)
            card.add_feed(t, "warn", "Incoming call", key="incoming")
        elif kind == "calling":
            card.on_calling(t, data["peer"], data["attempt"], data["of"])
            card.add_feed(t, "tx", f"Calling {data['peer']} {data['attempt']}/{data['of']}",
                          key="calling " + data["peer"])
        elif kind == "connected":
            card.on_connect(t, data["peer"])
            card.add_feed(t, "ok", f"{data['peer']} connected"
                          + (f" ({data['detail']})" if data["detail"] else ""))
        elif kind == "avg_sn":
            if card.session:
                card.session["avg_sn"] = data["sn"]
            elif card.last_session:
                card.last_session["avg_sn"] = data["sn"]
            card.add_feed(t, "", f"{data['peer']} average S/N {data['sn']:+.1f} dB")
        elif kind == "disconnected":
            card.on_disconnect(t, data)
            if data:
                why = f" ({data['reason']})" if data.get("reason") else ""
                card.add_feed(t, "", f"Disconnected{why}: sent {data['tx']} B, received "
                              f"{data['rx']} B, {data['dur']}")
            else:
                card.add_feed(t, "", text)
        else:
            low = text.lower()
            if card.session and (low.endswith(" closed") or low.endswith(" started")):
                card.on_disconnect(t)            # the modem went away mid-call
                card.add_feed(t, "err", "Modem restarted during the call")
            card.add_feed(t, "err" if kind == "warn" else "", text)
    if replay:
        card.settle_after_replay()


class BpqPoller(threading.Thread):
    """Polls BPQ32's web server. Active ports every second, idle ones every
    third second, slow-moving lists less often."""

    def __init__(self, state, cfg):
        super().__init__(daemon=True, name="bpq")
        self.state = state
        self.cfg = cfg
        self.url = cfg.get("console", "bpq_url").rstrip("/")
        self.src_api = state.source("BPQ32 web server")
        self.src_mail = state.source("BPQMail status page")
        self.src_chat = state.source("BPQChat status page")
        self.src_sessions = state.source("BPQ32 sessions page")
        self.src_queue = state.source("BPQMail forwarding queue")
        self.mail_tok = ""
        self.tick = 0

    def run(self):
        while True:
            t0 = time.time()
            try:
                self.cycle()
            except Exception:
                log.exception("BPQ poll cycle failed")
            self.tick += 1
            time.sleep(max(0.2, 1.0 - (time.time() - t0)))

    def cycle(self):
        st = self.state
        if not st.node or self.tick % 60 == 0:
            self.discover()
        if not st.node:
            return
        with st.lock:
            cards = [c for c in st.cards.values() if c.port and c.kind == "vara"]
            rig_cards = [c for c in st.cards.values() if c.port]
        for c in cards:
            if c.active() or self.tick % 3 == c.port % 3:
                self.poll_port(c)
        if not cards and rig_cards and self.tick % 3 == 0:
            self.poll_rig_only(rig_cards[0])
        if self.tick % 10 == 4:
            self.poll_queue()
        if self.tick % 2 == 0:
            self.poll_sessions()
        if self.tick % 5 == 0:
            self.poll_lists()
        if self.tick % 20 == 0:
            self.poll_heard()
        if self.tick % 3 == 0:
            self.poll_mail()

    def discover(self):
        st = self.state
        try:
            info = http_json(self.url + "/api/info")["info"]
            ports = http_json(self.url + "/api/ports")["ports"]
            self.src_api.good()
        except Exception as e:
            self.src_api.bad(e)
            return
        with st.lock:
            st.node = {"call": info.get("NodeCall", ""), "alias": info.get("Alias", ""),
                       "version": info.get("Version", ""), "ports": ports}
            st.own_base = base_call(info.get("NodeCall", ""))
            for p in ports:
                n, driver = p.get("Number"), (p.get("Driver") or "").upper()
                sec = f"port:{n}"
                kind = {"VARA": "vara", "UZ7HO": "packet", "ASYNC": "packet",
                        "KISS": "packet"}.get(driver)
                if self.cfg.has_section(sec):
                    kind = self.cfg.get(sec, "kind", fallback=kind)
                if not kind or kind == "none" or f"p{n}" in st.cards:
                    continue
                card = Card(f"p{n}", self.cfg.get(sec, "name", fallback=p.get("ID", f"Port {n}")), kind)
                card.port = n
                card.modem = self.cfg.get(sec, "modem", fallback=driver.title())
                card.health_label = self.cfg.get(sec, "health", fallback="")
                card.link_key = self.cfg.get(sec, "link", fallback="")
                card.order = self.cfg.getint(sec, "order", fallback=99)
                if kind == "vara":
                    src = Source(f"BPQ32 status page for port {n}")
                    card.sources.append(src)
                    card.src_page = src
                st.cards[card.id] = card
                log.info("card: port %s %s (%s)", n, card.name, kind)
        start_port_sources(st, self.cfg)

    def poll_port(self, card):
        st = self.state
        try:
            page = parse_port_page(http_get(f"{self.url}/Node/Port?{card.port}"))
            if not page["status"]:
                raise ValueError("status table not found on the page")
            card.src_page.good()
        except Exception as e:
            card.src_page.bad(e)
            return
        now = time.time()
        with st.lock:
            card.status = page["status"]
            card.sn = parse_float(page["status"].get("S/N"))
            card.traffic = parse_traffic(page["status"].get("Traffic"))
            inter = (page["status"].get("TNC State") or "").strip().lower() == "interlocked"
            if card.interlocked and not inter:
                card.unlocked_t = now                 # just went from interlocked to free
            card.interlocked = inter
            replay = card._drv_prev is None
            fresh = page["log"] if replay else new_lines(card._drv_prev, page["log"])
            card._drv_prev = page["log"]
            if fresh:
                if replay:
                    timed = driver_log_epochs(fresh, now)
                else:
                    timed = [(now, m.group(3).strip()) for m in
                             (_DRV_LINE_RE.match(x) for x in fresh) if m]
                apply_driver_lines(st, card, timed, replay)
            if replay:
                card.settle_after_replay()
            card.verify_against_driver(page["status"].get("TNC State"), now)
            card.sample(now)
            self.set_rig(page["rig"])

    def poll_rig_only(self, card):
        try:
            page = parse_port_page(http_get(f"{self.url}/Node/Port?{card.port}"))
        except Exception as e:
            self.src_api.bad(e)
            return
        with self.state.lock:
            self.set_rig(page["rig"])

    def set_rig(self, cells):
        # Row looks like: HAMLIB | 3.596 | USB/2400 | S | (ports). Just after
        # a start it holds dashes instead of a frequency; keep the last real one.
        if len(cells) >= 3 and parse_float(cells[1]) is not None:
            self.state.rig = {"type": cells[0], "freq": cells[1], "mode": cells[2],
                              "flag": cells[3] if len(cells) > 3 else "",
                              "extra": cells[4] if len(cells) > 4 else "",
                              "t": time.time()}

    def poll_queue(self):
        """Messages waiting to forward, per partner, from BPQMail's forwarding
        page (the same two requests that page makes when it opens; nothing is
        changed)."""
        if not self.mail_tok:
            return
        try:
            with self.state.mail_lock:           # not while a Start Forwarding is mid-way
                names = parse_fwd_list(http_post(f"{self.url}/Mail/FwdList.txt?{self.mail_tok}", ""))
                queue = []
                for name in names:
                    got = parse_fwd_queued(http_post(f"{self.url}/Mail/FwdDetails?{self.mail_tok}", name))
                    if got and got[1] > 0:
                        queue.append({"call": got[0], "n": got[1]})
            self.src_queue.good()
        except Exception as e:
            self.src_queue.bad(e)
            return
        queue.sort(key=lambda q: (-q["n"], q["call"]))
        with self.state.lock:
            self.state.mail_queue = queue

    def poll_sessions(self):
        """Which ports have a session attached (parking the radio)."""
        st = self.state
        try:
            sessions = parse_node_sessions(http_get(self.url + "/Node/Users.html"))
            self.src_sessions.good()
        except Exception as e:
            self.src_sessions.bad(e)
            return
        with st.lock:
            st.node_sessions = sessions
            for c in st.cards.values():
                if c.port:
                    c.held_by = next((s["who"] or "a session" for s in sessions
                                      if s["attached"] == c.port), "")

    def poll_lists(self):
        st = self.state
        try:
            users = http_json(self.url + "/api/users").get("users", [])
            links = http_json(self.url + "/api/links").get("links", [])
            self.src_api.good()
        except Exception as e:
            self.src_api.bad(e)
            return
        with st.lock:
            st.users, st.links = users, links
            for c in st.cards.values():
                if c.port:
                    c.links = [l for l in links if str(l.get("port")) == str(c.port)]

    def poll_heard(self):
        st = self.state
        with st.lock:
            cards = [c for c in st.cards.values() if c.port]
        for c in cards:
            try:
                rows = http_json(f"{self.url}/api/mheard/{c.port}").get("mheard", [])
            except Exception as e:
                self.src_api.bad(e)
                return
            heard = []
            for r in rows:
                try:
                    t = calendar.timegm(time.strptime(r["lastHeard"], "%Y-%m-%d %H:%M:%S"))
                except (KeyError, ValueError):
                    continue
                heard.append({"call": r.get("callSign", ""), "t": t})
            heard.sort(key=lambda h: -h["t"])
            with st.lock:
                c.heard = heard

    def poll_mail(self):
        try:
            page = http_get(self.url + "/Mail/Status")
            mail = parse_mail_status(page)
            self.mail_tok = mail_token(page) or self.mail_tok
            self.state.mail_tok = self.mail_tok
            self.state.bpq_url = self.url
            self.src_mail.good()
        except Exception as e:
            self.src_mail.bad(e)
            return
        with self.state.lock:
            self.state.mail = mail
        try:
            chat = parse_chat_status(http_get(self.url + "/Chat/ChatStatus"), self.state.chat_node)
            self.src_chat.good()
        except Exception as e:
            self.src_chat.bad(e)
            return
        with self.state.lock:
            self.state.chat = chat


class VaraLogFollower(threading.Thread):
    def __init__(self, state, card, path):
        super().__init__(daemon=True, name=f"varalog-{card.id}")
        self.state, self.card = state, card
        self.tail = Tail(path)
        self.src = Source(f"VARA log {Path(path).name}")
        card.sources.append(self.src)

    def run(self):
        while True:
            try:
                lines, replay = self.tail.read()
                self.src.good()
                if lines:
                    with self.state.lock:
                        apply_vara_lines(self.card, lines, replay)
            except Exception as e:
                self.src.bad(e)
            time.sleep(1)


class MeshFollower(threading.Thread):
    """Follows the MeshCore bridge log as a card of its own."""

    def __init__(self, state, card, path, skip_traffic=False):
        super().__init__(daemon=True, name=f"tail-{card.id}")
        self.state, self.card = state, card
        self.tail = Tail(path)
        self.src = Source(f"log {Path(path).name}")
        # The bridge log only says how many characters it sent. When the
        # message record (messages.jsonl) is followed too, its text replaces
        # those lines, so the traffic lines of the log are left out.
        self.skip_traffic = skip_traffic
        card.sources.append(self.src)
        card.users_fn = self._users

    def _users(self, now):
        with self.state.lock:
            return self.state.mesh_users(now)

    def run(self):
        while True:
            try:
                lines, _replay = self.tail.read()
                self.src.good()
                if lines:
                    with self.state.lock:
                        for line in lines:
                            self.apply(line)
            except Exception as e:
                self.src.bad(e)
            time.sleep(1)

    def apply(self, line):
        c = self.card
        parsed = parse_meshcore_line(line)
        if not parsed:
            return
        t, cls, text, event = parsed
        if not (self.skip_traffic and cls in ("rx", "tx")):
            c.add_feed(t, cls, text)
        # Who on the mesh is active right now, and what callsign they act as.
        st = self.state
        sess = _MESH_USER_RE.match(text)
        if sess:
            n = sess.group(1)
            if n not in st.mesh_active:
                st.mesh_since[n] = t
            st.mesh_active[n] = t
            via = _MESH_VIA_RE.search(text)
            if via:
                st.mesh_kp[n] = via.group(1) or via.group(2)
            if text.rstrip().endswith("(guest)"):
                st.mesh_guest.add(n)
        idle = _MESH_IDLE_RE.match(text)
        if idle:
            kp, label = idle.groups()
            for n in [n for n in st.mesh_active
                      if (kp and st.mesh_kp.get(n) == kp) or (label and n == label)]:
                st.mesh_drop(n)
        if event and event[0] == "open":
            st.mesh_calls[event[1]] = event[2]
            st.mesh_guest.discard(event[1])


class MessageFollower(threading.Thread):
    """Follows the MeshCore bridge's messages.jsonl: the real text of every
    message in and out, one JSON object per line."""

    def __init__(self, state, card, path, gw_channel=None):
        super().__init__(daemon=True, name=f"msgs-{card.id}")
        self.state, self.card = state, card
        self.gw_channel = gw_channel
        self.tail = Tail(path)
        self.src = Source(f"messages {Path(path).name}")
        card.sources.append(self.src)

    def run(self):
        while True:
            try:
                lines, _replay = self.tail.read()
                self.src.good()
                with self.state.lock:
                    for line in lines:
                        try:
                            d = json.loads(line)
                        except ValueError:
                            continue                  # a half-written or foreign line
                        m = mesh_message_line(d)
                        if m:
                            self.card.add_feed(float(d.get("t") or time.time()), m[0], m[1],
                                               gw=mesh_is_gateway(d, self.gw_channel))
            except Exception as e:
                self.src.bad(e)
            time.sleep(1)


class AgwMonitor(threading.Thread):
    """Receive-only AGW monitor client for a packet modem."""

    def __init__(self, state, card, host, port):
        super().__init__(daemon=True, name=f"agw-{card.id}")
        self.state, self.card = state, card
        self.addr = (host, int(port))
        self.src = Source(f"{card.modem or 'modem'} monitor ({host}:{port})")
        card.sources.append(self.src)

    def run(self):
        while True:
            try:
                self.session()
            except Exception as e:
                self.src.bad(e)
            time.sleep(10)

    def recv_exact(self, sock, n):
        buf = b""
        while len(buf) < n:
            try:
                chunk = sock.recv(n - len(buf))
            except socket.timeout:
                self.src.good()          # quiet channel, link still up
                continue
            if not chunk:
                raise ConnectionError("modem closed the monitor connection")
            buf += chunk
        return buf

    def session(self):
        with socket.create_connection(self.addr, timeout=5) as sock:
            sock.settimeout(30)
            sock.sendall(agw_header("m"))       # turn monitoring on for this socket
            self.src.good()
            log.info("%s: connected", self.src.name)
            while True:
                _port, kind, cfrom, cto, dlen = parse_agw_header(
                    self.recv_exact(sock, _AGW_HDR.size))
                if dlen > 65536:
                    raise ValueError(f"implausible AGW frame length {dlen}")
                data = self.recv_exact(sock, dlen) if dlen else b""
                self.src.good()
                if kind in "UIST":
                    self.frame(kind, cfrom, cto, data)

    def frame(self, kind, cfrom, cto, data):
        now = time.time()
        f = parse_agw_monitor(data)
        src, dst = f["src"] or cfrom, f["dst"] or cto
        text = f"{src} > {dst}"
        if f["via"]:
            text += f" via {f['via']}"
        if f["ctl"]:
            text += f" <{f['ctl']}>"
        if f["payload"]:
            text += f"  {f['payload']}"
        c = self.card
        with self.state.lock:
            if kind == "T":
                c.tx_frames += 1
                c.last_tx_t = now
                c.add_feed(now, "tx", text)
            else:
                c.rx_frames += 1
                c.last_rx_t = now
                if src:
                    # the band the radio was on when the frame came in (shared HF radios scan)
                    band = ""
                    for r in self.state.radios:
                        if c.port in r["ports"]:
                            cat = self.state.cat.get(r["name"])
                            if cat and now - cat.get("t", 0) < 15:
                                band = band_of(cat.get("freq"))
                            break
                    c.last_heard = {"call": src, "t": now, "band": band}
                c.add_feed(now, "rx", text)


_started_port_sources = set()


def start_port_sources(state, cfg):
    """Start the extra followers named in [port:N] sections, once each."""
    with state.lock:
        cards = list(state.cards.values())
    for card in cards:
        sec = f"port:{card.port}"
        if card.id in _started_port_sources or not cfg.has_section(sec):
            continue
        _started_port_sources.add(card.id)
        vlog = cfg.get(sec, "vara_log", fallback="").strip()
        if vlog and card.kind == "vara":
            card.has_vara_log = True
            VaraLogFollower(state, card, vlog).start()
        agw = cfg.get(sec, "agw", fallback="").strip()
        if agw and card.kind == "packet":
            card.history = FeedHistory(history_dir(cfg) / f"feed_{card.id}.jsonl")
            with state.lock:
                card.feed.extend(card.history.load())
            host, _, port = agw.rpartition(":")
            AgwMonitor(state, card, host or "127.0.0.1", port).start()


RIG_SETTLE_S = 1.3


class Settle:
    """Publish a reading only once it has stayed the same for `hold` seconds.

    BPQ32's scan sets a list frequency, then about a second later corrects the
    dial by 1.4 kHz on the packet and VARA channels (seen 2026-11-22: 14.1036
    for 1.0 s, then 14.105 for 4.4 s). Showing only settled readings keeps
    the in-between value off the page.
    """

    def __init__(self, hold):
        self.hold, self.key, self.since = hold, None, 0.0

    def update(self, key, now):
        if key != self.key:
            self.key, self.since = key, now
        return now - self.since >= self.hold


class RigReader(threading.Thread):
    """Asks a radio for its real dial frequency and mode through rigctld.

    Only the read commands 'f' and 'm' are sent, over one persistent
    connection every two seconds. BPQ32's own page shows the numbers from its
    scan list instead, which are carrier-centre values 1.4 kHz away from the
    dial on the packet and VARA channels.
    """

    def __init__(self, state, name, host, port):
        super().__init__(daemon=True, name=f"cat-{name}")
        self.state, self.rname = state, name
        self.addr = (host, int(port))
        self.src = state.source(f"{name} CAT ({host}:{port})")

    def run(self):
        while True:
            try:
                self.session()
            except Exception as e:
                self.src.bad(e)
            time.sleep(5)

    @staticmethod
    def ask(f, cmd):
        f.write(cmd + "\n")
        f.flush()
        line = f.readline()
        if not line:
            raise ConnectionError("rigctld closed the connection")
        line = line.strip()
        if line.startswith("RPRT"):
            raise ValueError(f"rigctld answered {line} to '{cmd}'")
        return line

    def session(self):
        with socket.create_connection(self.addr, timeout=4) as s:
            s.settimeout(4)
            f = s.makefile("rw", newline="\n", encoding="latin-1")
            settle = Settle(RIG_SETTLE_S)
            mode, bw, last_freq, last_mode_t = "", "", None, 0.0
            while True:
                freq = format_dial(self.ask(f, "f"))
                if freq is None:
                    raise ValueError("unreadable frequency from rigctld")
                now = time.time()
                if freq != last_freq or now - last_mode_t > 5:     # mode rarely changes
                    mode = self.ask(f, "m")
                    bw = f.readline().strip()        # passband, second line of the reply
                    last_freq, last_mode_t = freq, now
                with self.state.lock:
                    cur = self.state.cat.get(self.rname)
                    if cur is None or settle.update((freq, mode), now):
                        cur = dict(cur or {}, freq=freq, mode=mode, bw=bw)
                    self.state.cat[self.rname] = dict(cur, t=now)
                self.src.good()
                time.sleep(0.5)


class ProcNames:
    """pid -> (image name, command line), looked up when a pid first appears."""

    def __init__(self):
        self.cache = {}

    def lookup(self, pids):
        missing = [p for p in set(pids) if p not in self.cache]
        if missing:
            flt = " or ".join(f"ProcessId={int(p)}" for p in missing)
            res = subprocess.run(
                [r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe", "-NoProfile",
                 "-NonInteractive", "-Command",
                 f"Get-CimInstance Win32_Process -Filter '{flt}' | "
                 "Select-Object ProcessId,Name,CommandLine | ConvertTo-Json -Compress"],
                capture_output=True, text=True, timeout=30, creationflags=HealthChecker.NO_WINDOW)
            data = json.loads(res.stdout) if res.stdout.strip() else []
            for p in ([data] if isinstance(data, dict) else data):
                self.cache[int(p["ProcessId"])] = (p.get("Name") or "", p.get("CommandLine") or "")
        return {p: self.cache[p] for p in pids if p in self.cache}


class NetWatcher(threading.Thread):
    """Counts open sessions on each app's port: BPQ32 connects to an app's
    listening port while someone is using it."""

    def __init__(self, state):
        super().__init__(daemon=True, name="netwatch")
        self.state = state
        self.procs = ProcNames()
        self.src = state.source("App session check (netstat)")

    def run(self):
        while True:
            try:
                self.once()
                self.src.good()
            except Exception as e:
                self.src.bad(e)
            time.sleep(3)

    @staticmethod
    def tap_who(name, n, now):
        """Callsigns of the live sessions the app itself recorded (node_tap)."""
        events, _ = read_session_events(session_log_path(name))
        return [s["who"] for s in build_sessions(events, now, n) if s["end"] is None and s["who"]]

    def once(self):
        ports = {a["port"]: a["name"] for a in self.state.apps if a.get("port")}
        if not ports:
            return
        out = subprocess.run([str(Path(r"C:\Windows\System32\netstat.exe")), "-ano", "-p", "TCP"],
                             capture_output=True, text=True, timeout=15,
                             creationflags=HealthChecker.NO_WINDOW).stdout
        if "Proto" not in out:
            raise RuntimeError("netstat returned no table")
        counts = count_sessions(out, ports)
        socks = app_sockets(out, ports)
        client_pids = [p for d in socks.values() for p in d["clients"]]
        procs = self.procs.lookup(client_pids) if client_pids else {}
        now = time.time()
        for port, name in ports.items():
            n = counts[port]
            d = socks[port]
            kinds = [classify_client(*procs.get(pid, ("", ""))) for pid in d["clients"]]
            with self.state.lock:
                who = []
                n_mesh = kinds.count("mesh")
                if n_mesh:
                    who += [f"{w} (MeshCore)" for w in self.state.mesh_who(now, n_mesh)] or ["a MeshCore user"]
                if "bpq" in kinds:
                    # Only people attached to THIS app. The node's user list holds everyone on
                    # the node (a Winlink gateway caller is not using an app), so it is not used.
                    calls = self.tap_who(name, n, now)
                    who += [f"{c} (node)" for c in calls] or ["a node user"]
                who += [k for k in kinds if k not in ("mesh", "bpq")]
                self.state.app_who[name] = who
                self.state.app_doing[name] = doing_from_outbound(d["outbound"])
                before = self.state.app_sessions.get(name, 0)
                self.state.app_sessions[name] = n
                if n > before and before == 0:
                    self.state.app_last[name] = {"t": now, "who": ", ".join(who) or "someone", "mode": "now"}
                    conn = self.state.cards.get("t-connections")
                    if conn:
                        conn.add_feed(now, "ok", f"{name} session opened" + (f" by {', '.join(who)}" if who else ""))
                elif n == 0 and before > 0:
                    conn = self.state.cards.get("t-connections")
                    if conn:
                        conn.add_feed(now, "", f"{name} session closed")


class LogFollower(threading.Thread):
    """Follows a daily log whose name carries a UTC date token ({utc} = YYMMDD)."""

    def __init__(self, state, card, template, handler):
        super().__init__(daemon=True, name=f"log-{card.id}")
        self.state, self.card, self.template, self.handler = state, card, template, handler
        self.cur, self.tail = None, None
        self.src = Source("log " + Path(template).name.replace("{utc}", "(today)"))
        card.sources.append(self.src)

    def path(self, days_back=0):
        day = time.gmtime(time.time() - 86400 * days_back)
        return Path(self.template.replace("{utc}", time.strftime("%y%m%d", day)))

    def seed_history(self):
        """On start, also load the last days' entries (enough for about 60 lines),
        so a card is not empty just because today's file does not exist yet:
        BPQChat writes no log until someone chats."""
        chunks, total = [], 0
        for back in range(1, 8):
            p = self.path(back)
            try:
                lines, _ = Tail(p).read()
            except FileNotFoundError:
                continue
            chunks.append((p, lines))
            total += len(lines)
            if total >= 60:
                break
        for p, lines in reversed(chunks):                 # oldest day first
            self.cur = p                                  # handlers read the date from the name
            with self.state.lock:
                for line in lines:
                    self.handler(self, line, True)

    def step(self):
        """One look at the log. BPQ only creates a day's file when something is
        logged, so no file for today just means a quiet day (BPQChat shows no
        file for hours). Only a missing log folder is a real fault."""
        p = self.path()
        if self.cur is None:
            self.seed_history()
        if p != self.cur:
            self.cur, self.tail = p, Tail(p)
        try:
            lines, replay = self.tail.read()
        except FileNotFoundError:
            if not p.parent.exists():
                raise
            lines, replay = [], False
        self.src.good()
        if lines:
            with self.state.lock:
                for line in lines:
                    self.handler(self, line, replay)

    def run(self):
        while True:
            try:
                self.step()
            except Exception as e:
                self.src.bad(e)
            time.sleep(1)


def handle_app_log(follower, line, replay):
    """BPQMail / BPQChat log line -> card feed."""
    parsed = parse_bpq_app_log_line(line)
    if parsed:
        follower.card.add_feed(*parsed)


def handle_connect_log(follower, line, replay):
    """ConnectLog line -> who called what, and remember app use."""
    st = follower.state
    day = connect_log_day(follower.cur.name)
    parsed = parse_connect_line(line, day) if day is not None else None
    if not parsed:
        return
    t, caller, called, mode = parsed
    label = beacon_label(t, caller, st.beacons)
    if label:                                 # a scheduled beacon, not a person: say so and move on
        follower.card.add_feed(t, "", label)
        return
    name = st.call_names.get(called.upper(), called)
    follower.card.add_feed(t, "rx", f"{caller} \u2192 {name} ({mode})")
    prev = st.app_last.get(name)
    if not prev or t >= prev["t"]:
        st.app_last[name] = {"t": t, "who": caller, "mode": mode}


# ---- window focus (the header links) ----

def _user32():
    import ctypes
    from ctypes import wintypes
    u = ctypes.windll.user32
    u.ShowWindow.argtypes = [wintypes.HWND, ctypes.c_int]
    u.IsIconic.argtypes = [wintypes.HWND]
    u.SetForegroundWindow.argtypes = [wintypes.HWND]
    u.BringWindowToTop.argtypes = [wintypes.HWND]
    return ctypes, wintypes, u


def list_windows():
    """Visible top-level windows as [(handle, class, title)]."""
    ctypes, wintypes, u = _user32()
    out = []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def cb(h, _):
        if u.IsWindowVisible(h):
            n = u.GetWindowTextLengthW(h)
            if n:
                title = ctypes.create_unicode_buffer(n + 1)
                u.GetWindowTextW(h, title, n + 1)
                cls = ctypes.create_unicode_buffer(256)
                u.GetClassNameW(h, cls, 256)
                out.append((h, cls.value, title.value))
        return True

    u.EnumWindows(cb, 0)
    return out


def raise_window(h):
    ctypes, wintypes, u = _user32()
    if u.IsIconic(h):
        u.ShowWindow(h, 9)                   # SW_RESTORE
    # A tap of Alt lets this background process take the foreground.
    u.keybd_event(0x12, 0, 0, 0)
    u.keybd_event(0x12, 0, 2, 0)
    u.BringWindowToTop(h)
    return bool(u.SetForegroundWindow(h))


def find_window(substring, wins, wt_titles=None, cls=None):
    """First window whose title contains substring (case-insensitive).
    Our own browser tab is never a match."""
    sub = substring.lower()
    for h, c, t in wins:
        if cls and c != cls:
            continue
        if wt_titles is not None and not any(t.upper().startswith(x) for x in wt_titles):
            continue
        if sub in t.lower() and "live console" not in t.lower():
            return h, t
    return None


def find_hidden_window(substring):
    """A window BPQ32 has hidden in the notification area (BPQChat does this):
    not visible, but still a top-level window owned by the program. Returns
    (handle, title) of the first whose title contains substring, or None."""
    ctypes, wintypes, u = _user32()
    found = []
    sub = substring.lower()

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def cb(h, _):
        if not u.IsWindowVisible(h):
            n = u.GetWindowTextLengthW(h)
            if n:
                title = ctypes.create_unicode_buffer(n + 1)
                u.GetWindowTextW(h, title, n + 1)
                cls = ctypes.create_unicode_buffer(256)
                u.GetClassNameW(h, cls, 256)
                if cls.value == "BPQMailChat" and sub in title.value.lower():
                    found.append((h, title.value))
        return True

    u.EnumWindows(cb, 0)
    return found[0] if found else None


def focus_action(action, cfg):
    """Carry out one configured link action. Returns (ok, message)."""
    kind, _, arg = action.partition(":")
    wins = list_windows()
    if kind == "window":
        hit = find_window(arg, wins)
        if not hit:
            # BPQChat lives in the notification area while minimised: its window is
            # hidden, so it is not in the visible list. Bring it back.
            hidden = find_hidden_window(arg)
            if hidden:
                _, _, u = _user32()
                u.ShowWindow(hidden[0], 9)           # SW_RESTORE
                return raise_window(hidden[0]), "restored " + hidden[1][:60]
            return False, f"no window with '{arg}' in its title is open"
        return raise_window(hit[0]), "raised " + hit[1][:60]
    if kind == "wt":
        # A Windows Terminal tab, picked by its title (focus_tab.ps1).
        ps = r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe"
        r = subprocess.run([ps, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                            str(HERE / "focus_tab.ps1"), "-TabName", arg],
                           capture_output=True, text=True, timeout=25,
                           creationflags=HealthChecker.NO_WINDOW)
        out = (r.stdout or "").strip()
        m = re.match(r"ok (\d+) (.*)", out)
        if not m:
            return False, f"no terminal tab named '{arg}'" if out == "notfound" else \
                "tab switch failed: " + (r.stderr or out)[:120]
        return raise_window(int(m.group(1))), "raised terminal tab " + m.group(2)
    return False, "unknown link type"


def restart_flag_dir():
    """Where the restart flags go. Not under %LOCALAPPDATA%: Claude Code (an MSIX
    app) redirects writes there for every process it starts, so a flag written
    there is invisible to the terminal tabs. The tab scripts hard-code this path."""
    return HERE / "restart_flags"


def restart_item(label, cfg):
    """Restart one node application or helper inside its own terminal tab.

    The tab is never closed (that would reorder the window's tabs): the
    console writes a flag file, ends the program, and the tab's script
    (Launch\\tab_*.bat, loop :RUNAPP) sees the flag and starts the program
    again in the same tab. Only labels listed in [restart] qualify, and the
    browser sends nothing but the label. Returns (ok, message)."""
    key = RESTARTABLE.get(label)
    if not key or not re.fullmatch(r"[a-z]+", key):
        return False, "that item cannot be restarted from here"
    now = time.time()
    if now - _restart_last.get(label, 0) < RESTART_GAP:
        return False, f"{label} was restarted a moment ago"
    flag = restart_flag_dir() / (key + ".flag")
    if cfg.has_option("scripts", label):
        needle = cfg.get("scripts", label).strip().replace("'", "''")
        kill = (f"Get-CimInstance Win32_Process | Where-Object {{ $_.Name -match '^(py|python)' "
                f"-and $_.CommandLine -like '*{needle}*' }} | "
                "ForEach-Object { Stop-Process -Id $_.ProcessId -Force }")
    elif cfg.has_option("processes", label):
        exe = cfg.get("processes", label).strip().replace("'", "''")
        kill = (f"Get-CimInstance Win32_Process | Where-Object {{ $_.Name -eq '{exe}' }} | "
                "ForEach-Object { Stop-Process -Id $_.ProcessId -Force }")
    else:
        return False, "no program is configured for that item"
    fdir = str(flag.parent).replace("'", "''")
    fpath = str(flag).replace("'", "''")
    ps = ("$t = Get-CimInstance Win32_Process -Filter \"Name='cmd.exe'\" | "
          f"Where-Object {{ $_.CommandLine -like '*tab_{key}.bat*' }}; "
          "if (-not $t) { 'notab'; exit }; "
          f"New-Item -ItemType Directory -Force -Path '{fdir}' | Out-Null; "
          f"Set-Content -Path '{fpath}' -Value 1; {kill}; 'ok'")
    r = subprocess.run([r"C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe",
                        "-NoProfile", "-NonInteractive", "-Command", ps],
                       capture_output=True, text=True, timeout=30,
                       creationflags=HealthChecker.NO_WINDOW)
    out = (r.stdout or "").strip()
    if out != "ok":
        try:
            flag.unlink()
        except OSError:
            pass
        if out == "notab":
            return False, f"{label}'s terminal tab is not open; use Stack > Restart on the dashboard"
        log.error("restart %s failed: %r %r", label, out, (r.stderr or "")[:200])
        return False, "restart failed, see live_console.log"
    _restart_last[label] = now

    def cleanup():                     # the tab removes the flag itself; this is only a safety net
        try:
            flag.unlink()
        except OSError:
            pass
    threading.Timer(60, cleanup).start()
    log.info("restart %s (tab %s)", label, key)
    return True, f"restarting {label} in its tab"


# ---- popovers: a click on a tile name opens a panel over the page ----------

def frame_allowed(headers, origins):
    """True if a page sent with these response headers may be shown inside a
    frame on every one of `origins` (this console's own addresses). A page with
    X-Frame-Options (DENY or SAMEORIGIN) is refused: it is on another port, so
    it is another origin either way. A CSP frame-ancestors list must name the
    console (or *)."""
    if (headers.get("X-Frame-Options") or "").strip():
        return False
    for part in (headers.get("Content-Security-Policy") or "").split(";"):
        bits = part.split()
        if bits and bits[0].lower() == "frame-ancestors":
            srcs = [b.lower() for b in bits[1:]]
            return "*" in srcs or all(o.lower() in srcs for o in origins)
    return True


class FrameChecker(threading.Thread):
    """Looks every 30 s at each page that is set to open in a popover and notes
    whether it allows framing. A page that does not (or is down) keeps its old
    click behaviour, so a click never opens an empty box."""

    def __init__(self, state, urls, origins):
        super().__init__(daemon=True, name="frame-check")
        self.state, self.urls, self.origins = state, urls, origins

    def check(self, url):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "live-console"})
            with urllib.request.urlopen(req, timeout=3) as r:
                return frame_allowed(r.headers, self.origins), ""
        except Exception as e:
            return False, str(e)[:100]

    def run(self):
        while True:
            for url in self.urls:
                ok, why = self.check(url)
                if self.state.frame_ok.get(url) != ok:
                    log.info("popover page %s: %s", url, "can be framed" if ok else
                             ("cannot be framed" + (f" ({why})" if why else "")))
                self.state.frame_ok[url] = ok
            time.sleep(30)


def classify_console_line(text):
    """Colour class for a line of BPQ32's console window."""
    low = text.lower()
    if re.search(r"bad config|not recogni[sz]ed|too long|truncated|fail|error|invalid|not respond", low):
        return "warn"
    if low.startswith(("connected to", "port initialisation complete", "conversion")) or "successful" in low:
        return "ok"
    if low.startswith("initialising port"):
        return "rx"
    return ""


def read_console_lines(max_lines=500):
    """The text of BPQ32's console window (its list box), read straight from
    the window. Returns (lines, error)."""
    ctypes, wintypes, u = _user32()
    frame = next((h for h, c, t in list_windows()
                  if c == "MdiFrame" and t.startswith("BPQ32 Console")), None)
    if not frame:
        return [], "the BPQ32 Console window is not open"
    kids = []

    @ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)
    def cb(h, _):
        cls = ctypes.create_unicode_buffer(64)
        u.GetClassNameW(h, cls, 64)
        n = u.GetWindowTextLengthW(h)
        title = ctypes.create_unicode_buffer(n + 1)
        u.GetWindowTextW(h, title, n + 1)
        kids.append((h, cls.value, title.value))
        return True

    u.EnumChildWindows(frame, cb, 0)
    # the console is the ListBox that follows the BPQMAINWINDOW child
    box = None
    for i, (h, c, t) in enumerate(kids):
        if c == "BPQMAINWINDOW" and t.startswith("BPQ32"):
            box = next((h2 for h2, c2, _ in kids[i + 1:] if c2 == "ListBox"), None)
            break
    if not box:
        return [], "could not find the console text inside the BPQ32 window"
    send = u.SendMessageW
    send.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
    send.restype = ctypes.c_ssize_t
    LB_GETTEXT, LB_GETTEXTLEN, LB_GETCOUNT = 0x0189, 0x018A, 0x018B
    count = send(box, LB_GETCOUNT, 0, 0)
    if count < 0:
        return [], "the BPQ32 console did not answer"
    out = []
    for i in range(max(0, count - max_lines), count):
        n = send(box, LB_GETTEXTLEN, i, 0)
        if n < 0 or n > 4000:
            continue
        buf = ctypes.create_unicode_buffer(n + 2)
        send(box, LB_GETTEXT, i, ctypes.addressof(buf))
        out.append(buf.value.rstrip("\r\n"))
    return out, ""


def app_log_path(name):
    """Where an app's terminal output is copied (Launch\\tee_run.py writes it)."""
    import os
    base = os.environ.get("LOCALAPPDATA") or str(Path.home())
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    return Path(base) / "live_console" / "apps" / (slug + ".log")


_OUT_RE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\t(.*)$")


def parse_output_lines(raw_lines):
    """Lines of an app output log -> [{"t": epoch or None, "text": ...}]. tee_run.py
    writes 'YYYY-MM-DD HH:MM:SS<TAB>text'; anything else is kept as plain text."""
    out = []
    for ln in raw_lines:
        ln = ln.rstrip("\r\n")
        m = _OUT_RE.match(ln)
        if m:
            try:
                t = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
            except (ValueError, OverflowError):
                t = None
            out.append({"t": t, "text": m.group(2)})
        elif ln.strip():
            out.append({"t": None, "text": ln})
    return out


def read_app_output(path, max_lines=150, max_bytes=80_000):
    """Last lines of an app's output log. Returns (lines, note)."""
    try:
        size = path.stat().st_size
        with open(path, "rb") as f:
            if size > max_bytes:
                f.seek(size - max_bytes)
                f.readline()                    # drop the cut first line
            data = f.read()
    except FileNotFoundError:
        return [], "No output copy yet. It starts the next time this app's terminal tab is (re)started."
    except OSError as e:
        log.warning("cannot read app output %s: %s", path, e)
        return [], f"Could not read the output copy ({e})."
    return parse_output_lines(data.decode("utf-8", "replace").splitlines()[-max_lines:]), ""


def session_log_path(name):
    """Where an app's per-user conversations are copied (node_tap.py in each app)."""
    import os
    base = os.environ.get("LOCALAPPDATA") or str(Path.home())
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    return Path(base) / "live_console" / "sessions" / (slug + ".jsonl")


def read_session_events(path, max_bytes=1_500_000):
    """Last events of an app's conversation log. Returns (events, error)."""
    try:
        size = path.stat().st_size
        with open(path, "rb") as f:
            if size > max_bytes:
                f.seek(size - max_bytes)
                f.readline()                    # drop the cut first line
            data = f.read()
    except FileNotFoundError:
        return [], ""
    except OSError as e:
        log.warning("cannot read conversations %s: %s", path, e)
        return [], f"Could not read the conversation log ({e})."
    out = []
    for ln in data.decode("utf-8", "replace").splitlines():
        try:
            e = json.loads(ln)
        except ValueError:
            continue                            # a half-written last line
        if isinstance(e, dict) and "ev" in e:
            out.append(e)
    return out, ""


def build_sessions(events, now, live_count=None):
    """Group node_tap events into sessions: [{sid, who, start, end, last, n_in, n_out,
    msgs:[{t, d, text}]}], live ones first (oldest first), then the most recent ended.
    A session is ended by its 'close', by its app having been restarted since (its
    process id is not the one in the newest 'start'), or, if the console sees no open
    connection to the app at all, by 30 s of silence."""
    sessions, cur_pid = {}, None
    for e in events:
        ev, sid = e.get("ev"), e.get("sid", "")
        if ev == "start":
            cur_pid = e.get("pid")
            continue
        t = float(e.get("t") or 0)
        s = sessions.get(sid)
        if s is None:
            s = sessions[sid] = {"sid": sid, "who": "", "start": t, "end": None, "last": t,
                                 "n_in": 0, "n_out": 0, "msgs": []}
        s["last"] = max(s["last"], t)
        if ev == "close":
            s["end"] = t
        elif ev == "who":
            s["who"] = str(e.get("who", ""))[:24]
            if s["msgs"] and s["msgs"][-1]["d"] == "in":
                s["msgs"].pop()                 # that was the callsign line, not a command
                s["n_in"] -= 1
        elif ev in ("in", "out"):
            text = str(e.get("text", ""))
            s["n_" + ev] += 1
            s["msgs"].append({"t": t, "d": ev, "text": text})
    for s in sessions.values():
        if not s["who"]:
            for i, m in enumerate(s["msgs"]):
                if m["d"] != "in" or not m["text"].strip():
                    continue
                first = m["text"].strip().upper()
                if CALLSIGN_LINE.fullmatch(first):
                    s["who"] = first            # BPQ's first line to an app is the caller's call
                    del s["msgs"][i]
                    s["n_in"] -= 1
                break                           # only the first thing the caller typed counts
    for s in sessions.values():
        if s["end"] is None:
            pid = s["sid"].split("-")[0]
            if cur_pid is not None and pid != str(cur_pid):
                s["end"] = s["last"]            # the app restarted: this call cannot still be open
            elif live_count == 0 and now - s["last"] > 30:
                s["end"] = s["last"]
    live = sorted((s for s in sessions.values() if s["end"] is None), key=lambda s: s["start"])
    ended = sorted((s for s in sessions.values() if s["end"] is not None), key=lambda s: -s["end"])
    return live + ended[:30]


def shape_messages(msgs, limit=400):
    """Text of a session's messages ready for display: line ends made plain."""
    out = []
    for m in msgs[-limit:]:
        text = m["text"].replace("\r\n", "\n").replace("\r", "\n")
        if m["d"] == "in":
            text = text.strip("\n")
            if not text.strip():
                continue
        out.append({"t": m["t"], "d": m["d"], "text": text})
    return out


class HealthChecker(threading.Thread):
    """Process, listening-port and script checks for the indicator strip."""

    NO_WINDOW = 0x08000000 if sys.platform == "win32" else 0

    def __init__(self, state, cfg):
        super().__init__(daemon=True, name="health")
        self.state, self.cfg = state, cfg
        self.src = state.source("Process and port checks")
        self.scripts_seen = ""
        self.n = 0

    def run(self):
        while True:
            try:
                self.check()
                self.src.good()
            except Exception as e:
                self.src.bad(e)
            self.n += 1
            time.sleep(10)

    def cmd(self, args, timeout=20):
        return subprocess.run(args, capture_output=True, text=True, timeout=timeout,
                              creationflags=self.NO_WINDOW).stdout

    def check(self):
        cfg, health = self.cfg, {}
        sysdir = Path(r"C:\Windows\System32")
        if cfg.has_section("processes"):
            out = self.cmd([str(sysdir / "tasklist.exe"), "/FO", "CSV", "/NH"])
            running = {ln.split('","')[0].strip('"').lower() for ln in out.splitlines() if ln}
            if not running:
                raise RuntimeError("tasklist returned nothing")
            for name, exe in cfg.items("processes"):
                health[name] = {"ok": exe.strip().lower() in running, "group": "core",
                                "detail": exe.strip()}
        need_port = {}               # health label -> port it must answer on
        if cfg.has_section("also_port"):
            need_port.update({n: int(p) for n, p in cfg.items("also_port")})
        for a in list(self.state.apps):
            if a.get("port") and a.get("health"):
                need_port.setdefault(a["health"], int(a["port"]))
        if cfg.has_section("listeners") or need_port:
            out = self.cmd([str(sysdir / "netstat.exe"), "-ano", "-p", "TCP"])
            ports = listening_ports(out)
            if not ports:
                raise RuntimeError("netstat returned no listening ports")
            if cfg.has_section("listeners"):
                for name, port in cfg.items("listeners"):
                    health[name] = {"ok": int(port) in ports, "group": "apps",
                                    "detail": f"port {port.strip()}"}
        if cfg.has_section("scripts"):
            if self.n % 3 == 0 or not self.scripts_seen:
                self.scripts_seen = self.cmd(
                    [str(sysdir / "WindowsPowerShell" / "v1.0" / "powershell.exe"),
                     "-NoProfile", "-NonInteractive", "-Command",
                     "Get-CimInstance Win32_Process -Filter \"Name like 'py%'\" | "
                     "ForEach-Object { $_.CommandLine }"], timeout=40).lower()
            with self.state.lock:
                self.state.scripts_text = self.scripts_seen
            for name, needle in cfg.items("scripts"):
                health[name] = {"ok": needle.strip().lower() in self.scripts_seen,
                                "group": "apps", "detail": needle.strip()}
        # A program that is running but not answering on its port is down for
        # every practical purpose (still starting, hung, or lost its socket).
        for name, port in need_port.items():
            h = health.get(name)
            if h and h["ok"] and port not in ports:
                h["ok"] = False
                h["why"] = f"{name} is running but not answering on port {port}"
        with self.state.lock:
            self.state.health = health


# ───────────────────────────── web server ───────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    state = None

    def log_message(self, *args):
        pass                                  # one request a second: too noisy

    def send(self, code, body, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    cfg = None

    def do_POST(self):
        """Two actions, both only for this machine's own page:
        /api/focus   bring a configured window to the front. The name must be
                     one of the labels in live_console.cfg [links]; nothing the
                     browser sends is ever run or used to build a command.
        /api/forward start BPQMail forwarding to a station that has mail
                     waiting (or to all of them). The call must be in the queue
                     the console itself read from BPQMail."""
        path = self.path.split("?", 1)[0]
        try:
            port = self.server.server_port
            host = (self.headers.get("Host") or "").lower()
            origin = (self.headers.get("Origin") or "").lower()
            if path not in ("/api/focus", "/api/forward", "/api/restart"):
                self.send(404, b"not found", "text/plain")
            elif host not in ("127.0.0.1:%d" % port, "localhost:%d" % port) or \
                    (origin and origin not in ("http://127.0.0.1:%d" % port, "http://localhost:%d" % port)):
                self.send(403, b"wrong host", "text/plain")      # DNS-rebinding / cross-site guard
            elif "application/json" not in (self.headers.get("Content-Type") or ""):
                self.send(415, b"json only", "text/plain")       # blocks plain cross-site forms
            else:
                n = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(min(n, 2000)) or b"{}")
                if path == "/api/restart":
                    label = str(body.get("name", ""))[:60]
                    ok, msg = restart_item(label, self.cfg)
                    self.send(200, json.dumps({"ok": ok, "msg": msg}).encode(), "application/json")
                    return
                if path == "/api/forward":
                    call = None if body.get("all") is True else str(body.get("call", ""))[:20]
                    if call is not None and not re.fullmatch(r"[A-Za-z0-9-]+", call):
                        self.send(400, b'{"ok": false, "msg": "bad call"}', "application/json")
                        return
                    ok, msg, started, failed = self.state.forward_mail(call)
                    self.send(200, json.dumps({"ok": ok, "msg": msg, "started": started,
                                               "failed": failed}).encode(), "application/json")
                    return
                action = self.state.focus_links.get(str(body.get("name", "")))
                if not action or action.startswith("url:"):
                    self.send(404, b'{"ok": false, "msg": "no such link"}', "application/json")
                else:
                    ok, msg = focus_action(action, self.cfg)
                    log.info("focus %s -> %s %s", body.get("name"), ok, msg)
                    self.send(200, json.dumps({"ok": ok, "msg": msg}).encode(), "application/json")
        except (BrokenPipeError, ConnectionError):
            pass
        except Exception:
            log.exception("POST %s failed", path)
            try:
                self.send(500, b'{"ok": false, "msg": "server error"}', "application/json")
            except OSError:
                pass

    def do_GET(self):
        path = self.path.split("?", 1)[0]
        try:
            if path == "/api/state":
                body = json.dumps(self.state.snapshot()).encode()
                self.send(200, body, "application/json")
            elif path == "/api/panel":
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                data = self.state.panel(q.get("name", [""])[0], q.get("sid", [""])[0] or None)
                if data is None:
                    self.send(404, b'{"ok": false, "msg": "no such panel"}', "application/json")
                else:
                    self.send(200, json.dumps(data).encode(), "application/json")
            elif path in ("/", "/index.html"):
                # Read per request so page edits show up on a browser refresh.
                self.send(200, (HERE / "live_console.html").read_bytes(),
                          "text/html; charset=utf-8")
            else:
                self.send(404, b"not found", "text/plain")
        except (BrokenPipeError, ConnectionError):
            pass                              # browser went away mid-reply
        except Exception:
            log.exception("request %s failed", path)
            try:
                self.send(500, b"server error, see live_console.log", "text/plain")
            except OSError:
                pass


def load_config(path=None):
    """Read live_console.cfg.

    [console]    port, bind, bpq_url, rig_name, rig_ports
    [port:N]     name, modem, kind (vara | packet | none), health (label of a
                 [processes]/[listeners]/[scripts] item), link (label in
                 [links]), vara_log (VARA session log), agw (host:port of the
                 modem's AGW server, for a receive-only monitor connection)
    [radio:NAME] ports, freq + mode (shown as configured), cat (host:port of
                 rigctld, to read the real dial), note, link
    [app:NAME]   call (its BPQ callsign), port (its listening port, to count
                 open sessions), health, link
    [tail:NAME]  path (MeshCore bridge log), health, link
    [log:NAME]   path (may contain {utc} = YYMMDD), format (connect or blank),
                 role, health, link
    [calls]      CALLSIGN = friendly name, for the connections feed
    [beacons]    CALLSIGN = label: a login by this call at exactly hh:00:00 or
                 hh:30:00 UTC shows as the label (GrayBAT's beacon)
    [links]      Label = window:TITLE TEXT | wt:TERMINAL TAB TITLE | url:ADDRESS
    [popovers]   Label (as in [links]) = frame:URL | console | app:NAME  -- a click
                 opens a panel over the page instead (Shift-click keeps the
                 [links] action). frame shows a page that allows framing,
                 console is BPQ32's console window text, app:NAME is an
                 [app:NAME] tile's status, sessions and terminal output.
    [processes]  Label = image name       shown individually
    [listeners]  Label = TCP port         helper apps, shown as "N of M"
    [scripts]    Label = text to find in a python process's command line
    [restart]    Label (as in [processes]/[scripts]) = key of its terminal tab
                 (Launch\tab_KEY.bat). Those items get a restart icon; the
                 tab runs the program again in place (see restart_item).
    """
    cfg = configparser.ConfigParser(interpolation=None)
    cfg.optionxform = str                     # keep label capitalisation
    cfg.read_dict({"console": {"port": "5998", "bind": "127.0.0.1",
                               "bpq_url": "http://127.0.0.1:8010", "rig_name": ""}})
    path = Path(path or HERE / "live_console.cfg")
    if path.exists():
        cfg.read(path, encoding="utf-8")
    else:
        log.warning("no %s: showing BPQ32 ports only", path.name)
    return cfg


def main():
    handler = logging.handlers.RotatingFileHandler(
        HERE / "live_console.log", maxBytes=500_000, backupCount=2, encoding="utf-8")
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    handler.setFormatter(fmt)
    log.addHandler(handler)
    if sys.stdout:                            # absent under pythonw
        console = logging.StreamHandler(sys.stdout)
        console.setFormatter(fmt)
        log.addHandler(console)
    log.setLevel(logging.INFO)

    cfg = load_config()
    state = State()
    state.chat_node = cfg.get("console", "chat_node", fallback="").strip()
    state.rig_name = cfg.get("console", "rig_name")
    state.rig_ports = [int(x) for x in re.findall(r"\d+", cfg.get("console", "rig_ports", fallback=""))]
    if cfg.has_section("calls"):
        state.call_names = {k.upper(): v for k, v in cfg.items("calls")}
    if cfg.has_section("beacons"):
        state.beacons = {k.upper(): v for k, v in cfg.items("beacons")}
    if cfg.has_section("links"):
        state.focus_links = dict(cfg.items("links"))
    if cfg.has_section("restart"):
        RESTARTABLE.clear()
        RESTARTABLE.update({k: v.strip().lower() for k, v in cfg.items("restart")})
    if cfg.has_section("popovers"):
        state.popovers = {k: v.strip() for k, v in cfg.items("popovers")}
        urls = sorted({v.partition(":")[2].strip() for v in state.popovers.values()
                       if v.startswith("frame:")})
        if urls:
            me = cfg.getint("console", "port")
            FrameChecker(state, urls, (f"http://127.0.0.1:{me}", f"http://localhost:{me}")).start()
    for sec in cfg.sections():                      # radios and apps first
        kind, _, name = sec.partition(":")
        name = name.strip()
        if kind == "radio":
            r = {"name": name, "freq": cfg.get(sec, "freq", fallback=""),
                 "mode": cfg.get(sec, "mode", fallback=""),
                 "note": cfg.get(sec, "note", fallback=""),
                 "link": cfg.get(sec, "link", fallback=""),
                 "scan": cfg.get(sec, "scan", fallback="").strip().lower(),
                 "ports": [int(x) for x in re.findall(r"\d+", cfg.get(sec, "ports", fallback=""))]}
            cat = cfg.get(sec, "cat", fallback="").strip()
            if cat:
                host, _, cport = cat.rpartition(":")
                r["cat"] = True
                RigReader(state, name, host or "127.0.0.1", cport).start()
            state.radios.append(r)
        elif kind == "app":
            call = cfg.get(sec, "call", fallback="").strip()
            aport = cfg.get(sec, "port", fallback="").strip()
            state.apps.append({"name": name, "call": call,
                               "port": int(aport) if aport.isdigit() else None,
                               "health": cfg.get(sec, "health", fallback=""),
                               "busy_script": cfg.get(sec, "busy_script", fallback="").strip(),
                               "busy_text": cfg.get(sec, "busy_text", fallback="").strip(),
                               "link": cfg.get(sec, "link", fallback=name)})
            if call:
                state.call_names[call.upper()] = name
    for sec in cfg.sections():                      # then the log-following cards
        kind, _, name = sec.partition(":")
        name = name.strip()
        if kind not in ("tail", "log"):
            continue
        card = Card("t-" + re.sub(r"\W+", "-", name.lower()).strip("-"), name, "tail")
        card.modem = cfg.get(sec, "modem", fallback="")
        card.health_label = cfg.get(sec, "health", fallback="")
        card.link_key = cfg.get(sec, "link", fallback="")
        card.role = cfg.get(sec, "role", fallback="")
        card.order = cfg.getint(sec, "order", fallback=99)
        state.cards[card.id] = card
        if kind == "tail":
            msgs = cfg.get(sec, "messages", fallback="").strip()
            MeshFollower(state, card, cfg.get(sec, "path"), skip_traffic=bool(msgs)).start()
            if msgs:
                gwc = cfg.get(sec, "gateway_channel", fallback="").strip()
                MessageFollower(state, card, msgs,
                                int(gwc) if gwc.isdigit() else None).start()
        else:
            handler = (handle_connect_log if cfg.get(sec, "format", fallback="") == "connect"
                       else handle_app_log)
            LogFollower(state, card, cfg.get(sec, "path"), handler).start()
    NetWatcher(state).start()

    bind, port = cfg.get("console", "bind"), cfg.getint("console", "port")
    Handler.state = state
    Handler.cfg = cfg
    try:
        server = ThreadingHTTPServer((bind, port), Handler)
    except OSError as e:
        log.error("cannot listen on %s:%s (%s); is another copy running?", bind, port, e)
        return 1
    BpqPoller(state, cfg).start()
    HealthChecker(state, cfg).start()
    log.info("live console on http://%s:%s", bind, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
