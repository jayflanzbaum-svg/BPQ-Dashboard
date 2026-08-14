#!/bin/bash
# restart_node.sh — one-click full BPQ stack restart, triggered from the
# dashboard (/api/restart-node). Linux/Mac counterpart to restart_node.ps1;
# picked automatically by dashboard_server.py based on the OS it's running on.
#
# Config-driven via the [restart] section of bpq_dashboard.cfg — same
# section restart_node.ps1 reads (see bpq_dashboard.cfg.example). Every key
# is optional and falls back to a generic default if the section/file/key
# is absent:
#   start_script          -> path to the script/command that launches your
#                            LinBPQ stack. Nothing is launched if unset —
#                            there's no single universal convention here the
#                            way start-bpq-wt.bat is on Windows.
#   close_processes       -> comma list of process names to close/kill
#                            (default: linbpq,direwolf,rigctld — no .exe
#                            suffix needed on Linux; one is stripped if
#                            present, so the same list can be reused
#                            cross-platform if you want)
#   extra_helper_needles  -> comma list of extra command-line substrings to
#                            match and kill (your own helper scripts that
#                            aren't one of the processes above; default none)
#   displayfusion_profile -> Windows-only, has no Linux equivalent; ignored
#                            here.
#
# Routine:
#   1. Gracefully stop (SIGTERM) every configured close_processes name, wait
#      up to 25s, then SIGKILL any stragglers.
#   2. Kill any process whose full command line matches an
#      extra_helper_needles substring.
#   3. Wait at human speed, then launch start_script (if configured).
#   4. Verify and log — no automatic fix-ups; anything still down after this
#      shows up via the dashboard's modem monitoring (banner + email/SMS)
#      just like any other outage.
#
# SAFETY: helper processes are matched by *full command line*, and this
# script explicitly skips its own PID/PPID and anything whose command line
# contains "dashboard_server.py" — so it can never kill the server that
# launched it, even if a needle is configured too broadly.

set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_FILE="$SCRIPT_DIR/bpq_restart.log"
CFG_FILE="$SCRIPT_DIR/bpq_dashboard.cfg"

log() {
    echo "$(date '+%Y-%m-%d %H:%M:%S')  $*" >> "$LOG_FILE"
}

cfg_get() {  # cfg_get <section> <key>
    python3 -c "
import configparser
cfg = configparser.ConfigParser()
cfg.read('$CFG_FILE')
print(cfg.get('$1', '$2', fallback=''))
" 2>/dev/null
}

split_commas() {  # split_commas "a, b ,c" -> lines, trimmed, blanks dropped
    printf '%s' "$1" | tr ',' '\n' | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' | grep -v '^$'
}

log '=== Full-stack restart requested from dashboard ==='

START_SCRIPT=$(cfg_get restart start_script)

CLOSE_PROCESSES_RAW=$(cfg_get restart close_processes)
if [ -z "$CLOSE_PROCESSES_RAW" ]; then
    CLOSE_NAMES=(linbpq direwolf rigctld)
else
    mapfile -t CLOSE_NAMES < <(split_commas "$CLOSE_PROCESSES_RAW" | sed 's/\.exe$//i')
fi

EXTRA_NEEDLES_RAW=$(cfg_get restart extra_helper_needles)
mapfile -t EXTRA_NEEDLES < <(split_commas "$EXTRA_NEEDLES_RAW")

# ── 1. Graceful stop, then force-kill stragglers ──────────────────────────────
for name in "${CLOSE_NAMES[@]}"; do
    if pgrep -x "$name" >/dev/null 2>&1; then
        log "closing $name gracefully (SIGTERM)"
        pkill -TERM -x "$name" 2>/dev/null
    fi
done

for wait in $(seq 1 25); do
    sleep 1
    still_up=0
    for name in "${CLOSE_NAMES[@]}"; do
        pgrep -x "$name" >/dev/null 2>&1 && still_up=1
    done
    [ "$still_up" -eq 0 ] && break
done

for name in "${CLOSE_NAMES[@]}"; do
    if pgrep -x "$name" >/dev/null 2>&1; then
        log "straggler: force-killing $name"
        pkill -KILL -x "$name" 2>/dev/null
    fi
done

# ── 2. Kill matching helper-script processes ──────────────────────────────────
# Matched against the FULL COMMAND LINE, and this server's own PID/PPID and
# anything mentioning dashboard_server.py are always skipped — see SAFETY note.
for needle in "${EXTRA_NEEDLES[@]}"; do
    [ -z "$needle" ] && continue
    pgrep -f -- "$needle" 2>/dev/null | while read -r pid; do
        [ "$pid" = "$$" ] && continue
        [ "$pid" = "$PPID" ] && continue
        cmdline=$(ps -p "$pid" -o args= 2>/dev/null)
        case "$cmdline" in
            *dashboard_server.py*) continue ;;
        esac
        log "closing helper: pid $pid [matched '$needle']: $cmdline"
        kill -KILL "$pid" 2>/dev/null
    done
done

# ── 3. Human-speed pause, then launch the start script ────────────────────────
sleep 30
if [ -n "$START_SCRIPT" ]; then
    log "relaunching $START_SCRIPT"
    setsid nohup "$START_SCRIPT" >/dev/null 2>&1 < /dev/null &
    disown
else
    log 'no [restart] start_script configured in bpq_dashboard.cfg — nothing launched'
fi

# ── 4. Verify and log — no automatic fix-ups ──────────────────────────────────
sleep 75
status=()
for name in "${CLOSE_NAMES[@]}"; do
    if pgrep -x "$name" >/dev/null 2>&1; then
        status+=("$name=up")
    else
        status+=("$name=DOWN")
    fi
done
log "final state: ${status[*]}"
log '=== Restart script complete ==='
