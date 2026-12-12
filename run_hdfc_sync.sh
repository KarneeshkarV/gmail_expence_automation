#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${LOG_DIR:-$SCRIPT_DIR/logs}"
LOCK_FILE="${LOCK_FILE:-$SCRIPT_DIR/.hdfc_sync.lock}"

CPU_THRESHOLD="${CPU_THRESHOLD:-50}"
RAM_THRESHOLD="${RAM_THRESHOLD:-85}"
UV_BIN="${UV_BIN:-uv}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

mkdir -p "$LOG_DIR"
LOG_FILE="$LOG_DIR/hdfc_sync_$(date +%F).log"

if [[ -f "$SCRIPT_DIR/.env" ]]; then
  # shellcheck disable=SC1091
  source "$SCRIPT_DIR/.env"
fi

cpu_usage_percent() {
  local total1 idle1 total2 idle2 dt di usage
  read -r _ user nice system idle iowait irq softirq steal _ < /proc/stat
  total1=$((user + nice + system + idle + iowait + irq + softirq + steal))
  idle1=$((idle + iowait))

  sleep 1

  read -r _ user nice system idle iowait irq softirq steal _ < /proc/stat
  total2=$((user + nice + system + idle + iowait + irq + softirq + steal))
  idle2=$((idle + iowait))

  dt=$((total2 - total1))
  di=$((idle2 - idle1))

  if ((dt <= 0)); then
    echo 100
    return
  fi

  usage=$(((100 * (dt - di)) / dt))
  echo "$usage"
}

ram_usage_percent() {
  local total available used usage
  total=$(awk '/MemTotal:/ {print $2}' /proc/meminfo)
  available=$(awk '/MemAvailable:/ {print $2}' /proc/meminfo)

  if [[ -z "$total" || -z "$available" || "$total" -le 0 ]]; then
    echo 100
    return
  fi

  used=$((total - available))
  usage=$(((100 * used) / total))
  echo "$usage"
}

# Prefer Omarchy's notify wrapper (Mako + glyph styling); fall back to notify-send.
# Resolves the DBUS session bus so it works from cron/systemd too.
_OMARCHY_NOTIFY=""
if command -v omarchy-notification-send >/dev/null 2>&1; then
  _OMARCHY_NOTIFY="$(command -v omarchy-notification-send)"
elif [[ -x "${HOME}/.local/share/omarchy/bin/omarchy-notification-send" ]]; then
  _OMARCHY_NOTIFY="${HOME}/.local/share/omarchy/bin/omarchy-notification-send"
fi

_with_session_dbus() {
  local uid bus
  uid=$(id -u)
  if [[ -z "${DBUS_SESSION_BUS_ADDRESS:-}" ]]; then
    bus=$(find /run/user/"$uid"/ -name "bus" 2>/dev/null | head -1)
    if [[ -n "$bus" ]]; then
      export DBUS_SESSION_BUS_ADDRESS="unix:path=$bus"
    fi
  fi
  "$@"
}

# Fire a desktop notification (Omarchy/Mako) for any failure, and log it.
notify_error() {
  local title="$1" msg="$2"
  if [[ -n "$_OMARCHY_NOTIFY" ]]; then
    _with_session_dbus "$_OMARCHY_NOTIFY" "󰀨" "$title" "$msg" \
      -u critical --icon=dialog-error --app-name="HDFC Sync" 2>/dev/null || true
  else
    _with_session_dbus notify-send \
      --urgency=critical \
      --icon=dialog-error \
      --app-name="HDFC Sync" \
      "$title" \
      "$msg" 2>/dev/null || true
  fi
  printf '%s [ERROR] %s: %s\n' "$(date --iso-8601=seconds)" "$title" "$msg" >> "$LOG_FILE"
}

# Non-critical desktop notification (Omarchy/Mako). Used for alerts that should
# not abort the pipeline, e.g. HDFC mail that looks like a spend but did not parse.
notify_info() {
  local title="$1" msg="$2"
  if [[ -n "$_OMARCHY_NOTIFY" ]]; then
    _with_session_dbus "$_OMARCHY_NOTIFY" "󰀦" "$title" "$msg" \
      -u normal --icon=dialog-warning --app-name="HDFC Sync" 2>/dev/null || true
  else
    _with_session_dbus notify-send \
      --urgency=normal \
      --icon=dialog-warning \
      --app-name="HDFC Sync" \
      "$title" \
      "$msg" 2>/dev/null || true
  fi
  printf '%s [INFO] %s: %s\n' "$(date --iso-8601=seconds)" "$title" "$msg" >> "$LOG_FILE"
}

# True when gog/Google returned an auth failure (Python already fires Omarchy
# for these; shell skips a second critical popup to avoid spam).
is_gog_auth_error() {
  local text="$1"
  echo "$text" | grep -qiE \
    'invalid_grant|token has been expired or revoked|token expired|token revoked|unauthorized|unauthenticated|not authenticated|authentication required|auth required|access_denied|access denied|no credentials|credentials not found|login required|re-authenticate|reauthenticate'
}

# Alert if the sync flagged HDFC expense-looking mail it could not parse.
UNPARSED_FILE="$SCRIPT_DIR/.hdfc_unparsed.json"
DEBUG_UNPARSED_FILE="$SCRIPT_DIR/.hdfc_unparsed_debug.json"
HEALTH_FILE="$SCRIPT_DIR/.hdfc_health.json"
export UNPARSED_FILE DEBUG_UNPARSED_FILE HEALTH_FILE
check_unparsed() {
  [[ -f "$UNPARSED_FILE" ]] || return 0
  local summary
  summary=$("$PYTHON_BIN" - "$UNPARSED_FILE" <<'PY'
import json, sys
try:
    items = json.load(open(sys.argv[1]))
except Exception:
    items = []
if not items:
    sys.exit(0)
sample = (items[0].get("subject") or items[0].get("snippet") or "").strip()[:90]
print(f"{len(items)}\t{sample}")
PY
)
  if [[ -n "$summary" ]]; then
    local count first
    count=${summary%%$'\t'*}
    first=${summary#*$'\t'}
    notify_info "$count HDFC expense email(s) not tracked" \
      "Possible untracked spend — parser may need an update. e.g. $first"
  fi
}

# Alert if the sheet's newest transaction is stale (sync likely stalled —
# the user spends at least once every ~10 days, so a longer gap is suspect).
check_stale() {
  [[ -f "$HEALTH_FILE" ]] || return 0
  local line
  line=$("$PYTHON_BIN" - "$HEALTH_FILE" <<'PY'
import json, sys
try:
    h = json.load(open(sys.argv[1]))
except Exception:
    sys.exit(0)
if h.get("stale"):
    print(f'{h.get("days_stale")}\t{h.get("newest_txn_date")}')
PY
)
  if [[ -n "$line" ]]; then
    local days newest
    days=${line%%$'\t'*}
    newest=${line#*$'\t'}
    notify_info "HDFC sync may be stale ($days days)" \
      "Newest tracked expense is $newest. Expected one within ~10 days — check the sync."
  fi
}

# Run a pipeline step; on any non-zero exit, fire a notification and abort.
# Auth failures are already notified by sync_hdfc_expenses.run_gog via Omarchy.
run_step() {
  local label="$1"; shift
  local out rc=0
  out=$("$@" 2>&1) || rc=$?
  printf '%s\n' "$out"
  if ((rc != 0)); then
    if is_gog_auth_error "$out"; then
      local account="${GOG_ACCOUNT:-<account>}"
      if [[ "${GOOGLE_CLI:-gog}" == "gws" ]]; then
        printf '%s [ERROR] gws auth: re-run gws auth login -s gmail,sheets\n' \
          "$(date --iso-8601=seconds)" >> "$LOG_FILE"
      else
        printf '%s [ERROR] gog auth: re-run gog auth add %s\n' \
          "$(date --iso-8601=seconds)" "$account" >> "$LOG_FILE"
      fi
    else
      local snippet
      snippet=$(printf '%s' "$out" | tail -n 5 | tr '\n' ' ')
      notify_error "$label failed (exit $rc)" "HDFC Sync: $snippet"
    fi
    exit "$rc"
  fi
}

exec 200>"$LOCK_FILE"
if ! flock -n 200; then
  printf '%s Another sync process is running. Skipping.\n' "$(date --iso-8601=seconds)" >> "$LOG_FILE"
  exit 0
fi

CPU_USAGE=$(cpu_usage_percent)
RAM_USAGE=$(ram_usage_percent)

if ((CPU_USAGE < CPU_THRESHOLD && RAM_USAGE < RAM_THRESHOLD)); then
  {
    printf '%s Starting sync (CPU=%s%% RAM=%s%%).\n' "$(date --iso-8601=seconds)" "$CPU_USAGE" "$RAM_USAGE"
    if command -v "$UV_BIN" >/dev/null 2>&1; then
      RUN="$UV_BIN run"
    else
      RUN="$PYTHON_BIN"
    fi

    # One process: sync, retag, report, and dashboard export share one
    # sheet snapshot instead of four separate reads.
    # The alert checks still run when a later step (report, export) fails,
    # but only if this run's sync phase wrote fresh result files.
    RUN_STAMP=$(mktemp)
    sync_rc=0
    (run_step "Sync" $RUN "$SCRIPT_DIR/sync_hdfc_expenses.py" --full) || sync_rc=$?
    [[ "$UNPARSED_FILE" -nt "$RUN_STAMP" ]] && check_unparsed
    [[ "$HEALTH_FILE" -nt "$RUN_STAMP" ]] && check_stale
    rm -f "$RUN_STAMP"
    ((sync_rc == 0)) || exit "$sync_rc"
    printf '%s Sync complete.\n' "$(date --iso-8601=seconds)"
  } >> "$LOG_FILE" 2>&1
else
  printf '%s Skipped: CPU=%s%% RAM=%s%% (thresholds: CPU<%s%% RAM<%s%%).\n' \
    "$(date --iso-8601=seconds)" "$CPU_USAGE" "$RAM_USAGE" "$CPU_THRESHOLD" "$RAM_THRESHOLD" >> "$LOG_FILE"
fi
