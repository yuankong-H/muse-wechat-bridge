#!/usr/bin/env bash
# Idempotent one-click (re)start for the WeChat bridge.
# - File lock: concurrent start.sh invocations serialize; the second one
#   sees the bridge already running and exits.
# - Bridge already alive + heartbeat fresh: exit immediately.
# - Start failure: backoff retry (5s, 15s), then give up (no restart spam).
# NOTE: the bridge must inherit the caller's proxy environment to reach
# ilinkai.weixin.qq.com (direct egress fails, and the proxy credential
# must not be written into a unit file), so it runs as a plain background
# process started by the sentinel hook / agent shell, not under systemd.
# Refuses to restart-loop when auth has expired (needs re-scan).
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p state inbox outbox attachments logs state/contexts
chmod 700 . state inbox outbox attachments logs state/contexts

# already_running only when ALL hold (2026-12-29 fix): heartbeat age
# <=30s, heartbeat boot_id_hash matches the current boot, and the pid
# file points at a live process whose cmdline is really `bridge.py run`
# (and matches the heartbeat pid). The old check (kill -0 + heartbeat
# <45s) false-positived after a machine migration: the stale heartbeat
# was ~30s old and the old pid had been reused by another process, so
# the sentinel was told already_running while no bridge existed.
bridge_running() {
  python3 - <<'PYEOF' 2>/dev/null
import hashlib, json, os, sys, time
try:
    hb = json.load(open("state/heartbeat.json"))
    pid = int(open("state/bridge.pid").read().strip())
except Exception:
    sys.exit(1)
age = time.time() - float(hb.get("at") or 0)
if not (-5 <= age <= 30):
    sys.exit(1)
try:
    raw = open("/proc/sys/kernel/random/boot_id").read().strip()
    cur = hashlib.sha256(raw.encode()).hexdigest()[:16] if raw else None
except OSError:
    cur = None
hb_boot = hb.get("boot_id_hash")
if hb_boot and cur and hb_boot != cur:
    sys.exit(1)
if hb.get("pid") not in (None, pid):
    sys.exit(1)
try:
    os.kill(pid, 0)
    cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(
        "utf-8", "replace").replace("\0", " ")
except OSError:
    sys.exit(1)
sys.exit(0 if ("bridge.py" in cmd and " run" in cmd) else 1)
PYEOF
}

# Fast path before the lock: a running bridge inherits fd 9 from its
# starter, so flock alone would block here for 60s and never reach the
# already_running check. Rechecked again under the lock below.
if bridge_running; then
  echo '{"ok":true,"status":"already_running"}'
  exit 0
fi

# Serialize concurrent starters.
exec 9>state/start.lock
chmod 600 state/start.lock
if ! flock -w 60 9; then
  echo '{"ok":false,"status":"start_lock_timeout"}'
  exit 1
fi

if [ -f state/auth_expired.json ]; then
  echo '{"ok":false,"status":"auth_expired_needs_rescan"}'
  exit 14
fi

if bridge_running; then
  echo '{"ok":true,"status":"already_running"}'
  exit 0
fi

if [ ! -x venv/bin/python ]; then
  python3 -m venv venv
  venv/bin/python -m pip install --quiet --upgrade pip
  venv/bin/python -m pip install --quiet -r requirements.txt
fi

attempt=0
for backoff in 0 5 15; do
  [ "$backoff" -gt 0 ] && sleep "$backoff"
  attempt=$((attempt + 1))
  if bridge_running; then
    echo '{"ok":true,"status":"already_running"}'
    exit 0
  fi
  nohup venv/bin/python bridge.py run >> logs/bridge.stdout.log 2>&1 9>&- &
  echo $! > state/bridge.pid
  chmod 600 state/bridge.pid logs/bridge.stdout.log 2>/dev/null || true
  for _ in $(seq 1 30); do
    if bridge_running; then
      echo "{\"ok\":true,\"status\":\"started\",\"attempt\":$attempt}"
      exit 0
    fi
    sleep 0.5
  done
done
echo '{"ok":false,"status":"start_failed_after_retries_check_logs"}'
exit 1
