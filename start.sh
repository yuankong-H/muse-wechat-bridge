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

heartbeat_fresh() {
  [ -f state/heartbeat.json ] || return 1
  local now hb
  now=$(date +%s)
  hb=$(python3 -c "import json;print(int(json.load(open('state/heartbeat.json'))['at']))" 2>/dev/null || echo 0)
  [ $((now - hb)) -lt 45 ]
}

pid_alive() {
  [ -f state/bridge.pid ] || return 1
  local pid
  pid=$(cat state/bridge.pid 2>/dev/null || echo "")
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

if pid_alive && heartbeat_fresh; then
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
  if pid_alive && heartbeat_fresh; then
    echo '{"ok":true,"status":"already_running"}'
    exit 0
  fi
  nohup venv/bin/python bridge.py run >> logs/bridge.stdout.log 2>&1 &
  echo $! > state/bridge.pid
  chmod 600 state/bridge.pid logs/bridge.stdout.log 2>/dev/null || true
  for _ in $(seq 1 30); do
    if heartbeat_fresh && pid_alive; then
      echo "{\"ok\":true,\"status\":\"started\",\"attempt\":$attempt}"
      exit 0
    fi
    sleep 0.5
  done
done
echo '{"ok":false,"status":"start_failed_after_retries_check_logs"}'
exit 1
