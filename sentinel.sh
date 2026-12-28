#!/usr/bin/env bash
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

ROOT="$HOME/workspace/wechat-bridge"
STATE_DIR="$HATCH_HOOK_STATE_DIR"
mkdir -p "$STATE_DIR"

# Boot identity for restart forensics: current boot_id sha256 prefix +
# uptime vs the previous heartbeat's, so sentinel.log can tell a plain
# process restart (same_boot=true) from a VM reboot / migration
# (same_boot=false, uptime resets). Raw boot_id is never recorded.
# Capture BEFORE start.sh overwrites heartbeat.json.
boot_info() {
  python3 - "$ROOT" <<'PY'
import hashlib, json, sys
from pathlib import Path
root = Path(sys.argv[1])
def cur_hash():
    try:
        raw = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        return hashlib.sha256(raw.encode()).hexdigest()[:16] if raw else None
    except Exception:
        return None
def cur_uptime():
    try:
        return round(float(Path("/proc/uptime").read_text().split()[0]), 1)
    except Exception:
        return None
try:
    hb = json.loads((root / "state" / "heartbeat.json").read_text())
except Exception:
    hb = {}
cur, prev = cur_hash(), hb.get("boot_id_hash")
same = (cur == prev) if cur and prev else None
print(f"boot_id_hash={cur} uptime_secs={cur_uptime()} "
      f"prev_boot_id_hash={prev} prev_uptime_secs={hb.get('uptime_secs')} "
      f"same_boot={same}")
PY
}

# Single watcher instance: other poll invocations exit silently while
# one instance blocks on inotify (inbox = instant wake, heartbeat
# writes every 5s keep health checks at poll cadence). Falls back to
# plain 5s polling if inotify is unavailable.
exec 9>"$STATE_DIR/sentinel_watch.lock"
if ! flock -n 9; then
  silent "wechat-bridge watcher already running" '{}'
  exit 0
fi

DECISION=$(ROOT="$ROOT" STATE_DIR="$STATE_DIR" DRY="$HATCH_HOOK_DRY_RUN" python3 - <<'PY'
import ctypes, json, os, select, time
from pathlib import Path

root = Path(os.environ["ROOT"])
state_dir = Path(os.environ["STATE_DIR"])
dry = os.environ.get("DRY") == "1"
state_file = state_dir / "sentinel_state.json"

def load_state():
    try:
        return json.loads(state_file.read_text())
    except Exception:
        return {}

def save(state):
    if not dry:
        tmp = state_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(state))
        os.replace(tmp, state_file)

def decide():
    now = time.time()
    state = load_state()
    auth = root / "state" / "auth_expired.json"
    if auth.exists():
        mtime = int(auth.stat().st_mtime)
        if state.get("auth_woken_mtime") != mtime:
            state["auth_woken_mtime"] = mtime
            save(state)
            return "wake", {"event": "auth_expired"}
        return "silent", {"reason": "auth_expired_already_reported"}
    pending = []
    inbox = root / "inbox"
    if inbox.is_dir():
        for p in sorted(inbox.glob("*.json")):
            try:
                entry = json.loads(p.read_text())
            except Exception:
                continue
            if entry.get("processed"):
                continue
            mid = str(entry.get("message_id") or p.stem)
            if now - state.get("inbox_woken", {}).get(mid, 0) >= 300:
                pending.append(mid)
    if pending:
        woken = state.setdefault("inbox_woken", {})
        for mid in pending:
            woken[mid] = now
        state["inbox_woken"] = {k: v for k, v in woken.items() if now - v < 86400}
        save(state)
        return "wake", {"event": "inbox", "message_ids": pending}
    if (root / "state" / "session.json").exists():
        try:
            hb = json.loads((root / "state" / "heartbeat.json").read_text())
            hb_at = float(hb["at"])
        except Exception:
            hb, hb_at = {}, 0
        # Functional health: heartbeat fresh but healthy=false sustained
        # 180s -> restart once per 30min (kill pid, start.sh). Guards
        # against restart loops during network/proxy outages.
        if now - hb_at <= 30 and hb.get("healthy") is False:
            since = state.get("unhealthy_since") or now
            state["unhealthy_since"] = since
            if now - since >= 180 and now - state.get("unhealthy_restart_at", 0) >= 1800:
                state["unhealthy_restart_at"] = now
                state.pop("unhealthy_since", None)
                save(state)
                return "restart_unhealthy", {"event": "bridge_unhealthy",
                    "unhealthy_secs": int(now - since),
                    "pid": hb.get("pid")}
            save(state)
            return "silent", {"reason": "bridge_unhealthy_waiting",
                              "unhealthy_secs": int(now - since)}
        if state.pop("unhealthy_since", None) is not None:
            save(state)
        if now - hb_at > 30:
            if now - state.get("down_woken_at", 0) >= 60:
                state["down_woken_at"] = now
                save(state)
                return "restart", {"event": "bridge_down",
                                   "heartbeat_age_secs": int(now - hb_at) if hb_at else None}
            return "silent", {"reason": "bridge_down_restart_throttled"}
    return "silent", {"reason": "bridge_healthy_no_inbox"}

def make_watcher():
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        fd = libc.inotify_init1(0o4000)
        if fd < 0:
            return None
        mask = 0x00000100 | 0x00000008 | 0x00000080
        for d in (root / "inbox", root / "state"):
            d.mkdir(parents=True, exist_ok=True)
            if libc.inotify_add_watch(fd, str(d).encode(), mask) < 0:
                os.close(fd)
                return None
        return fd
    except Exception:
        return None

kind, payload = decide()
if kind == "silent" and not dry:
    fd = make_watcher()
    if fd is not None:
        deadline = time.time() + 290
        while time.time() < deadline:
            timeout = min(5.0, max(0.1, deadline - time.time()))
            try:
                r, _, _ = select.select([fd], [], [], timeout)
            except Exception:
                break
            if r:
                try:
                    os.read(fd, 65536)
                except Exception:
                    break
            kind, payload = decide()
            if kind != "silent":
                break
        os.close(fd)
print(json.dumps({"kind": kind, "payload": payload}))
PY
)

KIND=$(printf '%s' "$DECISION" | python3 -c "import json,sys;print(json.load(sys.stdin)['kind'])")
PAYLOAD=$(printf '%s' "$DECISION" | python3 -c "import json,sys;print(json.dumps(json.load(sys.stdin)['payload']))")
if [ "$KIND" = "restart_unhealthy" ]; then
  if [ "$HATCH_HOOK_DRY_RUN" = "1" ]; then
    silent "wechat-bridge would restart unhealthy (dry run)" "$PAYLOAD"
  else
    BOOT_INFO=$(boot_info)
    PID=$(printf '%s' "$PAYLOAD" | python3 -c "import json,sys;print(json.load(sys.stdin).get('pid') or '')")
    [ -n "$PID" ] && kill "$PID" 2>/dev/null || true
    sleep 2
    mkdir -p "$ROOT/logs"
    if OUT=$(cd "$ROOT" && timeout 180 ./start.sh 2>&1); then
      printf '%s bridge_unhealthy restart ok %s %s\n' "$(date -u +%FT%T%z)" "$BOOT_INFO" "$OUT" >> "$ROOT/logs/sentinel.log"
      wake "wechat-bridge unhealthy restarted, rehang watch" '{"event":"bridge_unhealthy_restarted"}'
    else
      printf '%s bridge_unhealthy restart FAILED %s %s\n' "$(date -u +%FT%T%z)" "$BOOT_INFO" "$OUT" >> "$ROOT/logs/sentinel.log"
      wake "wechat-bridge unhealthy restart failed" "$PAYLOAD"
    fi
  fi
elif [ "$KIND" = "restart" ]; then
  if [ "$HATCH_HOOK_DRY_RUN" = "1" ]; then
    silent "wechat-bridge would restart (dry run)" "$PAYLOAD"
  else
    BOOT_INFO=$(boot_info)
    mkdir -p "$ROOT/logs"
    if OUT=$(cd "$ROOT" && timeout 180 ./start.sh 2>&1); then
      DOWN=$(printf '%s' "$PAYLOAD" | python3 -c "import json,sys;print(json.load(sys.stdin).get('heartbeat_age_secs'))")
      printf '%s bridge_down down_secs=%s direct_restart ok %s %s\n' "$(date -u +%FT%T%z)" "$DOWN" "$BOOT_INFO" "$OUT" >> "$ROOT/logs/sentinel.log"
      wake "wechat-bridge restarted, rehang watch" '{"event":"bridge_restarted"}'
    else
      printf '%s bridge_down direct_restart FAILED %s %s\n' "$(date -u +%FT%T%z)" "$BOOT_INFO" "$OUT" >> "$ROOT/logs/sentinel.log"
      wake "wechat-bridge restart failed" "$PAYLOAD"
    fi
  fi
elif [ "$KIND" = "wake" ]; then
  wake "wechat-bridge event" "$PAYLOAD"
else
  silent "wechat-bridge healthy" "$PAYLOAD"
fi
