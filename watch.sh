#!/usr/bin/env bash
# Long watch shift: check bridge heartbeat every 30s for N minutes
# (default 55), restart via start.sh if stale >90s. Keeping this
# session hanging prevents the cloud VM from idle-suspending.
cd "$(dirname "$0")"
MINUTES="${1:-55}"
SOURCE="${2:-${WATCH_SOURCE:-未知}}"
CHECKS=$((MINUTES * 2))
LOG=logs/watch.log
echo "$(date '+%F %T %z') watch_start pid=$$ minutes=$MINUTES source=$SOURCE" >> "$LOG"
START=$(date +%s)
RESTARTS=0
for i in $(seq 1 "$CHECKS"); do
  NOW=$(date +%s)
  HB=$(python3 -c "import json;print(int(json.load(open('state/heartbeat.json'))['at']))" 2>/dev/null || echo 0)
  AGE=$((NOW - HB))
  if [ "$AGE" -gt 90 ]; then
    OUT=$(./start.sh 2>&1) && RC=ok || RC=fail
    RESTARTS=$((RESTARTS + 1))
    echo "$(date '+%F %T %z') check=$i restart=$RC down_secs=$AGE out=$OUT" >> "$LOG"
    printf '%s bridge_down down_secs=%s watch_restart %s %s\n' "$(date -u +%FT%T%z)" "$AGE" "$RC" "$OUT" >> logs/sentinel.log
  fi
  [ "$i" -lt "$CHECKS" ] && sleep 30
done
END=$(date +%s)
echo "$(date '+%F %T %z') watch_end elapsed=$((END-START))s restarts=$RESTARTS source=$SOURCE" >> "$LOG"
echo "watch_done elapsed=$((END-START))s restarts=$RESTARTS"
