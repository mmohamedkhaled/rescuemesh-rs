#!/usr/bin/env bash
# Repeat demo scenario 3 on one long-lived emulated cluster until a slow rejoin shows up, then print the events.
. /root/env6.sh
scripts/sim6.sh clean; scripts/sim6.sh start >/dev/null; sleep 3
for i in $(seq 1 ${RUNS:-10}); do
  r=$(OUT=results/sim-e scripts/demo.sh 3 2>&1 | grep -E "fault:" || true)
  echo "run $i: $r" | cut -c1-200
  if echo "$r" | grep -qE "recovery [0-9]{4}"; then python3 tools/events.py data-sim | cut -c1-200 | head -${1:-80}; break; fi
  sleep 3
done
