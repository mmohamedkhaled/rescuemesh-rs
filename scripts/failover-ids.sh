#!/usr/bin/env bash
# The project's fault model, with every request a failure interrupted followed by its ID (design log D174).
#
#   LOCAL=1 scripts/failover-ids.sh         three nodes on this machine
#   scripts/failover-ids.sh                 the lab: CLOUD_HOSTS, CLIENT_HOSTS, NODES, ADVERTISE as for scripts/election-lab.sh
#
# Every 30 s the servers agree, through the log, on a victim and a random length of up to 20 s (rm-ctl config
# --fault-period 30000 --fault-max 20000); USERS users (32, no think time) send incidents for DURATION s (150) from one
# client machine. Then the fault period is switched off, the replicas are compared, the servers' event logs are fetched,
# and tools/failover_ids.py lists, for each outage, the requests it interrupted and the plan each one was answered with.
#
# Environment: OUT (results/failover-ids/<date-time>), USERS, DURATION, RM_BIN (target/release), RM_DATA (data-failover).
set -uo pipefail
cd "$(dirname "$0")/.."
BIN=${RM_BIN:-target/release}
OUT=${OUT:-results/failover-ids/$(date +%Y%m%d-%H%M%S)} USERS=${USERS:-32} DURATION=${DURATION:-150}
export RM_DATA=${RM_DATA:-data-failover}
mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd)
if [[ ${LOCAL:-0} == 1 ]]; then
  BASE=${RM_BASE_PORT:-18601}
  export RM_BASE_PORT=$BASE RM_BIN=$BIN
  NODES=127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2)) ADVERTISE=127.0.0.1
  cloud() { scripts/cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
  up() { cloud start --resources directory; }
  collect() { for i in 1 2 3; do mkdir -p "$1/node$i"; cp "$RM_DATA/node$i/events.jsonl" "$1/node$i/" 2>/dev/null; done; }
else
  : "${CLOUD_HOSTS:?}" "${NODES:?}" "${ADVERTISE:?set ADVERTISE to the address of this machine}"
  export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
  cloud() { scripts/ssh-cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
  up() { cloud start; }
  collect() { scripts/ssh-cluster.sh collect "$1" >>"$OUT/cloud.txt" 2>&1; }
fi
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
trap 'cloud clean' EXIT

log "failover-ids in $OUT: $USERS users for ${DURATION}s; nodes $NODES; load average $(cat /proc/loadavg)"
cloud clean; sleep 1; up
for k in $(seq 1 100); do ctl json 2>/dev/null | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if len(s)==3 and all(s) else 1)' 2>/dev/null && break; sleep 0.3; done
sleep 3
ctl config --fault-period 30000 --fault-max 20000 >>"$OUT/log.txt" 2>&1
"$BIN/rm-load" --nodes "$NODES" run --resource-clients 700 --claims-listen 0.0.0.0:7400 --claims-advertise "$ADVERTISE:7400" \
  --users "$USERS" --duration "$DURATION" --warmup 3 --seed 41 --label failover-ids --sample-ms 100 --out "$OUT/run" >"$OUT/load.txt" 2>&1 || log "rm-load failed (kept)"
grep -E "users=|fault" "$OUT/load.txt" | tee -a "$OUT/log.txt"
ctl config --fault-period 0 >>"$OUT/log.txt" 2>&1
sleep 25   # a fault that was already agreed may still run
{ ctl check; ctl dir check; } 2>&1 | tee "$OUT/replicas.txt"
collect "$OUT/events"
python3 tools/failover_ids.py "$OUT/events" "$OUT/run" | tee "$OUT/failover-ids.md"
rc=${PIPESTATUS[0]}
grep -q "^CONSISTENT" "$OUT/replicas.txt" || rc=1
log "done: $OUT (exit $rc)"
exit "$rc"
