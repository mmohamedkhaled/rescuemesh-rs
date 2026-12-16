#!/usr/bin/env bash
# The election and the queues, measured; the project's own failure model with the Phase 2 workload; and
# every demonstration scenario on the same machines (design log D161).
#
#   scripts/election-lab.sh [election] [periodic] [demo]     default: all three
#
#   election   every POINTS load: how long an election takes on the winner (request received -> work
#              queued) and what is ahead of it in the planner queue, from the request trace; and every
#              server's queue, CPU and memory over time (--sample-ms). A fresh cluster for every run.
#   periodic   every 30 s the servers agree on a random victim that is silent for up to 20 s, with 16 users
#              and PEERS peers, for PERIODIC_S seconds, PERIODIC_RUNS times. Each run is checked against
#              its raw rows (tools/p2_check.py), then the replicas and the directory copies are compared.
#   demo       scripts/demo-direct.sh and scripts/demo-phase2.sh against that cluster.
#
# One machine: LOCAL=1 (three nodes on RM_BASE_PORT, default 18501). The lab PCs, from CLIENT1: the
# variables of scripts/ssh-cluster.sh (CLOUD_HOSTS, CLIENT_HOSTS, NODES, REMOTE_DIR, SSH), already
# deployed there. Run it in the folder that REMOTE_DIR names on CLIENT1 (its binaries drive the runs).
#
# Environment: OUT (results/election-lab/<date-time>), RUNS (5), DURATION (15 s), WARMUP (3 s),
# POINTS ("light:16:50:300 4:4:0:50 16:16:0:50 48:48:0:50 128:128:0:50", each
# NAME:USERS:THINK_MS:PERMILLE; users per client machine, PERMILLE the traced share of the requests),
# PEERS (1000), PERIODIC_RUNS (3), PERIODIC_S (240), ADVERTISE (this machine's address, for claims and P2P).
set -uo pipefail
cd "$(dirname "$0")/.."
LOCAL=${LOCAL:-0}
BIN=${RM_BIN:-target/release}
OUT=${OUT:-results/election-lab/$(date +%Y%m%d-%H%M%S)}
RUNS=${RUNS:-5} DURATION=${DURATION:-15} WARMUP=${WARMUP:-3}
POINTS=${POINTS:-light:16:50:300 4:4:0:50 16:16:0:50 48:48:0:50 128:128:0:50}
PEERS=${PEERS:-1000} PERIODIC_RUNS=${PERIODIC_RUNS:-3} PERIODIC_S=${PERIODIC_S:-240}
export RM_DATA=${RM_DATA:-data-election}
FAILED=0
steps=("$@"); [[ ${#steps[@]} == 0 ]] && steps=(election periodic demo)
mkdir -p "$OUT"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }

if [[ $LOCAL == 1 ]]; then
  BASE=${RM_BASE_PORT:-18501}
  export RM_BASE_PORT=$BASE RM_BIN=$BIN
  NODES=127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))
  ADVERTISE=127.0.0.1
  cloud() { env ${NODE_ENV:-} scripts/cluster.sh "$@" >/dev/null 2>&1; }
  up() { cloud start --resources directory; }
  # One load process; the lab has one per client machine.
  load() { local l=$1; shift; "$BIN/rm-load" --nodes "$NODES" run --resource-clients 700 --label "$l" --out "$OUT/client1/$l" "$@" >>"$OUT/load.txt" 2>&1; }
  traces() { mkdir -p "$1"; cp -r "$RM_DATA/trace/." "$1/" 2>/dev/null; }
else
  : "${CLOUD_HOSTS:?}" "${CLIENT_HOSTS:?}" "${NODES:?}" "${ADVERTISE:?set ADVERTISE to the address of this machine}"
  export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
  SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}
  REMOTE=${REMOTE_DIR:-rescuemesh}
  cloud() { scripts/ssh-cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
  up() { cloud start; }
  load() { local l=$1; shift; scripts/ssh-cluster.sh load "$l" "$@" >>"$OUT/load.txt" 2>&1; }
  traces() {
    local i=0 h; IFS=, read -ra hs <<<"$CLOUD_HOSTS"; mkdir -p "$1"
    for h in "${hs[@]}"; do i=$((i + 1)); $SSH "$h" "cd $REMOTE/$RM_DATA/trace 2>/dev/null && tar cf - ." </dev/null | tar xf - -C "$1" 2>/dev/null; done
  }
fi
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
fresh() { # fresh [NODE_ENV]
  cloud clean; sleep 1
  NODE_ENV=${1:-} up
  local k
  for k in $(seq 1 100); do ctl status >/dev/null 2>&1 && ctl json 2>/dev/null | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if len(s)==3 and all(s) else 1)' 2>/dev/null && { sleep 3; return 0; }; sleep 0.3; done
  log "the nodes did not start"; return 1
}
trap 'cloud clean' EXIT

log "election-lab in $OUT: steps ${steps[*]}; nodes $NODES; runs $RUNS x ${DURATION}s; points $POINTS"
log "sources $(find src -type f | sort | xargs sha256sum | sha256sum | cut -c1-16); load average $(cat /proc/loadavg); cpus $(nproc)"

step_election() {
  local r pt name users think permille l
  for r in $(seq 1 "$RUNS"); do
    for pt in $POINTS; do
      IFS=: read -r name users think permille <<<"$pt"
      l=election-$name-r$r
      log "$l: $users users per client machine, think $think ms, $permille permille traced"
      fresh "RM_TRACE_DIR=$RM_DATA/trace RM_TRACE_SAMPLE_PERMILLE=$permille" || { FAILED=1; continue; }
      load "$l" --users "$users" --think-ms "$think" --duration "$DURATION" --warmup "$WARMUP" --seed "$((100 + r))" --sample-ms 200 || { log "  rm-load failed (kept)"; FAILED=1; }
      traces "$OUT/traces/$l"
      ctl check >>"$OUT/election-check.txt" 2>&1 || { log "  ctl check: $(tail -1 "$OUT/election-check.txt")"; FAILED=1; }
    done
  done
  cloud stop
  [[ $LOCAL == 1 ]] || scripts/ssh-cluster.sh fetch "$OUT" >>"$OUT/load.txt" 2>&1
  python3 tools/election_times.py "$OUT" | tee "$OUT/election.md"
}

step_periodic() {
  local r
  fresh || { FAILED=1; return; }
  # The setting is replicated, so any server can take it.
  ctl config --fault-period 30000 --fault-max 20000 >>"$OUT/periodic.txt" 2>&1 || FAILED=1
  for r in $(seq 1 "$PERIODIC_RUNS"); do
    log "periodic run $r: ${PERIODIC_S}s, 16 users, $PEERS peers"
    "$BIN/rm-load" --nodes "$NODES" run --resource-clients 2000 --claims-listen 0.0.0.0:7400 --claims-advertise "$ADVERTISE:7400" \
      --users 16 --think-ms 50 --peers "$PEERS" --peer-think-ms 5000 --crash-before-take 0.02 --p2p tcp --p2p-listen 0.0.0.0:7500 --p2p-advertise "$ADVERTISE:7500" \
      --duration "$PERIODIC_S" --warmup 3 --seed "$((200 + r))" --run "$r" --label "periodic-p2" --sample-ms 100 --out "$OUT/periodic/periodic-p2_r$r" >>"$OUT/periodic.txt" 2>&1 || { log "  rm-load failed (kept)"; FAILED=1; }
    python3 tools/p2_check.py "$OUT/periodic/periodic-p2_r$r" | tee -a "$OUT/periodic-check.txt" || true
  done
  ctl config --fault-period 0 >>"$OUT/periodic.txt" 2>&1 || true
  sleep 25   # a fault that was already agreed may still run
  { ctl check; ctl dir check; } 2>&1 | tee "$OUT/periodic-replicas.txt"
  python3 tools/periodic_times.py "$OUT" | tee "$OUT/periodic.md"
}

step_demo() {
  fresh || { FAILED=1; return; }
  export RM_BIN=$BIN NODES CLAIMS_LISTEN=0.0.0.0:7400 CLAIMS_ADVERTISE=$ADVERTISE:7400 P2P_LISTEN=0.0.0.0:7500 P2P_ADVERTISE=$ADVERTISE:7500 PAUSE=1
  log "demo-direct"; OUT="$OUT/demo-direct" scripts/demo-direct.sh >"$OUT/demo-direct.txt" 2>&1; log "  demo-direct exit $?"
  log "demo-phase2"; OUT="$OUT/demo-phase2" scripts/demo-phase2.sh >"$OUT/demo-phase2.txt" 2>&1; log "  demo-phase2 exit $?"
  # A scenario can go wrong and the script still end with 0: look at what it printed.
  if grep -nE 'DIVERGED|DIFFERENT|OUTCOMES (DIFFER|INCOMPLETE)|not released after|FINDING|failed at|holds 0 resources|no answer' "$OUT/demo-direct.txt" "$OUT/demo-phase2.txt" >"$OUT/demo-problems.txt"; then
    log "  PROBLEMS in the demonstrations: $OUT/demo-problems.txt"; FAILED=1
  else
    log "  no problem printed by any scenario"
  fi
}

for s in "${steps[@]}"; do log "== $s"; "step_$s"; done
log "done: $OUT (failed: $FAILED)"
exit "$FAILED"
