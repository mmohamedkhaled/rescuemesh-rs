#!/usr/bin/env bash
# Offered load beyond capacity, on an independent schedule (design log D162).
#
#   scripts/overload-lab.sh
#
# For every rate in RATES, RUNS times, on a fresh cluster: 5 s at 100 requests/s, LOAD_S seconds at the
# rate, RECOVERY_S seconds at 100 requests/s, then the generator's 70 s drain. A slow answer never delays
# the next request (rm-openloop), so overload is not hidden by waiting clients. After each run the replicas
# and the directory copies are compared. tools/overload_report.py recomputes everything from the raw rows.
#
# One machine: LOCAL=1 (three nodes on RM_BASE_PORT, default 18501, CLIENTS generator processes, default 2).
# The lab PCs: the variables of scripts/ssh-cluster.sh, already deployed (see scripts/election-lab.sh).
#
# Environment: OUT (results/overload/<date-time>), RATES ("1000 2000 5000 10000"), RUNS (2), LOAD_S (20),
# RECOVERY_S (60), GEN_FLAGS (more rm-openloop options), NODE_FLAGS.
set -uo pipefail
cd "$(dirname "$0")/.."
LOCAL=${LOCAL:-0}
BIN=${RM_BIN:-target/release}
OUT=${OUT:-results/overload/$(date +%Y%m%d-%H%M%S)}
RATES=${RATES:-1000 2000 5000 10000} RUNS=${RUNS:-2} LOAD_S=${LOAD_S:-20} RECOVERY_S=${RECOVERY_S:-60}
export RM_DATA=${RM_DATA:-data-overload}
FAILED=0
mkdir -p "$OUT"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }

if [[ $LOCAL == 1 ]]; then
  BASE=${RM_BASE_PORT:-18501}
  export RM_BASE_PORT=$BASE RM_BIN=$BIN
  NODES=127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))
  CLIENTS=${CLIENTS:-2}
  cloud() { scripts/cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
  up() { cloud start --resources directory ${NODE_FLAGS:-}; }
  hosts=(); for ((i = 0; i < CLIENTS; i++)); do hosts+=(local); done
  on() { shift; bash -c "$*"; }
  addr_of() { echo 127.0.0.1; }
  fetch() { :; }
else
  : "${CLOUD_HOSTS:?}" "${CLIENT_HOSTS:?}" "${NODES:?}"
  export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
  SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}
  REMOTE=${REMOTE_DIR:-rescuemesh}
  IFS=, read -ra hosts <<<"$CLIENT_HOSTS"
  CLIENTS=${#hosts[@]}
  cloud() { scripts/ssh-cluster.sh "$@" >>"$OUT/cloud.txt" 2>&1; }
  up() { cloud start; }
  on() { local h=$1; shift; $SSH "$h" "cd $REMOTE && $*" </dev/null; }
  addr_of() { on "$1" "ip route get ${NODES%%:*} | sed -n 's/.* src \([0-9.]*\).*/\1/p'"; }
  fetch() { local h=$1 from=$2 to=$3; mkdir -p "$to"; on "$h" "tar cf - -C $from . && rm -rf $from" | tar xf - -C "$to"; }
fi
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
fresh() {
  cloud clean; sleep 1; up
  local k
  for k in $(seq 1 100); do ctl json 2>/dev/null | python3 -c 'import json,sys; s=json.load(sys.stdin); sys.exit(0 if len(s)==3 and all(s) else 1)' 2>/dev/null && { sleep 3; return 0; }; sleep 0.3; done
  log "the nodes did not start"; return 1
}
trap 'cloud clean' EXIT

log "overload-lab in $OUT: rates $RATES x $RUNS, ${LOAD_S}s of load, ${RECOVERY_S}s of probes; nodes $NODES; $CLIENTS generators"
log "sources $(find src -type f | sort | xargs sha256sum | sha256sum | cut -c1-16); generator flags '${GEN_FLAGS:-}'; node flags '${NODE_FLAGS:-}'; load average $(cat /proc/loadavg)"
for r in $(seq 1 "$RUNS"); do
  for rate in $RATES; do
    l=rate$rate-r$r
    log "$l"
    fresh || { FAILED=1; continue; }
    pids=()
    for i in "${!hosts[@]}"; do
      h=${hosts[$i]}; port=$((7111 + i)); a=$(addr_of "$h"); where=$OUT/$l/gen$i
      [[ $LOCAL == 1 ]] || where=data-overload-out/$l/gen$i
      on "$h" "rm -rf $where && mkdir -p $where && ulimit -n \$(ulimit -Hn); exec $BIN/rm-openloop --nodes $NODES --clients $CLIENTS --client-index $i --target-rps $rate --baseline-ms 5000 --load-ms $((LOAD_S * 1000)) --recovery-ms $((RECOVERY_S * 1000)) --directory --resource-clients ${DIR_CLIENTS:-700} --claims-listen 0.0.0.0:$port --claims-advertise $a:$port --seed $((r * 100 + i + 1)) --go-file $where/go.json --out $where ${GEN_FLAGS:-}" >"$OUT/gen-$l-$i.txt" 2>&1 &
      pids+=($!)
    done
    # Every generator is ready (its resource clients are in the directory) before the common start.
    for i in "${!hosts[@]}"; do
      where=$OUT/$l/gen$i; [[ $LOCAL == 1 ]] || where=data-overload-out/$l/gen$i
      on "${hosts[$i]}" "for k in \$(seq 1 300); do test -f $where/ready.json && exit 0; sleep 0.1; done; exit 1" || { log "  generator $i is not ready"; FAILED=1; }
    done
    sleep 2
    start=$(( $(date +%s%N) / 1000000 + 4000 ))
    for i in "${!hosts[@]}"; do
      where=$OUT/$l/gen$i; [[ $LOCAL == 1 ]] || where=data-overload-out/$l/gen$i
      on "${hosts[$i]}" "echo '{\"start_unix_ms\":$start}' >$where/go.tmp && mv $where/go.tmp $where/go.json"
    done
    for p in "${pids[@]}"; do wait "$p" || { log "  a generator failed (kept)"; FAILED=1; }; done
    ctl check >"$OUT/check-$l.txt" 2>&1 || { log "  ctl check: $(tail -1 "$OUT/check-$l.txt")"; FAILED=1; }
    ctl json >"$OUT/status-$l.json" 2>/dev/null || true
    [[ $LOCAL == 1 ]] || for i in "${!hosts[@]}"; do fetch "${hosts[$i]}" "data-overload-out/$l/gen$i" "$OUT/$l/gen$i"; done
  done
done
cloud stop
python3 tools/overload_report.py "$OUT" | tee "$OUT/overload.md"
log "done: $OUT (failed: $FAILED)"
exit "$FAILED"
