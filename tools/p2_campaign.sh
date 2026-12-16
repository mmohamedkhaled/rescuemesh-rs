#!/usr/bin/env bash
# The Phase 2 measurement campaign (design log D153): scale and stress with every new part on, and
# whether Phase 1's latency, failover and recovery get worse once Phase 2 traffic is added. Every run is
# checked against its raw data right after it ends (tools/p2_check.py), and the report is written from
# the runs.csv files (tools/p2_summary.py).
#
#   tools/p2_campaign.sh [OUT]          default OUT: results/p2/<date-time>
#
# Experiments (EXPERIMENTS, comma-separated, default all of them), each RUNS times:
#   baseline     Phase 1 only: USERS users in directory mode, no peers
#   phase2       the same users, plus PEERS peers running the Phase 2 mix (label phase2), and the same
#                peers without reports of their own (label phase2-noreport: subscriptions, moves,
#                offline periods and changes_since, claims), which adds no planning load to the cloud
#   failover     a worker silenced for 5 s, a third into the run, without peers (label failover-p1) and
#                with them (failover-p2)
#   scale        USERS users plus each number of peers in SCALE
#   stress       twice the users, PEERS peers, 10% of clients crash before Take, 5% P2P loss, a third
#                of the peers' operations offline periods
#
# Environment: RUNS (5), DURATION (20 s), WARMUP (3 s), USERS (16), THINK_MS (50: the users' think
# time, so that Phase 1 offers a fixed load below saturation, about 240 req/s on one machine; 0 makes
# them a saturating closed loop), PEERS (1000), PEER_THINK_MS (5000: a peer acts every 5 s on average,
# so 1000 peers report about 140 incidents/s), SCALE (100,500,1000,2000), RESOURCE_CLIENTS (2000),
# CRASH (0.02, in phase2/scale), SEED (1), P2P (tcp: student 1's TCP link, D102; sim: the fake network,
# as in the first two local campaigns), P2P_LISTEN and P2P_ADVERTISE (with tcp on the lab PCs: where this
# machine's peers listen, e.g. 0.0.0.0:7500, and the address the other PCs reach it at), PEER_THREADS (unset: one; the threads of the
# peers, with tcp, which listen on the ports after it, D164). The stress experiment ignores THINK_MS and PEER_THINK_MS: it
# overloads the cloud on purpose (twice the users with no think time, peers every 300 ms).
# Without NODES the script starts a fresh local cluster (scripts/cluster.sh, RM_BASE_PORT, default 7401)
# for every run, in directory mode with fsync on. With NODES (the lab PCs, started by
# scripts/ssh-cluster.sh in directory mode) it uses that cluster as it is; set CLAIMS_ADVERTISE to this
# machine's address so that the servers reach the resource and peer hosts.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-results/p2/$(date +%Y%m%d-%H%M%S)}
RUNS=${RUNS:-5}
DURATION=${DURATION:-20}
WARMUP=${WARMUP:-3}
USERS=${USERS:-16}
PEERS=${PEERS:-1000}
SCALE=${SCALE:-100,500,1000,2000}
RC=${RESOURCE_CLIENTS:-2000}
CRASH=${CRASH:-0.02}
THINK_MS=${THINK_MS:-50}
P2P=${P2P:-tcp}
P2P_OPTS=(--p2p "$P2P")
[[ -n "${P2P_LISTEN:-}" ]] && P2P_OPTS+=(--p2p-listen "$P2P_LISTEN")
[[ -n "${P2P_ADVERTISE:-}" ]] && P2P_OPTS+=(--p2p-advertise "$P2P_ADVERTISE")
[[ -n "${PEER_THREADS:-}" ]] && P2P_OPTS+=(--peer-threads "$PEER_THREADS")
PEER_THINK_MS=${PEER_THINK_MS:-5000}
SEED=${SEED:-1}
EXPERIMENTS=${EXPERIMENTS:-baseline,phase2,failover,scale,stress}
# The silenced worker's 5 s start a third of the way into the measured window.
FAULT_AT=$(( DURATION / 3 > 0 ? DURATION / 3 : 1 ))
BIN=${RM_BIN:-target/release}
BASE=${RM_BASE_PORT:-7401}
LOCAL=0
if [[ -z "${NODES:-}" ]]; then
  LOCAL=1
  NODES=127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))
  export RM_DATA=${RM_DATA:-data-p2campaign} RM_BASE_PORT=$BASE RM_BIN=$BIN
fi
CLAIMS=()
[[ -n "${CLAIMS_LISTEN:-}" ]] && CLAIMS+=(--claims-listen "$CLAIMS_LISTEN")
[[ -n "${CLAIMS_ADVERTISE:-}" ]] && CLAIMS+=(--claims-advertise "$CLAIMS_ADVERTISE")
mkdir -p "$OUT"
touch "$OUT/checks.txt"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
want() { [[ ",$EXPERIMENTS," == *",$1,"* ]]; }
cleanup() { [[ $LOCAL == 1 ]] && scripts/cluster.sh clean >/dev/null 2>&1 || true; }
trap cleanup EXIT

[[ -n "${RM_BIN_READY:-}" ]] || cargo build --release --bins 2>&1 | tail -1
log "campaign in $OUT: runs $RUNS x ${DURATION}s (warm-up ${WARMUP}s), users $USERS (think $THINK_MS ms), peers $PEERS (think $PEER_THINK_MS ms) over $P2P, scale $SCALE, resource clients $RC"
log "nodes: $NODES ($([[ $LOCAL == 1 ]] && echo "local, a fresh cluster per run" || echo "an existing cluster"))"
log "load average: $(cat /proc/loadavg 2>/dev/null || echo n/a); cpus: $(nproc 2>/dev/null || echo ?)"
# The commit, and a fingerprint of uncommitted source changes (an uncommitted tree is not its commit).
log "git: $(git describe --always --dirty) sources $(git diff HEAD -- src Cargo.toml Cargo.lock | sha256sum | cut -c1-12) untracked $(git ls-files --others --exclude-standard -- src | wc -l)"

fresh() {
  [[ $LOCAL == 1 ]] || return 0
  scripts/cluster.sh clean >/dev/null 2>&1 || true
  scripts/cluster.sh start --resources directory >/dev/null
  for _ in $(seq 1 100); do
    if "$BIN/rm-ctl" --nodes "$NODES" status >/dev/null 2>&1; then sleep 1; return 0; fi
    sleep 0.2
  done
  log "the nodes did not come up"; exit 1
}

# run EXPERIMENT LABEL REPETITION [rm-load options...]: one run, then its check. Later options win.
run() {
  local exp=$1 label=$2 r=$3; shift 3
  set -- --think-ms "$THINK_MS" --peer-think-ms "$PEER_THINK_MS" "${P2P_OPTS[@]}" "$@"
  local dir="$OUT/$exp/${label}_r$r"
  mkdir -p "$OUT/$exp"
  fresh
  log "$exp: $label run $r"
  "$BIN/rm-load" --nodes "$NODES" run --resource-clients "$RC" "${CLAIMS[@]+"${CLAIMS[@]}"}" \
    --users "$USERS" --duration "$DURATION" --warmup "$WARMUP" --seed "$((SEED + r))" --run "$r" \
    --label "$label" --out "$dir" "$@" >>"$OUT/$exp/load.txt" 2>&1 || log "  rm-load exited with $? (kept)"
  if [[ -f "$dir/summary.json" ]]; then
    # A DIFF or a finding is recorded, and the campaign goes on.
    { python3 tools/p2_check.py "$dir" || true; } | tee -a "$OUT/checks.txt" | sed -n 2p
  else
    log "  no summary: the run did not finish"
  fi
}

for r in $(seq 1 "$RUNS"); do
  # The experiments alternate run by run, so that a slow period of the machine falls on all of them.
  want baseline && run baseline baseline "$r"
  if want phase2; then
    run phase2 phase2 "$r" --peers "$PEERS" --crash-before-take "$CRASH"
    run phase2 phase2-noreport "$r" --peers "$PEERS" --peer-mix 0,10,10,10
  fi
  if want failover; then
    run failover failover-p1 "$r" --silence-at "$FAULT_AT" --silence-node worker --silence-ms 5000
    run failover failover-p2 "$r" --silence-at "$FAULT_AT" --silence-node worker --silence-ms 5000 --peers "$PEERS" --crash-before-take "$CRASH"
  fi
  if want scale; then
    IFS=, read -ra NS <<<"$SCALE"
    for n in "${NS[@]}"; do run scale "peers$n" "$r" --peers "$n" --crash-before-take "$CRASH"; done
  fi
  want stress && run stress stress "$r" --users "$((USERS * 2))" --think-ms 0 --peers "$PEERS" --crash-before-take 0.1 --p2p-loss 5 \
    --peer-mix 50,10,10,30 --peer-think-ms 300 --peer-offline-ms 3000
done

count() { grep -c "$1" "$OUT/checks.txt" || true; }
log "checks: $(count '^  OK') OK, $(count '^  DIFF') DIFF, $(count 'FINDING') with a finding"
python3 tools/p2_summary.py "$OUT" >"$OUT/report.md"
python3 tools/p2_figures.py "$OUT" >>"$OUT/log.txt" 2>&1 || log "figures not drawn (needs matplotlib)"
log "load average at the end: $(cat /proc/loadavg 2>/dev/null || echo n/a)"
log "done: $OUT/report.md"
