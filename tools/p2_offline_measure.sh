#!/usr/bin/env bash
# phase 2 offline-client measurements (design log d126): how long reconciliation takes against how
# long the peers were offline, and how many held updates were kept, delivered and dropped.
#
#   tools/p2_offline_measure.sh [OUT]
#       three nodes inside the benchmark process: one machine, for a first look.
#   NODES=a:7001,b:7001,c:7001 LISTEN=<this pc's address>:0 tools/p2_offline_measure.sh [OUT]
#       the lab pcs: run on a client pc while the three nodes run in directory mode
#       (scripts/ssh-cluster.sh start --resources directory).
#
# default OUT: results/p2-offline/<date-time>. raw csv in OUT/raw (peers.csv one row per peer and
# run, runs.csv one row per run), the table in OUT/summary.txt.
#
# environment: RUNS (5), PEERS (20), ZONES (4), RATE (incidents a second, 10),
# OFFLINE (ms, 1000,5000,10000,20000,40000), HEARTBEAT_MS (2000).
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${1:-results/p2-offline/$(date +%Y%m%d-%H%M%S)}
RUNS=${RUNS:-5}
PEERS=${PEERS:-20}
ZONES=${ZONES:-4}
RATE=${RATE:-10}
OFFLINE=${OFFLINE:-1000,5000,10000,20000,40000}
HEARTBEAT_MS=${HEARTBEAT_MS:-2000}
mkdir -p "$OUT"
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
cargo build --release --bin rm-offbench 2>&1 | tail -1
log "load average: $(cat /proc/loadavg 2>/dev/null || echo unknown)"
# the commit, and whether the tree had uncommitted changes to the code (as p2_dir_measure.sh does)
log "git: $(git describe --always --dirty) sources $(git diff HEAD -- src Cargo.toml Cargo.lock | sha256sum | cut -c1-12)"
if [[ -n ${NODES:-} ]]; then
  target=(--nodes "$NODES")
  log "nodes: $NODES"
else
  target=(--local)
  log "nodes: three in the benchmark process"
fi
log "offline $OFFLINE ms, $RUNS runs, $PEERS peers in $ZONES zones, $RATE incidents/s, heartbeat $HEARTBEAT_MS ms"
target/release/rm-offbench "${target[@]}" --offline-ms "$OFFLINE" --runs "$RUNS" --peers "$PEERS" --zones "$ZONES" \
  --rate "$RATE" --heartbeat-ms "$HEARTBEAT_MS" --listen "${LISTEN:-127.0.0.1:0}" --out "$OUT/raw" | tee "$OUT/summary.txt"
log "load average at the end: $(cat /proc/loadavg 2>/dev/null || echo unknown)"
log "done: $OUT"
