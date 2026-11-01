#!/usr/bin/env bash
# The directory's measurements (design log D83), quick mode, on one machine:
#   1. discovery query time at 100, 1,000 and 5,000 clients;
#   2. convergence: from a client's update until all three copies hold it, without and with loss;
#   3. recovery: a copy silenced for 20 s, until it matches its peers again;
#   4. heartbeat cost: messages, bytes and CPU per server, at 0 to 5,000 clients;
#   5. a user client claiming a free resource directly;
#   6. incident service before and after: the shared-log build without the directory, this build
#      in cloud mode, and this build in directory mode, alternating, at 16 and 64 users.
#
#   bash tools/dir_measure.sh [all|dir|service]
#
# Environment: OUT (default results/dir-quick), RUNS (5), REQ (3000 requests per service run),
# BASE_BIN (a directory with rm-node and rm-load of the build to compare with; skipped if unset),
# RM_BASE_PORT (7101), RM_DATA (data-dirmeasure). Only the nodes this script starts are stopped.
set -euo pipefail
cd "$(dirname "$0")/.."

WHAT=${1:-all}
OUT=${OUT:-results/dir-quick}
RUNS=${RUNS:-5}
REQ=${REQ:-3000}
export RM_BASE_PORT=${RM_BASE_PORT:-7101}
export RM_DATA=${RM_DATA:-data-dirmeasure}
NODES="127.0.0.1:$RM_BASE_PORT,127.0.0.1:$((RM_BASE_PORT + 1)),127.0.0.1:$((RM_BASE_PORT + 2))"
mkdir -p "$OUT"
cargo build --release >/dev/null

{ date; uname -sr; echo "cores: $(getconf _NPROCESSORS_ONLN)"; uptime; git rev-parse --short HEAD; echo "RUNS=$RUNS REQ=$REQ BASE_BIN=${BASE_BIN:-}"; } >>"$OUT/environment.txt"

start() { # binary directory, then rm-node options
  local bin=$1; shift
  RM_BIN=$bin bash scripts/cluster.sh clean
  RM_BIN=$bin bash scripts/cluster.sh start "$@" >/dev/null
  sleep 2
}
stop() { bash scripts/cluster.sh clean; }
trap stop EXIT

if [[ $WHAT == all || $WHAT == dir ]]; then
  start target/release --resources directory
  PIDS=$(cat "$RM_DATA"/node1/pid),$(cat "$RM_DATA"/node2/pid),$(cat "$RM_DATA"/node3/pid)
  B="target/release/rm-dirbench --nodes $NODES --runs $RUNS --out $OUT/raw"
  echo "== query";    $B query --clients 100,1000,5000 --queries 200 | tee "$OUT/query.md"
  echo "== converge"; $B converge --clients 1000 --updates 40 --loss 0,20 | tee "$OUT/converge.md"
  echo "== recover";  $B recover --clients 1000 --node 2 --silence-ms 20000 | tee "$OUT/recover.md"
  echo "== overhead"; $B overhead --clients 0,100,1000,5000 --seconds 20 --runs 3 --pids "$PIDS" | tee "$OUT/overhead.md"
  echo "== claim";    $B claim --clients 1000 --claims 200 | tee "$OUT/claim.md"
  stop
fi

if [[ $WHAT == all || $WHAT == service ]]; then
  echo "== service before and after (runs alternate between the builds and modes)"
  for run in $(seq 1 "$RUNS"); do
    for users in 16 64; do
      for config in base cloud directory; do
        case $config in
          base) [[ -n ${BASE_BIN:-} ]] || continue; bin=$BASE_BIN; node_opts=(); load_opts=() ;;
          cloud) bin=target/release; node_opts=(--resources cloud); load_opts=() ;;
          directory) bin=target/release; node_opts=(--resources directory); load_opts=(--resource-clients 4000) ;;
        esac
        start "$bin" "${node_opts[@]+"${node_opts[@]}"}"
        "$bin/rm-load" --nodes "$NODES" run --users "$users" --requests "$REQ" --warmup 2 --seed "$run" --run "$run" \
          --label "$config" --out "$OUT/service/$config/u${users}_r$run" "${load_opts[@]+"${load_opts[@]}"}" | tee -a "$OUT/service.log"
        stop
      done
    done
  done
  for config in base cloud directory; do
    [[ -f $OUT/service/$config/runs.csv ]] && target/release/rm-load aggregate --in "$OUT/service/$config/runs.csv"
  done
fi
echo "done: $OUT"
