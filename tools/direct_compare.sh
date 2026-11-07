#!/usr/bin/env bash
# The log in the request path against recording in the background against no recording (design log
# D84-D94, docs/direct-bidding-measurements.md):
#
#   today  the tag log-in-path, directory mode: the winner proposes Assign and plans when it is
#          applied; the plan goes to the log (CompleteClaimed) and every server answers once applied
#   a      this build, rm-node --record background: nobody waits for the log, which records
#          Started and Taken in the background (option A)
#   off    this build, rm-node --record off: no Started, no Taken (the floor, close to option B)
#
#   tools/direct_compare.sh BASE_CHECKOUT [OUT]   run on Linux, from this checkout
#   python3 tools/direct_summ.py OUT              the tables
#
# BASE_CHECKOUT is a checkout of the tag log-in-path (git worktree add ../rescuemesh-log-in-path
# log-in-path). Each build runs with its own rm-node and rm-load (the client middleware is part of the
# build). Directory mode, the same planner effort and workload seed for all three; RUNS (5) runs per
# build and level; the builds alternate run by run, so that a change in the machine's load affects all
# three alike. Every run starts from a fresh cluster.
#
# Environment: RM_BIN (this build's binaries, default target/release), BASE_BIN (default
# BASE_CHECKOUT/target/release), RUNS (5), USERS_LIST ("1 8 32 64 128"), DURATION (10 s measured),
# WARMUP (2 s), RESOURCE_CLIENTS (2000), BUILDS ("today a off"), SKIP_BUILD (set: use the binaries as
# they are), RM_BASE_PORT (7401), RM_DATA (data-direct-compare). Only the nodes this script starts are
# stopped.
set -euo pipefail
cd "$(dirname "$0")/.."
BASE=${1:?usage: tools/direct_compare.sh BASE_CHECKOUT [OUT]}
OUT=${2:-results/direct-compare}
RUNS=${RUNS:-5}
USERS_LIST=${USERS_LIST:-"1 8 32 64 128"}
DURATION=${DURATION:-10}
WARMUP=${WARMUP:-2}
RC=${RESOURCE_CLIENTS:-2000}
BUILDS=${BUILDS:-"today a off"}
BIN=${RM_BIN:-target/release}
BASE_BIN=${BASE_BIN:-$BASE/target/release}
export RM_BASE_PORT=${RM_BASE_PORT:-7401}
export RM_DATA=${RM_DATA:-data-direct-compare}
NODES="127.0.0.1:$RM_BASE_PORT,127.0.0.1:$((RM_BASE_PORT + 1)),127.0.0.1:$((RM_BASE_PORT + 2))"

if [[ -z ${SKIP_BUILD:-} ]]; then
  cargo build --release
  (cd "$BASE" && cargo build --release)
fi
mkdir -p "$OUT"
{
  date
  uname -sr
  echo "cores: $(getconf _NPROCESSORS_ONLN)"
  grep -m1 'model name' /proc/cpuinfo || true
  uptime
  echo "this build: $(git rev-parse --short HEAD 2>/dev/null || echo unknown) $(git status --porcelain 2>/dev/null | grep -q . && echo '(with uncommitted changes)')"
  echo "base: $(git -C "$BASE" rev-parse --short HEAD 2>/dev/null || echo 'tag log-in-path (copy without .git)')"
  echo "RUNS=$RUNS USERS_LIST=$USERS_LIST DURATION=$DURATION WARMUP=$WARMUP RESOURCE_CLIENTS=$RC BUILDS=$BUILDS"
  echo "data on: $(df -h "$(dirname "$RM_DATA")" 2>/dev/null | tail -1 || true)"
} >>"$OUT/environment.txt"

stop() { RM_BIN=$BIN bash scripts/cluster.sh clean >/dev/null 2>&1 || true; }
trap stop EXIT

for run in $(seq 1 "$RUNS"); do
  for users in $USERS_LIST; do
    for build in $BUILDS; do
      case $build in
        today) bin=$BASE_BIN; opts=() ;;
        a) bin=$BIN; opts=(--record background) ;;
        off) bin=$BIN; opts=(--record off) ;;
        *) echo "unknown build $build"; exit 2 ;;
      esac
      dir="$OUT/$build/u$users/r$run"
      mkdir -p "$dir"
      stop
      RM_BIN=$bin bash scripts/cluster.sh start --resources directory "${opts[@]+"${opts[@]}"}" >/dev/null
      sleep 2
      echo "== run $run users $users $build $(date +%T) load $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$OUT/runs.log"
      if ! "$bin/rm-load" --nodes "$NODES" run --users "$users" --duration "$DURATION" --warmup "$WARMUP" --seed "$run" --run "$run" \
        --resource-clients "$RC" --sample-ms 200 --label "$build" --out "$dir" >>"$OUT/runs.log" 2>&1; then
        echo "   RUN FAILED (see $OUT/runs.log)" | tee -a "$OUT/runs.log"
      fi
      tail -3 "$OUT/runs.log" | grep -E 'req/s|direct:' || true
      # What the event loops said about themselves during the run.
      for n in 1 2 3; do
        f="$RM_DATA/node$n/events.jsonl"
        printf 'node%s slow_loop=%s backlog=%s slow_events=%s slow_fsync=%s\n' "$n" \
          "$(grep -c '"ev":"slow_loop"' "$f" 2>/dev/null || true)" "$(grep -c '"ev":"backlog"' "$f" 2>/dev/null || true)" \
          "$(grep -c '"ev":"slow_events"' "$f" 2>/dev/null || true)" "$(grep -c '"ev":"slow_fsync"' "$f" 2>/dev/null || true)"
      done >"$dir/events.txt" 2>/dev/null || true
    done
  done
done
stop
echo "== done $(date +%T); tables: python3 tools/direct_summ.py $OUT"
