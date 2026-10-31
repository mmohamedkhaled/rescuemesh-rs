#!/usr/bin/env bash
# Raft (tag raft-final) against the shared log: same machine, same harness, same settings.
#
#   tools/compare.sh RAFT_CHECKOUT [OUT]      run on Linux, from the shared-log checkout
#   python3 tools/compare_summ.py OUT         tables for docs/raft-vs-shared-log.md
#
# RAFT_CHECKOUT is a checkout of the tag raft-final (git worktree add ../rescuemesh-raft raft-final).
# Both builds are driven by this checkout's scripts/experiments.sh with RM_BIN pointing at their
# binaries, and the experiments alternate between the builds so that a change in the machine's
# load affects both alike. Quick mode: RUNS (default 5) runs per configuration.
set -euo pipefail
cd "$(dirname "$0")/.."
RAFT=${1:?usage: tools/compare.sh RAFT_CHECKOUT [OUT]}
OUT=${2:-results/compare}
EXPERIMENTS=${EXPERIMENTS:-scale imbalance cpuload failure recovery periodic}
export RUNS=${RUNS:-5} REQ=${REQ:-1000} USERS_LIST=${USERS_LIST:-"1 8 32 64"} FAIL_USERS=${FAIL_USERS:-16}
export PERIODIC_USERS=${PERIODIC_USERS:-16} POLICIES=${POLICIES:-metric} FAIL_MS=${FAIL_MS:-8000}

cargo build --release
(cd "$RAFT" && cargo build --release)
mkdir -p "$OUT"
{
  date; uname -sr; echo "cores: $(nproc)"; uptime
  # A copy made with rsync has no .git; name the builds then.
  echo "shared log: $(git rev-parse --short HEAD 2>/dev/null || echo 'branch shared-log (copy without .git)')"
  echo "raft: $(git -C "$RAFT" rev-parse --short HEAD 2>/dev/null || echo 'tag raft-final (copy without .git)')"
} >>"$OUT/environment.txt"

for exp in $EXPERIMENTS; do
  for build in shared raft; do
    if [[ $build == raft ]]; then
      # Raft's worst case is losing the coordinator; its busiest worker is the like-for-like case.
      bin="$RAFT/target/release" victims="worker leader"
    else
      bin=target/release victims="worker any"
    fi
    echo "== $exp / $build $(date +%T) load $(cut -d' ' -f1-3 /proc/loadavg)"
    RM_BIN="$bin" SILENCE_NODES="$victims" OUT="$OUT/$build" scripts/experiments.sh quick "$exp" >"$OUT/$build-$exp.log" 2>&1 || echo "   FAILED, see $OUT/$build-$exp.log"
    grep -c "RUN FAILED" "$OUT/$build-$exp.log" || true
  done
done
echo "== done $(date +%T); summary: python3 tools/compare_summ.py $OUT"
