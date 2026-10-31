#!/usr/bin/env bash
# Phase 1 experiments. Each experiment writes raw per-request data, a summary
# per run, and one line per run into <out>/<experiment>/runs.csv.
#
#   scripts/experiments.sh quick            a few minutes; checks that everything works
#   scripts/experiments.sh full             the report configuration (30 runs x ~10,000 requests)
#   scripts/experiments.sh full scale       run only one experiment
#
# RUNS, REQ, USERS_LIST and FAIL_USERS override the mode defaults, e.g. RUNS=10 for the slow experiments.
# POLICIES (default "metric random static") limits scale/imbalance/cpuload; FAIL_MS fixes the failure length.
# The environment (load average, kernel, cores) is written to <out>/environment.txt.
#
# Experiments:
#   scale      throughput and latency against number of users, for each policy
#   imbalance  one slow peer: does each policy move work away from it?
#   cpuload    one peer under real CPU load (busy threads on its cores) instead of an added delay
#   failure    one peer silent for a random time up to 20 s, under three loads; the peer is the
#              busiest worker and a random one (SILENCE_NODES, default "worker any")
#   recovery   the busiest worker silent for 10 s under load, then catching up (RECOVERY_MS)
#   periodic   the peers themselves agree on a victim every 30 s (silent up to 20 s)
#   durability fsync on against fsync off
# (The Raft build, tag raft-final, also has `prevote`; the shared log has no elections.)
#
# Afterwards: python3 scripts/plot.py <out>
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=${1:-quick}
ONLY=${2:-all}
BIN=${RM_BIN:-target/release}
NODES=${NODES:-127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003}
# CLUSTER starts and stops the nodes (scripts/cluster.sh, or scripts/sim6.sh for the emulated six machines).
# LOAD_PREFIX runs the load generator on a client machine, e.g. "scripts/sim6.sh run u1".
CLUSTER=${CLUSTER:-scripts/cluster.sh}
LOAD_PREFIX=${LOAD_PREFIX:-}
DATA=${RM_DATA:-data}
LOCAL=1; [[ "$NODES" == 127.0.0.1:* || -n "${MANAGED:-}" ]] || LOCAL=0

if [[ "$MODE" == full ]]; then
  OUT=${OUT:-results/full}; RUNS=${RUNS:-30}; REQ=${REQ:-10000}
  USERS_LIST=${USERS_LIST:-"1 4 8 16 32 64 128"}; FAIL_USERS=${FAIL_USERS:-"8 32 64"}; PERIODIC_USERS=${PERIODIC_USERS:-"16 64"}
else
  OUT=${OUT:-results/quick}; RUNS=${RUNS:-3}; REQ=${REQ:-1500}
  USERS_LIST=${USERS_LIST:-"4 16 48"}; FAIL_USERS=${FAIL_USERS:-"16"}; PERIODIC_USERS=${PERIODIC_USERS:-"16"}
fi
EFFORT=${EFFORT:-300}

ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
# One failed run must not end a campaign that takes hours; it is reported and the next run starts.
load() { $LOAD_PREFIX "$BIN/rm-load" --nodes "$NODES" "$@" || echo "RUN FAILED: $*"; }
want() { [[ "$ONLY" == all || "$ONLY" == "$1" ]]; }

# Start from an empty cluster so every experiment sees the same initial state.
fresh() {
  if [[ $LOCAL == 1 ]]; then
    $CLUSTER clean
    $CLUSTER start "$@"
    sleep 2
  fi
}

# With RM_BIN pointing at another build (for example the Raft worktree), use it as it is.
[[ -n "${RM_BIN:-}" ]] || cargo build --release
mkdir -p "$OUT"
{ date; uname -sr; echo "cores: $(nproc)"; uptime; echo "RUNS=$RUNS REQ=$REQ USERS_LIST=$USERS_LIST FAIL_USERS=$FAIL_USERS EFFORT=$EFFORT only=$ONLY"; } >>"$OUT/environment.txt"

if want scale; then
  fresh
  for policy in ${POLICIES:-metric random static}; do
    for users in $USERS_LIST; do
      for run in $(seq 1 $RUNS); do
        load run --policy "$policy" --effort "$EFFORT" --users "$users" --requests "$REQ" --warmup 2 \
          --seed "$run" --run "$run" --label "$policy" --out "$OUT/scale/${policy}_u${users}_r${run}"
      done
    done
  done
fi

if want imbalance; then
  fresh
  for policy in ${POLICIES:-metric random static}; do
    for run in $(seq 1 $RUNS); do
      # Node 3 is the slow one because the static policy always elects it.
      load run --policy "$policy" --effort "$EFFORT" --users 16 --duration 20 --warmup 2 \
        --slow-at 0 --slow-node 3 --slow-delay-ms 60 --slow-ms 25000 \
        --seed "$run" --run "$run" --label "$policy" --out "$OUT/imbalance/${policy}_r${run}"
      sleep 4
    done
  done
fi

# Real CPU load: four busy threads on node 3. On the emulated machines each node has four cores of
# its own, so they compete with its planner; on one shared host this would load every node alike.
if want cpuload; then
  fresh
  for policy in ${POLICIES:-metric random static}; do
    for run in $(seq 1 $RUNS); do
      load run --policy "$policy" --effort "$EFFORT" --users 16 --duration 20 --warmup 2         --burn-at 0 --burn-node 3 --burn-threads 4 --burn-ms 25000         --seed "$run" --run "$run" --label "$policy" --out "$OUT/cpuload/${policy}_r${run}"
      sleep 6
    done
  done
fi

if want failure; then
  fresh
  for victim in ${SILENCE_NODES:-worker any}; do
    for users in $FAIL_USERS; do
      for run in $(seq 1 $RUNS); do
        # A random silence of 2..20 s, reproducible from the run number.
        ms=${FAIL_MS:-$(( 2000 + (run * 7919 + users * 104729) % 18001 ))}
        load run --policy metric --effort "$EFFORT" --users "$users" --duration $(( ms / 1000 + 12 )) --warmup 2 \
          --silence-at 4 --silence-node "$victim" --silence-ms "$ms" \
          --seed "$run" --run "$run" --label "${victim}_u${users}" --out "$OUT/failure/${victim}_u${users}_r${run}"
        sleep 3
      done
    done
  done
fi

if want recovery; then
  # A fixed 10 s silence of the busiest worker: the time to catch up and the slots caught up.
  fresh
  for run in $(seq 1 $RUNS); do
    load run --policy metric --effort "$EFFORT" --users 16 --duration 24 --warmup 2 \
      --silence-at 4 --silence-node worker --silence-ms "${RECOVERY_MS:-10000}" \
      --seed "$run" --run "$run" --label "u16" --out "$OUT/recovery/u16_r${run}"
    sleep 3
  done
fi

if want periodic; then
  # The project's own failure model: the peers agree on a victim every 30 s, silent for a random
  # time up to 20 s. Nothing is injected from outside; each 60 s run sees about two failures.
  fresh
  load run --policy metric --effort "$EFFORT" --users 4 --duration 3 --warmup 1 --label setup --out "$OUT/periodic-setup/r0" >/dev/null
  ctl config --fault-period 30000 --fault-max 20000 >/dev/null
  for users in $PERIODIC_USERS; do
    for run in $(seq 1 $RUNS); do
      load run --users "$users" --duration 60 --warmup 2 --seed "$run" --run "$run" --label "u${users}" --out "$OUT/periodic/u${users}_r${run}"
    done
  done
  ctl config --fault-period 0 >/dev/null || true
fi

if want durability && [[ $LOCAL == 1 ]]; then
  for variant in "fsync" "no-fsync:--no-fsync"; do
    name=${variant%%:*}; flags=""; [[ "$variant" == *:* ]] && flags=${variant#*:}
    # shellcheck disable=SC2086
    fresh $flags
    for users in $USERS_LIST; do
      for run in $(seq 1 $RUNS); do
        load run --policy metric --effort "$EFFORT" --users "$users" --requests "$REQ" --warmup 2 \
          --seed "$run" --run "$run" --label "$name" --out "$OUT/durability/${name}_u${users}_r${run}"
      done
    done
  done
fi

[[ $LOCAL == 1 ]] && $CLUSTER stop || true
echo "results in $OUT; plot with: python3 scripts/plot.py $OUT"
