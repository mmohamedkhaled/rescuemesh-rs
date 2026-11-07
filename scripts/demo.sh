#!/usr/bin/env bash
# Phase 1 demonstration: the four required cloud scenarios, one after another,
# on a local three-node cluster. Each step prints what to look for.
#
#   scripts/demo.sh            run all scenarios
#   scripts/demo.sh 3          run only scenario 3 (cluster must already be up)
#   scripts/demo.sh 6          a short scale/stress sweep
#
# Afterwards, one figure per scenario: python3 scripts/plot_demo.py results/demo
#
# For the six-machine demo, start rm-node on each cloud machine yourself and set
#   NODES=host1:7001,host2:7001,host3:7001 scripts/demo.sh
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${RM_BIN:-target/release}
NODES=${NODES:-127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003}
OUT=${OUT:-results/demo}
USERS=${USERS:-12}
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
CLUSTER=${CLUSTER:-scripts/cluster.sh}
LOAD_PREFIX=${LOAD_PREFIX:-}
DATA=${RM_DATA:-data}
load() { $LOAD_PREFIX "$BIN/rm-load" --nodes "$NODES" "$@"; }
say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
only=${1:-all}
want() { [[ "$only" == all || "$only" == "$1" ]]; }

if [[ "$only" == all && ( "$NODES" == 127.0.0.1:* || -n "${MANAGED:-}" ) ]]; then
  cargo build --release
  $CLUSTER clean
  $CLUSTER start
  sleep 2
fi
mkdir -p "$OUT"

if want 1; then
  say "1. Normal operation: different peers are elected as load changes"
  ctl status
  # The load changes in steps: 4, then 24, then 64, then 8 users.
  load run --policy metric --ramp 0:4,8:24,16:64,24:8 --duration 32 --label normal --out "$OUT/normal" --sample-ms 200
  echo "Look at 'shares': each peer won part of the elections. Per-second winners (node1,node2,node3):"
  cut -d, -f1,2,5,6,7 "$OUT/normal/timeline.csv" | column -s, -t
  ctl status
  ctl check
fi

if want 2; then
  say "2. Load imbalance: node 3 becomes slow 3 s into the run"
  load run --policy metric --users "$USERS" --duration 15 --label imbalance --out "$OUT/imbalance" \
    --slow-at 3 --slow-node 3 --slow-delay-ms 60 --slow-ms 12000 --sample-ms 200
  echo "Per-second completions by worker (node1,node2,node3):"
  cut -d, -f1,2,5,6,7 "$OUT/imbalance/timeline.csv" | column -s, -t
  echo "Node 3's share drops after second 3: its bids carry its longer queue and service time."
  sleep 3
fi

if want 3; then
  say "3. Server failure: the busiest worker goes silent for 8 s under load (there is no coordinator)"
  ctl status
  load run --policy metric --users "$USERS" --duration 20 --label failure --out "$OUT/failure" \
    --silence-at 5 --silence-node worker --silence-ms 8000 --sample-ms 100
  echo "Per-second completions by worker (node1,node2,node3) and retried requests:"
  cut -d, -f1,2,4,5,6,7,8 "$OUT/failure/timeline.csv" | column -s, -t
  echo "No request failed; the silent node's column is zero while it is away."
  echo "Nothing had to be elected: the other two peers kept choosing slots of the shared log."
fi

if want 4; then
  say "4. Server recovery: node 2 returns not ready, then ready, then eligible"
  # Some load while node 2 is away, so it has slots to catch up on.
  load run --policy metric --users "$USERS" --duration 8 --label recovery --out "$OUT/recovery" >/dev/null &
  loadpid=$!
  sleep 3
  ctl silence --node 2 --ms 4000
  echo "Node 2's state and who node 1 counts as eligible, printed when either changes (sampled every"
  echo "50 ms; catching up after a 4 s silence usually takes only milliseconds, so 'syncing' may not show):"
  last=""
  for _ in $(seq 1 140); do
    now=$(ctl status | awk '$1 == 2 { s = $5 } $1 == 1 { match($0, /\[[^]]*\]/); e = substr($0, RSTART, RLENGTH) } END { print "node 2 " s ", node 1 sees eligible " e }')
    [[ "$now" != "$last" ]] && echo "  +$(date +%S.%N | cut -c1-6) s  $now"
    last=$now
    sleep 0.05
  done
  wait "$loadpid" || true
  ctl status
  ctl check
  echo "Recovery events from the node logs:"
  grep -h -E '"ev":"(silent_start|silent_end|recovered|eligible|ineligible|suspect)"' $DATA/node*/events.jsonl 2>/dev/null | tail -12 || true
fi

if want 5; then
  say "5. Peers agree on a fault victim (automatic fault injection)"
  ctl fault --ms 5000
  sleep 1
  ctl status
  echo "One node shows SILENT: a peer nominated it and the shared log chose that decision."
  sleep 6
  ctl status
  ctl check
fi

if want 6; then
  say "6. Scale/stress: throughput and latency as users grow"
  for users in ${STRESS_USERS:-4 16 64 256}; do
    for run in 1 2 3; do
      load run --policy metric --users "$users" --duration 8 --warmup 2 --seed "$run" --run "$run" \
        --label metric --out "$OUT/scale/u${users}_r${run}"
    done
  done
  "$BIN/rm-load" aggregate --in "$OUT/scale/runs.csv"
  echo "Means and 95% intervals per load level are in $OUT/scale/aggregate.csv."
fi

echo
echo "Figures for every scenario: python3 scripts/plot_demo.py $OUT"
