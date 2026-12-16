#!/usr/bin/env bash
# The six demonstration scenarios in directory mode, where the worker is chosen without the shared
# log (design log D84-D92): the cheapest bidder plans at once, sends its plan to the client, and the
# client's middleware takes the first plan that arrives. Each step prints what to look for.
#
#   scripts/demo-direct.sh            run all six on a local three-node cluster
#   scripts/demo-direct.sh 5          run only scenario 5 (the cluster must already be up)
#
# For the six-machine demo, start rm-node on each cloud machine with --resources directory and set
#   NODES=host1:7001,host2:7001,host3:7001 CLAIMS_ADVERTISE=<this machine>:7400 scripts/demo-direct.sh
#
# Environment: RM_BIN (default target/release; set it to skip the build), NODES, OUT (results/demo-direct),
# USERS (12), RESOURCE_CLIENTS (2000), RM_DATA (data), RM_BASE_PORT (7001), RECORD (background).
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${RM_BIN:-target/release}
BASE=${RM_BASE_PORT:-7001}
NODES=${NODES:-127.0.0.1:$BASE,127.0.0.1:$((BASE + 1)),127.0.0.1:$((BASE + 2))}
OUT=${OUT:-results/demo-direct}
USERS=${USERS:-12}
RC=${RESOURCE_CLIENTS:-2000}
DATA=${RM_DATA:-data}
CLAIMS=()
[[ -n "${CLAIMS_LISTEN:-}" ]] && CLAIMS+=(--claims-listen "$CLAIMS_LISTEN")
[[ -n "${CLAIMS_ADVERTISE:-}" ]] && CLAIMS+=(--claims-advertise "$CLAIMS_ADVERTISE")
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
load() { "$BIN/rm-load" --nodes "$NODES" run --resource-clients "$RC" "${CLAIMS[@]+"${CLAIMS[@]}"}" "$@"; }
say() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
only=${1:-all}
want() { [[ "$only" == all || "$only" == "$1" ]]; }

if [[ "$only" == all && "$NODES" == 127.0.0.1:* ]]; then
  [[ -n "${RM_BIN:-}" ]] || cargo build --release
  RM_BIN=$BIN bash scripts/cluster.sh clean
  RM_BIN=$BIN bash scripts/cluster.sh start --resources directory --record "${RECORD:-background}"
  sleep 3
fi
mkdir -p "$OUT"

if want 1; then
  say "1. Normal operation: the cheapest server plans at once; the client takes the first plan"
  ctl status
  load --users "$USERS" --duration 10 --label normal --out "$OUT/normal"
  echo "Look at 'shares': each server planned about a third. 'direct:' shows the client took one plan per"
  echo "request (not taken: later plans it refused). Nothing waited for the shared log:"
  ctl direct
  ctl check
  say "1b. The load conditions change: 4, 24, 64, 8 users, while server 1, then 2, then 3 is slow for 4 s"
  load --ramp 0:4,5:24,10:64,15:8 --users 64 --duration 18 --label changing --out "$OUT/changing" \
    --slow-plan 2:1:60:4000,7:2:60:4000,12:3:60:4000 | tail -n 3
  echo "Per-second completions by worker (node1,node2,node3). The servers' shares follow their load:"
  cut -d, -f1,2,5,6,7 "$OUT/changing/timeline.csv" | column -s, -t
  echo "Server 1 has almost no completions in seconds 2-5, server 2 in 7-10, server 3 in 12-15, and each is"
  echo "elected again once it is fast: no server is named by anyone, each request elects the cheapest bidder."
fi

if want 2; then
  say "2. Load imbalance: node 3 becomes slow 3 s into the run"
  load --users "$USERS" --duration 15 --label imbalance --out "$OUT/imbalance" \
    --slow-at 3 --slow-node 3 --slow-delay-ms 60 --slow-ms 12000
  echo "Per-second completions by worker (node1,node2,node3):"
  cut -d, -f1,2,5,6,7 "$OUT/imbalance/timeline.csv" | column -s, -t
  echo "Node 3's share drops after second 3: its bids carry its longer queue and service time."
  sleep 3
fi

if want 3; then
  say "3. Server failure: the busiest worker goes silent for 8 s under load"
  load --users "$USERS" --duration 20 --label failure --out "$OUT/failure" \
    --silence-at 5 --silence-node worker --silence-ms 8000 --sample-ms 500
  echo "Per-second completions by worker (node1,node2,node3) and retried requests:"
  cut -d, -f1,2,4,5,6,7,8 "$OUT/failure/timeline.csv" | column -s, -t
  echo "No request failed. Each of the other two suspected the silent server on its own (no agreement"
  echo "step) and bid its open requests again without it ('rebids on suspicion' above)."
  sleep 9
  ctl direct
fi

if want 4; then
  say "4. Server recovery: node 2 returns, catches up from the log, and is a candidate again once ready"
  load --users "$USERS" --duration 9 --label recovery --out "$OUT/recovery" >/dev/null &
  loadpid=$!
  sleep 3
  ctl silence --node 2 --ms 4000
  echo "Node 2's state, and the servers node 1 counts as candidates, printed when either changes:"
  last=""
  for _ in $(seq 1 140); do
    now=$(ctl direct | awk '$1 == 1 { w = $2; s = $3 } END { print "node 1 counts " w ", suspects " s }')
    st=$(ctl status | awk '$1 == 2 { print $5 }')
    line="node 2 $st, $now"
    [[ "$line" != "$last" ]] && echo "  +$(date +%S.%N | cut -c1-6) s  $line"
    last=$line
    sleep 0.05
  done
  wait "$loadpid" || true
  ctl direct
  echo "The log is identical on all three, and so are their records of which plan each client took:"
  ctl check
  echo "Node 2's directory copy took in a peer's table on return and matches again:"
  ctl dir check
  echo "Recovery events from the node logs:"
  grep -h -E '"ev":"(silent_start|silent_end|recovered|suspect|unsuspect|dir_restored)"' "$DATA"/node*/events.jsonl 2>/dev/null | tail -12 | grep . || echo "  (the nodes' logs are on the cloud machines: scripts/ssh-cluster.sh collect)"
fi

if want 5; then
  say "5. Peer discovery: many simulated clients register; queries by zone and capability on every server"
  load --users 8 --duration 12 --label discovery --out "$OUT/discovery" >/dev/null &
  loadpid=$!
  for _ in $(seq 1 60); do
    rows=$(ctl dir status | awk '$1 == 1 { print $3 }')
    [[ "${rows:-0}" -ge "$RC" ]] && break
    sleep 0.2
  done
  ctl dir status
  echo "Who is in zone 7, asked of each server's own copy:"
  ctl dir query --zone 7 --limit 5
  echo "Every pump, and the medics in zone 7:"
  ctl dir query --kind pump --limit 0
  ctl dir query --kind medic --zone 7 --limit 5
  echo "The three copies hold the same rows:"
  ctl dir check
  wait "$loadpid" || true
fi

if want 6; then
  say "6. Scale and stress: 64 and 128 simulated users"
  for u in 64 128; do
    load --users "$u" --duration 10 --label "stress-$u" --out "$OUT/stress-$u"
  done
  echo "Throughput and p99 rise and level off; no request fails. Consistency afterwards:"
  ctl check
  ctl dir check
fi
