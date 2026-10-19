#!/usr/bin/env bash
# Parameter studies on the emulated machines (known-issues B6, B7) and two checks of the emulation
# itself (clock skew, three client machines). Results: results/study/<name>/runs.csv
#   tools/study.sh [weights|bidwindow|suspect|reliability|skew|clients|bucket|election|transfer|lossy|growth|coldstart ...]   (default: all)
# Environment: RUNS (default 8), STUDY_OUT (default results/study), WEIGHT_SETS (names, default all)
. /root/env6.sh
export CLIENT_CORES=6
OUT=${STUDY_OUT:-results/study}
RUNS=${RUNS:-8}
ONLY=${*:-all}
mkdir -p $OUT
exec >>$OUT/study.log 2>&1
ctl() { target/release/rm-ctl --nodes $NODES "$@"; }
load() { scripts/sim6.sh run u1 target/release/rm-load --nodes $NODES "$@"; }
fresh() { scripts/sim6.sh clean; scripts/sim6.sh start "$@"; sleep 3; }
suspects() { cat data-sim/node*/events.jsonl 2>/dev/null | grep -c '"ev":"suspect"' || true; }
want() { [[ "$ONLY" == all || " $ONLY " == *" $1 "* ]]; }
echo "== study start $(date) only=$ONLY runs=$RUNS load=$(cut -d' ' -f1-3 /proc/loadavg)"

# A silent worker (not the coordinator) for 8 s, 16 users: the scenario for bid window, suspicion and rejoin.
silent_worker() { # label out run
  local before; before=$(suspects)
  load run --policy metric --effort 300 --users 16 --duration 24 --warmup 2 --silence-at 3 --silence-node worker --silence-ms 8000 \
    --seed "$3" --run "$3" --label "$1" --out "$2/${1}_r$3"
  echo "$1,$3,$(( $(suspects) - before ))" >>"$2/suspects.csv"
  sleep 3
}

if want weights; then
  for w in "default:400,150,50,250,50,100" "queue-only:1000,0,0,0,0,0" "service-heavy:250,100,50,500,50,50" "equal:167,167,167,167,166,166" "first-version:350,250,50,200,50,100" "no-queue:0,300,100,400,100,100"; do
    name=${w%%:*}
    # WEIGHT_SETS="default service-heavy" restricts the study to those sets.
    [[ -z "${WEIGHT_SETS:-}" || " $WEIGHT_SETS " == *" $name "* ]] || continue
    fresh; ctl config --weights "${w#*:}" >/dev/null
    for run in $(seq 1 $RUNS); do
      load run --policy metric --effort 300 --users 16 --duration 20 --warmup 2 --slow-at 0 --slow-node 3 --slow-delay-ms 60 --slow-ms 25000 \
        --seed "$run" --run "$run" --label "$name" --out "$OUT/weights/${name}_r$run"
      sleep 4
    done
    # The same weights on a healthy cluster: do they cost throughput when nothing is wrong?
    for run in 1 2 3; do
      load run --policy metric --effort 300 --users 16 --requests 6000 --warmup 2 --seed "$run" --run "$run" --label "$name" --out "$OUT/weights-healthy/${name}_r$run"
    done
  done
fi

if want bidwindow; then
  for bw in 5 20 50 100; do
    fresh --bid-window $bw
    for run in $(seq 1 $RUNS); do silent_worker "bw$bw" $OUT/bidwindow $run; done
  done
fi

if want suspect; then
  for sm in 150 400 1000 2000; do
    fresh --suspect-ms $sm
    for run in $(seq 1 $RUNS); do silent_worker "suspect$sm" $OUT/suspect $run; done
  done
fi

if want reliability; then
  for w in "default:400,150,50,250,50,100" "no-reliability:450,150,50,300,50,0" "double-reliability:350,150,50,200,50,200"; do
    name=${w%%:*}; fresh; ctl config --weights "${w#*:}" >/dev/null
    for run in $(seq 1 $RUNS); do silent_worker "$name" $OUT/reliability $run; done
  done
fi

if want skew; then
  for s in "none 0 0" "skew2s +2 -2" "skew6s +6 -6"; do
    set -- $s; name=$1
    if [[ $name == none ]]; then unset SKEW_c1 SKEW_c3; else export SKEW_c1=$2 SKEW_c3=$3; fi
    fresh
    for run in $(seq 1 $RUNS); do
      ms=$(( 2000 + (run * 7919 + 16 * 104729) % 18001 ))
      load run --policy metric --effort 300 --users 16 --duration $(( ms / 1000 + 12 )) --warmup 2 --silence-at 4 --silence-node leader --silence-ms $ms \
        --seed "$run" --run "$run" --label "$name" --out "$OUT/skew/${name}_r$run"
      sleep 3
    done
  done
  unset SKEW_c1 SKEW_c3
fi

if want clients; then
  # One client machine with 6 cores against three client machines with 2 cores each, same total users.
  for run in 1 2 3 4 5; do
    export CLIENT_CORES=6; fresh
    load run --policy metric --effort 300 --users 63 --duration 20 --warmup 2 --seed "$run" --run "$run" --label one-client --out "$OUT/clients/one_r$run"
    export CLIENT_CORES=2; fresh
    load seed --resources 4000 >/dev/null 2>&1 || true
    for u in 1 2 3; do
      scripts/sim6.sh run u$u target/release/rm-load --nodes $NODES run --policy metric --effort 300 --users 21 --duration 20 --warmup 2 \
        --seed "$((run * 10 + u))" --run "$run" --label three-clients-u$u --out "$OUT/clients/three_r${run}_u$u" &
    done
    wait
  done
  export CLIENT_CORES=6
fi
if want bucket; then
  # Bucket width of the tie rule (survey Equation 2), as a fraction of the cost range. Narrow buckets
  # follow the cost closely; one bucket for the whole range leaves the choice to the nonce alone.
  for b in 0.01 0.05 0.2 1.0; do
    fresh; ctl config --bucket $b >/dev/null
    for run in $(seq 1 $RUNS); do
      load run --policy metric --effort 300 --users 16 --duration 20 --warmup 2 --slow-at 0 --slow-node 3 --slow-delay-ms 60 --slow-ms 25000 \
        --seed "$run" --run "$run" --label "bucket$b" --out "$OUT/bucket/b${b}_r$run"
      sleep 4
    done
    for run in 1 2 3; do
      load run --policy metric --effort 300 --users 16 --requests 6000 --warmup 2 --seed "$run" --run "$run" --label "bucket$b" --out "$OUT/bucket-healthy/b${b}_r$run"
    done
  done
fi

if want election; then
  # Election timeout range, with the heartbeat at a third of the minimum. The coordinator is silent for 8 s.
  # ELECTION_SETS="100 200 33;75 150 25" replaces the list: min, max and heartbeat per set, ";" between sets.
  sets=("50 100 15" "150 300 50" "500 1000 150")
  [[ -n "${ELECTION_SETS:-}" ]] && IFS=";" read -ra sets <<<"$ELECTION_SETS"
  for t in "${sets[@]}"; do
    set -- $t
    fresh --election-min $1 --election-max $2 --heartbeat $3
    for run in $(seq 1 $RUNS); do
      load run --policy metric --effort 300 --users 16 --duration 20 --warmup 2 --silence-at 4 --silence-node leader --silence-ms 8000 \
        --seed "$run" --run "$run" --label "election$1-$2" --out "$OUT/election/e$1_r$run"
      sleep 3
    done
  done
fi

if want transfer; then
  # A planned change of coordinator (leadership transfer) against a failed one, same load.
  fresh
  for run in $(seq 1 $RUNS); do
    load run --policy metric --effort 300 --users 16 --duration 12 --warmup 2 --transfer-at 4 \
      --seed "$run" --run "$run" --label transfer --out "$OUT/transfer/transfer_r$run"
    load run --policy metric --effort 300 --users 16 --duration 20 --warmup 2 --silence-at 4 --silence-node leader --silence-ms 8000 \
      --seed "$run" --run "$run" --label failure --out "$OUT/transfer/failure_r$run"
    sleep 3
  done
fi
if want lossy; then
  # Lossy links on the running system: every node drops this share of its peer messages and sends
  # the same share twice (rm-ctl chaos). The links are TCP, so loss on the wire would only be delay.
  for pct in 0 1 5 10; do
    fresh
    for run in $(seq 1 $RUNS); do
      load run --policy metric --effort 300 --users 16 --requests 6000 --warmup 2 --chaos-drop $pct --chaos-dup $pct \
        --seed "$run" --run "$run" --label "loss$pct" --out "$OUT/lossy/l${pct}_r$run"
    done
  done
fi

if want growth; then
  # One long run, sampled every second: how the log, the retained request records and the nodes'
  # memory grow with the number of requests, and what the coordinator's CPU does meanwhile.
  fresh
  load run --policy metric --effort 300 --users 32 --duration ${GROWTH_S:-600} --warmup 2 --sample-ms 1000 \
    --seed 1 --run 1 --label growth --out "$OUT/growth/r1"
fi

if want coldstart; then
  # All three peers start at the same moment, so all three time out close together: how often the
  # first vote is split, how many terms it takes, and how long until there is a coordinator.
  mkdir -p $OUT/coldstart
  for run in $(seq 1 ${COLD_RUNS:-30}); do
    scripts/sim6.sh clean; scripts/sim6.sh start >/dev/null; sleep 3
    cat data-sim/node*/events.jsonl | grep -E '"ev":"(start|election_started|became_leader)"' >$OUT/coldstart/r$run.jsonl || true
  done
fi
echo "== study done $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
scripts/sim6.sh clean
