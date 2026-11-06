#!/usr/bin/env bash
# Server outages of up to 20 s on the six lab PCs, in Direct mode (directory resources, bidding
# without the log). Run on -04 (10.7.57.215), from the checkout ~/rescuemesh-rs-src:
#
#   nohup bash scripts/outage-20s.sh >~/rm-outage-20s.log 2>&1 </dev/null &
#   tail -f ~/rm-outage-20s.log            # Ctrl+C stops watching, not the test
#
# Only Test B again (about 15 minutes), keeping the earlier files:
#   TESTS=B B_LABEL=B2 nohup bash scripts/outage-20s.sh >~/rm-outage-20s-b2.log 2>&1 </dev/null &
#
# Test A: the busiest server ignores all traffic for exactly 20 s, 15 s into an 80 s run, at 16, 64
#         and 128 users per client PC (48, 192, 384 in total), 3 repeats each.
# Test B: the project's own failure model: every 30 s the servers agree on a random victim that is
#         silent for 1-20 s, during a 240 s run, at the same three loads, once each.
# About 35 minutes. Each run starts a fresh cluster, as the earlier campaigns did, with their
# settings: 2 planner threads, effort 300, metric policy, 1,000 resource clients per client PC,
# 500 ms leases, snapshots every 2,000 entries.
#
# Everything lives in ~/rm-outage-20s on the six PCs; port 18401 (servers) and 18411-18413
# (resource claims) avoid 7001 and the campaign ports. The binaries are copied from the 8-hour
# campaign, so the results compare directly with the published Direct runs.
# To stop early: pkill -f outage-20s.sh; then scripts/ssh-cluster.sh stop (with the same exports).
cd "$(dirname "$0")/.."
. ./lab.env
set -uo pipefail

export REMOTE_DIR=rm-outage-20s RM_DATA=data
export NODES=10.7.57.146:18401,10.7.57.18:18401,10.7.57.72:18401
export NODE_FLAGS="--system-cpu --workers 2 --resources directory --snapshot-every 2000"
export CLOUD_HOSTS=10.7.57.146,10.7.57.18,10.7.57.72
export CLIENT_HOSTS=10.7.57.215,10.7.57.225,10.7.57.21
export SSH="${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}"
CLOUD=(10.7.57.146 10.7.57.18 10.7.57.72)
CLIENTS=(10.7.57.215 10.7.57.225 10.7.57.21)
W=$HOME/$REMOTE_DIR
CTL="$W/target/release/rm-ctl --nodes $NODES"
mkdir -p "$W/out" "$W/events"

on() { local h=$1; shift; $SSH "$h" "$@" </dev/null; }

echo "== 1. Nothing else may run on the six PCs, and our ports must be free"
busy=0
for h in "${CLOUD[@]}" "${CLIENTS[@]}"; do
  procs=$(on "$h" 'pgrep -af "rm-node|rm-load|rm-openloop|physical_" | grep -v pgrep' || true)
  ports=$(on "$h" 'ss -ltn | grep -E ":(18401|18411|18412|18413) "' || true)
  echo "$h: load average $(on "$h" 'cut -d" " -f1-3 /proc/loadavg')"
  [[ -n $procs ]] && { echo "  still running there:"; echo "$procs" | sed 's/^/    /'; busy=1; }
  [[ -n $ports ]] && { echo "  port in use: $ports"; busy=1; }
done
[[ $busy == 0 ]] || { echo "Stop: something else is running (above). Wait for it, or ask its owner."; exit 1; }

echo "== 2. The binaries of the 8-hour campaign into ~/$REMOTE_DIR on every PC"
for h in "${CLOUD[@]}" "${CLIENTS[@]}"; do
  on "$h" "for src in rescuemesh-rs-campaign-20261104-autonomous8h01 rescuemesh-rs-campaign-20261104-autonomous12h01; do
             [ -d \$src/direct/target/release ] || continue
             mkdir -p $REMOTE_DIR/target/release
             for b in rm-node rm-load rm-ctl; do [ -x \$src/direct/target/release/\$b ] && cp -p \$src/direct/target/release/\$b $REMOTE_DIR/target/release/; done
             echo \"\$(hostname): from \$src: \$(ls $REMOTE_DIR/target/release | tr '\n' ' ')\"; break
           done"
done
for h in "${CLOUD[@]}"; do on "$h" "test -x $REMOTE_DIR/target/release/rm-node" || { echo "Stop: no rm-node on $h"; exit 1; }; done
for h in "${CLIENTS[@]}"; do on "$h" "test -x $REMOTE_DIR/target/release/rm-load" || { echo "Stop: no rm-load on $h"; exit 1; }; done
[[ -x $W/target/release/rm-ctl ]] || { echo "Stop: no rm-ctl on this PC"; exit 1; }

ready() { # all three servers answer, are caught up and count each other as working
  $CTL json 2>/dev/null | python3 -c 'import json, sys; s = json.load(sys.stdin); sys.exit(0 if len(s) == 3 and all(n and n["ready"] and len(n["eligible"]) == 3 for n in s) else 1)'
}

fresh() { # fresh [more rm-ctl config flags]: a new, empty cluster with the campaign settings
  scripts/ssh-cluster.sh clean >/dev/null 2>&1 || true
  scripts/ssh-cluster.sh start >/dev/null || return 1
  local up=0
  for _ in $(seq 60); do ready && { up=1; break; }; sleep 0.5; done
  [[ $up == 1 ]] || { echo "the cluster did not become ready in 30 s"; return 1; }
  # One change only, then wait until every server has applied it: rm-ctl config reads the current
  # version and returns at once, so a second change sent right after carries the same version and
  # the servers drop it as a duplicate (this silently cancelled the first Test B).
  $CTL config --policy metric --effort 300 --lease-ms 500 --retain-ms 1800000 "$@" >/dev/null || return 1
  for _ in $(seq 60); do
    $CTL json 2>/dev/null | python3 -c 'import json, sys; s = json.load(sys.stdin); sys.exit(0 if len(s) == 3 and all(n and n["config"]["version"] >= 2 for n in s) else 1)' && return 0
    sleep 0.5
  done
  echo "the configuration change did not reach all three servers in 30 s"; return 1
}

settle() { # random outages off, then wait until all three servers are back (at most 40 s)
  local off=0
  for _ in $(seq 80); do
    [[ $off == 1 ]] || { $CTL config --fault-period 0 >/dev/null 2>&1 && off=1; }
    [[ $off == 1 ]] && ready && return 0
    sleep 0.5
  done
  echo "  warning: not all three servers were back 40 s after the load ended"
}

run() { # run LABEL USERS SECONDS SEED [rm-load flags for client 1 only, which injects the fault]
  local label=$1 users=$2 secs=$3 seed=$4; shift 4
  local i=0 extra pids=() ok=1
  for h in "${CLIENTS[@]}"; do
    i=$((i + 1)); extra=""; [[ $i == 1 ]] && extra="$*"
    on "$h" "cd $REMOTE_DIR && target/release/rm-load --nodes $NODES run --users $users --duration $secs --warmup 10 \
      --resources 0 --offer-ratio 0 --seed $((seed * 10 + i)) --label $label-c$i --out results/$label/c$i --sample-ms 1000 \
      --resource-clients 1000 --claims-listen 0.0.0.0:$((18410 + i)) --claims-advertise $h:$((18410 + i)) $extra" \
      >"$W/out/$label-c$i.txt" 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" || ok=0; done
  settle
  sleep 3   # let the background log catch up before comparing the servers
  { $CTL check; $CTL direct; } >"$W/out/$label-check.txt" 2>&1
  scripts/ssh-cluster.sh collect "$W/events/$label" >/dev/null 2>&1 || true
  echo "$label: $(grep -h -E 'CONSISTENT|DIVERGED' "$W/out/$label-check.txt" | head -1)$([[ $ok == 1 ]] || echo ', rm-load FAILED')"
  RAN+=("$label")
}

# TESTS="A B" runs both (the default); TESTS=B only the random outages. B_LABEL names the Test B runs,
# so a rerun (B_LABEL=B2) keeps the earlier files.
TESTS=${TESTS:-A B}
B_LABEL=${B_LABEL:-B}
RAN=()

if [[ " $TESTS " == *" A "* ]]; then
  echo "== 3. Test A: the busiest server silent for 20 s"
  for users in 16 64 128; do
    for rep in 1 2 3; do
      fresh || exit 1
      run "A-u$users-r$rep" "$users" 80 "$rep" --silence-at 15 --silence-node worker --silence-ms 20000
    done
  done
fi

if [[ " $TESTS " == *" B "* ]]; then
  echo "== 4. Test B: random victim every 30 s, silent 1-20 s"
  for users in 16 64 128; do
    fresh --fault-period 30000 --fault-max 20000 || exit 1
    $CTL json | python3 -c 'import json, sys; s = json.load(sys.stdin); sys.exit(0 if all(n["config"]["fault_period_ms"] == 30000 and n["config"]["fault_max_ms"] == 20000 for n in s) else 1)' \
      || { echo "Stop: the random outages are not switched on"; exit 1; }
    run "$B_LABEL-u$users" "$users" 240 7
  done
fi
scripts/ssh-cluster.sh stop >/dev/null 2>&1 || true

echo "== 5. Summary (also in ~/$REMOTE_DIR/summary.txt): copy everything below"
{
  for l in "${RAN[@]}"; do
    f=$W/out/$l-c1.txt
    echo "-- $l"
    grep -h -E 'users=|fault:|direct:|WARNING|error|cannot' "$f"
    grep -h -E 'users=|WARNING|error|cannot' "$W/out/$l-c2.txt" "$W/out/$l-c3.txt"
    grep -h -E 'CONSISTENT|DIVERGED|outcomes known|OUTCOMES' "$W/out/$l-check.txt"
    ev=$(cat "$W/events/$l"/node*/events.jsonl 2>/dev/null)
    echo "   events: silent_start $(grep -c '"ev":"silent_start"' <<<"$ev"), silent_end $(grep -c '"ev":"silent_end"' <<<"$ev"), recovered $(grep -c '"ev":"recovered"' <<<"$ev"), eligible $(grep -c '"ev":"eligible"' <<<"$ev")"
    echo "   outage lengths ms: $(grep '"ev":"silent_start"' <<<"$ev" | grep -o '"duration_ms":[0-9]*' | cut -d: -f2 | tr '\n' ' ')"
    echo "   catch-up after each outage ms: $(grep '"ev":"recovered"' <<<"$ev" | grep '"after_silence":true' | grep -o '"recovery_ms":[0-9]*' | cut -d: -f2 | tr '\n' ' ')"
  done
} | tee "$W/summary.txt"
echo "done $(date)"
