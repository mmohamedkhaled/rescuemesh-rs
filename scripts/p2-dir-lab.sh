#!/usr/bin/env bash
# Student 5's lab tests on the six PCs (discovery, presence and the cloud side; design log D140-D145).
# Run from a laptop that reaches the six PCs over SSH, in the repository, on the branch to test. It runs
# every test in order, prints PASS or FAIL where a test has a pass condition, and puts everything the
# tester sends back into one folder. The plan for the tester: docs/p2-directory-lab-test-plan.md.
#
#   export CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3           # SSH targets, node 1, 2, 3 in order
#   export CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3
#   export NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001
#   scripts/p2-dir-lab.sh all                          # every step, about 3 hours
#   scripts/p2-dir-lab.sh check deploy query           # or some steps, in this order
#
# Steps (all = every one, in this order):
#   check     every PC reachable; passwordless sudo on CLIENT1 (needed by expiry, tuning, link); clocks
#   deploy    copy this checkout to the six PCs and build there (scripts/ssh-cluster.sh deploy)
#   unit      the unit and end-to-end tests of this work, on CLIENT1
#   mutation  python3 tools/mutation_check.py --group p2-directory on CLIENT1 (about 40 min)
#   query     discovery query time, 1,000 and 5,000 clients
#   converge  presence convergence: one client updates until all three copies hold it, 0% and 20% loss
#   recover   a silenced copy (node 2, 20 s) until it matches its peers again
#   push      push latency, one connection per subscriber, 10 to 3,000 subscribers of one zone
#   expiry    false expiries under loss on CLIENT1's link, 1,000 clients on 100 independent hosts,
#             heartbeat/expiry 500/1500, 1000/3000, 2000/6000 ms, loss 0, 5, 15, 30%
#   tuning    the tuning test: at the chosen 2000/6000 ms, no client is expired while its heartbeats
#             get through (loss 1 and 5%: must be 0; 10% recorded)
#   link      scripts/ssh-cluster.sh link on a real PC: a timed cut heals by itself, and a later fault
#             cancels an earlier heal timer
#   ab        option A against no recording (D94): rm-load from the three client PCs, --record
#             background against --record off, 5 runs each, interleaved
#
# Environment: CLOUD_HOSTS, CLIENT_HOSTS, NODES (required); REMOTE_DIR (default rescuemesh-p2dir: a folder
# of its own in the shared account); OUT (default results/lab-p2dir/DATE-TIME); RUNS (default 5); EXPIRY_S
# (seconds of loss per expiry run, default 30); LINK_IFACE (the client's interface toward the cloud, found
# by itself); AB_USERS (users per client PC, default 32); SSH (as in ssh-cluster.sh).
set -uo pipefail
cd "$(dirname "$0")/.."
: "${CLOUD_HOSTS:?set CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3 (node 1, 2, 3 in order)}"
: "${CLIENT_HOSTS:?set CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3}"
: "${NODES:?set NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001}"
export REMOTE_DIR=${REMOTE_DIR:-rescuemesh-p2dir}
# Directory mode: ssh-cluster.sh load reads it from here to host resource clients.
export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
RUNS=${RUNS:-5}
EXPIRY_S=${EXPIRY_S:-30}
AB_USERS=${AB_USERS:-32}
SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}
OUT=${OUT:-results/lab-p2dir/$(date +%Y%m%d-%H%M%S)}
IFS=, read -ra CLOUDS <<<"$CLOUD_HOSTS"
IFS=, read -ra CLIENTS <<<"$CLIENT_HOSTS"
C1=${CLIENTS[0]}
CLUSTER=scripts/ssh-cluster.sh
mkdir -p "$OUT"
SUMMARY=$OUT/summary.md
RAW=results/lab-p2dir-raw   # on CLIENT1, fetched at the end

log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/log.txt"; }
verdict() { # verdict NAME PASS|FAIL|SKIP DETAIL
  echo "| $1 | **$2** | $3 |" >>"$SUMMARY"
  log "$1: $2 - $3"
}
on_c1() { $SSH "$C1" "cd $REMOTE_DIR && $*" </dev/null; }
# rm-dirbench on CLIENT1 with the file limit raised (one connection per subscriber needs thousands).
bench() { on_c1 "ulimit -n \$(ulimit -Hn); target/release/rm-dirbench --nodes $NODES --out $RAW --runs $RUNS $*"; }

# Start the three nodes in directory mode with these heartbeat and expiry times, and wait until every
# copy is settled and agrees.
start_nodes() { # start_nodes HEARTBEAT_MS EXPIRY_MS [rm-node options]
  local hb=$1 ex=$2; shift 2
  $CLUSTER clean >/dev/null 2>&1
  $CLUSTER start --dir-heartbeat-ms "$hb" --dir-expiry-ms "$ex" "$@" >/dev/null || return 1
  for _ in $(seq 1 150); do
    if on_c1 "target/release/rm-ctl --nodes $NODES dir check" >/dev/null 2>&1; then return 0; fi
    sleep 0.2
  done
  log "the nodes did not come up with heartbeat $hb ms, expiry $ex ms"
  return 1
}

iface() { # the interface CLIENT1 uses toward node 1
  if [[ -n ${LINK_IFACE:-} ]]; then echo "$LINK_IFACE"; return; fi
  on_c1 "ip route get ${NODES%%:*} | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1"
}

cleanup() {
  $CLUSTER link client 1 heal >/dev/null 2>&1 || true
  $CLUSTER clean >/dev/null 2>&1 || true
}
trap cleanup EXIT

step_check() {
  local ok=1
  for h in "${CLOUDS[@]}" "${CLIENTS[@]}"; do
    if $SSH "$h" true </dev/null 2>/dev/null; then log "reachable: $h"; else log "NOT reachable: $h"; ok=0; fi
  done
  if [[ $ok == 1 ]]; then verdict check PASS "six PCs reachable"; else verdict check FAIL "a PC is not reachable (see log.txt)"; exit 1; fi
  if $SSH "$C1" "sudo -n tc qdisc show >/dev/null" </dev/null 2>/dev/null; then
    SUDO=1; verdict "sudo on CLIENT1" PASS "passwordless sudo for tc: expiry, tuning and link will run"
  else
    SUDO=0; verdict "sudo on CLIENT1" SKIP "no passwordless sudo for tc: expiry with loss, tuning and link will be skipped"
  fi
  $CLUSTER clocks | tee "$OUT/clocks.txt"
}

step_deploy() {
  if $CLUSTER deploy 2>&1 | tee "$OUT/deploy.txt" | tail -3; [[ ${PIPESTATUS[0]} == 0 ]]; then
    verdict deploy PASS "$(tail -1 "$OUT/deploy.txt")"
  else
    verdict deploy FAIL "the build failed (deploy.txt)"; exit 1
  fi
}

step_unit() {
  on_c1 ". \$HOME/.cargo/env 2>/dev/null; cargo test --release --lib -- directory:: node::changes node::tests client::tests 2>&1; cargo test --release --test directory --test directory_roles 2>&1" >"$OUT/unit.txt"
  local failed; failed=$(grep -c "test result: FAILED" "$OUT/unit.txt")
  local passed; passed=$(grep -o "test result: ok. [0-9]*" "$OUT/unit.txt" | awk '{s += $4} END {print s + 0}')
  if [[ $failed == 0 && $passed -gt 0 ]]; then verdict unit PASS "$passed tests passed"; else verdict unit FAIL "$failed suites failed (unit.txt)"; fi
}

step_mutation() {
  on_c1 ". \$HOME/.cargo/env 2>/dev/null; python3 tools/mutation_check.py --group p2-directory" >"$OUT/mutation.txt" 2>&1
  # Mutation tests remove this crate's release binaries to avoid running mutated code.
  on_c1 ". \$HOME/.cargo/env 2>/dev/null; cargo build --release --locked --bins" >"$OUT/rebuild.txt" 2>&1 || {
    verdict mutation FAIL "could not rebuild the original binaries (rebuild.txt)"
    return 1
  }
  local caught missed; caught=$(grep -c "^CAUGHT" "$OUT/mutation.txt"); missed=$(grep -cE "^(MISSED|SKIP|BUILD)" "$OUT/mutation.txt")
  if [[ $missed == 0 && $caught -gt 0 ]]; then verdict mutation PASS "$caught of $caught caught"; else verdict mutation FAIL "$caught caught, $missed not (mutation.txt)"; fi
}

step_query() {
  start_nodes 2000 6000 || { verdict query FAIL "nodes did not start"; return; }
  bench query --clients 1000,5000 --queries 200 --heartbeat-ms 2000 | tee "$OUT/query.md"
  verdict query DONE "query.md (a measurement: compare with D83 and D144)"
}

step_converge() {
  start_nodes 2000 6000 || { verdict converge FAIL "nodes did not start"; return; }
  bench converge --clients 1000 --updates 40 --loss 0,20 --heartbeat-ms 2000 | tee "$OUT/converge.md"
  verdict converge DONE "converge.md (a measurement)"
}

step_recover() {
  start_nodes 2000 6000 || { verdict recover FAIL "nodes did not start"; return; }
  bench recover --clients 1000 --node 2 --silence-ms 20000 --heartbeat-ms 2000 | tee "$OUT/recover.md"
  verdict recover DONE "recover.md (a measurement)"
}

step_push() {
  start_nodes 2000 6000 || { verdict push FAIL "nodes did not start"; return; }
  # One connection per subscriber, as real peers have (campaign 1 shared one among 50).
  bench push --subscribers 10,100,1000,3000 --per-conn 1 --clients 1000 --changes 100 --heartbeat-ms 2000 | tee "$OUT/push.md"
  if grep -q "|" "$OUT/push.md"; then verdict push DONE "push.md (a measurement: compare with D144)"; else verdict push FAIL "no table (push.md)"; fi
}

# One expiry run of rm-dirbench for one setting and loss; loss is put on CLIENT1's outgoing link for the
# measured window only. Prints the table to FILE.
expiry_run() { # expiry_run HB EX LOSS FILE
  local hb=$1 ex=$2 loss=$3 file=$4 fault=""
  if [[ $loss != 0 ]]; then
    local ifc; ifc=$(iface)
    fault="--during 'sudo -n tc qdisc replace dev $ifc root netem loss $loss%' --after 'sudo -n tc qdisc del dev $ifc root'"
  fi
  echo "### heartbeat $hb ms, expiry $ex ms, loss $loss% on CLIENT1's link" | tee -a "$file"
  bench expiry --clients 1000 --hosts 100 --seconds "$EXPIRY_S" --heartbeat-ms "$hb" "$fault" | tee -a "$file"
}

step_expiry() {
  local losses="0 5 15 30"
  [[ ${SUDO:-1} == 1 ]] || { losses="0"; log "expiry: loss runs skipped (no passwordless sudo on CLIENT1)"; }
  for s in 500:1500 1000:3000 2000:6000; do
    start_nodes "${s%%:*}" "${s##*:}" || { verdict expiry FAIL "nodes did not start ($s)"; return; }
    for l in $losses; do expiry_run "${s%%:*}" "${s##*:}" "$l" "$OUT/expiry.md"; done
  done
  verdict expiry DONE "expiry.md (a measurement: compare with D144; 100 hosts with their own connections)"
}

step_tuning() {
  [[ ${SUDO:-1} == 1 ]] || { verdict tuning SKIP "needs passwordless sudo on CLIENT1"; return; }
  start_nodes 2000 6000 || { verdict tuning FAIL "nodes did not start"; return; }
  : >"$OUT/tuning.md"
  for l in 1 5 10; do expiry_run 2000 6000 "$l" "$OUT/tuning.md"; done
  # The table rows: | clients | runs x seconds | false expiries per server | ... ; the pass rule is about
  # loss 1% and 5%: no false expiry in any run.
  local bad rows
  bad=$(awk '/^### /{loss=$(NF-3)} /^\| 1000 \|/{split($0, c, "|"); gsub(/ /, "", c[4]); if ((loss == "1%" || loss == "5%") && c[4] !~ /^0(\.0+)?(±0(\.0+)?)?$/) print loss}' "$OUT/tuning.md")
  # Both rows must be there: a run that printed no table is not a pass.
  rows=$(awk '/^### /{loss=$(NF-3)} /^\| 1000 \|/{if (loss == "1%" || loss == "5%") n++} END {print n + 0}' "$OUT/tuning.md")
  if [[ $rows != 2 ]]; then verdict tuning FAIL "the 1% or 5% run printed no result (tuning.md)"; return; fi
  if [[ -z $bad ]]; then verdict tuning PASS "no false expiry at 1% and 5% loss (10% recorded in tuning.md)"; else verdict tuning FAIL "false expiries at loss: $bad (tuning.md)"; fi
}

step_link() {
  [[ ${SUDO:-1} == 1 ]] || { verdict link SKIP "needs passwordless sudo on CLIENT1"; return; }
  local f=$OUT/link.txt
  # A timed cut heals by itself.
  $CLUSTER link client 1 cut 2000 >>"$f" 2>&1
  sleep 3.5
  local after_cut; after_cut=$($CLUSTER link client 1 show 2>&1 | tee -a "$f" | grep -c netem)
  # A later fault cancels an earlier heal timer (D145): the loss must still be there after the cut's time.
  $CLUSTER link client 1 cut 2000 >>"$f" 2>&1
  sleep 0.3
  $CLUSTER link client 1 loss 5 >>"$f" 2>&1
  sleep 3.5
  local kept; kept=$($CLUSTER link client 1 show 2>&1 | tee -a "$f" | grep -c "loss 5%")
  $CLUSTER link client 1 heal >>"$f" 2>&1
  local healed; healed=$($CLUSTER link client 1 show 2>&1 | tee -a "$f" | grep -c netem)
  if [[ $after_cut == 0 && $kept -ge 1 && $healed == 0 ]]; then
    verdict link PASS "a timed cut healed by itself; a later loss outlived the earlier cut's timer; heal cleared it"
  else
    verdict link FAIL "after timed cut: $after_cut netem; loss kept: $kept; after heal: $healed (link.txt)"
  fi
}

step_ab() {
  local f=$OUT/ab.txt
  for run in $(seq 1 "$RUNS"); do
    for rec in background off; do
      start_nodes 2000 6000 --record "$rec" || { verdict ab FAIL "nodes did not start (--record $rec)"; return; }
      log "ab: run $run, --record $rec"
      $CLUSTER load "ab-$rec-r$run-$(date +%H%M%S)" --users "$AB_USERS" --duration 20 --warmup 2 --run "$run" >>"$f" 2>&1 || log "ab: a load run failed (ab.txt)"
    done
  done
  $CLUSTER fetch "$OUT/ab" >>"$f" 2>&1
  python3 - "$OUT/ab" <<'PY' | tee "$OUT/ab.md"
import csv, glob, statistics as st, sys
rows = []
for f in glob.glob(f"{sys.argv[1]}/client*/runs.csv"):
    rows += [r for r in csv.DictReader(open(f)) if r["label"].startswith("ab-")]
print("| record | client runs | throughput/s per client PC | p50 ms | p99 ms | failed |")
print("|---|---|---|---|---|---|")
for rec in ("background", "off"):
    rs = [r for r in rows if r["label"].startswith(f"ab-{rec}-")]
    if not rs:
        print(f"| {rec} | 0 | | | | |"); continue
    m = lambda k: st.mean(float(r[k]) for r in rs)
    print(f"| {rec} | {len(rs)} | {m('throughput'):.1f} | {m('p50_ms'):.2f} | {m('p99_ms'):.2f} | {sum(int(float(r['failed'])) for r in rs)} |")
PY
  verdict ab DONE "ab.md (a measurement for the team's option A/B choice, D94)"
}

STEPS=("$@")
[[ ${#STEPS[@]} -gt 0 ]] || { sed -n '2,33p' "$0"; exit 2; }
[[ ${STEPS[0]} == all ]] && STEPS=(check deploy unit mutation query converge recover push expiry tuning link ab)
{
  echo "# Student 5 lab tests, $(date '+%Y-%m-%d %H:%M')"
  echo
  echo "Build: $(git describe --always --dirty) on branch $(git rev-parse --abbrev-ref HEAD). Nodes: $NODES."
  echo "Clouds: $CLOUD_HOSTS. Clients: $CLIENT_HOSTS. Runs per point: $RUNS."
  echo
  echo "| Test | Result | Detail |"
  echo "|---|---|---|"
} >"$SUMMARY"
SUDO=1
for s in "${STEPS[@]}"; do
  type "step_$s" >/dev/null 2>&1 || { echo "unknown step $s"; exit 2; }
  log "== $s"
  "step_$s"
done
# The raw CSVs from CLIENT1.
rsync -az -e "$SSH" "$C1:$REMOTE_DIR/$RAW/" "$OUT/raw/" >/dev/null 2>&1 || true
$CLUSTER collect "$OUT/events" >/dev/null 2>&1 || true
log "done. Send back the whole folder: $OUT (summary in $SUMMARY)"
