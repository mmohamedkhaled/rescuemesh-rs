#!/usr/bin/env bash
# Every Phase 2 test on the six lab PCs, from the laptop, in one command (about two hours, 2.5 more for
# student 1's lab tests and 3 more for student 5's: `--skip peer-lab,dir-lab` leaves them out).
#
#   export CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3                # SSH targets, node 1, 2, 3 in order
#   export CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3            # SSH targets of the client PCs
#   export NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001
#   export REMOTE_DIR=rescuemesh-p2                        # a folder of your own on the shared account
#   scripts/lab-all.sh                  every step below, in order
#   scripts/lab-all.sh --list           the steps
#   scripts/lab-all.sh --only t4,t5     some steps (the cloud must be up for t3-campaign: step `cloud`)
#   scripts/lab-all.sh --dry-run        print what would run, touch nothing
#
# The steps, in order:
#   preflight        every PC answers over SSH, and each client PC's lab address is known
#   deploy           this checkout to all six PCs, built there (scripts/ssh-cluster.sh deploy)
#   clocks           the PCs' clock offsets
#   suite            T1: the Rust suite and the dissemination sweep on CLIENT1 (scripts/test-all.sh)
#   mutation-gossip  T1: student 2's mutation group on CLIENT1, then a rebuild
#   cloud            the three nodes, fresh, in directory mode; waits until they answer
#   t3 .. t7         student 2's dissemination tests (docs/p2-gossip-lab-test-plan.md, section 3)
#   t8               1,000 peers again, spread over the three client PCs: T6 at 1,000 measures how much one
#                    process can carry, this one the protocol at that size
#   t9               T6's 1,000 peers in one process once more, on four threads (--peer-threads 4, D164)
#   resource-offers  one peer per client PC: direct resource offers, and claims made from them (D160)
#   p2pbench         student 1's bench across CLIENT1 and CLIENT2: the servers carry no P2P (D104)
#   offline          student 3's offline measurement on CLIENT1 (tools/p2_offline_measure.sh)
#   campaign         student 6's campaign from CLIENT1 against the three nodes (tools/p2_campaign.sh)
#   conflict         student 4's deliberate conflict from CLIENT1, 20 resource and 3 task runs, each checked
#                    and timed on all three servers (scripts/p2-conflict-lab.sh, D139)
#   stop             the three nodes stop
#   peer-lab         student 1's lab tests of the P2P link (D105, docs/p2-peer-lab.md), run on CLIENT1 as
#                    their script runs: its own deploy to ~/rm-p2-peer, its own servers on ports
#                    18701-18732. It refuses to start while any of our programs runs, hence after `stop`.
#                    FAIL if a scenario is FAIL or ERROR; SKIP if this checkout does not have the script.
#   dir-lab          student 5's lab tests (scripts/p2-dir-lab.sh all, D146): its own deploy and clusters,
#                    about 3 hours, run from this laptop; needs passwordless sudo on CLIENT1 for the loss
#                    tests. FAIL if its summary has a FAIL; `--skip dir-lab` leaves it out.
#   fetch            every client PC's results to results/lab/<run>/clientN on this laptop
#   sheet            the results sheet, filled in from the runs' summaries (tools/lab_sheet.py)
#
# Every run of this script has its own folder, results/lab/<run> (RUN, default the date and time), on
# the PCs and here, so a second try never clashes with the first. The long steps run detached on the
# PC (a dropped SSH session does not stop them) and are waited for. The summary of the steps is in
# results/lab/<run>/steps.txt, the sheet in results/lab/<run>/sheet.md.
#
# Environment: CLOUD_HOSTS, CLIENT_HOSTS, NODES (required); REMOTE_DIR (default rescuemesh);
# CLIENT_ADDRS (the client PCs' lab addresses, comma-separated; default: found on each PC from its
# route to the first node); RUN; SSH (default "ssh -o BatchMode=yes -o ConnectTimeout=5
# -o ServerAliveInterval=30"); NODE_FLAGS (default "--system-cpu --resources directory").
set -uo pipefail
cd "$(dirname "$0")/.."

STEPS=(preflight deploy clocks suite mutation-gossip cloud t3 t4 t5 t6 t7 t8 t9 p2pbench resource-offers offline campaign conflict stop peer-lab dir-lab fetch sheet)
ONLY=""
SKIP=""
DRY=0
while [[ $# -gt 0 ]]; do
  case $1 in
    --only) ONLY=${2:?--only STEP,STEP}; shift ;;
    --skip) SKIP=${2:?--skip STEP,STEP}; shift ;;
    --dry-run) DRY=1 ;;
    --list) printf '%s\n' "${STEPS[@]}"; exit 0 ;;
    -h|--help) awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; exit 0 ;;
    *) echo "unknown argument: $1 (see --help)"; exit 2 ;;
  esac
  shift
done

: "${CLOUD_HOSTS:?set CLOUD_HOSTS=CLOUD1,CLOUD2,CLOUD3 (see --help)}"
: "${CLIENT_HOSTS:?set CLIENT_HOSTS=CLIENT1,CLIENT2,CLIENT3}"
: "${NODES:?set NODES=<CLOUD1-IP>:7001,<CLOUD2-IP>:7001,<CLOUD3-IP>:7001}"
export NODE_FLAGS=${NODE_FLAGS:---system-cpu --resources directory}
export SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=30}
DIR=${REMOTE_DIR:-rescuemesh}
export REMOTE_DIR=$DIR
RUN=${RUN:-$(date +%Y%m%d-%H%M%S)}
IFS=, read -ra CLOUDS <<<"$CLOUD_HOSTS"
IFS=, read -ra CLIENTS <<<"$CLIENT_HOSTS"
IFS=, read -ra NODE_ADDRS <<<"$NODES"
[[ ${#CLOUDS[@]} == 3 && ${#CLIENTS[@]} == 3 && ${#NODE_ADDRS[@]} == 3 ]] || { echo "CLOUD_HOSTS, CLIENT_HOSTS and NODES must name three machines each"; exit 2; }
LOCAL=results/lab/$RUN
REMOTE=results/lab/$RUN
mkdir -p "$LOCAL"
STEPLOG=$LOCAL/steps.txt

say() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$STEPLOG"; }

# remote N 'command': run it on client PC N (1-3) in the remote folder, with cargo on the PATH.
remote() {
  local n=$1; shift
  local h=${CLIENTS[$((n - 1))]}
  if [[ $DRY == 1 ]]; then echo "  [$h] $*"; return 0; fi
  $SSH "$h" "mkdir -p $DIR/$REMOTE && cd $DIR && . \$HOME/.cargo/env 2>/dev/null; $*" </dev/null
}

# detached N NAME 'command': start it on client PC N so that it survives a dropped SSH session; its
# output goes to $REMOTE/NAME.txt there and its exit status to $REMOTE/NAME.exit.
detached() {
  local n=$1 name=$2; shift 2
  local inner="( $* ) > $REMOTE/$name.txt 2>&1; echo \$? > $REMOTE/$name.exit"
  remote "$n" "rm -f $REMOTE/$name.exit; setsid nohup bash -c $(printf %q "$inner") </dev/null >/dev/null 2>&1 &"
}

# wait_for N NAME: until the detached command ends; returns its exit status.
wait_for() {
  local n=$1 name=$2 rc
  [[ $DRY == 1 ]] && return 0
  while :; do
    rc=$(remote "$n" "cat $REMOTE/$name.exit 2>/dev/null") && [[ -n $rc ]] && break
    sleep 15
  done
  remote "$n" "tail -n 3 $REMOTE/$name.txt" | sed 's/^/    /'
  return "$rc"
}

# A detached command, waited for.
long() { detached "$@" && wait_for "$1" "$2"; }

cluster() {
  if [[ $DRY == 1 ]]; then echo "  [laptop] scripts/ssh-cluster.sh $*"; return 0; fi
  CLIENT_HOSTS=$CLIENT_HOSTS scripts/ssh-cluster.sh "$@"
}

# The lab address of client PC N: CLIENT_ADDRS, or the source address of its route to the first node.
addr() {
  local n=$1 a
  if [[ -n ${CLIENT_ADDRS:-} ]]; then
    IFS=, read -ra a <<<"$CLIENT_ADDRS"
    echo "${a[$((n - 1))]}"
  elif [[ $DRY == 1 ]]; then
    echo "CLIENT${n}-IP"
  else
    remote "$n" "ip route get ${NODE_ADDRS[0]%:*} | sed -n 's/.* src \([0-9.]*\).*/\1/p'"
  fi
}

# rm-load on client PC N as in student 2's tests: peers only, over TCP, the claims and P2P ports open.
load() { # load N LABEL [rm-load options...]
  local n=$1 label=$2; shift 2
  local me=${ADDR[$n]}
  echo "target/release/rm-load --nodes $NODES run --users 0 --peer-zones 4 --peer-mix 100,0,0,0 --peer-think-ms 2000 \
--claims-listen 0.0.0.0:7400 --claims-advertise $me:7400 --p2p tcp --p2p-listen 0.0.0.0:7500 --p2p-advertise $me:7500 \
--fanout 3 --hop-limit 4 --label $label --out $REMOTE/$label $*"
}

# --- the steps --------------------------------------------------------------------------------------

step_preflight() {
  local h ok=1
  for h in "${CLOUDS[@]}" "${CLIENTS[@]}"; do
    if [[ $DRY == 1 ]]; then echo "  [$h] hostname"; continue; fi
    $SSH "$h" hostname </dev/null >/dev/null 2>&1 && echo "  $h answers" || { echo "  $h does not answer over SSH"; ok=0; }
  done
  [[ $ok == 1 ]]
}
step_deploy() { cluster deploy; }
step_clocks() { cluster clocks | tee "$LOCAL/clocks.txt"; }
step_suite() { long 1 suite "scripts/test-all.sh quick --only rust-tests,gossip-sweep"; }
step_mutation_gossip() { long 1 mutation-gossip "python3 tools/mutation_check.py --group p2-gossip; rc=\$?; cargo build --release --locked --bins >/dev/null 2>&1; exit \$rc"; }
step_cloud() {
  cluster clean >/dev/null 2>&1
  cluster start || return 1
  [[ $DRY == 1 ]] && return 0
  local i
  for i in $(seq 1 60); do
    remote 1 "target/release/rm-ctl --nodes $NODES status" >/dev/null 2>&1 && { echo "  the three nodes answer"; return 0; }
    sleep 1
  done
  echo "  the nodes did not answer within a minute"; return 1
}
step_t3() {
  one 1 t3-split --peers 300 --resource-clients 500 --gossip split --duration 30 --seed 1 &&
    one 1 t3-random --peers 300 --resource-clients 500 --gossip random --duration 30 --seed 1
}
# one N LABEL [options]: one run on client PC N, its output in $REMOTE/LABEL.txt; the status is rm-load's.
one() {
  local n=$1 label=$2; shift 2
  remote "$n" "$(load "$n" "$label" "$@") > $REMOTE/$label.txt 2>&1; rc=\$?; tail -n 3 $REMOTE/$label.txt; exit \$rc" | sed "s/^/  CLIENT$n: /"
  return "${PIPESTATUS[0]}"
}
three() { # three LABEL [options]: the same run on the three client PCs at once, seeds 1-3
  local label=$1; shift
  local n p pids=() ok=0
  for n in 1 2 3; do
    one "$n" "$label" --peers "${PEERS_PER_PC:-200}" --resource-clients 300 --seed "$n" "$@" &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" || ok=1; done
  return $ok
}
step_t4() { three t4-split --gossip split --duration 40 && three t4-random --gossip random --duration 40; }
step_t5() {
  # CLIENT3's peers are killed in the middle of the run; its own run ends with that, which is the test.
  local n pids=() ok=0
  for n in 1 2 3; do
    one "$n" t5-crash --peers 200 --resource-clients 300 --seed "$n" --gossip split --duration 60 &
    pids+=($!)
  done
  [[ $DRY == 1 ]] || sleep 30
  remote 3 "pkill -9 -f 'rm-load.*t5-crash'; echo killed CLIENT3s peers"
  wait "${pids[0]}" || ok=1
  wait "${pids[1]}" || ok=1
  wait "${pids[2]}" || true
  return $ok
}
step_t6() {
  local size mode
  for size in 100 500 1000; do
    for mode in split random; do
      cluster ctl status >"$LOCAL/t6-status-$mode-$size.txt" 2>&1 || true
      [[ $DRY == 1 ]] || sleep 5
      one 1 "t6-$mode-$size" --peers "$size" --resource-clients 500 --gossip "$mode" --duration 30 --seed 1 || return 1
    done
  done
}
step_t8() { PEERS_PER_PC=334 three t8-spread --gossip split --duration 40; }
step_t9() { one 1 t9-threads --peers 1000 --resource-clients 500 --gossip split --duration 30 --seed 1 --peer-threads 4; }
step_t7() { remote 1 "NODES=$NODES CLAIMS_ADVERTISE=${ADDR[1]}:7400 CLAIMS_LISTEN=0.0.0.0:7400 PAUSE=0 OUT=$REMOTE/t7-demo scripts/demo-phase2.sh 2 > $REMOTE/t7-demo.txt 2>&1; rc=\$?; tail -n 4 $REMOTE/t7-demo.txt; exit \$rc"; }
step_p2pbench() {
  detached 2 p2pbench-echo "target/release/rm-p2pbench --servers $NODES --echo --listen 0.0.0.0:7401 --advertise ${ADDR[2]}:7401"
  [[ $DRY == 1 ]] || sleep 5
  remote 1 "target/release/rm-p2pbench --servers $NODES --remote-echo --listen 0.0.0.0:7402 --advertise ${ADDR[1]}:7402 > $REMOTE/p2pbench.txt 2>&1; rc=\$?; tail -n 4 $REMOTE/p2pbench.txt; exit \$rc"
  local rc=$?
  remote 2 "pkill -f 'rm-p2pbench.*--echo' || true"
  return $rc
}
# One peer per client machine makes each advertised offer and each resulting claim cross machines.
step_resource_offers() {
  local n pid pids=() rc=0
  for n in 1 2 3; do
    one "$n" resource-offers --peers 1 --peer-zones 1 --resource-clients 1 --peer-mix 0,1,0,0,1 --peer-think-ms 100 --duration 25 --seed "$n" &
    pids+=($!)
  done
  for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
  [[ $rc == 0 && $DRY == 0 ]] || return "$rc"
  for n in 1 2 3; do
    remote "$n" "python3 -c 'import json,sys; p=json.load(open(\"$REMOTE/resource-offers/summary.json\"))[\"peers\"]; counts=[p[k] for k in (\"resource_offers_sent\",\"resource_offers_received\",\"claims_from_peer_offers\")]; print(counts); sys.exit(min(counts)<=0)'" || rc=1
  done
  return "$rc"
}
step_offline() { long 1 offline "NODES=$NODES LISTEN=${ADDR[1]}:0 tools/p2_offline_measure.sh $REMOTE/offline"; }
step_campaign() {
  long 1 campaign "NODES=$NODES CLAIMS_LISTEN=0.0.0.0:7400 CLAIMS_ADVERTISE=${ADDR[1]}:7400 P2P_LISTEN=0.0.0.0:7500 P2P_ADVERTISE=${ADDR[1]}:7500 RM_BIN_READY=1 tools/p2_campaign.sh $REMOTE/campaign"
}
step_conflict() {
  remote 1 "NODES=$NODES ADVERTISE=${ADDR[1]} BIN=target/release scripts/p2-conflict-lab.sh $REMOTE/conflict > $REMOTE/conflict.txt 2>&1; rc=\$?; cat $REMOTE/conflict/summary.txt 2>/dev/null || tail -n 3 $REMOTE/conflict.txt; exit \$rc"
}
step_dir_lab() {
  if [[ ! -f scripts/p2-dir-lab.sh ]]; then echo "  SKIP: scripts/p2-dir-lab.sh is not in this checkout"; return 0; fi
  [[ $DRY == 1 ]] && { echo "  [laptop] OUT=$LOCAL/dir-lab scripts/p2-dir-lab.sh all"; return 0; }
  local rc=0
  OUT=$LOCAL/dir-lab CLOUD_HOSTS=$CLOUD_HOSTS CLIENT_HOSTS=$CLIENT_HOSTS NODES=$NODES bash scripts/p2-dir-lab.sh all > "$LOCAL/dir-lab.txt" 2>&1 || rc=$?
  [[ -f $LOCAL/dir-lab/summary.md ]] || { echo "  no summary: the script stopped early (see dir-lab.txt)"; return 1; }
  grep -E "PASS|FAIL|SKIP" "$LOCAL/dir-lab/summary.md" | sed 's/^/    /' | tail -n 20
  [[ $rc == 0 ]] && ! grep -q "FAIL" "$LOCAL/dir-lab/summary.md"
}
step_peer_lab() {
  if [[ ! -f scripts/p2-peer-lab.sh ]]; then echo "  SKIP: scripts/p2-peer-lab.sh is not in this checkout (student 1's PR #9)"; return 0; fi
  # Their script reads lab.env (the SSH key and the addresses) from the folder it runs in; the shared
  # account keeps it in ~/rescuemesh-rs-src. The results go into this run's folder, so `fetch` brings them.
  long 1 peer-lab "for e in lab.env \$HOME/rescuemesh-rs-src/lab.env; do [ -f \$e ] && { . \$e; break; }; done; \
OUT=\$HOME/$DIR/$REMOTE/peer-lab bash scripts/p2-peer-lab.sh; \
t=$REMOTE/peer-lab/summary.tsv; [ -f \$t ] || { echo 'no summary: the script stopped early (see peer-lab.txt)'; exit 1; }; \
awk -F'\t' 'NR > 1 { n[\$3]++ } END { for (k in n) printf \"%s %d  \", k, n[k]; print \"\" }' \$t; \
! awk -F'\t' 'NR > 1 && (\$3 == \"FAIL\" || \$3 == \"ERROR\")' \$t | grep -q ."
}
step_fetch() {
  local n rc=0
  for n in 1 2 3; do
    mkdir -p "$LOCAL/client$n"
    if [[ $DRY == 1 ]]; then echo "  [${CLIENTS[$((n - 1))]}] tar the folder $REMOTE, to $LOCAL/client$n"; continue; fi
    $SSH "${CLIENTS[$((n - 1))]}" "cd $DIR/$REMOTE && tar czf - ." </dev/null | tar xzf - -C "$LOCAL/client$n" ||
      { echo "  nothing fetched from ${CLIENTS[$((n - 1))]}: run again with RUN=$RUN --only fetch,sheet"; rc=1; }
  done
  echo "  in $LOCAL/client1..3"
  return $rc
}
step_sheet() {
  python3 tools/lab_sheet.py "$LOCAL" | tee "$LOCAL/sheet.md" || return 1
  ! grep -Eq '^[|].*[|] (FAIL[^|]*|missing) [|]$' "$LOCAL/sheet.md"
}
step_stop() { cluster stop; }

# --- the run ----------------------------------------------------------------------------------------

in_list() { [[ ",$2," == *",$1,"* ]]; }
declare -a ADDR
say "lab run $RUN: clouds $CLOUD_HOSTS, clients $CLIENT_HOSTS, nodes $NODES, folder ~/$DIR, $(git describe --always --dirty 2>/dev/null)"
for n in 1 2 3; do ADDR[$n]=$(addr "$n"); done
say "client PCs' lab addresses: ${ADDR[1]}, ${ADDR[2]}, ${ADDR[3]}"
for n in 1 2 3; do [[ -n ${ADDR[$n]} ]] || { say "cannot tell CLIENT$n's lab address: set CLIENT_ADDRS"; exit 2; }; done

FAILED=0
for s in "${STEPS[@]}"; do
  if [[ -n $ONLY ]]; then in_list "$s" "$ONLY" || continue; fi
  in_list "$s" "$SKIP" && continue
  say "$s"
  start=$SECONDS
  "step_${s//-/_}"
  rc=$?
  if [[ $rc == 0 ]]; then say "  $s: PASS in $((SECONDS - start))s"; else say "  $s: FAIL (exit $rc) in $((SECONDS - start))s"; FAILED=$((FAILED + 1)); fi
done
say "done: $FAILED step(s) failed. Everything is in $LOCAL (steps.txt, sheet.md, clientN/)."
[[ $FAILED == 0 ]]
