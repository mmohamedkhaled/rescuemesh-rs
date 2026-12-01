#!/usr/bin/env bash
# Student 1's lab tests (design log D105): the P2P link between the three client PCs, with the three
# servers on the cloud PCs. What each scenario shows and how to read the results: docs/p2-peer-lab.md.
# Run on -04 (10.7.57.215), the control PC, from the checkout ~/rescuemesh-rs-src:
#
#   . ./lab.env
#   nohup bash scripts/p2-peer-lab.sh >~/rm-p2-peer.log 2>&1 </dev/null &
#   tail -f ~/rm-p2-peer.log                 # Ctrl+C stops watching, not the test
#
# On one machine first, to try the whole procedure (every host on loopback, no tc):
#   LOCAL=1 QUICK=1 bash scripts/p2-peer-lab.sh
#
# Environment:
#   REPEATS (3)        runs of each scenario (the soak runs once)
#   QUICK=1            one run of each, shorter windows, a 3-minute soak
#   ONLY="2.1 4.3"     only these scenarios (default: all; 0.1 is the test suite on the six PCs)
#   DEPLOY=0           do not copy and build the sources on the six PCs (they are already there)
#   FAULTS=auto|tc|app how a client PC is cut off: tc (netem; needs passwordless sudo on the client
#                      PCs), app (the process cuts itself off; the loss and delay scenarios are then
#                      skipped), auto (tc if sudo -n works on all three client PCs)
#   SOAK_MIN (30)      length of the soak, in minutes
#   OUT                results folder (default ~/rm-p2-peer/results/<date-time>)
# About 2.5 hours with the defaults. Everything lives in ~/rm-p2-peer on the six PCs; ports 18701-18703
# (servers) and 18711-18732 (peers) avoid 7001, the campaigns' and the outage runs' ports.
# To stop early: pkill -f p2-peer-lab.sh, then the same exports and scripts/ssh-cluster.sh stop.
cd "$(dirname "$0")/.."
set -uo pipefail

LOCAL=${LOCAL:-0}
QUICK=${QUICK:-0}
REPEATS=${REPEATS:-3}
[[ $QUICK == 1 ]] && REPEATS=1
SOAK_MIN=${SOAK_MIN:-30}
[[ $QUICK == 1 ]] && SOAK_MIN=3
ONLY=${ONLY:-}
DEPLOY=${DEPLOY:-1}
# The check runs: PEERS peers per client PC, RATE messages a second each, SEND seconds of sends from t0,
# then QUIET seconds for every send to end (the link gives up after 6 s); faults start AT seconds in.
PEERS=20 RATE=5 SEND=40 QUIET=12 AT=10
[[ $QUICK == 1 ]] && SEND=30 AT=8
# The bench (rm-p2pbench): PAIRS pairs, WINDOW seconds per window.
PAIRS=10 WINDOW=20
[[ $QUICK == 1 ]] && WINDOW=10
SRV_PORT=18701
STAMP=$(date +%Y%m%d-%H%M%S)

if [[ $LOCAL == 1 ]]; then
  # RM_BIN: where cargo puts the binaries (target/release, or $CARGO_TARGET_DIR/release).
  BIN=${RM_BIN:-${CARGO_TARGET_DIR:-target}/release}
  export RM_DATA=data-p2peerlab RM_BASE_PORT=$SRV_PORT RM_BIN=$BIN
  NODES=127.0.0.1:$SRV_PORT,127.0.0.1:$((SRV_PORT + 1)),127.0.0.1:$((SRV_PORT + 2))
  CLIENT_IP=(127.0.0.1 127.0.0.1 127.0.0.1)
  OUT=${OUT:-results/p2-peer-lab/$STAMP}
  FAULTS=app
else
  [[ -f lab.env ]] && . ./lab.env
  export REMOTE_DIR=rm-p2-peer RM_DATA=data
  export CLOUD_HOSTS=10.7.57.146,10.7.57.18,10.7.57.72
  export CLIENT_HOSTS=10.7.57.215,10.7.57.225,10.7.57.21
  export NODES=10.7.57.146:$SRV_PORT,10.7.57.18:$SRV_PORT,10.7.57.72:$SRV_PORT
  export NODE_FLAGS="--system-cpu --resources directory"
  export SSH="${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}"
  CLOUD=(10.7.57.146 10.7.57.18 10.7.57.72)
  CLIENT_IP=(10.7.57.215 10.7.57.225 10.7.57.21)
  OUT=${OUT:-$HOME/$REMOTE_DIR/results/$STAMP}
  BIN=$HOME/$REMOTE_DIR/target/release
  FAULTS=${FAULTS:-auto}
fi
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
LOG=$OUT/log.txt
SUMMARY=$OUT/summary.tsv
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
now_ms() { date +%s%3N; }
sleep_until() { local d; d=$(( $1 - $(now_ms) )); (( d > 0 )) && sleep "$(awk -v d="$d" 'BEGIN { printf "%.3f", d / 1000 }')"; return 0; }
wants() { [[ -z $ONLY || " $ONLY " == *" $1 "* ]]; }
result() { printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" >>"$SUMMARY"; log "$2: $3${4:+ ($4)}"; }
printf 'scenario\tlabel\tresult\tdetail\n' >"$SUMMARY"

# A command on client PC N (1-3), in the run folder there.
on_client() {
  local n=$1; shift
  if [[ $LOCAL == 1 ]]; then bash -c "$*"; else $SSH "${CLIENT_IP[$((n - 1))]}" "cd $REMOTE_DIR && $*" </dev/null; fi
}
cluster() { if [[ $LOCAL == 1 ]]; then scripts/cluster.sh "$@"; else scripts/ssh-cluster.sh "$@"; fi; }
cluster_start() { if [[ $LOCAL == 1 ]]; then cluster start --resources directory; else cluster start; fi; }
cluster_restart() { if [[ $LOCAL == 1 ]]; then cluster restart "$1" --resources directory; else cluster restart "$1"; fi; }
ctl() { "$BIN/rm-ctl" --nodes "$NODES" "$@"; }
ready() { # all three servers answer, are caught up, count each other as working, and answer directory
  # queries (a new copy answers none until it has settled), so 1.1 times discovery, not the start
  ctl json 2>/dev/null | python3 -c 'import json, sys; s = json.load(sys.stdin); sys.exit(0 if len(s) == 3 and all(n and n["ready"] and n.get("dir_settled", True) and len(n["eligible"]) == 3 for n in s) else 1)'
}
fresh() { # a new, empty cluster for every run
  cluster clean >/dev/null 2>&1 || true
  cluster_start >/dev/null || return 1
  for _ in $(seq 60); do ready && return 0; sleep 0.5; done
  log "the cluster did not become ready in 30 s"; return 1
}

log "p2-peer-lab: LOCAL=$LOCAL QUICK=$QUICK REPEATS=$REPEATS ONLY='${ONLY:-all}' OUT=$OUT"
log "git: $(git describe --always --dirty 2>/dev/null || echo unknown) sources $(git diff HEAD -- src Cargo.toml Cargo.lock 2>/dev/null | sha256sum | cut -c1-12)"

# ---------------------------------------------------------------------------------------------------
# Preflight: nothing else runs on the six PCs, our ports are free, the clocks agree, and whether tc can
# be used. Then the sources go to every PC and are built there.
# ---------------------------------------------------------------------------------------------------
if [[ $LOCAL == 1 ]]; then
  cargo build --release --bins 2>&1 | tail -1 | tee -a "$LOG"
  for b in rm-node rm-ctl rm-p2pbench rm-p2pcheck; do [[ -x $BIN/$b ]] || { log "Stop: no $BIN/$b"; exit 1; }; done
else
  log "== preflight"
  busy=0
  for h in "${CLOUD[@]}" "${CLIENT_IP[@]}"; do
    procs=$($SSH "$h" 'pgrep -af "rm-node|rm-load|rm-openloop|rm-p2p|physical_" | grep -v pgrep' </dev/null || true)
    ports=$($SSH "$h" "ss -ltn | grep -E ':(1870[1-3]|187[1-3][0-9]) '" </dev/null || true)
    echo "$h: $($SSH "$h" 'echo "$(nproc) cpus, $(free -m | awk "/Mem:/ {print \$2}") MB, kernel $(uname -r), load $(cut -d" " -f1-3 /proc/loadavg)"' </dev/null)" | tee -a "$OUT/env.txt"
    [[ -n $procs ]] && { log "  still running on $h:"; echo "$procs" | sed 's/^/    /' | tee -a "$LOG"; busy=1; }
    [[ -n $ports ]] && { log "  port in use on $h: $ports"; busy=1; }
  done
  [[ $busy == 0 ]] || { log "Stop: something else is running (above). Wait for it, or ask its owner."; exit 1; }
  if [[ $DEPLOY == 1 ]]; then
    log "== deploy: the sources to ~/$REMOTE_DIR on the six PCs, built there (a few minutes)"
    # A failed build must stop the run: older binaries from an earlier run may still be in place.
    scripts/ssh-cluster.sh deploy 2>&1 | tee -a "$LOG" | tail -8 || { log "Stop: the deploy failed (above)"; exit 1; }
  fi
  for h in "${CLOUD[@]}"; do $SSH "$h" "test -x $REMOTE_DIR/target/release/rm-node" </dev/null || { log "Stop: no rm-node on $h"; exit 1; }; done
  for h in "${CLIENT_IP[@]}"; do $SSH "$h" "test -x $REMOTE_DIR/target/release/rm-p2pcheck -a -x $REMOTE_DIR/target/release/rm-p2pbench" </dev/null || { log "Stop: no rm-p2pcheck or rm-p2pbench on $h"; exit 1; }; done
  [[ -x $BIN/rm-ctl && -x $BIN/rm-p2pcheck ]] || { log "Stop: no rm-ctl or rm-p2pcheck in $BIN on this PC"; exit 1; }
  scripts/ssh-cluster.sh clocks >"$OUT/clocks.txt" 2>&1 || true
  log "clocks: $(tr '\n' ' ' <"$OUT/clocks.txt" | cut -c1-300)"
  if [[ $FAULTS == auto ]]; then
    FAULTS=tc
    for h in "${CLIENT_IP[@]}"; do
      $SSH "$h" "sudo -n tc qdisc show dev \$(ip route get ${CLOUD[0]} | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1)" </dev/null >/dev/null 2>&1 || FAULTS=app
    done
  fi
fi
log "faults on the client PCs: $FAULTS$([[ $FAULTS == app ]] && echo ' (the processes cut themselves off; loss and delay skipped)')"
echo "$FAULTS" >"$OUT/fault-mode.txt"

# ---------------------------------------------------------------------------------------------------
# 0.1: student 1's tests on every PC (the contract, SimLinks, TCP, PeerHost, the bench, this check, and
# student 6's cross-test of the link).
# ---------------------------------------------------------------------------------------------------
TESTS="--test peer_contract --test peer_sim --test peer_tcp --test peer_host --test peer_bench --test peer_check --test p2_link_cross"
if wants 0.1; then
  log "== 0.1 the link's tests on every PC"
  mkdir -p "$OUT/0.1-tests"
  if [[ $LOCAL == 1 ]]; then
    if cargo test --release --lib peer:: >"$OUT/0.1-tests/local.txt" 2>&1 && cargo test --release $TESTS >>"$OUT/0.1-tests/local.txt" 2>&1; then
      result 0.1 0.1-tests PASS "$(grep -c '^test .* ok$' "$OUT/0.1-tests/local.txt") tests on this machine"
    else
      result 0.1 0.1-tests FAIL "see 0.1-tests/local.txt"
    fi
  else
    pids=() hosts=()
    for h in "${CLOUD[@]}" "${CLIENT_IP[@]}"; do
      $SSH "$h" "cd $REMOTE_DIR && . \$HOME/.cargo/env 2>/dev/null; cargo test --release --locked --lib peer:: && cargo test --release --locked $TESTS" </dev/null >"$OUT/0.1-tests/$h.txt" 2>&1 &
      pids+=($!) hosts+=("$h")
    done
    failed=()
    for i in "${!pids[@]}"; do wait "${pids[$i]}" || failed+=("${hosts[$i]}"); done
    if [[ ${#failed[@]} == 0 ]]; then result 0.1 0.1-tests PASS "every test on all six PCs"; else result 0.1 0.1-tests FAIL "failed on ${failed[*]}: see 0.1-tests/"; fi
  fi
fi

# ---------------------------------------------------------------------------------------------------
# The bench (scenarios 2 and 3.1-3.2): on the lab, pingers on client PC A and echoers on client PC B
# (rm-p2pbench --remote-echo / --echo); locally, both in one process.
# ---------------------------------------------------------------------------------------------------
bench_run() { # bench_run SCENARIO LABEL A B RATE
  local sc=$1 label=$2 a=$3 b=$4 rate=$5 run=$OUT/$2 code
  mkdir -p "$run"
  fresh || { result "$sc" "$label" FAIL "no cluster"; return; }
  printf '{"scenario": "%s", "label": "%s", "kind": "bench", "from": %s, "to": %s, "rate": %s, "pairs": %s, "window_s": %s}\n' "$sc" "$label" "$a" "$b" "$rate" "$PAIRS" "$WINDOW" >"$run/run.json"
  local common="--servers $NODES --pairs $PAIRS"
  if [[ $LOCAL == 1 ]]; then
    "$BIN/rm-p2pbench" $common --rate "$rate" --window-s "$WINDOW" --json "$run/bench.json" >"$run/bench.txt" 2>&1
    code=$?
  else
    local d=results/p2-peer/$label ea=${CLIENT_IP[$((a - 1))]} eb=${CLIENT_IP[$((b - 1))]}
    on_client "$b" "mkdir -p $d && { setsid nohup target/release/rm-p2pbench $common --echo --listen 0.0.0.0:18731 --advertise $eb:18731 >$d/echo.log 2>&1 </dev/null & echo \$! >$d/echo.pid; }"
    sleep 3
    on_client "$a" "mkdir -p $d && target/release/rm-p2pbench $common --remote-echo --rate $rate --window-s $WINDOW --listen 0.0.0.0:18732 --advertise $ea:18732 --json $d/bench.json" >"$run/bench.txt" 2>&1
    code=$?
    on_client "$b" "kill \$(cat $d/echo.pid) 2>/dev/null; cat $d/echo.log" >"$run/echo.txt" 2>&1
    on_client "$a" "cat $d/bench.json" >"$run/bench.json" 2>/dev/null || rm -f "$run/bench.json"
  fi
  ctl json >"$run/nodes_after.json" 2>/dev/null || true
  case $code in
    0) result "$sc" "$label" PASS "$(grep -E 'round trip p50' "$run/bench.txt" | tr -s ' ' | cut -c1-120)" ;;
    1) result "$sc" "$label" FAIL "the servers carried P2P: see $label/bench.txt" ;;
    *) result "$sc" "$label" ERROR "rm-p2pbench failed: see $label/bench.txt" ;;
  esac
}

PAIRS_LIST=("1 2" "2 3" "3 1")
[[ $LOCAL == 1 ]] && PAIRS_LIST=("1 2")
for rep in $(seq "$REPEATS"); do
  if wants 2.1; then
    for pr in "${PAIRS_LIST[@]}"; do
      set -- $pr
      bench_run 2.1 "2.1-pc$1-pc$2-r$rep" "$1" "$2" 20
    done
  fi
  if wants 2.2; then
    for rate in 20 80 320; do bench_run 2.2 "2.2-rate$rate-r$rep" 1 2 "$rate"; done
  fi
done

# ---------------------------------------------------------------------------------------------------
# The check runs (scenarios 1, 3.3, 4, 5 and 6): one rm-p2pcheck per client PC, the faults below, then
# rm-p2pcheck verify on all their logs.
#
#   check_run SCENARIO LABEL [OPTIONS] [FAULT ...]
#   OPTIONS: send=S peers=N rate=R dup (duplicates allowed: the frozen-receiver run)
#   FAULT (times in seconds after t0):
#     cut:H:AT:LEN        client PC H cut off (tc loss 100%, or the process's own cut)
#     loss:H:AT:LEN:PCT   delay:H:AT:LEN:MS   (tc only)
#     kill:H:AT:DOWN      the process on H killed (SIGKILL), started again DOWN s later on another port
#     stop:H:AT:LEN       the process on H frozen (SIGSTOP), then resumed (SIGCONT)
#     silence:N:AT:LEN    server N ignores all traffic (rm-ctl silence)
#     srvkill:N:AT:DOWN   server N's process stopped, then restarted
#     srvstop:AT          all three servers stopped, until the end of the run
#     pause:FROM:TO       no sends from FROM to TO
# ---------------------------------------------------------------------------------------------------
start_check() { # start_check H T0 SEND RUNDIR(remote) PORT EXTRA
  local h=$1 t0=$2 send=$3 d=$4 port=$5 extra=$6 ip=${CLIENT_IP[$(( $1 - 1 ))]} net
  if [[ $LOCAL == 1 ]]; then net="--listen 127.0.0.1:$port --advertise 127.0.0.1:$port --local"; else net="--listen 0.0.0.0:$port --advertise $ip:$port"; fi
  local qd qb; qd=$(printf %q "$d"); qb=$(printf %q "$CBIN")
  on_client "$h" "mkdir -p $qd && { setsid nohup $qb run --servers $NODES --host $h --hosts 3 --peers $CPEERS --rate $CRATE --t0-ms $t0 --send-s $send --quiet-s $QUIET $net --out $qd $extra >$qd/h$h-$port.log 2>&1 </dev/null & echo \$! >$qd/h$h.pid; }"
}

record() { echo "$1,$2,$3,$4" >>"$5"; }   # record HOST KIND START END FILE

do_fault() { # do_fault SPEC T0 RUNDIR(remote) SEND FAULTFILE: runs in the background
  local spec=$1 t0=$2 d=$3 send=$4 ff=$5 kind a b c e s
  IFS=: read -r kind a b c e <<<"$spec"
  case $kind in
    cut)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      if [[ $FAULTS == tc ]]; then scripts/ssh-cluster.sh link client "$a" cut $((c * 1000)) >/dev/null 2>&1 || log "  tc cut on client $a failed"; fi
      record "$a" cut "$s" $((s + c * 1000)) "$ff" ;;
    loss|delay)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      scripts/ssh-cluster.sh link client "$a" "$kind" "$e" $((c * 1000)) >/dev/null 2>&1 || log "  tc $kind on client $a failed"
      record "$a" "$kind" "$s" $((s + c * 1000)) "$ff" ;;
    kill)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      on_client "$a" "kill -9 \$(cat $(printf %q "$d")/h$a.pid)"
      sleep "$c"
      start_check "$a" "$t0" "$send" "$d" $((18720 + a)) ""
      record "$a" kill "$s" "$(now_ms)" "$ff" ;;
    stop)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      on_client "$a" "kill -STOP \$(cat $(printf %q "$d")/h$a.pid)"; sleep "$c"; on_client "$a" "kill -CONT \$(cat $(printf %q "$d")/h$a.pid)"
      record "$a" stop "$s" "$(now_ms)" "$ff" ;;
    silence)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      ctl silence --node "$a" --ms $((c * 1000)) >/dev/null 2>&1 || log "  silence of server $a failed"
      record 0 server_silence "$s" $((s + c * 1000)) "$ff" ;;
    srvkill)
      sleep_until $((t0 + b * 1000)); s=$(now_ms)
      cluster kill "$a" >/dev/null 2>&1; sleep "$c"; cluster_restart "$a" >/dev/null 2>&1
      record 0 server_kill "$s" "$(now_ms)" "$ff" ;;
    srvstop)
      sleep_until $((t0 + a * 1000)); s=$(now_ms)
      cluster stop >/dev/null 2>&1
      record 0 servers_stop "$s" $((t0 + (send + QUIET) * 1000)) "$ff" ;;
  esac
}

check_run() {
  local sc=$1 label=$2; shift 2
  local send=$SEND dup="" extra_all="" specs=() h t0 d run=$OUT/$label code
  CPEERS=$PEERS CRATE=$RATE
  for x in "$@"; do
    case $x in
      send=*) send=${x#send=} ;;
      peers=*) CPEERS=${x#peers=} ;;
      rate=*) CRATE=${x#rate=} ;;
      dup) dup="--allow-duplicates" ;;
      pause:*) IFS=: read -r _ p1 p2 <<<"$x"; extra_all="$extra_all --pause $p1:$p2" ;;
      loss:*|delay:*) [[ $FAULTS == tc ]] || { result "$sc" "$label" SKIPPED "loss and delay need tc (passwordless sudo on the client PCs)"; return; }; specs+=("$x") ;;
      *) specs+=("$x") ;;
    esac
  done
  mkdir -p "$run"
  fresh || { result "$sc" "$label" FAIL "no cluster"; return; }
  # The process's own cuts, when tc cannot be used, go on its command line, as one list per host.
  local -A extra cuts
  local ca cl
  for h in 1 2 3; do extra[$h]=$extra_all; cuts[$h]=""; done
  if [[ $FAULTS == app ]]; then
    for x in "${specs[@]}"; do
      if [[ $x == cut:* ]]; then IFS=: read -r _ h ca cl <<<"$x"; cuts[$h]="${cuts[$h]:+${cuts[$h]},}$ca:$cl"; fi
    done
    for h in 1 2 3; do [[ -n ${cuts[$h]} ]] && extra[$h]="${extra[$h]} --app-cut ${cuts[$h]}"; done
  fi
  if [[ $LOCAL == 1 ]]; then d=$run/logs; CBIN=$BIN/rm-p2pcheck; else d=results/p2-peer/$label; CBIN=target/release/rm-p2pcheck; fi
  t0=$(( $(now_ms) + 15000 ))
  local ff=$run/faults.csv
  echo "host,kind,start_ms,end_ms" >"$ff"
  printf '{"scenario": "%s", "label": "%s", "kind": "check", "t0_ms": %s, "send_s": %s, "quiet_s": %s, "peers": %s, "rate": %s, "fault_mode": "%s", "faults": "%s"}\n' \
    "$sc" "$label" "$t0" "$send" "$QUIET" "$CPEERS" "$CRATE" "$FAULTS" "${specs[*]:-}" >"$run/run.json"
  for h in 1 2 3; do start_check "$h" "$t0" "$send" "$d" $((18710 + h)) "${extra[$h]}"; done
  local fpids=()
  for x in "${specs[@]}"; do do_fault "$x" "$t0" "$d" "$send" "$ff" & fpids+=($!); done
  # Wait until every process has ended (the faults' restarts included), up to a minute past the end.
  sleep_until $((t0 + (send + QUIET) * 1000))
  for p in "${fpids[@]}"; do wait "$p"; done
  local deadline=$(( $(now_ms) + 60000 )) left
  while :; do
    left=0
    for h in 1 2 3; do on_client "$h" "kill -0 \$(cat $(printf %q "$d")/h$h.pid) 2>/dev/null" && left=1; done
    [[ $left == 0 || $(now_ms) -gt $deadline ]] && break
    sleep 2
  done
  ctl json >"$run/nodes_after.json" 2>/dev/null || true
  if [[ $LOCAL != 1 ]]; then
    mkdir -p "$run/logs"
    for h in 1 2 3; do rsync -az -e "$SSH" "${CLIENT_IP[$((h - 1))]}:$REMOTE_DIR/$d/" "$run/logs/" >/dev/null 2>&1 || log "  could not fetch the logs of client $h"; done
  fi
  "$BIN/rm-p2pcheck" verify --dir "$run/logs" --faults "$ff" --json "$run/check.json" $dup >"$run/check.txt" 2>&1
  code=$?
  local brief
  brief="$(grep -E '^sends ' "$run/check.txt" | head -1); $(grep -E '^received ' "$run/check.txt" | head -1)"
  case $code in
    0) result "$sc" "$label" "$([[ -n $dup ]] && echo KNOWN-LIMIT || echo PASS)" "$brief" ;;
    1) result "$sc" "$label" FAIL "$brief: see $label/check.txt" ;;
    *) result "$sc" "$label" ERROR "rm-p2pcheck verify failed: see $label/check.txt" ;;
  esac
}

for rep in $(seq "$REPEATS"); do
  wants 4.1 && check_run 4.1 "4.1-nofault-r$rep"
  wants 4.2 && check_run 4.2 "4.2-cut3s-r$rep" "cut:3:$AT:3"
  wants 4.3 && check_run 4.3 "4.3-cut15s-r$rep" "cut:3:$AT:15"
  wants 4.4 && check_run 4.4 "4.4-loss5-r$rep" "loss:3:$AT:20:5"
  wants 4.4 && check_run 4.4 "4.4-loss20-r$rep" "loss:3:$AT:20:20"
  wants 4.5 && check_run 4.5 "4.5-delay100-r$rep" "delay:3:$AT:20:100"
  wants 4.5 && check_run 4.5 "4.5-delay1000-r$rep" "delay:3:$AT:20:1000"
  wants 4.6 && check_run 4.6 "4.6-kill-r$rep" "kill:3:$AT:3"
  wants 4.7 && check_run 4.7 "4.7-idle-r$rep" send=60 "pause:10:50"
  wants 4.8 && check_run 4.8 "4.8-freeze-r$rep" dup "stop:3:$AT:5"
  wants 5.1 && check_run 5.1 "5.1-silence-r$rep" "silence:2:$AT:20"
  wants 5.2 && check_run 5.2 "5.2-srvkill-r$rep" "srvkill:2:$AT:5"
  wants 5.3 && check_run 5.3 "5.3-srvstop-r$rep" "srvstop:$AT"
  wants 5.4 && check_run 5.4 "5.4-silence-restart-r$rep" "silence:2:$AT:20" "kill:3:$((AT + 2)):2"
  wants 6.1 && check_run 6.1 "6.1-many-r$rep" peers=300 rate=1
done

# 6.2: the soak, once: every minute a random fault on a random client PC: a cut of 1-20 s, or (with tc)
# 10% loss for 20 s. The schedule comes from a fixed seed, so a rerun has the same faults.
if wants 6.2; then
  RANDOM=62
  soak=() t=30
  while (( t + 25 < SOAK_MIN * 60 )); do
    h=$(( RANDOM % 3 + 1 ))
    if [[ $FAULTS == tc && $(( RANDOM % 3 )) == 0 ]]; then soak+=("loss:$h:$t:20:10"); else soak+=("cut:$h:$t:$(( RANDOM % 20 + 1 ))"); fi
    t=$((t + 60))
  done
  check_run 6.2 "6.2-soak-${SOAK_MIN}min" send=$((SOAK_MIN * 60)) "${soak[@]}"
fi

cluster stop >/dev/null 2>&1 || true
log "== the report"
python3 tools/p2_peer_report.py "$OUT" 2>&1 | tail -3 | tee -a "$LOG"
tar -czf "$OUT.tar.gz" -C "$(dirname "$OUT")" "$(basename "$OUT")" && sha256sum "$OUT.tar.gz" >"$OUT.tar.gz.sha256"
log "results: $OUT ($(awk -F'\t' 'NR > 1 {n[$3]++} END {for (k in n) printf "%s %d  ", k, n[k]}' "$SUMMARY"))"
log "send back: $OUT.tar.gz and $OUT.tar.gz.sha256"
