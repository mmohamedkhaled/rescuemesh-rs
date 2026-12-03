#!/usr/bin/env bash
# Start, stop and inspect the three cloud peers on three separate machines over SSH, and run the
# load from the client machines. It has the same commands as scripts/cluster.sh and
# scripts/sim6.sh, so the demo and the experiments run unchanged on real machines:
#
#   export CLOUD_HOSTS=cloud1,cloud2,cloud3                     # SSH targets, node 1, 2, 3 in order
#   export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001      # where the nodes listen
#   export CLIENT_HOSTS=client1,client2,client3                 # SSH targets of the load machines
#   export CLUSTER=scripts/ssh-cluster.sh MANAGED=1
#   scripts/ssh-cluster.sh deploy          # copy the sources to every machine and build there
#   scripts/ssh-cluster.sh clocks          # how far apart the machines' clocks are
#   scripts/ssh-cluster.sh start           # start rm-node on every cloud machine
#   scripts/ssh-cluster.sh ctl status      # rm-ctl, run on the first client machine
#   scripts/ssh-cluster.sh load r1 --users 32 --duration 60   # rm-load on every client machine at once
#   scripts/ssh-cluster.sh fetch results/physical             # the client machines' results
#   scripts/ssh-cluster.sh collect results/real-events        # every node's event log
#
# Commands: deploy | deploy-bin | clocks | start [rm-node options] | stop | kill N |
#           restart N [rm-node options] | clean | status | collect DIR |
#           ctl COMMAND | load LABEL [rm-load options] | fetch DIR |
#           link client|cloud N cut|heal|loss PCT|delay MS|show [FOR_MS]
#
# link (design log D144) puts a fault on one machine's outgoing traffic with tc netem, so it needs
# passwordless sudo there (sudo -n) and the interface toward the cloud, found by itself or set in
# LINK_IFACE. Outgoing only: a cut stops the machine's packets and its TCP acknowledgements, which
# stalls its connections in both directions; loss and delay act on one direction. Without sudo, use
# the clients' own switch instead (rm-load --cut-at, Client::set_cut).
#
# Environment: CLOUD_HOSTS, NODES (required); CLIENT_HOSTS (for ctl, load and fetch; deploy and
# clocks include them); REMOTE_DIR (default rescuemesh, relative to the remote home); RM_DATA
# (default data); NODE_FLAGS (default --system-cpu: each node measures its whole machine; add
# --resources directory for directory mode, and load then hosts DIR_CLIENTS resource clients,
# default 700, on each client machine); RESOURCES (cloud mode: the pool load tops up first,
# default 4000); NODE_ENV (variables for the nodes' environment, e.g. RM_TRACE_DIR=data/trace); SSH (default
# "ssh -o BatchMode=yes -o ConnectTimeout=5").
set -euo pipefail
cd "$(dirname "$0")/.."

: "${CLOUD_HOSTS:?set CLOUD_HOSTS=user@host1,user@host2,user@host3 (node 1, 2, 3 in order)}"
: "${NODES:?set NODES=host1:port,host2:port,host3:port (where the nodes listen)}"
DIR=${REMOTE_DIR:-rescuemesh}
DATA=${RM_DATA:-data}
FLAGS=${NODE_FLAGS:---system-cpu}
SSH=${SSH:-ssh -o BatchMode=yes -o ConnectTimeout=5}
IFS=, read -ra HOSTS <<<"$CLOUD_HOSTS"
IFS=, read -ra ADDRS <<<"$NODES"
IFS=, read -ra CLIENTS <<<"${CLIENT_HOSTS:-}"
[[ ${#HOSTS[@]} == 3 && ${#ADDRS[@]} == 3 ]] || { echo "CLOUD_HOSTS and NODES must name three machines each"; exit 2; }
CL="1=${ADDRS[0]},2=${ADDRS[1]},3=${ADDRS[2]}"
# The cloud machines, then the clients. Bash 3.2 (macOS) calls an empty array unbound, hence the +.
ALL=("${HOSTS[@]}" ${CLIENTS[@]+"${CLIENTS[@]}"})

run_on() { # run_on HOST command...   run a shell command on HOST, in the remote directory
  local h=$1; shift
  $SSH "$h" "mkdir -p $DIR && cd $DIR && $*" </dev/null
}

on() { # on N command...   the same on the machine of node N
  local i=$1; shift
  run_on "${HOSTS[$((i - 1))]}" "$@"
}

need_clients() {
  [[ ${#CLIENTS[@]} -gt 0 ]] || { echo "set CLIENT_HOSTS=client1,client2,client3 (SSH targets of the load machines)"; exit 2; }
}

# Milliseconds on this machine. Not date +%s%N: macOS date has no %N.
now_ms() { perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'; }

start_node() {
  local i=$1; shift
  # setsid and the redirections let the SSH session end while the node keeps running. The file limit
  # is raised to the machine's maximum: thousands of subscribers each hold a connection (D145).
  on "$i" "mkdir -p $DATA/node$i && { ulimit -n \$(ulimit -Hn) 2>/dev/null; setsid env ${NODE_ENV:-} target/release/rm-node --id $i --cluster $CL --data $DATA/node$i $FLAGS $* >>$DATA/node$i/stderr.log 2>&1 </dev/null & echo \$! >$DATA/node$i/pid; }"
}

stop_node() {
  on "$1" "if [ -f $DATA/node$1/pid ]; then kill \$(cat $DATA/node$1/pid) 2>/dev/null || true; rm -f $DATA/node$1/pid; fi"
}

deploy_to() { # deploy_to HOST   the sources to HOST, then a release build there
  local h=$1
  $SSH "$h" "mkdir -p $DIR" </dev/null
  # What git would commit, uncommitted edits included. Files the repository ignores (build output,
  # data, results, private notes) stay on this machine, and are kept, not deleted, on the other.
  rsync -az -e "$SSH" --delete --filter=':- .gitignore' --exclude .git ./ "$h:$DIR/"
  # A non-interactive SSH shell stops early in ~/.bashrc, before the line that puts cargo on the PATH.
  run_on "$h" "echo '$REV' >REVISION; . \$HOME/.cargo/env 2>/dev/null; cargo build --release --locked >build.log 2>&1 && echo \"built $REV with \$(rustc --version)\" || { tail -20 build.log; exit 1; }"
}

client_addr() { # client_addr INDEX HOST   the address the cloud machines reach that client at
  if [[ -n ${CLIENT_ADDRS:-} ]]; then
    local a
    IFS=, read -ra a <<<"$CLIENT_ADDRS"
    echo "${a[$1]}"
  else
    run_on "$2" "ip route get ${ADDRS[0]%:*} | sed -n 's/.* src \([0-9.]*\).*/\1/p'"
  fi
}

cmd=${1:-}; shift || true
case "$cmd" in
  deploy)
    # Every machine at once; each builds its own binaries (needs Rust there).
    REV=$(git describe --always --dirty 2>/dev/null || echo unknown)
    pids=()
    for h in "${ALL[@]}"; do
      ( deploy_to "$h" 2>&1 | sed "s/^/$h: /" ) &
      pids+=($!)
    done
    ok=1
    for p in "${pids[@]}"; do wait "$p" || ok=0; done
    [[ $ok == 1 ]] || { echo "the deploy failed on a machine above"; exit 1; }
    echo "$REV built on ${#ALL[@]} machines" ;;
  deploy-bin)
    # Ready-made binaries from this machine (same CPU architecture and C library as the cloud machines).
    for i in 1 2 3; do
      h=${HOSTS[$((i - 1))]}
      $SSH "$h" "mkdir -p $DIR/target/release" </dev/null
      rsync -az -e "$SSH" target/release/rm-node target/release/rm-ctl "$h:$DIR/target/release/"
    done ;;
  clocks)
    # Each line: the remote clock minus this machine's, in ms, including half an SSH round trip.
    for h in "${ALL[@]}"; do
      # Nanoseconds divided down, not %3N: some date implementations ignore the width.
      before=$(now_ms); remote=$(run_on "$h" 'echo $(( $(date +%s%N) / 1000000 ))'); after=$(now_ms)
      echo "$h: $(( remote - (before + after) / 2 )) ms (round trip $(( after - before )) ms)"
    done
    echo "The lines should agree with each other to well within a second (on each machine: timedatectl)." ;;
  start) for i in 1 2 3; do start_node "$i" "$@"; done; echo "started 3 nodes: $CL" ;;
  stop) for i in 1 2 3; do stop_node "$i"; done ;;
  kill) stop_node "$1" ;;
  restart) i=$1; shift; stop_node "$i"; sleep 0.3; start_node "$i" "$@" ;;
  clean) for i in 1 2 3; do stop_node "$i"; done; sleep 0.3; for i in 1 2 3; do on "$i" "rm -rf $DATA"; done ;;
  status) for i in 1 2 3; do echo "node $i: $(on "$i" "if [ -f $DATA/node$i/pid ] && kill -0 \$(cat $DATA/node$i/pid) 2>/dev/null; then echo running; else echo stopped; fi")"; done ;;
  collect)
    out=${1:?collect DIR}
    for i in 1 2 3; do
      mkdir -p "$out/node$i"
      rsync -az -e "$SSH" "${HOSTS[$((i - 1))]}:$DIR/$DATA/node$i/events.jsonl" "${HOSTS[$((i - 1))]}:$DIR/$DATA/node$i/stderr.log" "$out/node$i/" || true
    done
    echo "event logs in $out/node1..3" ;;
  ctl)
    # On the first client machine, which reaches the nodes' port even when this machine's network
    # does not. -t gives it a terminal, so Ctrl+C stops "ctl watch" there too.
    need_clients
    $SSH -t "${CLIENTS[0]}" "cd $DIR && target/release/rm-ctl --nodes $NODES $*" ;;
  load)
    # rm-load on every client machine at once, each with its own seed. The raw results stay on each
    # machine in results/physical/clientN/LABEL until fetch; the printed output comes here.
    label=${1:?load LABEL [rm-load options]}; shift
    need_clients
    extra="$*"
    if [[ " $FLAGS " == *" --resources directory "* ]]; then
      mode=directory
    else
      mode=cloud
      # The shared pool, topped up once from one machine; the runs then offer none (--resources 0).
      have=$(run_on "${CLIENTS[0]}" "target/release/rm-ctl --nodes $NODES json" | python3 -c 'import json, sys; print(max([s["resources"] for s in json.load(sys.stdin) if s] or [0]))')
      want=${RESOURCES:-4000}
      if (( have < want )); then run_on "${CLIENTS[0]}" "target/release/rm-load --nodes $NODES seed --resources $((want - have)) --seed 100"; fi
    fi
    pids=()
    for i in "${!CLIENTS[@]}"; do
      h=${CLIENTS[$i]}; n=$((i + 1)); out=results/physical/client$n/$label
      if run_on "$h" "test -e $out"; then echo "$h already has $out: choose a new label"; exit 2; fi
      opts="--seed $((n * 101)) --label ${label}_client$n --out $out --resources 0"
      if [[ $mode == directory ]]; then
        # This machine hosts resource clients, and the servers connect to it to claim them: it must
        # advertise its LAN address, not rm-load's default 127.0.0.1.
        addr=$(client_addr "$i" "$h")
        [[ -n $addr ]] || { echo "cannot tell which address $h uses toward ${ADDRS[0]%:*}"; exit 2; }
        port=$((7099 + n))
        opts+=" --resource-clients ${DIR_CLIENTS:-700} --claims-listen 0.0.0.0:$port --claims-advertise $addr:$port"
      fi
      mkdir -p "results/physical/client$n"
      echo "$h ($mode mode): rm-load run $opts $extra"
      run_on "$h" "target/release/rm-load --nodes $NODES run $opts $extra" >"results/physical/client$n/$label.out" 2>&1 &
      pids+=($!)
    done
    ok=1
    for p in "${pids[@]}"; do wait "$p" || ok=0; done
    for i in "${!CLIENTS[@]}"; do echo "== ${CLIENTS[$i]}"; tail -n 4 "results/physical/client$((i + 1))/$label.out"; done
    [[ $ok == 1 ]] || { echo "rm-load failed on a machine above: results/physical/client*/$label.out"; exit 1; }
    echo "the raw results are still on the client machines: $0 fetch results/physical" ;;
  fetch)
    # Each client machine's results/physical/clientN into DIR/clientN: kept apart, since each
    # machine has its own runs.csv.
    out=${1:?fetch DIR}
    need_clients
    for i in "${!CLIENTS[@]}"; do
      n=$((i + 1))
      mkdir -p "$out/client$n"
      rsync -az -e "$SSH" "${CLIENTS[$i]}:$DIR/results/physical/client$n/" "$out/client$n/" || true
    done
    echo "results in $out/client1..${#CLIENTS[@]}; recomputed from the raw data by: python3 tools/verify_run.py --all $out" ;;
  link)
    # link client|cloud N cut|heal|loss PCT|delay MS|show [FOR_MS]   (design log D144)
    kind=${1:?link client|cloud N ...}; n=${2:?link client|cloud N ...}; what=${3:-show}; arg=${4:-}; for_ms=${5:-}
    case $kind in
      client) need_clients; h=${CLIENTS[$((n - 1))]:?no client machine $n} ;;
      cloud) h=${HOSTS[$((n - 1))]:?no cloud machine $n} ;;
      *) echo "link client|cloud N ..."; exit 2 ;;
    esac
    [[ $what == cut ]] && for_ms=$arg
    case $what in
      cut) spec="loss 100%" ;;
      loss) spec="loss ${arg:?loss PCT}%" ;;
      delay) spec="delay ${arg:?delay MS}ms limit 100000" ;;
      heal|show) spec="" ;;
      *) echo "link client|cloud N cut|heal|loss PCT|delay MS|show [FOR_MS]"; exit 2 ;;
    esac
    # The interface that carries traffic toward node 1.
    iface="${LINK_IFACE:-\$(ip route get ${ADDRS[0]%:*} | sed -n 's/.* dev \([^ ]*\).*/\1/p' | head -1)}"
    # A heal timer left on the machine by an earlier FOR_MS fault is cancelled first, so it cannot end
    # this fault early (design log D145). Its PID is kept in /tmp/rm-link-heal.pid there.
    cancel="kill \$(cat /tmp/rm-link-heal.pid 2>/dev/null) 2>/dev/null; rm -f /tmp/rm-link-heal.pid"
    case $what in
      show) remote="tc qdisc show dev $iface" ;;
      heal) remote="$cancel; sudo -n tc qdisc del dev $iface root 2>/dev/null; true" ;;
      *) remote="$cancel; sudo -n tc qdisc replace dev $iface root netem $spec" ;;
    esac
    if [[ -n $for_ms && $what != heal && $what != show ]]; then
      # Heal on the machine itself, so the fault ends on time even if this connection drops.
      secs=$(awk -v ms="$for_ms" 'BEGIN { printf "%.3f", ms / 1000 }')
      remote="$remote && (nohup sh -c \"sleep $secs; rm -f /tmp/rm-link-heal.pid; sudo -n tc qdisc del dev $iface root\" >/dev/null 2>&1 & echo \$! >/tmp/rm-link-heal.pid)"
    fi
    run_on "$h" "$remote" || { echo "link on $h failed: it needs passwordless sudo for tc (or use rm-load --cut-at)"; exit 1; }
    echo "$(now_ms) link $kind $n $what $arg $for_ms" >>link-faults.log
    echo "$h: $what $arg${for_ms:+ for $for_ms ms}" ;;
  *) sed -n '2,34p' "$0"; exit 2 ;;
esac
