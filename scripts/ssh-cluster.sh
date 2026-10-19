#!/usr/bin/env bash
# Start, stop and inspect the three cloud peers on three separate machines, over SSH.
# It has the same commands as scripts/cluster.sh and scripts/sim6.sh, so the demo and the
# experiments run unchanged on real machines:
#
#   export CLOUD_HOSTS=me@10.0.0.1,me@10.0.0.2,me@10.0.0.3      # SSH targets, node 1, 2, 3 in order
#   export NODES=10.0.0.1:7001,10.0.0.2:7001,10.0.0.3:7001      # where the nodes listen
#   export CLUSTER=scripts/ssh-cluster.sh MANAGED=1
#   scripts/ssh-cluster.sh deploy          # copy the sources to every cloud machine and build there
#   scripts/ssh-cluster.sh clocks          # how far apart the machines' clocks are
#   scripts/ssh-cluster.sh start           # start rm-node on every cloud machine
#   scripts/demo.sh  /  scripts/experiments.sh full  /  target/release/rm-ctl --nodes $NODES status
#   scripts/ssh-cluster.sh collect results/real-events   # fetch every node's event log
#
# Commands: deploy | deploy-bin | clocks | start [rm-node options] | stop | kill N |
#           restart N [rm-node options] | clean | status | collect DIR
#
# Environment: CLOUD_HOSTS, NODES (required); REMOTE_DIR (default rescuemesh, relative to the
# remote home), RM_DATA (default data), NODE_FLAGS (default --system-cpu: each node measures its
# whole machine), SSH (default "ssh -o BatchMode=yes -o ConnectTimeout=5").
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
[[ ${#HOSTS[@]} == 3 && ${#ADDRS[@]} == 3 ]] || { echo "CLOUD_HOSTS and NODES must name three machines each"; exit 2; }
CL="1=${ADDRS[0]},2=${ADDRS[1]},3=${ADDRS[2]}"

on() { # on N command...   run a shell command on the machine of node N, in the remote directory
  local i=$1; shift
  $SSH "${HOSTS[$((i - 1))]}" "mkdir -p $DIR && cd $DIR && $*" </dev/null
}

start_node() {
  local i=$1; shift
  # setsid and the redirections let the SSH session end while the node keeps running.
  on "$i" "mkdir -p $DATA/node$i && { setsid target/release/rm-node --id $i --cluster $CL --data $DATA/node$i $FLAGS $* >>$DATA/node$i/stderr.log 2>&1 </dev/null & echo \$! >$DATA/node$i/pid; }"
}

stop_node() {
  on "$1" "if [ -f $DATA/node$1/pid ]; then kill \$(cat $DATA/node$1/pid) 2>/dev/null || true; rm -f $DATA/node$1/pid; fi"
}

cmd=${1:-}; shift || true
case "$cmd" in
  deploy)
    # Sources only; each machine builds its own binaries (needs Rust there).
    for i in 1 2 3; do
      h=${HOSTS[$((i - 1))]}
      $SSH "$h" "mkdir -p $DIR" </dev/null
      rsync -az -e "$SSH" --delete --exclude target --exclude .git --exclude data --exclude 'data-*' --exclude results ./ "$h:$DIR/"
      on "$i" "cargo build --release 2>&1 | tail -1"
    done ;;
  deploy-bin)
    # Ready-made binaries from this machine (same CPU architecture and C library as the cloud machines).
    for i in 1 2 3; do
      h=${HOSTS[$((i - 1))]}
      $SSH "$h" "mkdir -p $DIR/target/release" </dev/null
      rsync -az -e "$SSH" target/release/rm-node target/release/rm-ctl "$h:$DIR/target/release/"
    done ;;
  clocks)
    # Each line: the remote clock minus this machine's, in ms, including half an SSH round trip.
    for i in 1 2 3; do
      # Nanoseconds divided down, not %3N: some date implementations ignore the width.
      before=$(( $(date +%s%N) / 1000000 )); remote=$(on "$i" 'echo $(( $(date +%s%N) / 1000000 ))'); after=$(( $(date +%s%N) / 1000000 ))
      echo "node $i (${HOSTS[$((i - 1))]}): $(( remote - (before + after) / 2 )) ms (round trip $(( after - before )) ms)"
    done
    echo "Clocks should agree to well within a second (chrony or NTP; check with: chronyc tracking)." ;;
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
  *) sed -n '2,21p' "$0"; exit 2 ;;
esac
