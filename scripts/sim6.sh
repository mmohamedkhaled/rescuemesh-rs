#!/usr/bin/env bash
# Emulate the six demo machines on one Linux host with network namespaces.
#
#   sudo scripts/sim6.sh up           3 cloud + 3 client "machines" on a bridge, 10.10.0.0/24
#   sudo scripts/sim6.sh start [opts] start rm-node in each cloud namespace
#   sudo scripts/sim6.sh stop | kill N | restart N [opts] | clean
#   sudo scripts/sim6.sh run NS cmd   run any command inside namespace c1..c3 / u1..u3
#   sudo scripts/sim6.sh link NS cut|heal|loss PCT|delay MS|show [FOR_MS]
#                                     fault on one machine's link, both directions (design log D144):
#                                     cut drops everything (connections stay open, as in a partition),
#                                     loss drops PCT % of packets, delay adds a constant MS; heal puts
#                                     the normal link back. With FOR_MS it heals by itself after that long.
#   sudo scripts/sim6.sh down         remove everything
#
# Each machine has its own network stack and address, its own data directory and its own CPU cores
# (taskset). Links get a small delay (NETEM, default "delay 0.2ms limit 100000"; netem drops packets beyond its default 1000-packet queue, which a 2 MB catch-up burst exceeds; and it reorders packets whenever it adds jitter, which makes TCP stall, so the delay is constant) so that they are not
# loopback. Not emulated: separate disks (all share one), separate memory, separate clocks unless
# faketime is installed (SKEW_c1=+3 and so on, in seconds), and per-machine /proc/stat, so run the
# nodes without --system-cpu here.
#
# Environment: RM_DATA (default data-sim), RM_BIN (default target/release), NETEM, CLOUD_CORES (4 per
# node, from 0), CLIENT_CORES (2 per client, after the cloud cores).
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $EUID == 0 ]] || { echo "run as root (sudo)"; exit 1; }

DATA=${RM_DATA:-data-sim}
BIN=${RM_BIN:-target/release}
NETEM=${NETEM:-delay 0.2ms limit 100000}
CC=${CLOUD_CORES:-4}
UC=${CLIENT_CORES:-2}
BR=rmbr
PORT=7001
CLUSTER="1=10.10.0.1:$PORT,2=10.10.0.2:$PORT,3=10.10.0.3:$PORT"

addr() { case $1 in c1) echo 10.10.0.1;; c2) echo 10.10.0.2;; c3) echo 10.10.0.3;; u1) echo 10.10.0.11;; u2) echo 10.10.0.12;; u3) echo 10.10.0.13;; esac; }
cores() {
  case $1 in
    c1) echo "0-$((CC - 1))";; c2) echo "$CC-$((2 * CC - 1))";; c3) echo "$((2 * CC))-$((3 * CC - 1))";;
    u1) echo "$((3 * CC))-$((3 * CC + UC - 1))";; u2) echo "$((3 * CC + UC))-$((3 * CC + 2 * UC - 1))";; u3) echo "$((3 * CC + 2 * UC))-$((3 * CC + 3 * UC - 1))";;
  esac
}

up() {
  ip link show $BR >/dev/null 2>&1 && { echo "already up"; return; }
  ip link add $BR type bridge
  ip addr add 10.10.0.254/24 dev $BR
  ip link set $BR up
  for ns in c1 c2 c3 u1 u2 u3; do
    ip netns add $ns
    ip link add "v$ns" type veth peer name eth0 netns $ns
    ip link set "v$ns" master $BR up
    ip -n $ns addr add "$(addr $ns)/24" dev eth0
    ip -n $ns link set eth0 up
    ip -n $ns link set lo up
    [[ -n "$NETEM" ]] && { tc qdisc add dev "v$ns" root netem $NETEM; ip netns exec $ns tc qdisc add dev eth0 root netem $NETEM; }
  done
  echo "up: cloud 10.10.0.1-3:$PORT, clients 10.10.0.11-13, host 10.10.0.254"
}

down() {
  stop_all
  for ns in c1 c2 c3 u1 u2 u3; do ip netns del $ns 2>/dev/null || true; ip link del "v$ns" 2>/dev/null || true; done
  ip link del $BR 2>/dev/null || true
}

# Prefix that runs a command on one machine: namespace, cores, and optional clock skew.
on() {
  local ns=$1; shift
  local skew_var="SKEW_$ns" pre=()
  if [[ -n "${!skew_var:-}" ]] && command -v faketime >/dev/null; then pre=(faketime -f "${!skew_var}s"); fi
  ip netns exec "$ns" taskset -c "$(cores "$ns")" "${pre[@]}" "$@"
}

start_node() {
  local id=$1; shift
  local ns=c$id
  mkdir -p "$DATA/node$id"
  on $ns "$BIN/rm-node" --id "$id" --cluster "$CLUSTER" --data "$DATA/node$id" "$@" >>"$DATA/node$id/stderr.log" 2>&1 &
  echo $! >"$DATA/node$id/pid"
}

stop_node() {
  if [[ -f "$DATA/node$1/pid" ]]; then kill "$(cat "$DATA/node$1/pid")" 2>/dev/null || true; rm -f "$DATA/node$1/pid"; fi
  # Under faketime the recorded PID is the wrapper's and the node is its child, so also stop
  # whatever is still running inside the machine's namespace. A node left behind keeps the port,
  # and the next start then fails with "Address already in use".
  local left; left=$(ip netns pids "c$1" 2>/dev/null || true)
  [[ -n "$left" ]] && kill $left 2>/dev/null || true
}
stop_all() { for id in 1 2 3; do stop_node $id; done; }

# Faults on one machine's link (design log D144). Both ends of the machine's veth pair get the same
# netem, so both directions are affected. The delay stays constant and the queue limit stays high:
# jitter reorders packets and the default 1000-packet queue drops them, and both look like protocol
# bugs (handover, trap 6). heal restores the normal link ($NETEM).
link() {
  local ns=$1 what=${2:-show} arg=${3:-} for_ms=${4:-}
  case $ns in c1|c2|c3|u1|u2|u3) ;; *) echo "link: unknown machine $ns (c1..c3, u1..u3)"; exit 2;; esac
  local spec
  case $what in
    cut) spec="$NETEM loss 100%"; for_ms=$arg ;;
    heal) spec="$NETEM" ;;
    loss) [[ -n "$arg" ]] || { echo "link $ns loss PCT"; exit 2; }; spec="$NETEM loss ${arg}%" ;;
    delay) [[ -n "$arg" ]] || { echo "link $ns delay MS"; exit 2; }; spec="delay ${arg}ms limit 100000" ;;
    show) tc qdisc show dev "v$ns"; ip netns exec "$ns" tc qdisc show dev eth0; return ;;
    *) echo "link $ns cut|heal|loss PCT|delay MS|show [FOR_MS]"; exit 2 ;;
  esac
  # A heal timer left by an earlier "FOR_MS" fault on this machine is cancelled first: it would end
  # this fault early (design log D145; the likely cause of the 885 ms heal in D144).
  local timer="$DATA/link-heal-$ns.pid"
  if [[ -f $timer ]]; then
    kill "$(cat "$timer")" 2>/dev/null || true
    rm -f "$timer"
  fi
  tc qdisc replace dev "v$ns" root netem $spec
  ip netns exec "$ns" tc qdisc replace dev eth0 root netem $spec
  echo "$(date +%s%3N) link $ns $what ${arg} ${for_ms}" >>"$DATA/link-faults.log"
  if [[ -n "$for_ms" && $what != heal ]]; then
    # Heal in the background, so a scenario script can go on while the fault lasts. The timer heals
    # only if it is still the one registered for this machine.
    (
      sleep "$(awk -v ms="$for_ms" 'BEGIN { printf "%.3f", ms / 1000 }')"
      if [[ "$(cat "$timer" 2>/dev/null)" == "$BASHPID" ]]; then
        rm -f "$timer"
        tc qdisc replace dev "v$ns" root netem $NETEM
        ip netns exec "$ns" tc qdisc replace dev eth0 root netem $NETEM
        echo "$(date +%s%3N) link $ns heal (timer)" >>"$DATA/link-faults.log"
      fi
    ) >/dev/null 2>&1 &
    echo $! >"$timer"
  fi
}

cmd=${1:-}; shift || true
case "$cmd" in
  up) up ;;
  down) down ;;
  start) up; for id in 1 2 3; do start_node $id "$@"; done; echo "started 3 nodes in namespaces c1-c3, data in $DATA/" ;;
  stop) stop_all ;;
  kill) stop_node "$1" ;;
  restart) id=$1; shift; stop_node "$id"; sleep 0.3; start_node "$id" "$@" ;;
  clean) stop_all; sleep 0.3; rm -rf "$DATA" ;;
  run) ns=$1; shift; on "$ns" "$@" ;;
  link) mkdir -p "$DATA"; link "$@" ;;
  *) sed -n '2,19p' "$0"; exit 2 ;;
esac
