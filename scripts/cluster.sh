#!/usr/bin/env bash
# Start, stop or restart a three-node RescueMesh cloud on this machine.
#
#   scripts/cluster.sh start [extra rm-node options...]
#   scripts/cluster.sh stop
#   scripts/cluster.sh restart N [extra rm-node options...]   restart one node (keeps its data)
#   scripts/cluster.sh kill N                                 kill one node
#   scripts/cluster.sh clean                                  stop and delete all data
#
# Environment: RM_DATA (default data), RM_BASE_PORT (default 7001), RM_BIN (default target/release)
set -euo pipefail
cd "$(dirname "$0")/.."

DATA=${RM_DATA:-data}
BASE=${RM_BASE_PORT:-7001}
BIN=${RM_BIN:-target/release}
CLUSTER="1=127.0.0.1:$BASE,2=127.0.0.1:$((BASE + 1)),3=127.0.0.1:$((BASE + 2))"

start_node() {
  local id=$1; shift
  mkdir -p "$DATA/node$id"
  "$BIN/rm-node" --id "$id" --cluster "$CLUSTER" --data "$DATA/node$id" "$@" \
    >>"$DATA/node$id/stderr.log" 2>&1 &
  echo $! >"$DATA/node$id/pid"
}

stop_node() {
  local id=$1
  if [[ -f "$DATA/node$id/pid" ]]; then
    kill "$(cat "$DATA/node$id/pid")" 2>/dev/null || true
    rm -f "$DATA/node$id/pid"
  fi
}

cmd=${1:-}; shift || true
case "$cmd" in
  start)
    [[ -x "$BIN/rm-node" ]] || cargo build --release
    for id in 1 2 3; do start_node "$id" "$@"; done
    echo "started 3 nodes on ports $BASE-$((BASE + 2)), data in $DATA/"
    ;;
  stop) for id in 1 2 3; do stop_node "$id"; done ;;
  kill) stop_node "$1" ;;
  restart) id=$1; shift; stop_node "$id"; sleep 0.3; start_node "$id" "$@" ;;
  clean) for id in 1 2 3; do stop_node "$id"; done; sleep 0.3; rm -rf "$DATA" ;;
  *) sed -n '2,9p' "$0"; exit 2 ;;
esac
