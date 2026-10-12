#!/usr/bin/env bash
# One 128-user run from the client machine, with CPU use of the client and the nodes while it runs.
. /root/env6.sh
export CLIENT_CORES=6
scripts/sim6.sh clean; scripts/sim6.sh start >/dev/null; sleep 3
scripts/sim6.sh run u1 target/release/rm-load --nodes $NODES run --users ${1:-128} --duration 14 --label t --out /tmp/t2 2>&1 | tail -2 | cut -c1-200 &
sleep 9
ps -eo pcpu,comm --sort=-pcpu | grep -E "rm-load|rm-node" | head
wait
uptime
