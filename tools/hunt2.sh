#!/usr/bin/env bash
# Repeat the failure experiment (32 users, silent coordinator) on one long-lived emulated cluster until
# a node stops answering, then keep its logs. Usage: tools/hunt2.sh [runs] [users]
. /root/env6.sh
export CLIENT_CORES=6
scripts/sim6.sh clean; scripts/sim6.sh start >/dev/null; sleep 3
for run in $(seq 1 ${1:-60}); do
  ms=$(( 2000 + (run * 7919 + ${2:-32} * 104729) % 18001 ))
  scripts/sim6.sh run u1 target/release/rm-load --nodes $NODES run --policy metric --effort 300 --users ${2:-32} --duration $(( ms / 1000 + 12 )) --warmup 2 \
    --silence-at 4 --silence-node leader --silence-ms $ms --seed $run --run $run --label h --out results/hunt/r$run 2>&1 | grep -E "fault:|cluster|h  " | cut -c1-200
  sleep 3
  if target/release/rm-ctl --nodes $NODES status 2>&1 | grep -qiE "unreach|down|-  *-"; then :; fi
  n=$(target/release/rm-ctl --nodes $NODES status 2>&1 | grep -c "ready")
  echo "run $run ms=$ms ready_nodes=$n load=$(cut -d' ' -f1 /proc/loadavg)"
  if [ "$n" -lt 3 ]; then echo "STOP"; target/release/rm-ctl --nodes $NODES status; sleep 7200; break; fi
done
