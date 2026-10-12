. /root/env6.sh
for i in 1 2 3 4; do target/release/rm-ctl --nodes $NODES status | tail -3 | cut -c1-120; echo; sleep 2; done
for i in 1 2 3; do echo "node$i slow/loop events:"; grep -hE "slow_loop|slow_events|slow_fsync" data-sim/node$i/events.jsonl | tail -3 | cut -c1-160; done
echo; tail -c 600 data-sim/node2/events.jsonl
