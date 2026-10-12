#!/usr/bin/env bash
pkill -f "bash tools/hunt2"; pkill rm-node; sleep 1
cd /root/rm; bash scripts/sim6.sh down
cargo test --release 2>&1 | grep -E "test result: .* [1-9][0-9]* passed|FAILED"
[ -d results/sim-full ] && mv results/sim-full results/sim-full-run1-jittered-netem
[ -f results/campaign.log ] && mv results/campaign.log results/campaign-run1.log
rm -rf results/hunt
ls results
