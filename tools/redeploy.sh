#!/usr/bin/env bash
# Stop any running hunt/cluster, sync the sources from Windows, rebuild, and start tools/hunt2.sh detached.
pkill -f "bash tools/hunt2" ; pkill rm-node; sleep 1; bash /root/rm/scripts/sim6.sh down
cd ~/rm && rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude results /mnt/e/rescuemesh-rs/rescuemesh-rs/ ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
(setsid bash tools/hunt2.sh ${1:-120} ${2:-32} > /root/hunt2.log 2>&1 &)
sleep 1; pgrep -fc "tools/hunt2"
