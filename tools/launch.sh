#!/usr/bin/env bash
# Sync sources from the Windows checkout, rebuild, and start one tool detached: tools/launch.sh study.sh [args]
pkill -f "bash tools/hunt2"; pkill -f "bash tools/study"; pkill -f "bash tools/campaign"; pkill -f "scripts/experiments.sh"; pkill rm-load; pkill rm-node; sleep 1
cd /root/rm && bash scripts/sim6.sh down
rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude results /mnt/e/rescuemesh-rs/rescuemesh-rs/ ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
t=$1; shift
(setsid bash tools/$t "$@" > /root/launch-$t.log 2>&1 &)
sleep 2; echo "started $t"
