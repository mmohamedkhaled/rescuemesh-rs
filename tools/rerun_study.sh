#!/usr/bin/env bash
# Run the clock-skew study again from scratch (after a change to how timeouts are measured).
cd /root/rm
rm -rf results/study/skew
sed -i 's/^== study done.*//' results/study/study.log
exec bash tools/study.sh skew
