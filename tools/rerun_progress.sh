#!/usr/bin/env bash
grep "^== " /root/rerun-quiet.log
grep "^== " /root/rm/results/campaign.log | tail -3
for e in imbalance failure periodic; do [ -f /root/rm/results/sim-final3/$e/runs.csv ] && echo "$e: $(( $(wc -l < /root/rm/results/sim-final3/$e/runs.csv) - 1 )) runs"; done
echo "failed runs: $(grep -c "RUN FAILED" /root/rerun-quiet.log)"
uptime
