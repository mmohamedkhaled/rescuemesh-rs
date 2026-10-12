#!/usr/bin/env bash
# Where the campaign in ~/rm is, and how fast it is going.
L=/root/rm/results/campaign.log
date "+now %H:%M"
grep "^== " "$L"
echo "runs finished: $(grep -c 'req/s' "$L")   failed runs: $(grep -c 'RUN FAILED' "$L")"
for e in imbalance failure periodic prevote scale durability; do
  d=/root/rm/results/sim-final2/$e
  [[ -f $d/runs.csv ]] && echo "$e: $(( $(wc -l < $d/runs.csv) - 1 )) runs"
done
pgrep -f "tools/campaign.sh" >/dev/null && echo "campaign: running" || echo "campaign: NOT running"
pgrep -f "after_campaign.sh" >/dev/null && echo "studies: waiting" || echo "studies: not waiting"
tail -3 /root/after-campaign.log 2>/dev/null
uptime
