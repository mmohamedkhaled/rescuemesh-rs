#!/usr/bin/env bash
# Replace the waiting after_campaign.sh with the version in ~/rm-test (after its list of studies
# changed). Does not touch the campaign.
for pid in $(pgrep -f "after_campaign.sh"); do kill "$pid" 2>/dev/null; done
sleep 1
cd /root/rm || exit 1
(setsid bash /root/rm-test/tools/after_campaign.sh > /root/after-campaign.log 2>&1 &)
sleep 2
echo "waiting: $(pgrep -f after_campaign.sh | tr '\n' ' ')"
echo "campaign: $(pgrep -f 'tools/campaign.sh' | tr '\n' ' ')"
grep "^== " /root/rm/results/campaign.log | tail -2
echo "failed runs: $(grep -c 'RUN FAILED' /root/rm/results/campaign.log)"
uptime
