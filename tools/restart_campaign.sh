#!/usr/bin/env bash
# Start the full campaign again on the code in ~/rm-test (what tools/selfcheck.sh last verified),
# after a run that was cut short. The old results are kept; the new ones go to results/sim-final2,
# and the studies of tools/after_campaign.sh follow when the campaign has finished.
#   wsl -d Ubuntu -- bash /root/rm-test/tools/restart_campaign.sh
# Refuses to start while a campaign, a study or any node is still running.
set -u
if pgrep -f "tools/campaign.sh|tools/study.sh|scripts/experiments.sh" >/dev/null || pgrep -x rm-node >/dev/null || pgrep -x rm-load >/dev/null; then
  echo "something is still running; not starting"; exit 1
fi
cd /root/rm || exit 1
scripts/sim6.sh down >/dev/null 2>&1 || true
[[ -f results/campaign.log ]] && mv results/campaign.log "results/campaign-interrupted-$(date +%m%d-%H%M).log"
rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude data-selfcheck --exclude results /root/rm-test/ ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
export OUT=results/sim-final2
(setsid bash tools/campaign.sh > /root/launch-campaign.log 2>&1 &)
(setsid bash tools/after_campaign.sh > /root/after-campaign.log 2>&1 &)
sleep 3
pgrep -af "tools/campaign.sh|tools/after_campaign.sh" | cut -c1-80
echo "campaign started: results in ~/rm/$OUT, log ~/rm/results/campaign.log"
