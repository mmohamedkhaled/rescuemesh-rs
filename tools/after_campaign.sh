#!/usr/bin/env bash
# Wait for the campaign in ~/rm to finish, then bring ~/rm up to the code that tools/selfcheck.sh
# last verified in ~/rm-test and run the studies that need it (bucket width, election timeouts,
# leadership transfer, lossy links, a long run, cold starts). Start it detached:
#   setsid bash ~/rm-test/tools/after_campaign.sh > /root/after-campaign.log 2>&1 &
# It never stops the campaign: it only waits for the line "campaign done" in its log.
# Results: ~/rm/results/study2 (log: results/study2/study.log). Summary: python3 tools/study_summ.py results/study2
set -u
until grep -q "campaign done" /root/rm/results/campaign.log; do sleep 60; done
sleep 30
echo "campaign finished $(date); updating ~/rm from ~/rm-test"
cd /root/rm || exit 1
scripts/sim6.sh down || true
rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude data-selfcheck --exclude results /root/rm-test/ ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
RUNS=${RUNS:-8} STUDY_OUT=results/study2 bash tools/study.sh bucket election transfer lossy growth coldstart
echo "studies finished $(date)"
