#!/usr/bin/env bash
# The Phase 1 measurement campaign on the emulated six machines (3 cloud, 1 client with 6 cores),
# at the specified size: 30 runs of about 10,000 requests for every configuration.
# It takes most of a day. Log: results/campaign.log
#   tools/campaign.sh [experiment ...]      default: imbalance failure periodic prevote scale durability
. /root/env6.sh
export CLIENT_CORES=6 OUT=${OUT:-results/sim-final}
mkdir -p results
exec >>results/campaign.log 2>&1
echo "== campaign start $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
for e in ${*:-imbalance failure periodic prevote scale durability}; do
  echo "== $e start $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
  RUNS=30 scripts/experiments.sh full "$e"
done
# The weight question (design log D42) at the same sample size as everything else.
if [[ $# -eq 0 ]]; then
  echo "== weights start $(date)"
  RUNS=30 STUDY_OUT=results/study30 WEIGHT_SETS="default service-heavy" bash tools/study.sh weights
  exec >>results/campaign.log 2>&1
fi
echo "== campaign done $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
scripts/sim6.sh down
