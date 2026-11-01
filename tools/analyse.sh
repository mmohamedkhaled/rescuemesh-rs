#!/usr/bin/env bash
# Summaries, checks and figures for a finished campaign and its studies, in ~/rm.
#   bash tools/analyse.sh [campaign dir] [studies dir] [weights dir]
# Prints everything to stdout; figures go to <campaign dir>/figures (scripts/plot.py).
cd /root/rm || exit 1
C=${1:-results/sim-final2}
S=${2:-results/study2}
W=${3:-results/study30}
echo "######## summary of $C"
python3 tools/summ.py "$C"
echo "######## raw-data check of $C"
python3 tools/verify_run.py --all "$C" | grep -v "^OK " | tail -15
echo "######## aggregates"
for e in imbalance failure recovery periodic prevote scale durability cpuload; do
  [[ -f $C/$e/runs.csv ]] && target/release/rm-load aggregate --in $C/$e/runs.csv
done
echo "######## studies $S"
python3 tools/study_summ.py "$S"
echo "######## weights $W"
python3 tools/study_summ.py "$W"
echo "######## figures"
python3 scripts/plot.py "$C" 2>&1 | tail -3
ls "$C/figures" 2>/dev/null
