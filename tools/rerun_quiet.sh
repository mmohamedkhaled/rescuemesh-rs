#!/usr/bin/env bash
# Repeat the experiments that the first full campaign ran while another job loaded the machine
# (imbalance, failure, periodic: load average 15-24 against 5-6 for the rest), on the current code
# and default weights, plus two follow-up studies. Results: results/sim-final3, results/study3.
#   wsl -d Ubuntu -- bash /mnt/e/rescuemesh-rs/rescuemesh-rs/tools/rerun_quiet.sh     (starts detached)
# Refuses to start while a campaign, a study or a node is running. Progress: tools/progress.sh.
set -u
if [[ "${1:-}" != --detached ]]; then
  if pgrep -f "tools/campaign.sh|tools/study.sh|scripts/experiments.sh" >/dev/null || pgrep -x rm-node >/dev/null || pgrep -x rm-load >/dev/null; then
    echo "something is still running; not starting"; exit 1
  fi
  (setsid bash "$0" --detached > /root/rerun-quiet.log 2>&1 &)
  sleep 2; echo "started; log /root/rerun-quiet.log"; exit 0
fi
cd /root/rm || exit 1
scripts/sim6.sh down >/dev/null 2>&1 || true
rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude data-selfcheck --exclude results /mnt/e/rescuemesh-rs/rescuemesh-rs/ ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
echo "== rerun start $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
OUT=results/sim-final3 bash tools/campaign.sh imbalance failure periodic
echo "== experiments done $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"

# Election timeouts between the two that were measured (50-100 gave extra elections, 150-300 twice the gap).
RUNS=8 STUDY_OUT=results/study3 ELECTION_SETS="75 150 25;100 200 33" bash tools/study.sh election

# The new default weights on a healthy cluster, 10 runs each against the old default.
. /root/env6.sh
export CLIENT_CORES=6
ctl() { target/release/rm-ctl --nodes $NODES "$@"; }
for w in "old-default:400,150,50,250,50,100" "new-default:250,100,50,500,50,50"; do
  scripts/sim6.sh clean; scripts/sim6.sh start; sleep 3
  ctl config --weights "${w#*:}" >/dev/null
  for run in $(seq 1 10); do
    scripts/sim6.sh run u1 target/release/rm-load --nodes $NODES run --policy metric --effort 300 --users 16 --requests 6000 --warmup 2 \
      --seed "$run" --run "$run" --label "${w%%:*}" --out "results/study3/weights-healthy/${w%%:*}_r$run" || echo "RUN FAILED"
  done
done
scripts/sim6.sh down
echo "== rerun done $(date) load=$(cut -d' ' -f1-3 /proc/loadavg)"
