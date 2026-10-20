#!/usr/bin/env bash
# Checks and measurements for the items closed on Oct 20 (design log D68), in one detached job:
#   1. ~/rm-test: format, lint, release and debug tests, every example run to completion;
#   2. ~/rm, emulated six machines: `cpuload` (real CPU load on one peer, 30 runs per policy) into
#      results/sim-final4, and 5 runs of `periodic` into results/check-d68 to check coordinator_gap_ms;
#   3. every new run recomputed from its raw data (tools/verify_run.py);
#   4. the mutation check, last, so that its builds do not disturb the measurements.
#   wsl -d Ubuntu -- bash /mnt/e/rescuemesh-rs/rescuemesh-rs/tools/close_phase1.sh     (starts detached)
# Log: /root/close-phase1.log. Refuses to start while a campaign, a study or a node is running.
set -u
if [[ "${1:-}" != --detached ]]; then
  if pgrep -f "tools/campaign.sh|tools/study.sh|scripts/experiments.sh" >/dev/null || pgrep -x rm-node >/dev/null || pgrep -x rm-load >/dev/null; then
    echo "something is still running; not starting"; exit 1
  fi
  (setsid bash "$0" --detached > /root/close-phase1.log 2>&1 &)
  sleep 2; echo "started; log /root/close-phase1.log"; exit 0
fi
SRC=/mnt/e/rescuemesh-rs/rescuemesh-rs/
SYNC=(rsync -a --exclude target --exclude .git --exclude data --exclude data-sim --exclude data-selfcheck --exclude results)
stamp() { echo "== $1 $(date '+%F %T') load=$(cut -d' ' -f1-3 /proc/loadavg)"; }

stamp "checks start"
mkdir -p ~/rm-test
"${SYNC[@]}" --delete "$SRC" ~/rm-test/
cd ~/rm-test || exit 1
echo "-- cargo fmt --check"; cargo fmt --check && echo "format OK"
echo "-- cargo clippy"; cargo clippy --release --all-targets 2>&1 | grep -E "^(warning|error)" | sort | uniq -c || echo "no clippy findings"
echo "-- release tests"; cargo test --release 2>&1 | grep -E "^test result|FAILED|panicked|^error"
echo "-- debug tests"; cargo test 2>&1 | grep -E "^test result|FAILED|panicked|^error"
echo "-- examples"
cargo build --release --examples 2>&1 | tail -1
for ex in examples/*.rs; do
  name=$(basename "$ex" .rs)
  if timeout 300 target/release/examples/"$name" >"/root/example-$name.log" 2>&1; then
    echo "example $name OK ($(wc -l <"/root/example-$name.log") lines of output)"
  else
    echo "example $name FAILED (exit $?); see /root/example-$name.log"
  fi
done

stamp "measurements start"
cd /root/rm || exit 1
scripts/sim6.sh down >/dev/null 2>&1 || true
"${SYNC[@]}" "$SRC" ./
chmod +x scripts/*.sh tools/*.sh
cargo build --release 2>&1 | tail -1
. /root/env6.sh
export CLIENT_CORES=6
OUT=results/sim-final4 RUNS=30 scripts/experiments.sh full cpuload 2>&1 | grep -E "RUN FAILED|not ready|error" || true
stamp "cpuload done"
OUT=results/check-d68 RUNS=5 scripts/experiments.sh full periodic 2>&1 | grep -E "RUN FAILED|not ready|error" || true
scripts/sim6.sh down
stamp "measurements done"
python3 tools/verify_run.py --all results/sim-final4 | tail -3
python3 tools/verify_run.py --all results/check-d68 | tail -3

stamp "mutation check start"
cd ~/rm-test && python3 tools/mutation_check.py
stamp "all done"
