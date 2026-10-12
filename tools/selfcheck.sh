#!/usr/bin/env bash
# Build and test a separate copy (~/rm-test), then check the measurement code against raw data:
# two short runs on a local cluster (one with a silenced coordinator), recomputed by verify_run.py.
# Safe to run while an experiment is using ~/rm: other directory, loopback ports, two spare cores.
set -euo pipefail
mkdir -p ~/rm-test
rsync -a --delete --exclude target --exclude .git --exclude data --exclude data-sim --exclude results /mnt/e/rescuemesh-rs/rescuemesh-rs/ ~/rm-test/
cd ~/rm-test
chmod +x scripts/*.sh tools/*.sh
CORES=${CORES:-18,19}
echo "== release tests"; taskset -c $CORES cargo test --release 2>&1 | grep -E "^(warning|error)|test result: .* [1-9][0-9]* passed|FAILED|panicked" || true
echo "== debug tests";   taskset -c $CORES cargo test 2>&1 | grep -E "^(warning|error)|test result: .* [1-9][0-9]* passed|FAILED|panicked" || true
echo "== measurement check"
export RM_DATA=data-selfcheck RM_BASE_PORT=7301
N=127.0.0.1:7301,127.0.0.1:7302,127.0.0.1:7303
rm -rf results/selfcheck
taskset -c $CORES scripts/cluster.sh clean
taskset -c $CORES scripts/cluster.sh start
sleep 2
taskset -c $CORES target/release/rm-load --nodes $N run --users 8 --requests 2000 --warmup 1 --label plain --out results/selfcheck/plain | tail -1 | cut -c1-150
taskset -c $CORES target/release/rm-load --nodes $N run --users 8 --duration 10 --warmup 1 --silence-at 2 --silence-node leader --silence-ms 3000 --label fault --out results/selfcheck/fault | tail -2 | cut -c1-170
scripts/cluster.sh clean
python3 tools/verify_run.py results/selfcheck/plain results/selfcheck/fault
head -1 results/selfcheck/runs.csv | tr ',' '\n' | tail -6 | tr '\n' ' '; echo
tail -2 results/selfcheck/runs.csv | rev | cut -d, -f1-6 | rev
echo "== periodic agreed faults, one 60 s run, checked against its raw data"
rm -rf results/selfcheck-exp
NODES=$N RUNS=1 OUT=results/selfcheck-exp taskset -c $CORES scripts/experiments.sh quick periodic 2>&1 | grep -E "u16|RUN FAILED|not ready" | cut -c1-160 || true
python3 tools/verify_run.py results/selfcheck-exp/periodic/u16_r1
grep -h -c fault_agreed data-selfcheck/node*/events.jsonl 2>/dev/null | tr '\n' ' '; echo "(fault_agreed events per node)"
tail -1 results/selfcheck-exp/periodic/runs.csv | cut -d, -f20,21,25,27,39,40
scripts/cluster.sh clean
