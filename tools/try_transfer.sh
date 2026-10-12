#!/usr/bin/env bash
# A quick look at leadership transfer and the newer result columns on a local cluster in ~/rm-test
# (loopback ports 7301-7303, two spare cores). Safe while an experiment is using ~/rm.
#   tools/try_transfer.sh [runs]      default 3 runs of each kind
set -euo pipefail
cd ~/rm-test
CORES=${CORES:-18,19}
RUNS=${1:-3}
export RM_DATA=data-selfcheck RM_BASE_PORT=7301
N=127.0.0.1:7301,127.0.0.1:7302,127.0.0.1:7303
rm -rf results/try-transfer
taskset -c $CORES scripts/cluster.sh clean
taskset -c $CORES scripts/cluster.sh start
sleep 2
for run in $(seq 1 $RUNS); do
  taskset -c $CORES target/release/rm-load --nodes $N run --users 8 --duration 8 --warmup 1 --transfer-at 3 --run $run --label transfer --out results/try-transfer/transfer_r$run >/dev/null
  taskset -c $CORES target/release/rm-load --nodes $N run --users 8 --duration 10 --warmup 1 --silence-at 2 --silence-node leader --silence-ms 3000 --run $run --label failure --out results/try-transfer/failure_r$run >/dev/null
  sleep 2
done
target/release/rm-ctl --nodes $N transfer --to 1 || true
sleep 1
target/release/rm-ctl --nodes $N status | cut -c1-40
python3 tools/verify_run.py --all results/try-transfer | tail -1
python3 - <<'PY'
import csv
for r in csv.DictReader(open("results/try-transfer/runs.csv")):
    print({k: r[k] for k in ("label", "failed", "elections", "max_gap_ms", "coordinator_gap_ms", "bid_age_ms", "reassignments", "consistent")})
PY
scripts/cluster.sh clean
