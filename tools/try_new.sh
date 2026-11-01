#!/usr/bin/env bash
# A quick look at the newer measurements on a local cluster in ~/rm-test (loopback ports
# 7301-7303, two spare cores): lossy links, the per-second sampler, CPU and memory per run, and
# the first reassigned completion after a fault. Safe while an experiment is using ~/rm.
set -euo pipefail
cd ~/rm-test
CORES=${CORES:-18,19}
export RM_DATA=data-selfcheck RM_BASE_PORT=7301
N=127.0.0.1:7301,127.0.0.1:7302,127.0.0.1:7303
rm -rf results/try-new
taskset -c $CORES scripts/cluster.sh clean
taskset -c $CORES scripts/cluster.sh start
sleep 2
load() { taskset -c $CORES target/release/rm-load --nodes $N run "$@" >/dev/null; }
load --users 8 --duration 20 --warmup 1 --sample-ms 1000 --label sampled --out results/try-new/growth/r1
load --users 8 --requests 2000 --warmup 1 --label loss0 --out results/try-new/lossy/l0_r1
load --users 8 --requests 2000 --warmup 1 --chaos-drop 5 --chaos-dup 5 --label loss5 --out results/try-new/lossy/l5_r1
load --users 8 --requests 2000 --warmup 1 --chaos-drop 10 --chaos-dup 10 --label loss10 --out results/try-new/lossy/l10_r1
# A worker with work in hand goes silent, so that something has to be reassigned.
load --policy static --users 8 --duration 10 --warmup 1 --silence-at 2 --silence-node 3 --silence-ms 3000 --label reassign --out results/try-new/failure/r1
target/release/rm-ctl --nodes $N config --policy metric >/dev/null
target/release/rm-ctl --nodes $N check | tail -1
python3 tools/verify_run.py --all results/try-new | tail -1
python3 - <<'PY'
import csv, glob
for p in sorted(glob.glob("results/try-new/*/runs.csv")):
    for r in csv.DictReader(open(p)):
        print({k: r[k] for k in ("label", "throughput", "p99_ms", "failed", "retried", "elections", "cpu_cores", "rss_mb", "queue_spread", "chaos_dropped", "chaos_duplicated", "first_reassigned_done_ms", "consistent")})
PY
python3 tools/study_summ.py results/try-new | tail -12
head -3 results/try-new/growth/r1/nodes_timeline.csv
scripts/cluster.sh clean
