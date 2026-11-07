#!/usr/bin/env python3
"""Tables comparing Raft (tag raft-final) with the shared log, from tools/compare.sh results.

    python3 tools/compare_summ.py results/compare

Reads <out>/<build>/<experiment>/<run>/summary.json for build in raft, shared. Prints Markdown:
one table per experiment, mean with the 95% confidence interval over runs (each run one sample).
"""
import collections
import glob
import json
import os
import statistics
import sys

OUT = sys.argv[1] if len(sys.argv) > 1 else "results/compare"
T = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228, 15: 2.131, 20: 2.086, 30: 2.042}


def ci(values):
    values = [v for v in values if v is not None]
    if not values:
        return None, None
    m = statistics.mean(values)
    if len(values) < 2:
        return m, None
    df = len(values) - 1
    t = T.get(df) or T[max(k for k in T if k <= df)]
    return m, t * statistics.stdev(values) / len(values) ** 0.5


def fmt(values, digits=0):
    m, h = ci(values)
    if m is None:
        return "–"
    return f"{m:.{digits}f}" if h is None else f"{m:.{digits}f} ± {h:.{digits}f}"


def runs(build, exp):
    groups = collections.OrderedDict()
    for p in sorted(glob.glob(os.path.join(OUT, build, exp, "*", "summary.json"))):
        s = json.load(open(p))
        groups.setdefault((s["label"], s["users"]), []).append(s)
    return groups


def per_request(s, keys):
    return sum(s.get(k) or 0 for k in keys) / max(s["completed"], 1)


AGREEMENT = ["vote_msgs", "append_msgs", "forward_msgs", "snapshot_msgs"]
METRICS = [
    ("runs", lambda v: str(len(v))),
    ("req/s", lambda v: fmt([s["throughput"] for s in v])),
    ("mean ms", lambda v: fmt([s["latency_ms"]["mean"] for s in v], 1)),
    ("p50 ms", lambda v: fmt([s["latency_ms"]["p50"] for s in v], 1)),
    ("p95 ms", lambda v: fmt([s["latency_ms"]["p95"] for s in v])),
    ("p99 ms", lambda v: fmt([s["latency_ms"]["p99"] for s in v])),
    ("agreement msgs/req", lambda v: fmt([per_request(s, AGREEMENT) for s in v], 1)),
    ("bid msgs/req", lambda v: fmt([per_request(s, ["bid_msgs"]) for s in v], 1)),
    ("CPU cores per peer", lambda v: fmt([s["cpu_cores"] / 3 for s in v], 2)),
    ("work shares 1/2/3", lambda v: "/".join(fmt([list(s["share_by_worker"].values())[i] for s in v], 2) for i in range(3))),
    ("slots lost/req", lambda v: fmt([per_request(s, ["slots_lost"]) for s in v], 2) if "slots_lost" in v[0] else "–"),
    ("failed", lambda v: str(sum(s["failed"] for s in v))),
    ("consistent", lambda v: f"{sum(1 for s in v if s.get('consistent'))}/{len(v)}"),
]
FAULT = [
    ("p99 during fault ms", lambda v: fmt([(s.get("during_fault_ms") or {}).get("p99") for s in v])),
    ("longest gap ms", lambda v: fmt([s.get("max_gap_ms") for s in v])),
    ("recovery ms", lambda v: fmt([s["last_recovery_ms"] for s in v if s.get("recovered")])),
    ("caught up (slots/entries)", lambda v: fmt([s["last_recovery_entries"] for s in v if s.get("recovered")])),
    ("gap fills", lambda v: fmt([s.get("gap_fills") for s in v], 1) if "gap_fills" in v[0] else "–"),
    ("elections", lambda v: fmt([s.get("elections") for s in v], 1) if "elections" in v[0] else "–"),
]


def table(exp, metrics):
    rows = []
    for build in ("raft", "shared"):
        for (label, users), v in runs(build, exp).items():
            rows.append([build, label, str(users)] + [f(v) for _, f in metrics])
    if not rows:
        return
    print(f"\n### {exp}\n")
    head = ["build", "label", "users"] + [n for n, _ in metrics]
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for r in rows:
        print("| " + " | ".join(r) + " |")


for exp in ["scale", "imbalance", "cpuload"]:
    table(exp, METRICS)
for exp in ["failure", "recovery", "periodic"]:
    table(exp, [METRICS[0], METRICS[1], METRICS[5]] + FAULT + [METRICS[6], METRICS[10], METRICS[11], METRICS[12]])
