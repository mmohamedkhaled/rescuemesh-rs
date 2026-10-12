#!/usr/bin/env python3
"""Summarize results/study: mean and 95% confidence interval per label, for the columns each study is about.
   tools/study_summ.py [results/study]"""
import collections
import csv
import glob
import json
import math
import os
import sys

base = sys.argv[1] if len(sys.argv) > 1 else "results/study"
T = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086]


def ci(v):
    n = len(v)
    m = sum(v) / n
    if n < 2:
        return m, 0.0
    sd = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1))
    return m, T[min(n - 2, len(T) - 1)] * sd / math.sqrt(n)


def rows(name):
    p = f"{base}/{name}/runs.csv"
    return list(csv.DictReader(open(p))) if os.path.exists(p) else []


def table(name, cols, extra=None):
    r = rows(name)
    if not r:
        return
    bad = sum(x["consistent"] != "yes" for x in r)
    failed = sum(int(x["failed"]) for x in r)
    print(f"\n== {name} ({len(r)} runs; not consistent: {bad}; failed requests: {failed})")
    groups = collections.OrderedDict()
    for x in r:
        groups.setdefault(x["label"], []).append(x)
    for label, v in groups.items():
        parts = []
        for c in cols:
            m, h = ci([float(x[c]) for x in v])
            parts.append(f"{c}={m:.1f}±{h:.1f}")
        if extra:
            parts.append(extra(label))
        print(f"  {label:20s} n={len(v):2d}  " + "  ".join(parts))


def suspects(name):
    d = collections.defaultdict(list)
    p = f"{base}/{name}/suspects.csv"
    if os.path.exists(p):
        for line in open(p):
            label, _, n = line.strip().split(",")
            d[label].append(int(n))
    return d


def rejoin_wait(name):
    """Seconds after the victim returns until it again completes at least a quarter of the work."""
    out = collections.defaultdict(list)
    for d in glob.glob(f"{base}/{name}/*_r*/"):
        try:
            s = json.load(open(d + "summary.json"))
            t = list(csv.DictReader(open(d + "timeline.csv")))
        except (OSError, ValueError):
            continue
        node, at, ms = s.get("fault_node"), s.get("fault_at_s"), s.get("fault_ms")
        if not node or at is None or not ms:
            continue
        end = at + ms / 1000
        wait = None
        for row in t:
            sec = float(row["second"])
            total = sum(int(row[f"node{n}"]) for n in (1, 2, 3))
            if sec >= end and total > 0 and int(row[f"node{node}"]) / total >= 0.25:
                wait = sec - end
                break
        out[s["label"]].append(wait if wait is not None else 99.0)
    return out


SHARE = {}
for _label in {x["label"] for x in rows("weights")}:
    _v = [float(x["share3"]) for x in rows("weights") if x["label"] == _label]
    SHARE[_label] = sum(_v) / len(_v)
table("weights", ["throughput", "mean_ms", "p95_ms", "p99_ms"], lambda label: "slow_peer_share=%.3f" % SHARE.get(label, 0))
table("weights-healthy", ["throughput", "p99_ms", "fairness"])
for study in ("bidwindow", "suspect", "reliability"):
    sus, rj = suspects(study), rejoin_wait(study)

    def extra(label, sus=sus, rj=rj):
        a, b = sus.get(label, []), rj.get(label, [])
        return f"suspicions/run={sum(a) / max(len(a), 1):.1f}  s_until_victim_has_25%={sum(b) / max(len(b), 1):.1f}"

    table(study, ["throughput", "mean_ms", "p99_ms", "p99_during_fault_ms", "max_gap_ms", "reassignments", "recovery_ms"], extra)
table("bucket", ["throughput", "p95_ms", "p99_ms", "share3", "fairness", "bid_age_ms"])
table("bucket-healthy", ["throughput", "p99_ms", "fairness", "bid_age_ms"])
table("election", ["max_gap_ms", "coordinator_gap_ms", "elections", "p99_during_fault_ms", "throughput", "reassignments"])
table("transfer", ["max_gap_ms", "coordinator_gap_ms", "elections", "p99_ms", "reassignments", "throughput"])
table("lossy", ["throughput", "mean_ms", "p99_ms", "retried", "elections", "reassignments", "chaos_dropped", "chaos_duplicated", "failed"])
table("skew", ["throughput", "p99_ms", "max_gap_ms", "reassignments", "conflicts", "recovery_ms", "elections"])

r = rows("clients")
if r:
    print(f"\n== clients ({len(r)} runs)")
    one = [float(x["throughput"]) for x in r if x["label"] == "one-client"]
    one_p99 = [float(x["p99_ms"]) for x in r if x["label"] == "one-client"]
    total = collections.defaultdict(float)
    for x in r:
        if x["label"].startswith("three"):
            total[x["run"]] += float(x["throughput"])
    three_p99 = [float(x["p99_ms"]) for x in r if x["label"].startswith("three")]
    for label, v, p in (("one client, 63 users", one, one_p99), ("three clients, 3 x 21 users (sum)", list(total.values()), three_p99)):
        if v:
            m, h = ci(v)
            pm, ph = ci(p)
            print(f"  {label:36s} n={len(v)}  throughput={m:.1f}±{h:.1f}  p99_ms={pm:.1f}±{ph:.1f}")


def growth():
    """One long run: log size, retained records and memory, minute by minute."""
    for d in sorted(glob.glob(f"{base}/growth/*/")):
        p = d + "nodes_timeline.csv"
        if not os.path.exists(p):
            continue
        t = list(csv.DictReader(open(p)))
        s = json.load(open(d + "summary.json"))
        print(f"\n== growth {d} ({s['completed']} requests in {s['measured_s']:.0f} s, {s['throughput']:.0f} req/s, CPU {s.get('cpu_cores', 0):.2f} cores for the three nodes)")
        print("  minute  applied  log_MB(max)  rss_MB(max)  request_records(max)  queue_spread(mean)")
        by_min = collections.defaultdict(list)
        for row in t:
            by_min[int(float(row["t_ms"]) // 60000)].append(row)
        for m in sorted(by_min):
            v = by_min[m]
            at = collections.defaultdict(list)
            for row in v:
                at[row["t_ms"]].append(int(row["queue"]))
            spread = sum(max(q) - min(q) for q in at.values()) / len(at)
            print(f"  {m:6d} {max(int(r['applied']) for r in v):8d} {max(int(r['log_bytes']) for r in v) / 1e6:12.1f} {max(int(r['rss_kb']) for r in v) / 1024:12.1f} "
                  f"{max(int(r['requests_kept']) for r in v):21d} {spread:19.2f}")


def coldstart():
    """Three peers started together: time to the first coordinator, its term, elections needed."""
    runs = []
    for p in sorted(glob.glob(f"{base}/coldstart/*.jsonl")):
        ev = [json.loads(line) for line in open(p) if line.strip()]
        starts = [e["t_ms"] for e in ev if e["ev"] == "start"]
        leaders = sorted((e for e in ev if e["ev"] == "became_leader"), key=lambda e: e["t_ms"])
        if not starts or not leaders:
            continue
        real = sum(1 for e in ev if e["ev"] == "election_started" and not e.get("pre_vote") and e["t_ms"] <= leaders[0]["t_ms"])
        runs.append((leaders[0]["t_ms"] - max(starts), leaders[0]["term"], real))
    if runs:
        n = len(runs)
        ms, mh = ci([r[0] for r in runs])
        print(f"\n== coldstart ({n} cold starts of all three peers)")
        print(f"  time from the last peer starting to a coordinator: {ms:.0f}±{mh:.0f} ms (longest {max(r[0] for r in runs):.0f} ms)")
        print(f"  first coordinator elected in term 1: {sum(r[1] == 1 for r in runs)} of {n}; highest term needed: {max(r[1] for r in runs)}")
        print(f"  elections started before a coordinator existed: {sum(r[2] for r in runs) / n:.2f} per start; starts with more than one candidate: {sum(r[2] > 1 for r in runs)} of {n}")


growth()
coldstart()
