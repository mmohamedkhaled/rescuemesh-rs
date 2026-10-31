#!/usr/bin/env python3
"""Draw the Phase 1 figures from the experiment results.

    python3 scripts/plot.py results/full

Reads <dir>/<experiment>/aggregate.csv (written by `rm-load aggregate`, which
computes the means and 95% confidence intervals) and the per-run timeline files.
Figures are written to <dir>/figures/. This script only draws; all statistics
come from the Rust tools.
"""
import csv
import glob
import json
import os
import subprocess
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

OUT = sys.argv[1] if len(sys.argv) > 1 else "results/quick"
FIG = os.path.join(OUT, "figures")
os.makedirs(FIG, exist_ok=True)
BIN = os.environ.get("RM_BIN", "target/release")
COLORS = {"metric": "#2a78d6", "random": "#eb8c2d", "static": "#7a7a7a", "fsync": "#2a78d6", "no-fsync": "#eb8c2d"}


def aggregate(exp):
    runs = os.path.join(OUT, exp, "runs.csv")
    if not os.path.exists(runs):
        return None
    subprocess.run([os.path.join(BIN, "rm-load"), "aggregate", "--in", runs], check=True, stdout=subprocess.DEVNULL)
    with open(os.path.join(OUT, exp, "aggregate.csv")) as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for k, v in r.items():
            if k != "label":
                r[k] = float(v)
    return rows


def by_label(rows):
    out = {}
    for r in rows:
        out.setdefault(r["label"], []).append(r)
    for v in out.values():
        v.sort(key=lambda r: r["users"])
    return out


def finish(fig, name):
    fig.tight_layout()
    path = os.path.join(FIG, name)
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print("wrote", path)


def has(rows, metric):
    """Results of the Raft build (tag raft-final) and of the shared log have different columns."""
    if rows and metric in rows[0]:
        return True
    print(f"skipped {metric}: not in these results")
    return False


def lines(rows, metric, ylabel, title, name, logx=True):
    if not has(rows, metric):
        return
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, rs in by_label(rows).items():
        ax.errorbar([r["users"] for r in rs], [r[metric] for r in rs], yerr=[r[metric + "_ci"] for r in rs],
                    marker="o", capsize=3, label=label, color=COLORS.get(label))
    if logx:
        ax.set_xscale("log", base=2)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(alpha=0.3)
    ax.legend(title="error bars: 95% CI over runs")
    finish(fig, name)


def bars(rows, metric, ylabel, title, name):
    if not has(rows, metric):
        return
    fig, ax = plt.subplots(figsize=(5.6, 4))
    labels = [r["label"] for r in rows]
    ax.bar(labels, [r[metric] for r in rows], yerr=[r[metric + "_ci"] for r in rows], capsize=4,
           color=[COLORS.get(l, "#2a78d6") for l in labels])
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(axis="y", alpha=0.3)
    finish(fig, name)


rows = aggregate("scale")
if rows:
    lines(rows, "throughput", "requests / s", "Throughput against load", "scale_throughput.png")
    lines(rows, "p50_ms", "median latency (ms)", "Median latency against load", "scale_p50.png")
    lines(rows, "p99_ms", "p99 latency (ms)", "Tail latency against load", "scale_p99.png")
    lines(rows, "fairness", "Jain fairness index", "Load distribution among peers", "scale_fairness.png")
    # Election overhead per request, by policy.
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, rs in by_label(rows).items():
        ax.plot([r["users"] for r in rs], [r["bid_msgs"] / max(r["completed"], 1) for r in rs], marker="o", label=label, color=COLORS.get(label))
    ax.set_xscale("log", base=2)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel("bid messages per request")
    ax.set_title("Worker-election message overhead")
    ax.grid(alpha=0.3)
    ax.legend()
    finish(fig, "scale_bid_overhead.png")

rows = aggregate("imbalance")
if rows:
    bars(rows, "throughput", "requests / s", "One slow peer: throughput", "imbalance_throughput.png")
    bars(rows, "p95_ms", "p95 latency (ms)", "One slow peer: tail latency", "imbalance_p95.png")
    bars(rows, "share3", "share of work on the slow peer", "One slow peer: work it received", "imbalance_share.png")

rows = aggregate("failure")
if rows:
    # Labels are u8, u32, u64: order them by load, not alphabetically.
    rows.sort(key=lambda r: r["users"])
    bars(rows, "max_gap_ms", "longest gap without a completion (ms)", "One peer silent: service interruption", "failure_gap.png")
    bars(rows, "recovery_ms", "rejoin to caught-up (ms)", "Recovery time of the returning node", "failure_recovery.png")
    bars(rows, "p99_during_fault_ms", "p99 latency during the failure (ms)", "Latency while one node is silent", "failure_p99.png")

rows = aggregate("recovery")
if rows:
    bars(rows, "recovery_ms", "rejoin to caught-up (ms)", "Recovery after a 10 s silence", "recovery_time.png")
    bars(rows, "recovery_entries", "slots (entries) caught up", "Recovery after a 10 s silence: backlog", "recovery_backlog.png")

rows = aggregate("scale")
if rows and has(rows, "slots_lost"):
    # Shared log only: how often proposers collide on a slot, per request.
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, rs in by_label(rows).items():
        ax.plot([r["users"] for r in rs], [r["slots_lost"] / max(r["completed"], 1) for r in rs], marker="o", label=label, color=COLORS.get(label))
    ax.set_xscale("log", base=2)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel("slots lost to another proposer, per request")
    ax.set_title("Shared log: collisions")
    ax.grid(alpha=0.3)
    ax.legend()
    finish(fig, "scale_collisions.png")

rows = aggregate("periodic")
if rows:
    rows.sort(key=lambda r: r["users"])
    bars(rows, "max_gap_ms", "longest gap without a completion (ms)", "Peers inject their own failures: interruption", "periodic_gap.png")
    bars(rows, "p99_ms", "p99 latency (ms)", "Peers inject their own failures: tail latency", "periodic_p99.png")
    bars(rows, "throughput", "requests / s", "Peers inject their own failures: throughput", "periodic_throughput.png")

rows = aggregate("prevote")
if rows:
    bars(rows, "elections", "elections started per run", "Election churn when a silent follower returns", "prevote_elections.png")
    bars(rows, "leader_changes", "coordinator changes per run", "Coordinator stability", "prevote_leader_changes.png")

rows = aggregate("durability")
if rows:
    lines(rows, "p50_ms", "median latency (ms)", "Cost of durable writes: median latency", "durability_p50.png")
    lines(rows, "throughput", "requests / s", "Cost of durable writes: throughput", "durability_throughput.png")

# One timeline per failure load level: completions per second, by worker.
for tl in sorted(glob.glob(os.path.join(OUT, "failure", "*_r1", "timeline.csv"))):
    with open(tl) as f:
        t = list(csv.DictReader(f))
    if not t:
        continue
    fig, ax = plt.subplots(figsize=(7, 3.6))
    x = [int(r["second"]) for r in t]
    ax.stackplot(x, [[int(r[f"node{n}"]) for r in t] for n in (1, 2, 3)], labels=["node 1", "node 2", "node 3"],
                 colors=["#2a78d6", "#eb8c2d", "#3aa655"], alpha=0.85)
    try:
        with open(os.path.join(os.path.dirname(tl), "summary.json")) as f:
            s = json.load(f)
        if s.get("fault_at_s") is not None and s.get("fault_ms"):
            ax.axvspan(s["fault_at_s"], s["fault_at_s"] + s["fault_ms"] / 1000, color="#d33", alpha=0.12, label=f"node {s.get('fault_node')} silent")
    except (OSError, ValueError):
        pass
    ax.set_xlabel("seconds after warm-up")
    ax.set_ylabel("requests completed per second")
    ax.set_title("Service while one peer is silent (" + os.path.basename(os.path.dirname(tl)) + ")")
    ax.legend(loc="lower right")
    ax.grid(alpha=0.3)
    finish(fig, "timeline_" + os.path.basename(os.path.dirname(tl)) + ".png")
