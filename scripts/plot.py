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
import math
import os
import subprocess
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runfigs  # noqa: E402  figures of single runs, shared with scripts/plot_demo.py

OUT = sys.argv[1] if len(sys.argv) > 1 else "results/quick"
FIG = os.path.join(OUT, "figures")
os.makedirs(FIG, exist_ok=True)
BIN = os.environ.get("RM_BIN", "target/release")
COLORS = {"metric": "#2a78d6", "random": "#eb6834", "static": "#7a7a7a", "fsync": "#2a78d6", "no-fsync": "#eb6834",
          "leader": "#2a78d6", "worker": "#eb6834"}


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
                 colors=["#2a78d6", "#eb6834", "#1baf7a"], alpha=0.85)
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


# ===================================================================================================
# Figures added for the demonstration scenarios. The aggregates above still come from `rm-load
# aggregate`; the per-phase and per-window values below are counted from each run's requests.csv
# and injections.csv, and their intervals use the same Student-t 95% rule.
# ===================================================================================================
KEY = []  # (scenario, finding) lines for figures/key_numbers.md


def raw(exp):
    """Every run of an experiment as dicts, numbers converted."""
    rows = runfigs.read(os.path.join(OUT, exp, "runs.csv"))
    for r in rows:
        for k, v in r.items():
            try:
                r[k] = float(v)
            except (TypeError, ValueError):
                pass
    return rows


def run_dirs(exp, prefix):
    return sorted((d for d in glob.glob(os.path.join(OUT, exp, prefix + "_r*")) if os.path.isdir(d)),
                  key=lambda d: int(d.rsplit("_r", 1)[1]))


def small_multiples(groups, metrics, title, name, xlabel=None):
    """One panel per metric; one bar per group with its 95% CI. groups: [(label, color, aggregate row)]."""
    fig, axes = plt.subplots(1, len(metrics), figsize=(2.6 * len(metrics) + 0.6, 3.4), squeeze=False)
    for ax, (m, ylabel) in zip(axes[0], metrics):
        labels = [g[0] for g in groups]
        ax.bar(labels, [g[2][m] for g in groups], yerr=[g[2].get(m + "_ci", 0) for g in groups], capsize=3,
               color=[g[1] for g in groups], width=0.6, edgecolor="white")
        for i, g in enumerate(groups):
            ax.annotate(f"{g[2][m]:.0f}" if g[2][m] >= 10 else f"{g[2][m]:.2f}", (i, g[2][m]), xytext=(0, 3),
                        textcoords="offset points", ha="center", fontsize=8, color=runfigs.INK)
        ax.set_title(ylabel, fontsize=9, loc="left")
        ax.grid(axis="y")
        if xlabel:
            ax.set_xlabel(xlabel)
    fig.suptitle(title, x=0.01, ha="left", color=runfigs.INK)
    finish(fig, name)


# ----- Scenario 1, normal operation: different peers win as load changes -----
for policy in ("metric", "random"):
    runs = run_dirs("dynamic", policy)
    if runs:
        runfigs.election_timeline(runs[0], os.path.join(FIG, f"dynamic_{policy}.png"),
                                  f"Load steps 4 → 24 → 64 → 8 users ({policy} policy): who wins each election")
phases = {}
for policy in ("metric", "random"):
    for d in run_dirs("dynamic", policy):
        for i, (users, share, mean_ms, rate) in enumerate(runfigs.users_phases(d)):
            sh = list(share.values())
            phases.setdefault((policy, i, users), []).append((mean_ms, max(sh) - min(sh)))
if phases:
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    steps = sorted({(i, u) for _, i, u in phases})
    for policy in ("metric", "random"):
        for ax, k, title in ((axes[0], 0, "mean latency (ms)"), (axes[1], 1, "largest minus smallest share of work")):
            ms = [runfigs.ci95([v[k] for v in phases.get((policy, i, u), [])]) for i, u in steps]
            ax.errorbar(range(len(steps)), [m[0] for m in ms], yerr=[m[1] for m in ms], marker="o", capsize=3,
                        color=COLORS[policy], label=policy)
            ax.set_xticks(range(len(steps)), [f"{u} users" for _, u in steps])
            ax.set_title(title, fontsize=9, loc="left")
            ax.grid(axis="y")
    axes[0].legend()
    fig.suptitle("Load steps: latency and how unevenly work is spread, per step (95% CI over runs)", x=0.01, ha="left")
    finish(fig, "dynamic_phases.png")
    for policy in ("metric", "random"):
        lat = [runfigs.ci95([v[0] for v in phases.get((policy, i, u), [])])[0] for i, u in steps]
        if lat and not math.isnan(lat[0]):
            KEY.append(("Normal operation (load steps)", f"{policy}: mean latency per step " +
                        ", ".join(f"{u} users {m:.1f} ms" for (_, u), m in zip(steps, lat))))

# ----- Scenario 2, load imbalance: a slowness that moves, and how strong the reaction is -----
for policy in ("metric", "random"):
    runs = run_dirs("hotspot", policy)
    if runs:
        runfigs.election_timeline(runs[0], os.path.join(FIG, f"hotspot_{policy}.png"),
                                  f"A slow peer that moves 1 → 2 → 3 ({policy} policy)")
hot = {}
for policy in ("metric", "random"):
    for d in run_dirs("hotspot", policy):
        for node, inside, outside in runfigs.share_in_windows(d):
            hot.setdefault(policy, {"in": [], "out": []})
            hot[policy]["in"].append(inside)
            hot[policy]["out"].append(outside)
if hot:
    fig, ax = plt.subplots(figsize=(6, 3.8))
    w = 0.38
    for j, (policy, v) in enumerate(hot.items()):
        for i, part in enumerate(("out", "in")):
            m, c = runfigs.ci95(v[part])
            ax.bar(i + (j - 0.5) * w, m, w, yerr=c, capsize=3, color=COLORS[policy], edgecolor="white",
                   alpha=1.0 if part == "in" else 0.55, label=policy if part == "in" else None)
            ax.annotate(f"{m:.0%}", (i + (j - 0.5) * w, m), xytext=(0, 3), textcoords="offset points", ha="center", fontsize=8)
        KEY.append(("Load imbalance (moving hotspot)", f"{policy}: a peer wins {runfigs.ci95(v['in'])[0]:.0%} of incidents while slow, "
                                                       f"{runfigs.ci95(v['out'])[0]:.0%} while healthy"))
    ax.axhline(1 / 3, color=runfigs.MUTED, lw=0.8, ls="--")
    ax.annotate("even split", (1.45, 1 / 3), xytext=(0, 3), textcoords="offset points", fontsize=8, color=runfigs.MUTED, ha="right")
    ax.set_xticks([0, 1], ["peer healthy", "peer slowed (+60 ms)"])
    ax.set_ylabel("share of incidents the peer won")
    ax.set_title("Moving hotspot: work a peer receives while slow (95% CI)", loc="left")
    ax.grid(axis="y")
    ax.legend()
    finish(fig, "hotspot_share.png")

rows = aggregate("dose")
if rows:
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    for policy in ("metric", "random"):
        rs = sorted((r for r in rows if r["label"].startswith(policy + "_d")), key=lambda r: int(r["label"].split("_d")[1]))
        x = [int(r["label"].split("_d")[1]) for r in rs]
        for ax, m, title in ((axes[0], "share3", "share of incidents on the slow peer"), (axes[1], "p95_ms", "p95 latency (ms)")):
            ax.errorbar(x, [r[m] for r in rs], yerr=[r[m + "_ci"] for r in rs], marker="o", capsize=3, color=COLORS[policy], label=policy)
            ax.set_title(title, fontsize=9, loc="left")
            ax.set_xlabel("delay added to each plan on node 3 (ms)")
            ax.grid(axis="y")
        if rs:
            KEY.append(("Load imbalance (dose)", f"{policy}: slow peer's share " + ", ".join(f"{d} ms {r['share3']:.0%}" for d, r in zip(x, rs))))
    axes[0].axhline(1 / 3, color=runfigs.MUTED, lw=0.8, ls="--")
    axes[0].legend()
    fig.suptitle("Dose-response: the slower the peer, the less work bidding gives it (95% CI)", x=0.01, ha="left")
    finish(fig, "dose_response.png")

rows = aggregate("cpuload")
if rows:
    bars(rows, "share3", "share of work on the CPU-loaded peer", "Real CPU load on one peer: work it received", "cpuload_share.png")
    bars(rows, "p95_ms", "p95 latency (ms)", "Real CPU load on one peer: tail latency", "cpuload_p95.png")

# ----- Scenario 3, server failure: coordinator against worker, and outage length -----
rows = aggregate("victim")
if rows:
    groups = [(r["label"], COLORS.get(r["label"]), r) for r in sorted(rows, key=lambda r: r["label"])]
    small_multiples(groups, [("max_gap_ms", "longest gap without a completion (ms)"), ("coordinator_gap_ms", "time without a coordinator (ms)"),
                             ("p99_during_fault_ms", "p99 latency during the failure (ms)"), ("reassignments", "requests reassigned")],
                    "10 s silence of the coordinator vs a worker, 32 users (95% CI)", "victim.png", xlabel="silenced node")
    for r in rows:
        KEY.append(("Server failure", f"silent {r['label']}: longest gap {r['max_gap_ms']:.0f} ± {r['max_gap_ms_ci']:.0f} ms, "
                                      f"{r['failed']:.0f} failed requests, p99 during fault {r['p99_during_fault_ms']:.0f} ms"))
    for who in ("leader", "worker"):
        runs = run_dirs("victim", who)
        if runs:
            runfigs.convergence(runs[0], os.path.join(FIG, f"victim_{who}_timeline.png"), f"10 s silence of the {who}, 32 users")

runs_f = raw("failure")
if runs_f:
    # The failure campaign uses a random outage of 2..20 s per run: plot every run against its outage.
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.6))
    for users, color in zip(sorted({r["users"] for r in runs_f}), (runfigs.NODE_COLORS[1], runfigs.NODE_COLORS[2], runfigs.NODE_COLORS[3], "#7a7a7a")):
        rs = [r for r in runs_f if r["users"] == users]
        axes[0].scatter([r["fault_ms"] / 1000 for r in rs], [r["max_gap_ms"] for r in rs], s=18, color=color, label=f"{users:.0f} users", edgecolor="white", lw=0.5)
        rec = [r for r in rs if r.get("recovered") == 1]
        axes[1].scatter([r["fault_ms"] / 1000 for r in rec], [r["recovery_ms"] for r in rec], s=18, color=color, label=f"{users:.0f} users", edgecolor="white", lw=0.5)
    axes[0].set_title("longest gap without a completion (ms)", fontsize=9, loc="left")
    axes[1].set_title("returning node: rejoin to caught up (ms)", fontsize=9, loc="left")
    for ax in axes:
        ax.set_xlabel("how long the coordinator was silent (s)")
        ax.grid()
    axes[0].legend()
    fig.suptitle("Every failure run against its outage length", x=0.01, ha="left")
    finish(fig, "failure_vs_outage.png")
rows = aggregate("failure")
if rows:
    rows.sort(key=lambda r: r["users"])
    bars(rows, "coordinator_gap_ms", "time without a coordinator (ms)", "Election overhead per failure: leaderless time", "failure_election_gap.png")
    bars(rows, "vote_msgs", "vote messages per run", "Election overhead per failure: vote messages", "failure_vote_msgs.png")

# ----- Scenario 4, server recovery: convergence against outage length -----
rows = aggregate("convergence")
if rows:
    rows.sort(key=lambda r: int(r["label"][1:]))
    runs_c = raw("convergence")
    facts = {r["label"]: [f for f in map(runfigs.recovery_facts, run_dirs("convergence", r["label"])) if f] for r in rows}
    x = [int(r["label"][1:]) for r in rows]
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.6))
    for ax, m, title in ((axes[0], "recovery_ms", "rejoin to caught up (ms)"), (axes[1], "recovery_entries", "log entries replayed"),
                         (axes[2], "max_gap_ms", "longest gap without a completion (ms)")):
        ax.errorbar(x, [r[m] for r in rows], yerr=[r[m + "_ci"] for r in rows], marker="o", capsize=3, color=runfigs.NODE_COLORS[1], label="caught up")
        ax.set_title(title, fontsize=9, loc="left")
        ax.set_xlabel("outage length (s)")
        ax.grid(axis="y")
    back = [runfigs.ci95([None if f["first_work"] is None else (f["first_work"] - f["silence_end"]) * 1000 for f in facts[r["label"]]]) for r in rows]
    if any(not math.isnan(b[0]) for b in back):
        axes[0].errorbar(x, [b[0] for b in back], yerr=[b[1] for b in back], marker="s", capsize=3, color=runfigs.NODE_COLORS[2], label="first job done")
        axes[0].legend(fontsize=8)
    fig.suptitle("Recovery against outage length: what grows and what does not (95% CI)", x=0.01, ha="left")
    finish(fig, "convergence_vs_outage.png")
    for r, b in zip(rows, back):
        same = [x for x in runs_c if x["label"] == r["label"]]
        ok = sum(x.get("consistent") == "yes" for x in same)
        KEY.append(("Server recovery", f"{r['label'][1:]} s outage: caught up in {r['recovery_ms']:.0f} ± {r['recovery_ms_ci']:.0f} ms "
                                       f"after replaying {r['recovery_entries']:.0f} entries; first job {b[0]:.0f} ms after return; "
                                       f"replicas identical in {ok}/{len(same)} runs"))
        runs = run_dirs("convergence", r["label"])
        if runs:
            runfigs.convergence(runs[0], os.path.join(FIG, f"convergence_{r['label']}.png"), f"Coordinator silent {r['label'][1:]} s, 32 users: rejoin and catch-up")

# ----- Scenario 6, scale and stress: the views the plain lines do not show -----
rows = aggregate("scale")
if rows:
    groups = by_label(rows)
    # Latency against throughput: where adding users stops adding throughput (the knee).
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, rs in groups.items():
        ax.errorbar([r["throughput"] for r in rs], [r["p99_ms"] for r in rs], xerr=[r["throughput_ci"] for r in rs], yerr=[r["p99_ms_ci"] for r in rs],
                    marker="o", capsize=2, color=COLORS.get(label), label=label)
        last = rs[-1]
        ax.annotate(f"{last['users']:.0f} users", (last["throughput"], last["p99_ms"]), xytext=(4, 0), textcoords="offset points", fontsize=7, color=runfigs.MUTED)
    ax.set_yscale("log")
    ax.set_xlabel("throughput (requests / s)")
    ax.set_ylabel("p99 latency (ms, log)")
    ax.set_title("Latency against throughput: the saturation knee", loc="left")
    ax.grid()
    ax.legend()
    finish(fig, "scale_knee.png")
    # Little's law: in a closed loop with no think time, users = throughput x mean latency. A check
    # that the measurement is self-consistent.
    fig, ax = plt.subplots(figsize=(5.2, 4))
    for label, rs in groups.items():
        ax.plot([r["users"] for r in rs], [r["throughput"] * r["mean_ms"] / 1000 for r in rs], marker="o", color=COLORS.get(label), label=label)
    top = max(r["users"] for r in rows)
    ax.plot([1, top], [1, top], color=runfigs.MUTED, ls="--", lw=0.8, label="= users (ideal)")
    ax.set_xscale("log", base=2)
    ax.set_yscale("log", base=2)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel("throughput × mean latency")
    ax.set_title("Little's law check of the measurements", loc="left")
    ax.grid()
    ax.legend()
    finish(fig, "scale_littles_law.png")
    if "cpu_cores" in rows[0]:
        fig, ax = plt.subplots(figsize=(6.4, 4))
        for label, rs in groups.items():
            ax.plot([r["users"] for r in rs], [r["throughput"] / max(r["cpu_cores"], 1e-9) for r in rs], marker="o", color=COLORS.get(label), label=label)
        ax.set_xscale("log", base=2)
        ax.set_xlabel("concurrent users")
        ax.set_ylabel("requests per CPU-second (3 nodes)")
        ax.set_title("Efficiency: work done per unit of CPU", loc="left")
        ax.grid()
        ax.legend()
        finish(fig, "scale_efficiency.png")
    if "metric" in groups:
        rs = groups["metric"]
        fig, ax = plt.subplots(figsize=(6.4, 4))
        x = range(len(rs))
        bottom = [0.0] * len(rs)
        for col, name, color in (("append_bytes", "log replication (Raft append)", runfigs.NODE_COLORS[1]),
                                 ("bid_bytes", "worker election (bids)", runfigs.NODE_COLORS[2]),
                                 ("vote_bytes", "coordinator election (votes)", runfigs.NODE_COLORS[3])):
            v = [r[col] / max(r["completed"], 1) for r in rs]
            ax.bar(x, v, bottom=bottom, color=color, label=name, edgecolor="white", width=0.65)
            bottom = [b + y for b, y in zip(bottom, v)]
        ax.set_xticks(list(x), [f"{r['users']:.0f}" for r in rs])
        ax.set_xlabel("concurrent users")
        ax.set_ylabel("peer bytes sent per completed request")
        ax.set_title("Where the network goes: protocol bytes per request (metric)", loc="left")
        ax.grid(axis="y")
        ax.legend()
        finish(fig, "scale_bytes_per_request.png")
        b = rs[-1]
        KEY.append(("Election overhead", f"at {b['users']:.0f} users: {b['bid_msgs'] / max(b['completed'], 1):.1f} bid messages and "
                                         f"{b['bid_bytes'] / max(b['completed'], 1):.0f} bid bytes per request; {b['elections']:.1f} coordinator elections per run"))
    # How tight the estimates are: 95% CI half-width as a share of the mean.
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, rs in groups.items():
        for m, ls in (("throughput", "-"), ("p99_ms", ":")):
            ax.plot([r["users"] for r in rs], [100 * r[m + "_ci"] / max(r[m], 1e-9) for r in rs], marker="o", ls=ls, color=COLORS.get(label),
                    label=f"{label}, {'throughput' if m == 'throughput' else 'p99'}")
    ax.axhline(5, color=runfigs.MUTED, lw=0.8, ls="--")
    ax.set_xscale("log", base=2)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel("95% CI half-width (% of mean)")
    ax.set_title("Statistical precision of every scale point", loc="left")
    ax.grid()
    ax.legend(fontsize=7, ncol=2)
    finish(fig, "scale_precision.png")
    cdf = [(f"{u} users", os.path.join(OUT, "scale", f"metric_u{u}_r1")) for u in sorted({int(r["users"]) for r in rows})]
    cdf = [c for c in cdf if os.path.isdir(c[1])]
    if cdf:
        shades = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
        cdf = [(l, d, shades[round(i * (len(shades) - 1) / max(len(cdf) - 1, 1))]) for i, (l, d) in enumerate(cdf)]
        runfigs.latency_cdf(cdf, os.path.join(FIG, "scale_latency_cdf.png"), "Latency distribution by load (metric, run 1)")

rows = aggregate("stress")
if rows:
    base = [r for r in (aggregate("scale") or []) if r["label"] == "metric"]
    rs = sorted(base + rows, key=lambda r: r["users"])
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.6))
    for ax, m, title in ((axes[0], "throughput", "throughput (requests / s)"), (axes[1], "p99_ms", "p99 latency (ms)"), (axes[2], "failed", "failed requests per run")):
        ax.errorbar([r["users"] for r in rs], [r[m] for r in rs], yerr=[r[m + "_ci"] for r in rs], marker="o", capsize=3, color=COLORS["metric"])
        ax.set_xscale("log", base=2)
        ax.set_xlabel("concurrent users")
        ax.set_title(title, fontsize=9, loc="left")
        ax.grid(axis="y")
        if base:
            ax.axvspan(max(r["users"] for r in base) * 1.2, max(r["users"] for r in rs) * 1.3, color=runfigs.GRID, alpha=0.4, lw=0)
    fig.suptitle("Stress beyond the scale range (shaded); 95% CI", x=0.01, ha="left")
    finish(fig, "stress.png")
    for r in rows:
        KEY.append(("Scale/stress", f"{r['users']:.0f} users: {r['throughput']:.0f} req/s, p99 {r['p99_ms']:.0f} ms, "
                                    f"{r['failed']:.0f} failed, {r['answered_late']:.0f} answered after the window"))

if KEY:
    path = os.path.join(FIG, "key_numbers.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write(f"# Key numbers from {OUT}\n\nMeans over runs; ± is the 95% confidence half-width.\n\n| Scenario | Finding |\n|---|---|\n")
        for scen, text in KEY:
            f.write(f"| {scen} | {text} |\n")
    print("wrote", path)
