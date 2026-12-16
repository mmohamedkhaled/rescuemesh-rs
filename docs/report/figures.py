#!/usr/bin/env python3
"""The report's figures, drawn from the evidence kept in docs/ (no result folder needed).

    python3 docs/report/figures.py        writes docs/report/figures/*.pdf

Needs matplotlib. Every figure names its source file in the report's caption.
"""
import csv
import math
import os
import statistics as st

import matplotlib

matplotlib.use("pdf")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
DOCS = os.path.dirname(HERE)
OUT = os.path.join(HERE, "figures")
LAB = os.path.join(DOCS, "p2-measurements", "lab-61b5c37")

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776}

plt.rcParams.update({
    "font.size": 8, "axes.edgecolor": GRID, "axes.labelcolor": MUTED, "axes.titlesize": 8.5,
    "axes.titlecolor": INK, "axes.titlelocation": "left", "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
    "axes.axisbelow": True, "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False,
    "axes.spines.right": False, "legend.frameon": False, "legend.labelcolor": INK, "lines.linewidth": 1.6,
    "lines.solid_capstyle": "round", "pdf.fonttype": 42,
})
MARK = dict(markersize=6, markeredgecolor="white", markeredgewidth=1.0)


def rows(*path):
    with open(os.path.join(*path)) as f:
        return list(csv.DictReader(f))


def ci(values):
    """Mean and the 95% half-width (Student's t, one sample per run)."""
    m = st.mean(values)
    return m, (T95[len(values) - 1] * st.stdev(values) / math.sqrt(len(values)) if len(values) > 1 else 0.0)


def save(fig, name):
    fig.savefig(os.path.join(OUT, name + ".pdf"), bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def users_axis(ax, xs):
    ax.set_xscale("log")
    ax.set_xticks(xs, [f"{x:,}" for x in xs])
    ax.minorticks_off()


def phase1_load():
    data = [r for r in rows(DOCS, "physical-audit-2026-11-03", "performance", "conditions.csv")
            if r["engine"] == "direct" and r["scenario"] == "scale"]
    xs = [12, 96, 384, 1536]
    fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.5), constrained_layout=True)
    for policy, color, marker, label in (("metric", BLUE, "o", "metric bidding"), ("random", ORANGE, "s", "random"),
                                         ("static", AQUA, "^", "static ID")):
        by = {int(r["total_users"]): r for r in data if r["policy"] == policy}
        for ax, key in ((axes[0], "throughput"), (axes[1], "pooled_p99_ms")):
            ax.errorbar(xs, [float(by[x][key + "_mean"]) for x in xs], [float(by[x][key + "_ci95"]) for x in xs], color=color,
                        marker=marker, label=label, elinewidth=0.9, capsize=2, **MARK)
    axes[0].set_title("Requests answered per second")
    axes[0].set_ylim(0, 1750)
    axes[1].set_title("p99 latency (ms, log scale)")
    axes[1].set_yscale("log")
    axes[1].set_yticks([100, 1000], ["100", "1,000"])
    for ax in axes:
        users_axis(ax, xs)
        ax.set_xlabel("closed-loop users")
    axes[0].legend(loc="center left", bbox_to_anchor=(0.0, 0.52))
    save(fig, "phase1_load")


def phase1_resources():
    data = [r for r in rows(DOCS, "physical-audit-2026-11-03", "performance", "conditions.csv")
            if r["engine"] == "direct" and r["scenario"] in ("scale", "stress") and r["policy"] == "metric"]
    data.sort(key=lambda r: int(r["total_users"]))
    xs = [int(r["total_users"]) for r in data]
    fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.2), constrained_layout=True)
    for ax, key, title in ((axes[0], "cluster_cpu_mean_cores", "CPU, three servers together (cores)"),
                           (axes[1], "cluster_peak_rss_mb", "Peak memory, three servers together (MiB)")):
        ax.errorbar(xs, [float(r[key + "_mean"]) for r in data], [float(r[key + "_ci95"]) for r in data], color=BLUE,
                    marker="o", elinewidth=0.9, capsize=2, **MARK)
        ax.set_title(title)
        ax.set_ylim(bottom=0)
        users_axis(ax, [x for x in xs if x != 1536])
        ax.set_xlabel("closed-loop users")
    save(fig, "phase1_resources")


def failover():
    # The last row is the fraction of a second after the 20 s window.
    t = rows(LAB, "campaign", "failover", "failover-p1_r1-timeline.csv")[:20]
    inj = rows(LAB, "campaign", "failover", "failover-p1_r1-injections.csv")[0]
    start, length, victim = float(inj["t_s"]), float(inj["ms"]) / 1000, int(inj["node"])
    xs = [int(r["second"]) + 0.5 for r in t]
    fig, ax = plt.subplots(figsize=(6.6, 2.3), constrained_layout=True)
    ax.axvspan(start, start + length, color="#f0f0f0", lw=0)
    ax.text(start + length / 2, 168, f"server {victim} silent", ha="center", color=MUTED)
    for n, color, marker in ((1, BLUE, "o"), (2, ORANGE, "s"), (3, AQUA, "^")):
        ax.plot(xs, [int(r[f"node{n}"]) for r in t], color=color, marker=marker, label=f"server {n}", **MARK)
    ax.set_ylim(0, 185)
    ax.set_xticks(range(0, 21, 2))
    ax.set_xlabel("seconds from the end of the warm-up")
    ax.set_title("Plans taken per second, by the server that made them")
    ax.legend(ncols=3, loc="lower left")
    save(fig, "failover")


def split_vs_random():
    import json
    sizes = [(100, "t6-{}-100"), (300, "t3-{}"), (500, "t6-{}-500"), (1000, "t6-{}-1000")]
    fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.3), constrained_layout=True)
    for mode, color, marker, label in (("split", BLUE, "o", "split list"), ("random", ORANGE, "s", "random push")):
        p = []
        for _, name in sizes:
            with open(os.path.join(LAB, "dissemination", name.format(mode) + ".json")) as f:
                p.append(json.load(f)["peers"])
        xs = [s for s, _ in sizes]
        axes[0].plot(xs, [100 * q["delivered_to"] / q["sent_to"] for q in p], color=color, marker=marker, label=label, **MARK)
        axes[1].plot(xs, [q["gossip_duplicates"] / q["sent_to"] for q in p], color=color, marker=marker, label=label, **MARK)
    axes[0].set_title("Listeners reached (%)")
    axes[0].set_ylim(0, 105)
    axes[1].set_title("Duplicate copies per intended delivery")
    axes[1].set_ylim(bottom=-0.08)
    axes[0].legend(loc="lower left")
    for ax in axes:
        ax.set_xlabel("peers in one process, four zones")
        ax.set_xticks([100, 300, 500, 1000], ["100", "300", "500", "1,000"])
    save(fig, "split_vs_random")


def phase2_scale():
    data = rows(LAB, "campaign", "scale", "runs.csv")
    base = rows(LAB, "campaign", "baseline", "runs.csv")
    xs = [100, 500, 1000, 2000]
    fig, axes = plt.subplots(1, 3, figsize=(6.6, 2.2), constrained_layout=True)
    for ax, key, title, top in ((axes[0], "throughput", "Users' requests/s", 340), (axes[1], "p99_ms", "Users' p99 (ms)", 80),
                                (axes[2], "cpu_cores", "Servers' CPU (cores)", 3.2)):
        pts = [ci([float(r[key]) for r in data if int(float(r["peers"])) == x]) for x in xs]
        ax.errorbar(xs, [m for m, _ in pts], [h for _, h in pts], color=BLUE, marker="o", elinewidth=0.9, capsize=2, **MARK)
        b = ci([float(r[key]) for r in base])[0]
        ax.axhline(b, color=MUTED, lw=0.9)
        above = key == "throughput"
        ax.text(2000, b + top * (0.03 if above else -0.025), "no peers", color=MUTED, ha="right",
                va="bottom" if above else "top", fontsize=7)
        ax.set_title(title)
        ax.set_ylim(0, top)
        ax.set_xticks([100, 1000, 2000], ["100", "1,000", "2,000"])
        ax.set_xlabel("peers")
    save(fig, "phase2_scale")


def offline():
    fig, ax = plt.subplots(figsize=(4.6, 2.3), constrained_layout=True)
    for path, color, marker, label in ((os.path.join(LAB, "offline"), BLUE, "o", "six lab PCs"),
                                       (os.path.join(DOCS, "offline-measurements"), ORANGE, "s", "one machine")):
        with open(os.path.join(path, "runs.csv")) as f:
            data = list(csv.DictReader(f))
        xs = sorted({int(r["offline_target_ms"]) for r in data})
        med = [st.median(float(r["mean_total_ms"]) for r in data if int(r["offline_target_ms"]) == x) for x in xs]
        ax.plot([x / 1000 for x in xs], med, color=color, marker=marker, label=label, **MARK)
    ax.set_title("Reconciliation after reconnecting (ms, median of five run means)")
    ax.set_xlabel("seconds offline")
    ax.set_ylim(0, 240)
    ax.legend(loc="lower right", ncols=2)
    save(fig, "offline")


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for f in (phase1_load, phase1_resources, failover, split_vs_random, phase2_scale, offline):
        f()
        print("drew", f.__name__)
