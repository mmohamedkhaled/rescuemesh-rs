#!/usr/bin/env python3
"""Figures of the Phase 2 campaign (design log D153), from its runs.csv files.

   tools/p2_figures.py OUT        writes OUT/figures/*.png

  phase1_with_phase2.png   Phase 1 users' p50 and p99 and throughput, without and with Phase 2 traffic
                           (normal operation and a silenced worker), mean and 95% interval
  scale.png                by number of peers: Phase 1 p99, the peers' report p99, P2P p99, server CPU
  abort.png                presumed abort: the crashed clients' time to a new plan, by experiment
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import p2_summary as S  # noqa: E402

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

INK, MUTED, A, B = "#1f2933", "#7b8794", "#2f6fdf", "#e07b39"


def bars(ax, groups, series, metric, ylabel):
    width = 0.38
    for i, (name, rows_by_group, colour) in enumerate(series):
        xs, ms, cs = [], [], []
        for g, label in enumerate(groups):
            rows = rows_by_group.get(label)
            if not rows:
                continue
            m, c = S.ci(S.col(rows, metric))
            xs.append(g + (i - 0.5) * width)
            ms.append(m)
            cs.append(0 if c != c else c)
        ax.bar(xs, ms, width, yerr=cs, color=colour, label=name, capsize=3, edgecolor="none")
    ax.set_xticks(range(len(groups)))
    ax.set_xticklabels(groups, color=INK)
    ax.set_ylabel(ylabel, color=INK)
    ax.spines[["top", "right"]].set_visible(False)


def main():
    out = sys.argv[1]
    data = S.load(out)
    figs = os.path.join(out, "figures")
    os.makedirs(figs, exist_ok=True)
    drawn = []
    base = {"normal": data.get("baseline", {}).get("baseline"), "worker silenced": data.get("failover", {}).get("failover-p1")}
    with_p2 = {"normal": data.get("phase2", {}).get("phase2"), "worker silenced": data.get("failover", {}).get("failover-p2")}
    if any(base.values()) and any(with_p2.values()):
        fig, axes = plt.subplots(1, 3, figsize=(11, 3.4))
        series = [("Phase 1 only", base, A), ("with Phase 2 traffic", with_p2, B)]
        groups = ["normal", "worker silenced"]
        bars(axes[0], groups, series, "throughput", "users' throughput (req/s)")
        bars(axes[1], groups, series, "p50_ms", "users' p50 (ms)")
        bars(axes[2], groups, series, "p99_ms", "users' p99 (ms)")
        axes[0].legend(frameon=False)
        fig.suptitle("Phase 1 requests without and with Phase 2 traffic (mean, 95% interval)", color=INK)
        fig.tight_layout()
        fig.savefig(os.path.join(figs, "phase1_with_phase2.png"), dpi=150)
        drawn.append("phase1_with_phase2.png")
    scale = data.get("scale", {})
    if scale:
        labels = sorted(scale, key=lambda l: int(l.replace("peers", "") or 0))
        n = [int(l.replace("peers", "")) for l in labels]
        fig, ax = plt.subplots(1, 2, figsize=(10, 3.4))
        for metric, name, colour in [("p99_ms", "users' p99 (cloud)", A), ("peer_report_p99_ms", "peers' report p99 (cloud)", B), ("p2p_p99_ms", "P2P summary p99", INK)]:
            mc = [S.ci(S.col(scale[l], metric)) for l in labels]
            ax[0].errorbar(n, [m for m, _ in mc], yerr=[0 if c != c else c for _, c in mc], marker="o", color=colour, label=name, capsize=3)
        ax[0].set_xlabel("peers", color=INK)
        # The P2P p99 (seconds: resends to peers coming back from offline) and the cloud's p99 (tens of
        # ms) on one axis: log scale.
        ax[0].set_yscale("log")
        ax[0].set_ylabel("ms (log scale)", color=INK)
        ax[0].legend(frameon=False, fontsize=8)
        mc = [S.ci(S.col(scale[l], "cpu_cores")) for l in labels]
        ax[1].errorbar(n, [m for m, _ in mc], yerr=[0 if c != c else c for _, c in mc], marker="o", color=A, capsize=3)
        ax[1].set_xlabel("peers", color=INK)
        ax[1].set_ylabel("CPU of the three servers (cores)", color=INK)
        for a in ax:
            a.spines[["top", "right"]].set_visible(False)
        fig.suptitle("Scale: peers next to 16 Phase 1 users", color=INK)
        fig.tight_layout()
        fig.savefig(os.path.join(figs, "scale.png"), dpi=150)
        drawn.append("scale.png")
    rows = [(exp, label, r) for exp in data for label in data[exp] for r in data[exp][label] if float(r.get("crashes", 0) or 0) > 0]
    if rows:
        groups = sorted({f"{e}/{l}" for e, l, _ in rows})
        fig, ax = plt.subplots(figsize=(7, 3.2))
        for i, g in enumerate(groups):
            vals = [float(r["crash_retry_p99_ms"]) for e, l, r in rows if f"{e}/{l}" == g]
            ax.scatter([i] * len(vals), vals, color=A, s=18)
        ax.set_xticks(range(len(groups)))
        ax.set_xticklabels(groups, rotation=20, ha="right", color=INK)
        ax.set_ylabel("p99 from the plan never taken\nto the retry's plan (ms)", color=INK)
        ax.spines[["top", "right"]].set_visible(False)
        ax.set_title("Presumed abort (D150): clients that crashed before Take", color=INK)
        fig.tight_layout()
        fig.savefig(os.path.join(figs, "abort.png"), dpi=150)
        drawn.append("abort.png")
    print("figures: " + (", ".join(drawn) if drawn else "none (no data)"))


if __name__ == "__main__":
    main()
