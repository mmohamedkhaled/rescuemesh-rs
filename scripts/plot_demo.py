#!/usr/bin/env python3
"""One figure per demonstration scenario, from the output of scripts/demo.sh.

    python3 scripts/plot_demo.py results/demo

Writes <dir>/figures/:
  1_normal.png       who wins each election while the load steps 4 -> 24 -> 64 -> 8 users
  2_imbalance.png    node 3 is slowed: its bid cost rises and it stops winning
  3_4_failure.png    the coordinator goes silent, the others carry on, it returns, catches up,
                     becomes eligible and takes work again
  6_scale.png        throughput and p99 latency against users (95% CI over 3 runs)
"""
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runfigs  # noqa: E402
from runfigs import plt  # noqa: E402

OUT = sys.argv[1] if len(sys.argv) > 1 else "results/demo"
FIG = os.path.join(OUT, "figures")
os.makedirs(FIG, exist_ok=True)
BIN = os.environ.get("RM_BIN", "target/release")


def run(name):
    d = os.path.join(OUT, name)
    return d if os.path.exists(os.path.join(d, "timeline.csv")) else None


if run("normal"):
    runfigs.election_timeline(run("normal"), os.path.join(FIG, "1_normal.png"), "1. Normal operation: winners follow the load")
    for users, share, mean_ms, rate in runfigs.users_phases(run("normal")):
        print(f"  {users:>3} users: {rate:6.0f} req/s, mean {mean_ms:6.1f} ms, shares " +
              " / ".join(f"node {n} {s:.0%}" for n, s in share.items()))
if run("imbalance"):
    runfigs.election_timeline(run("imbalance"), os.path.join(FIG, "2_imbalance.png"), "2. Load imbalance: node 3 slowed by 60 ms per plan")
    for node, inside, outside in runfigs.share_in_windows(run("imbalance")):
        print(f"  node {node} won {inside:.0%} of incidents while slow and {outside:.0%} otherwise")
if run("failure"):
    f = runfigs.convergence(run("failure"), os.path.join(FIG, "3_4_failure.png"), "3-4. Coordinator failure and recovery")
    if f:
        rel = lambda k: "not seen" if f[k] is None else f"{f[k] - f['silence_end']:+.2f} s"
        print(f"  node {f['victim']} silent {f['silence_start']:.1f}-{f['silence_end']:.1f} s; {f['lag_at_return']} entries behind on return; "
              f"caught up {rel('ready')}, eligible {rel('eligible')}, first job {rel('first_work')}")

runs = os.path.join(OUT, "scale", "runs.csv")
if os.path.exists(runs):
    subprocess.run([os.path.join(BIN, "rm-load"), "aggregate", "--in", runs], check=True, stdout=subprocess.DEVNULL)
    rows = sorted(runfigs.read(os.path.join(OUT, "scale", "aggregate.csv")), key=lambda r: float(r["users"]))
    fig, axes = plt.subplots(1, 3, figsize=(10, 3.4))
    x = [float(r["users"]) for r in rows]
    for ax, m, title in ((axes[0], "throughput", "throughput (requests / s)"), (axes[1], "p99_ms", "p99 latency (ms)"), (axes[2], "failed", "failed requests")):
        ax.errorbar(x, [float(r[m]) for r in rows], yerr=[float(r[m + "_ci"]) for r in rows], marker="o", capsize=3, color=runfigs.NODE_COLORS[1])
        ax.set_xscale("log", base=2)
        ax.set_xlabel("concurrent users")
        ax.set_title(title, fontsize=9, loc="left")
        ax.grid(axis="y")
    fig.suptitle("6. Scale/stress (mean of 3 runs, 95% CI)", x=0.01, ha="left")
    runfigs.save(fig, os.path.join(FIG, "6_scale.png"))
