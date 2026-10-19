"""Figures for the overview document, drawn from the runs in data.py. One style throughout:
three policy colours, 95% confidence intervals as error bars, each run one sample."""
import os

import matplotlib
import matplotlib.ticker

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

import data  # noqa: E402

COL = {"metric": "#2a6fd6", "random": "#e8892b", "static": "#3a9a52"}
GREY = "#555555"
plt.rcParams.update({"font.size": 9, "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.alpha": 0.25, "figure.dpi": 100})


def save(fig, out, name):
    p = os.path.join(out, name + ".png")
    fig.tight_layout()
    fig.savefig(p, dpi=200)
    plt.close(fig)
    return p


def architecture(out):
    fig, ax = plt.subplots(figsize=(7.2, 3.6))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 50)
    ax.axis("off")

    def box(x, y, w, h, text, fc="#eef3fb", ec="#2a6fd6", size=8, weight="normal"):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2", fc=fc, ec=ec, lw=1.1))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size, weight=weight)

    def arrow(a, b, text="", color=GREY, style="-|>", rad=0.0, dy=1.2):
        ax.add_patch(FancyArrowPatch(a, b, arrowstyle=style, mutation_scale=10, color=color, lw=1.0, connectionstyle=f"arc3,rad={rad}"))
        if text:
            ax.text((a[0] + b[0]) / 2, (a[1] + b[1]) / 2 + dy, text, ha="center", fontsize=7, color=color)

    # Three client machines.
    for i, y in enumerate((38, 22, 6)):
        box(1, y, 21, 8, f"client machine {i + 1}\nmany simulated users\n(rm-load + middleware)", fc="#f7f7f7", ec=GREY, size=6.3)
    # Three cloud peers.
    peers = [(42, 36), (42, 20), (42, 4)]
    for i, (x, y) in enumerate(peers):
        box(x, y, 26, 10, f"cloud peer {i + 1} (rm-node)\nevent loop | Raft | state machine\nbidding | planner thread pool", size=6.5)
    for y in (42, 26, 10):
        for (x, py) in peers:
            arrow((23, y), (41.5, py + 5), color="#9aa7b8")
    ax.text(32, 48.5, "each request is multicast to all three;\nthe first answer wins", ha="center", fontsize=7, color=GREY)
    # Peer to peer links.
    arrow((55, 35.8), (55, 30.4), "", color="#2a6fd6", style="<|-|>")
    ax.text(56.5, 33, "peer links: Raft log,\nbids, pings", fontsize=6.5, color="#2a6fd6", va="center")
    arrow((55, 19.8), (55, 14.4), "", color="#2a6fd6", style="<|-|>")
    arrow((68.6, 41), (68.6, 9), "", color="#2a6fd6", style="<|-|>", rad=-0.35)
    # Disk and control.
    for (x, y) in peers:
        box(80, y + 2, 17, 6, "own disk: log,\nvote, snapshot", fc="#fbf6ee", ec="#c98a2b", size=6.5)
        arrow((68.5, y + 5), (79.5, y + 5), color="#c98a2b")
    ax.text(88.5, 48.5, "rm-ctl: status, faults,\nconfiguration", ha="center", fontsize=7, color=GREY)
    return save(fig, out, "architecture")


def request_path(out):
    fig, ax = plt.subplots(figsize=(7.2, 2.4))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 30)
    ax.axis("off")
    steps = [
        ("1  client sends\nthe request to\nall three peers", "#f7f7f7"),
        ("2  each eligible\npeer sends its bid\nto the others", "#eef3fb"),
        ("3  the winner\nproposes Assign,\nbids as evidence", "#eef3fb"),
        ("4  Raft orders it;\nevery replica\nre-checks it", "#fbf6ee"),
        ("5  the winner\ncomputes the plan\nand proposes it", "#eef8ef"),
        ("6  accepted if still\ncurrent and nothing\nchanged; reply", "#fbf6ee"),
    ]
    w = 15.2
    for i, (t, fc) in enumerate(steps):
        x = 1 + i * 16.6
        ax.add_patch(FancyBboxPatch((x, 6), w, 18, boxstyle="round,pad=0.3,rounding_size=1.2", fc=fc, ec=GREY, lw=0.9))
        ax.text(x + w / 2, 15, t, ha="center", va="center", fontsize=6.8)
        if i < len(steps) - 1:
            ax.add_patch(FancyArrowPatch((x + w + 0.2, 15), (x + 16.4, 15), arrowstyle="-|>", mutation_scale=9, color=GREY))
    ax.text(50, 1.5, "blue: worker election by bids (no disk)    orange: ordered through the replicated log    green: the work itself",
            ha="center", fontsize=6.6, color=GREY)
    return save(fig, out, "request_path")


def scale(out):
    g = data.by_label_users(data.experiment("scale"))
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.8))
    for pol in ("metric", "random", "static"):
        users = sorted(u for (l, u) in g if l == pol)
        for ax, colname, ylabel in ((axes[0], "throughput", "requests per second"), (axes[1], "p99_ms", "p99 latency (ms)")):
            m = [data.ci(data.col(g[(pol, u)], colname)) for u in users]
            ax.errorbar(users, [x[0] for x in m], yerr=[x[1] for x in m], marker="o", ms=3, capsize=2, color=COL[pol], label=pol)
            ax.set_xscale("log", base=2)
            ax.set_xticks(users)
            ax.set_xticklabels(users)
            ax.set_xlabel("concurrent users")
            ax.set_ylabel(ylabel)
    axes[1].set_yscale("log")
    axes[1].yaxis.set_major_formatter(matplotlib.ticker.ScalarFormatter())
    axes[1].yaxis.set_minor_formatter(matplotlib.ticker.NullFormatter())
    axes[1].set_yticks([10, 20, 50, 100, 200, 500])
    axes[0].legend(frameon=False)
    axes[0].set_title("Healthy cluster: throughput", fontsize=9)
    axes[1].set_title("Healthy cluster: tail latency", fontsize=9)
    return save(fig, out, "scale")


def imbalance(out):
    g = data.by_label(data.experiment("imbalance"))
    pols = [p for p in ("metric", "random", "static") if p in g]
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.4))
    for ax, colname, title in ((axes[0], "throughput", "requests per second"), (axes[1], "p95_ms", "p95 latency (ms)"), (axes[2], "share3", "share of work on the slow peer")):
        m = [data.ci(data.col(g[p], colname)) for p in pols]
        ax.bar(pols, [x[0] for x in m], yerr=[x[1] for x in m], color=[COL[p] for p in pols], capsize=3)
        ax.set_title(title, fontsize=8.5)
    return save(fig, out, "imbalance")


def failure(out):
    g = data.by_label_users(data.experiment("failure"))
    users = sorted(u for (_, u) in g)
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.4))
    for ax, colname, title in ((axes[0], "max_gap_ms", "longest gap without an answer (ms)"), (axes[1], "recovery_ms", "rejoin: catch-up time (ms)"), (axes[2], "p99_during_fault_ms", "p99 of requests during the fault (ms)")):
        m = [data.ci(data.col(g[(f"u{u}", u)], colname)) for u in users]
        ax.bar([str(u) for u in users], [x[0] for x in m], yerr=[x[1] for x in m], color="#2a6fd6", capsize=3)
        ax.set_xlabel("users")
        ax.set_title(title, fontsize=8)
    return save(fig, out, "failure")


def prevote(out):
    g = data.by_label(data.experiment("prevote"))
    names = [n for n in ("default", "no-pre-vote", "no-pre-vote-no-check-quorum") if n in g]
    short = {"default": "pre-vote and\ncheck-quorum", "no-pre-vote": "no pre-vote", "no-pre-vote-no-check-quorum": "neither"}
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.4))
    for ax, colname, title in ((axes[0], "elections", "elections started per run"), (axes[1], "max_gap_ms", "longest gap without an answer (ms)")):
        m = [data.ci(data.col(g[n], colname)) for n in names]
        ax.bar([short[n] for n in names], [x[0] for x in m], yerr=[x[1] for x in m], color=["#2a6fd6", "#999999", "#666666"], capsize=3)
        ax.set_title(title, fontsize=8.5)
    return save(fig, out, "prevote")


def durability(out):
    g = data.by_label_users(data.experiment("durability"))
    fig, ax = plt.subplots(figsize=(4.4, 2.5))
    for lab, c in (("fsync", "#2a6fd6"), ("no-fsync", "#999999")):
        users = sorted(u for (l, u) in g if l == lab)
        m = [data.ci(data.col(g[(lab, u)], "throughput")) for u in users]
        ax.errorbar(users, [x[0] for x in m], yerr=[x[1] for x in m], marker="o", ms=3, capsize=2, color=c, label="log synced to disk" if lab == "fsync" else "no sync (unsafe)")
        ax.set_xscale("log", base=2)
        ax.set_xticks(users)
        ax.set_xticklabels(users)
    ax.set_xlabel("concurrent users")
    ax.set_ylabel("requests per second")
    ax.legend(frameon=False)
    return save(fig, out, "durability")


def studies(out):
    paths = {}
    # Weights with a slow peer, 30 runs each.
    w = data.by_label(data.runs("study30", "weights"))
    if w:
        fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.3))
        names = list(w)
        lab = {"default": "old\ndefault", "service-heavy": "new\ndefault"}
        for ax, colname, title in ((axes[0], "throughput", "requests per second"), (axes[1], "p99_ms", "p99 latency (ms)"), (axes[2], "share3", "share on the slow peer")):
            m = [data.ci(data.col(w[n], colname)) for n in names]
            ax.bar([lab.get(n, n) for n in names], [x[0] for x in m], yerr=[x[1] for x in m], color=["#999999", "#2a6fd6"], capsize=3)
            ax.set_title(title, fontsize=8.5)
            ax.tick_params(axis="x", labelsize=7)
        paths["weights"] = save(fig, out, "weights")
    # Election timeouts (both study sets together).
    e = data.by_label(data.runs("study2", "election") + data.runs("study3", "election"))
    if e:
        names = sorted(e, key=lambda n: int(n.replace("election", "").split("-")[0]))
        fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.3))
        for ax, colname, title in ((axes[0], "max_gap_ms", "longest gap after the coordinator fails (ms)"), (axes[1], "elections", "elections started per run")):
            m = [data.ci(data.col(e[n], colname)) for n in names]
            ax.bar([n.replace("election", "") + " ms" for n in names], [x[0] for x in m], yerr=[x[1] for x in m],
                   color=["#2a6fd6" if n == "election150-300" else "#9fb6dc" for n in names], capsize=3)
            ax.set_title(title, fontsize=8.5)
            ax.tick_params(axis="x", labelsize=7)
        paths["election"] = save(fig, out, "election")
    # Lossy links.
    lo = data.by_label(data.runs("study2", "lossy"))
    if lo:
        names = sorted(lo, key=lambda n: int(n[4:]))
        fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.3))
        for ax, colname, title in ((axes[0], "throughput", "requests per second"), (axes[1], "p99_ms", "p99 latency (ms)")):
            m = [data.ci(data.col(lo[n], colname)) for n in names]
            ax.bar([n[4:] + "%" for n in names], [x[0] for x in m], yerr=[x[1] for x in m], color="#2a6fd6", capsize=3)
            ax.set_xlabel("dropped (and the same share doubled)")
            ax.set_title(title, fontsize=8.5)
        paths["lossy"] = save(fig, out, "lossy")
    # Planned hand-over against a failure.
    t = data.by_label(data.runs("study2", "transfer"))
    if t:
        fig, ax = plt.subplots(figsize=(3.6, 2.3))
        names = ["transfer", "failure"]
        m = [data.ci(data.col(t[n], "max_gap_ms")) for n in names]
        ax.bar(["leadership\ntransfer", "coordinator\nfails"], [x[0] for x in m], yerr=[x[1] for x in m], color=["#2a6fd6", "#999999"], capsize=3)
        ax.set_title("longest gap without an answer (ms)", fontsize=8.5)
        paths["transfer"] = save(fig, out, "transfer")
    # Growth over a 10-minute run.
    tl = data.growth_timeline()
    if tl:
        fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.3))
        for node in ("1", "2", "3"):
            rows = [r for r in tl if r["node"] == node]
            x = [float(r["t_ms"]) / 60000 for r in rows]
            axes[0].plot(x, [int(r["rss_kb"]) / 1024 for r in rows], lw=1, label=f"node {node}")
            axes[1].plot(x, [int(r["requests_kept"]) / 1000 for r in rows], lw=1)
        axes[0].set_title("resident memory per node (MB)", fontsize=8.5)
        axes[1].set_title("request records kept (thousands)", fontsize=8.5)
        for ax in axes:
            ax.set_xlabel("minutes into the run")
        axes[0].legend(frameon=False, fontsize=7)
        paths["growth"] = save(fig, out, "growth")
    return paths


def all_figures(out):
    os.makedirs(out, exist_ok=True)
    p = {"architecture": architecture(out), "request_path": request_path(out), "scale": scale(out), "prevote": prevote(out), "durability": durability(out)}
    if data.experiment("imbalance"):
        p["imbalance"] = imbalance(out)
    if data.experiment("failure"):
        p["failure"] = failure(out)
    p.update(studies(out))
    return p
