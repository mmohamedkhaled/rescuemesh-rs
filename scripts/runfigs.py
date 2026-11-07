"""Figures of a single run, shared by scripts/plot.py and scripts/plot_demo.py.

Each function reads one run directory written by `rm-load run`:
  timeline.csv        completions per second, by the node that did the work
  nodes_timeline.csv  every node sampled every --sample-ms (queue, bid cost, applied index, ...)
  injections.csv      what was injected and when (slow periods, silences, user-count steps)
  requests.csv        one line per request
and draws the run against the injections, so that a reader sees cause and effect on one time axis.
"""
import csv
import math
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

# Nodes and policies keep these colors in every figure (checked for colour-blind separation).
NODE_COLORS = {1: "#2a78d6", 2: "#eb6834", 3: "#1baf7a"}
INK, MUTED, GRID = "#1f1f1e", "#6b6a63", "#d9d8d2"
plt.rcParams.update({
    "axes.edgecolor": MUTED, "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "grid.color": GRID, "grid.linewidth": 0.6,
    "lines.linewidth": 1.6, "legend.frameon": False, "font.size": 9,
})

# Two-sided 97.5% Student t quantiles: a 95% interval for n < 31 runs, the normal value beyond.
T975 = {1: 12.71, 2: 4.30, 3: 3.18, 4: 2.78, 5: 2.57, 6: 2.45, 7: 2.36, 8: 2.31, 9: 2.26, 10: 2.23, 12: 2.18, 15: 2.13, 20: 2.09, 25: 2.06, 29: 2.05}


def ci95(xs):
    """Mean and 95% half-width (Student t), as `rm-load aggregate` reports them."""
    xs = [x for x in xs if x is not None and not math.isnan(x)]
    n = len(xs)
    if n == 0:
        return float("nan"), 0.0
    m = sum(xs) / n
    if n < 2:
        return m, 0.0
    sd = math.sqrt(sum((x - m) ** 2 for x in xs) / (n - 1))
    t = 1.96 if n > 30 else T975[max(k for k in T975 if k <= n - 1)]
    return m, t * sd / math.sqrt(n)


def read(path):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return list(csv.DictReader(f))


def save(fig, path):
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print("wrote", path)


def mark_injections(axes, inj, label_axis=None):
    """Shade slow periods in the slowed node's colour and silences in grey; draw user steps as lines."""
    seen = set()
    for r in inj:
        t, kind, node, value, ms = float(r["t_s"]), r["kind"], int(r["node"]), int(r["value"]), int(r["ms"])
        for ax in axes:
            if kind == "slow":
                lab = f"node {node} slowed (+{value} ms per plan)"
                ax.axvspan(t, t + ms / 1000, color=NODE_COLORS.get(node, MUTED), alpha=0.10, lw=0,
                           label=lab if ax is label_axis and lab not in seen else None)
            elif kind == "burn":
                lab = f"node {node}: {value} busy CPU threads"
                ax.axvspan(t, t + ms / 1000, color=NODE_COLORS.get(node, MUTED), alpha=0.10, lw=0,
                           label=lab if ax is label_axis and lab not in seen else None)
            elif kind == "silence":
                lab = f"node {node} silent"
                ax.axvspan(t, t + ms / 1000, facecolor="none", edgecolor=MUTED, hatch="///", lw=0,
                           label=lab if ax is label_axis and lab not in seen else None)
            elif kind in ("users", "transfer"):
                ax.axvline(t, color=MUTED, lw=0.8, ls="--")
        if kind == "users" and label_axis is not None:
            label_axis.annotate(f"{value} users", (t, 1), xycoords=("data", "axes fraction"), xytext=(3, -10),
                                textcoords="offset points", color=MUTED, fontsize=8)
        seen.add(f"node {node} slowed (+{value} ms per plan)" if kind == "slow" else f"node {node} silent")


def per_node(nt, field, scale=1.0):
    out = {}
    for r in nt:
        out.setdefault(int(r["node"]), ([], []))
        out[int(r["node"])][0].append(float(r["t_ms"]) / 1000)
        out[int(r["node"])][1].append(float(r[field]) * scale)
    return out


def election_timeline(run, path, title):
    """Who wins the worker election, second by second, next to what each peer bids with.

    Top: completions per second, stacked by the winning node. Middle: the cost each node puts in
    its bids (lower wins). Bottom: each node's queue. Injections are marked on all three.
    """
    tl, nt, inj = read(os.path.join(run, "timeline.csv")), read(os.path.join(run, "nodes_timeline.csv")), read(os.path.join(run, "injections.csv"))
    if not tl:
        return
    panels = 3 if nt else 1
    fig, axes = plt.subplots(panels, 1, figsize=(7.4, 2.3 * panels + 0.6), sharex=True, squeeze=False)
    axes = axes[:, 0]
    x = [int(r["second"]) + 0.5 for r in tl]
    axes[0].stackplot(x, [[int(r[f"node{n}"]) for r in tl] for n in (1, 2, 3)], labels=[f"node {n}" for n in (1, 2, 3)],
                      colors=[NODE_COLORS[n] for n in (1, 2, 3)], alpha=0.9, edgecolor="white", linewidth=0.5)
    axes[0].set_ylabel("requests won\nper second")
    if nt:
        for n, (t, v) in sorted(per_node(nt, "cost").items()):
            axes[1].plot(t, v, color=NODE_COLORS.get(n), label=f"node {n}")
        axes[1].set_ylabel("bid cost\n(lower wins)")
        for n, (t, v) in sorted(per_node(nt, "queue").items()):
            axes[2].plot(t, v, color=NODE_COLORS.get(n), label=f"node {n}")
        axes[2].set_ylabel("queue length")
    mark_injections(axes, inj, label_axis=axes[0])
    for ax in axes:
        ax.grid(axis="y")
        ax.set_xlim(0, max(x) + 0.5)
    axes[0].legend(loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=8)
    axes[-1].set_xlabel("seconds after warm-up")
    axes[0].set_title(title, loc="left", color=INK)
    save(fig, path)


def recovery_facts(run):
    """When the silenced node came back, caught up, became eligible and took work again.

    All times are seconds after the warm-up. None where the run does not show it (no samples,
    or the run ended first).
    """
    nt, inj, req = read(os.path.join(run, "nodes_timeline.csv")), read(os.path.join(run, "injections.csv")), read(os.path.join(run, "requests.csv"))
    sil = [r for r in inj if r["kind"] == "silence"]
    if not sil:
        return None
    victim, start = int(sil[0]["node"]), float(sil[0]["t_s"])
    end = start + int(sil[0]["ms"]) / 1000
    f = {"victim": victim, "silence_start": start, "silence_end": end, "ready": None, "eligible": None, "first_work": None, "lag_at_return": None}
    times = sorted({float(r["t_ms"]) / 1000 for r in nt})
    by_t = {}
    for r in nt:
        by_t.setdefault(float(r["t_ms"]) / 1000, {})[int(r["node"])] = r
    for t in times:
        rows = by_t[t]
        me = rows.get(victim)
        if me is None or t < end:
            continue
        if f["lag_at_return"] is None:
            top = max(int(r["chosen_upto"]) for r in rows.values())
            f["lag_at_return"] = top - int(me["applied"])
        if f["ready"] is None and me["ready"] == "1" and me["silent"] == "0":
            f["ready"] = t
        # A silent node's own view is stale, so read eligibility from a peer that is running.
        peers = [r for n, r in rows.items() if n != victim and r["silent"] == "0"]
        if f["eligible"] is None and peers and str(victim) in peers[0]["eligible"]:
            f["eligible"] = t
    done = [float(r["start_ms"]) / 1000 + int(r["latency_us"]) / 1e6 for r in req if r["ok"] == "1" and r["worker"] == str(victim)]
    after = [t for t in done if t >= end]
    f["first_work"] = min(after) if after else None
    return f


def convergence(run, path, title):
    """A node is silenced, returns, replays what it missed, and only then takes work again.

    Top: completions per second by worker. Middle: how many chosen log slots each node is
    behind the most advanced one. Bottom: the returning node's state (silent, catching up, caught up
    but not yet eligible, eligible).
    """
    tl, nt, inj = read(os.path.join(run, "timeline.csv")), read(os.path.join(run, "nodes_timeline.csv")), read(os.path.join(run, "injections.csv"))
    f = recovery_facts(run)
    if not tl or not nt or not f:
        return None
    fig, axes = plt.subplots(3, 1, figsize=(7.4, 6.4), sharex=True, gridspec_kw={"height_ratios": [3, 3, 1.2]})
    x = [int(r["second"]) + 0.5 for r in tl]
    axes[0].stackplot(x, [[int(r[f"node{n}"]) for r in tl] for n in (1, 2, 3)], labels=[f"node {n}" for n in (1, 2, 3)],
                      colors=[NODE_COLORS[n] for n in (1, 2, 3)], alpha=0.9, edgecolor="white", linewidth=0.5)
    axes[0].set_ylabel("requests completed\nper second")
    by_t = {}
    for r in nt:
        by_t.setdefault(float(r["t_ms"]) / 1000, {})[int(r["node"])] = r
    ts = sorted(by_t)
    for n in (1, 2, 3):
        pts = [(t, max(int(r["chosen_upto"]) for r in by_t[t].values()) - int(by_t[t][n]["applied"])) for t in ts if n in by_t[t]]
        axes[1].plot([p[0] for p in pts], [p[1] for p in pts], color=NODE_COLORS[n], label=f"node {n}")
    axes[1].set_ylabel("log entries behind\nthe most advanced node")
    axes[1].set_yscale("symlog", linthresh=10)
    v = f["victim"]
    states = []
    for t in ts:
        me, peers = by_t[t].get(v), [r for n, r in by_t[t].items() if n != v and r["silent"] == "0"]
        if me is None:
            continue
        if me["silent"] == "1":
            s = 0
        elif me["ready"] != "1":
            s = 1
        elif peers and str(v) not in peers[0]["eligible"]:
            s = 2
        else:
            s = 3
        states.append((t, s))
    names = ["silent", "catching up", "caught up, not yet eligible", "eligible: bids again"]
    shades = ["#bdbcb4", "#eda100", "#86b6ef", NODE_COLORS[v]]
    for (t0, s), (t1, _) in zip(states, states[1:] + [(ts[-1], None)]):
        axes[2].axvspan(t0, t1, color=shades[s], lw=0)
    for s, name in enumerate(names):
        axes[2].bar(0, 0, color=shades[s], label=name)
    axes[2].set_yticks([])
    axes[2].set_ylabel(f"node {v}", rotation=0, ha="right", va="center")
    axes[2].legend(loc="upper left", bbox_to_anchor=(1.01, 1.4), fontsize=8)
    mark_injections(axes[:2], inj, label_axis=axes[0])
    notes = [("back", f["silence_end"]), ("caught up", f["ready"]), ("eligible", f["eligible"]), ("first job", f["first_work"])]
    for name, t in notes:
        if t is not None:
            axes[1].axvline(t, color=MUTED, lw=0.7, ls=":")
            axes[1].annotate(f"{name} {t - f['silence_end']:+.2f} s" if name != "back" else "back", (t, 1), xycoords=("data", "axes fraction"),
                             rotation=90, va="top", ha="right", fontsize=7, color=MUTED)
    for ax in axes[:2]:
        ax.grid(axis="y")
        ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1), fontsize=8)
    axes[-1].set_xlim(0, max(x) + 0.5)
    axes[-1].set_xlabel("seconds after warm-up")
    axes[0].set_title(title, loc="left", color=INK)
    save(fig, path)
    return f


def latency_cdf(runs, path, title):
    """Latency distribution of several runs on one axis, e.g. one per load level. `runs` is [(label, dir, color)]."""
    fig, ax = plt.subplots(figsize=(6.4, 4))
    for label, run, color in runs:
        lat = sorted(int(r["latency_us"]) / 1000 for r in read(os.path.join(run, "requests.csv")) if r["ok"] == "1" and float(r["start_ms"]) >= 0)
        if not lat:
            continue
        n = len(lat)
        ax.plot(lat, [(i + 1) / n for i in range(n)], label=label, color=color)
    ax.set_xscale("log")
    ax.set_xlabel("latency (ms, log scale)")
    ax.set_ylabel("fraction of requests answered")
    for q in (0.5, 0.95, 0.99):
        ax.axhline(q, color=GRID, lw=0.8)
        ax.annotate(f"p{int(q * 100)}", (1, q), xycoords=("axes fraction", "data"), xytext=(2, -3), textcoords="offset points", fontsize=7, color=MUTED)
    ax.grid(axis="x")
    ax.legend(loc="lower right")
    ax.set_title(title, loc="left", color=INK)
    save(fig, path)


def share_in_windows(run, kind="slow"):
    """For each injected period of `kind`, the share of incidents the affected node won inside the
    period and outside all periods. Returns [(node, share_inside, share_outside)]."""
    req, inj = read(os.path.join(run, "requests.csv")), read(os.path.join(run, "injections.csv"))
    wins = [r for r in inj if r["kind"] == kind]
    jobs = [(float(r["start_ms"]) / 1000, int(r["worker"])) for r in req if r["ok"] == "1" and r["kind"] == "incident" and float(r["start_ms"]) >= 0]
    out = []
    for w in wins:
        a, b, n = float(w["t_s"]), float(w["t_s"]) + int(w["ms"]) / 1000, int(w["node"])
        inside = [k for t, k in jobs if a <= t < b]
        outside = [k for t, k in jobs if not any(float(x["t_s"]) <= t < float(x["t_s"]) + int(x["ms"]) / 1000 for x in wins)]
        out.append((n, sum(k == n for k in inside) / max(len(inside), 1), sum(k == n for k in outside) / max(len(outside), 1)))
    return out


def users_phases(run):
    """Per ramp step: (users, share of incidents per node, mean latency ms, completions per s)."""
    req, inj = read(os.path.join(run, "requests.csv")), read(os.path.join(run, "injections.csv"))
    steps = [(float(r["t_s"]), int(r["value"])) for r in inj if r["kind"] == "users"]
    if not steps:
        return []
    ends = [s[0] for s in steps[1:]] + [max((float(r["start_ms"]) / 1000 for r in req), default=0)]
    out = []
    for (a, u), b in zip(steps, ends):
        rs = [r for r in req if r["ok"] == "1" and a <= float(r["start_ms"]) / 1000 < b]
        inc = [int(r["worker"]) for r in rs if r["kind"] == "incident"]
        share = {n: sum(k == n for k in inc) / max(len(inc), 1) for n in (1, 2, 3)}
        lat = [int(r["latency_us"]) / 1000 for r in rs]
        out.append((u, share, sum(lat) / max(len(lat), 1), len(rs) / max(b - a, 1e-9)))
    return out
