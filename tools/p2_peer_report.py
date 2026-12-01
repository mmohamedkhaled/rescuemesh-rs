#!/usr/bin/env python3
"""Student 1's lab report (design log D105): reads a results folder of scripts/p2-peer-lab.sh and writes
README.md there (every table) and, where matplotlib is installed, figures/*.png.

    python3 tools/p2_peer_report.py RESULTS_DIR

Every number comes from the run folders: run.json (what ran), bench.json (rm-p2pbench --json),
check.json (rm-p2pcheck verify --json), logs/*/meta.json (each host's link counters) and
nodes_after.json (the servers' counters after the run).
"""
import csv
import glob
import json
import os
import statistics
import sys

WHAT = {
    "0.1": "the link's tests on every PC",
    "2.1": "the servers carry no P2P, per client-PC pair (bench)",
    "2.2": "server bytes stay flat as the P2P rate grows 16x (bench)",
    "4.1": "no fault: discovery, then every message delivered once",
    "4.2": "client PC cut off 3 s (under the 6 s give-up)",
    "4.3": "client PC cut off 15 s (over the give-up)",
    "4.4": "5% and 20% packet loss on a client PC",
    "4.5": "100 ms and 1 s delay on a client PC",
    "4.6": "peer process killed and restarted on another port",
    "4.7": "no traffic for 40 s (past the 30 s idle close), then traffic again",
    "4.8": "peer process frozen 5 s (known limit of the TCP link)",
    "5.1": "one server silent 20 s while peers talk",
    "5.2": "one server's process stopped and restarted while peers talk",
    "5.3": "all three servers stopped while peers talk",
    "5.4": "a peer restarts while a server is silent",
    "6.1": "300 peers on each client PC",
    "6.2": "soak with a random fault every minute",
}


def load(path):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def mean(xs):
    xs = [x for x in xs if x is not None]
    return statistics.mean(xs) if xs else None


def fmt(x, nd=1):
    if x is None:
        return "-"
    if isinstance(x, float):
        return f"{x:,.{nd}f}"
    return f"{x:,}"


def rate(b, ms):
    return b * 1000.0 / ms if ms else None


def table(head, rows):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join("---" for _ in head) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def main(root):
    summary = list(csv.DictReader(open(os.path.join(root, "summary.tsv")), delimiter="\t"))
    runs = []
    for row in summary:
        d = os.path.join(root, row["label"])
        metas = [load(p) for p in sorted(glob.glob(os.path.join(d, "logs", "*", "meta.json")))]
        runs.append({**row, "dir": d, "run": load(os.path.join(d, "run.json")) or {}, "check": load(os.path.join(d, "check.json")),
                     "bench": load(os.path.join(d, "bench.json")), "nodes": load(os.path.join(d, "nodes_after.json")), "metas": [m for m in metas if m]})
    by = {}
    for r in runs:
        by.setdefault(r["scenario"], []).append(r)
    md = ["# Student 1's lab tests: the P2P link on the six PCs\n"]
    env = os.path.join(root, "env.txt")
    mode = open(os.path.join(root, "fault-mode.txt")).read().strip() if os.path.exists(os.path.join(root, "fault-mode.txt")) else "?"
    md.append(f"Results folder `{os.path.basename(root)}`. Client-side faults: **{mode}** "
              + ("(tc netem on the client PC's interface)." if mode == "tc" else "(the process cuts itself off; loss and delay skipped)." if mode == "app" else "") + "\n")
    if os.path.exists(env):
        md.append("Machines:\n\n```\n" + open(env).read().strip() + "\n```\n")

    # Overview.
    rows = []
    for sc in sorted(by, key=lambda s: [int(x) for x in s.split(".")]):
        counts = {}
        for r in by[sc]:
            counts[r["result"]] = counts.get(r["result"], 0) + 1
        rows.append([sc, WHAT.get(sc, ""), len(by[sc]), ", ".join(f"{k} {v}" for k, v in sorted(counts.items()))])
    md.append("## Overview\n\n" + table(["Scenario", "What it shows", "Runs", "Results"], rows))

    # The servers never saw a P2P frame, in any run.
    p2p = []
    for r in runs:
        if isinstance(r["nodes"], list):
            p2p.append(sum((n or {}).get("sent", {}).get("p2p_in", [0, 0])[0] for n in r["nodes"]))
    if p2p:
        md.append(f"\n**P2P frames that reached a server:** {sum(p2p)} over {len(p2p)} runs whose servers were read afterwards "
                  f"(the servers count every P2P frame they read, `p2p_in`, D104).\n")

    # 1.1 discovery.
    finds = [f[2] for r in by.get("4.1", []) if r["check"] for f in r["check"].get("find_ms", []) if f[2] is not None]
    if finds:
        md.append(f"\n## 1.1 Discovery, then a direct exchange\n\nFrom the no-fault runs (4.1): every host knew every other host's peers "
                  f"{fmt(min(finds))}-{fmt(max(finds))} ms after its peers were listening (pass: under 5,000 ms: "
                  f"**{'yes' if max(finds) < 5000 else 'no'}**). Their exchange is in 4.1 below.\n")

    # 2 and 3.1-3.2: the bench.
    def bench_rows(group, key):
        acc = {}
        for r in by.get(group, []):
            b = r["bench"]
            if not b:
                continue
            k = key(r)
            acc.setdefault(k, []).append(b)
        return acc

    pairs = bench_rows("2.1", lambda r: f" {r['run'].get('from')} to client {r['run'].get('to')}")
    if pairs:
        md.append("\n## 2.1 The servers carry no P2P, per client-PC pair\n\nMeans over the repeats. Server bytes are summed over the three servers.\n\n")
        rows, rtt = [], []
        for k, bs in sorted(pairs.items()):
            s = lambda w: mean([rate(b[w]["server_in"] + b[w]["server_out"], b[w]["ms"]) for b in bs])
            grew = mean([100.0 * max(0, (b["direct"]["server_in"] + b["direct"]["server_out"]) - (b["idle"]["server_in"] + b["idle"]["server_out"])) / b["direct"]["p2p_bytes"] if b["direct"]["p2p_bytes"] else None for b in bs])
            rows.append([f"client{k}", fmt(s("idle")), fmt(s("direct")), fmt(s("via_servers")), fmt(mean([rate(b["direct"]["p2p_bytes"], b["direct"]["ms"]) for b in bs])),
                         fmt(grew, 2) + "%", f"{sum(1 for b in bs if b.get('verdict'))}/{len(bs)}"])
            q = lambda w, i: mean([b[w]["rtt_ms"][i] for b in bs if b[w]["answered"]])
            rtt.append([f"client{k}", f"{fmt(q('direct', 0), 2)} / {fmt(q('direct', 1), 2)} / {fmt(q('direct', 2), 2)}",
                        f"{fmt(q('via_servers', 0), 2)} / {fmt(q('via_servers', 1), 2)} / {fmt(q('via_servers', 2), 2)}"])
        md.append(table(["Pair", "Server B/s idle", "Server B/s direct", "Server B/s via servers", "P2P B/s direct", "Growth, % of P2P", "Verdict yes"], rows))
        md.append("\nPass: no P2P frame at a server, and growth at most 5% of the P2P bytes (`rm-p2pbench`'s verdict).\n")
        md.append("\n## 3.1 Latency, direct against through the servers\n\nRound trips on the pinger's clock, ms, p50 / p95 / p99, means over the repeats.\n\n")
        md.append(table(["Pair", "Direct", "Through the servers"], rtt))
    sweep = bench_rows("2.2", lambda r: int(r["run"].get("rate", 0)))
    if sweep:
        md.append("\n## 2.2 and 3.2 The P2P rate grows, the servers' bytes do not\n\nPings a second per pair at most (each waits for its answer); 10 pairs between client 1 and client 2.\n\n")
        rows = []
        for k, bs in sorted(sweep.items()):
            rows.append([k, fmt(mean([rate(b["idle"]["server_in"] + b["idle"]["server_out"], b["idle"]["ms"]) for b in bs])),
                         fmt(mean([rate(b["direct"]["server_in"] + b["direct"]["server_out"], b["direct"]["ms"]) for b in bs])),
                         fmt(mean([rate(b["direct"]["p2p_bytes"], b["direct"]["ms"]) for b in bs])),
                         fmt(mean([b["direct"]["answered"] * 1000.0 / b["direct"]["ms"] for b in bs])),
                         f"{fmt(mean([b['direct']['rtt_ms'][0] for b in bs]), 2)} / {fmt(mean([b['direct']['rtt_ms'][2] for b in bs]), 2)}",
                         f"{sum(1 for b in bs if b.get('verdict'))}/{len(bs)}"])
        md.append(table(["Rate", "Server B/s idle", "Server B/s direct", "P2P B/s", "Pings answered/s", "Direct RTT p50 / p99 ms", "Verdict yes"], rows))

    # 3.3, 4, 5, 6: the check runs.
    checks = [r for r in runs if r["run"].get("kind") == "check"]
    if checks:
        md.append("\n## 4, 5 and 6 The link's promises under faults\n\n"
                  "`Required` are the sends rule 3 applies to: no cut, stop or kill touched either host from just before the send "
                  "until the 6 s give-up after it, and the receiver was running. Latency is send to `Delivered` on the sender's clock.\n\n")
        rows = []
        for r in checks:
            c = r["check"]
            if not c:
                rows.append([r["label"], r["result"]] + ["-"] * 8)
                continue
            res = "; ".join(f"after {x['first_delivered_ms']} ms" for x in c.get("resumes", [])) or "-"
            stalls = f"{c.get('stalls', 0)} ({fmt(c.get('stalled_ms', 0))} ms)" if c.get("stalls") else "0"
            rows.append([r["label"], r["result"], fmt(c["sends"]), fmt(c["delivered"]), fmt(c["gave_up"]), f"{fmt(c['required_delivered'])}/{fmt(c['required'])}",
                         f"{c['duplicates']} / {c['reordered']}", f"{fmt(c['latency_ms'][0])} / {fmt(c['latency_ms'][2])}",
                         fmt(c["latency_in_faults_ms"][2]) if c.get("delivered_in_faults") else "-", res, stalls])
        md.append(table(["Run", "Result", "Sends", "Delivered", "Gave up", "Required delivered", "Duplicates / out of order", "Latency p50 / p99 ms", "p99 in faults", "Restart: first delivered", "Stalls"], rows))
        md.append("\nA stall is a process whose loop did not run for over 0.5 s (the PC stood still); it counts as a freeze of its host.\n")
        base = mean([r["check"]["latency_ms"][2] for r in by.get("4.1", []) if r["check"]])
        if base:
            rows = []
            for sc in ("5.1", "5.2", "5.3", "5.4"):
                for r in by.get(sc, []):
                    if r["check"]:
                        p99 = r["check"]["latency_ms"][2]
                        rows.append([r["label"], fmt(p99), fmt(base), fmt(p99 / base if base else None, 2), "yes" if p99 <= 1.1 * base or p99 - base < 1.0 else "no"])
            if rows:
                md.append(f"\n**P2P while the cloud fails.** p99 delivery latency against the no-fault runs (4.1, mean p99 {fmt(base)} ms). "
                          "Pass: within 10% (or within 1 ms, below what the clocks resolve).\n\n")
                md.append(table(["Run", "p99 ms", "4.1 p99 ms", "Ratio", "Within 10%"], rows))
        rows = []
        for r in checks:
            tot = {}
            for m in r["metas"]:
                for k, v in (m.get("counters") or {}).items():
                    tot[k] = tot.get(k, 0) + v
            if tot.get("delivered"):
                rows.append([r["label"], fmt(tot.get("sent", 0)), fmt(tot.get("transmitted", 0)), fmt(tot.get("resent", 0)),
                             fmt(tot.get("transmitted", 0) / tot["delivered"], 3), fmt(tot.get("acks_out", 0)), fmt(tot.get("duplicates", 0)),
                             fmt(max([m.get("max_rss_kb") or 0 for m in r["metas"]]) // 1024) + " MB"])
        if rows:
            md.append("\n## 3.3 Link overhead and duplicates\n\nSummed over the hosts' links (a restarted process's counters start again). "
                      "`Transmitted` counts every `Deliver` frame, resends included; duplicates are copies the link received and dropped "
                      "(acknowledged, not passed on).\n\n")
            md.append(table(["Run", "Sends", "Deliver frames", "Resends", "Frames per delivered", "Acks", "Duplicates dropped", "Highest memory"], rows))
    fails = [r for r in runs if r["result"] in ("FAIL", "ERROR")]
    if fails:
        md.append("\n## Failed runs\n\n")
        for r in fails:
            md.append(f"- `{r['label']}`: {r['detail']}\n")
            if r["check"]:
                for v in r["check"].get("violations", [])[:5]:
                    md.append(f"  - {v}\n")
    figs = figures(root, by, checks)
    if figs:
        md.append("\n## Figures\n\n" + "".join(f"![{f}](figures/{f})\n\n" for f in figs))
    with open(os.path.join(root, "README.md"), "w") as f:
        f.write("".join(md))
    print(f"wrote {os.path.join(root, 'README.md')} ({len(runs)} runs, {len(figs)} figures)")


def figures(root, by, checks):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    os.makedirs(os.path.join(root, "figures"), exist_ok=True)
    made = []
    pairs = {}
    for r in by.get("2.1", []):
        if r["bench"]:
            pairs.setdefault(f"{r['run'].get('from')}->{r['run'].get('to')}", []).append(r["bench"])
    if pairs:
        names = sorted(pairs)
        fig, ax = plt.subplots(1, 2, figsize=(10, 4))
        x = range(len(names))
        for i, (w, label) in enumerate([("direct", "direct"), ("via_servers", "via servers")]):
            p50 = [mean([b[w]["rtt_ms"][0] for b in pairs[n]]) or 0 for n in names]
            p99 = [mean([b[w]["rtt_ms"][2] for b in pairs[n]]) or 0 for n in names]
            ax[0].bar([j + i * 0.4 for j in x], p50, 0.4, label=f"{label} p50")
            ax[0].scatter([j + i * 0.4 for j in x], p99, marker="_", s=200, color="k")
        ax[0].set_xticks([j + 0.2 for j in x], [f"client {n}" for n in names])
        ax[0].set_ylabel("round trip, ms (bar p50, line p99)")
        ax[0].legend()
        for i, w in enumerate(["idle", "direct", "via_servers"]):
            v = [mean([(b[w]["server_in"] + b[w]["server_out"]) * 1000.0 / b[w]["ms"] for b in pairs[n]]) or 0 for n in names]
            ax[1].bar([j + i * 0.27 for j in x], [y / 1000 for y in v], 0.27, label=w.replace("_", " "))
        ax[1].set_xticks([j + 0.27 for j in x], [f"client {n}" for n in names])
        ax[1].set_ylabel("server bytes, KB/s (three servers)")
        ax[1].legend()
        fig.tight_layout()
        fig.savefig(os.path.join(root, "figures", "bench.png"), dpi=120)
        plt.close(fig)
        made.append("bench.png")
    sweep = {}
    for r in by.get("2.2", []):
        if r["bench"]:
            sweep.setdefault(int(r["run"].get("rate", 0)), []).append(r["bench"])
    if sweep:
        ks = sorted(sweep)
        fig, ax = plt.subplots(figsize=(5, 4))
        ax.plot(ks, [mean([b["direct"]["p2p_bytes"] * 1000.0 / b["direct"]["ms"] for b in sweep[k]]) for k in ks], "o-", label="P2P bytes/s")
        ax.plot(ks, [mean([(b["direct"]["server_in"] + b["direct"]["server_out"]) * 1000.0 / b["direct"]["ms"] for b in sweep[k]]) for k in ks], "s-", label="server bytes/s, direct")
        ax.plot(ks, [mean([(b["idle"]["server_in"] + b["idle"]["server_out"]) * 1000.0 / b["idle"]["ms"] for b in sweep[k]]) for k in ks], "^--", label="server bytes/s, idle")
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xlabel("pings a second per pair")
        ax.set_ylabel("bytes a second")
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(root, "figures", "sweep.png"), dpi=120)
        plt.close(fig)
        made.append("sweep.png")
    cs = [r for r in checks if r["check"]]
    if cs:
        fig, ax = plt.subplots(figsize=(max(6, len(cs) * 0.5), 4))
        x = range(len(cs))
        ax.bar(x, [r["check"]["latency_ms"][0] for r in cs], 0.4, label="p50")
        ax.bar([j + 0.4 for j in x], [r["check"]["latency_ms"][2] for r in cs], 0.4, label="p99")
        ax.set_xticks([j + 0.2 for j in x], [r["label"] for r in cs], rotation=70, ha="right", fontsize=7)
        ax.set_ylabel("send to Delivered, ms")
        ax.set_yscale("symlog", linthresh=1)
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(root, "figures", "check-latency.png"), dpi=120)
        plt.close(fig)
        made.append("check-latency.png")
    return made


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    main(sys.argv[1])
