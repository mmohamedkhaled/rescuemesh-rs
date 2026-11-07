#!/usr/bin/env python3
"""Tables for docs/direct-bidding-measurements.md, from tools/direct_compare.sh results.

    python3 tools/direct_summ.py results/direct-compare

Reads <out>/<build>/u<users>/r<run>/{summary.json,nodes_after.json,requests.csv,events.txt} for the
builds today (tag log-in-path), a (--record background) and off (--record off). Prints Markdown: mean
with the 95% confidence interval over runs (each run is one sample).

Messages per request are the nodes' cumulative counters at the end of a run (nodes_after.json; every
run starts from a fresh cluster) divided by every request the run issued (requests.csv, warm-up
included), so the three builds are counted the same way although their rm-load versions differ.
"""
import collections
import csv
import glob
import json
import os
import re
import statistics
import sys

OUT = sys.argv[1] if len(sys.argv) > 1 else "results/direct-compare"
BUILDS = [("today", "Today (log in the path)"), ("a", "A (records in the background)"), ("off", "Off (no records)")]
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


def load_run(d):
    s = json.load(open(os.path.join(d, "summary.json")))
    nodes = [n for n in json.load(open(os.path.join(d, "nodes_after.json"))) if n]
    with open(os.path.join(d, "requests.csv")) as f:
        issued = sum(1 for _ in f) - 1
    sent = lambda cls: sum(n["sent"][cls][0] for n in nodes)
    r = {
        "throughput": s["throughput"],
        "p50": s["latency_ms"]["p50"],
        "p99": s["latency_ms"]["p99"],
        "failed": s["failed"],
        "completed": s["completed"],
        "issued": issued,
    }
    for cls in ["vote", "append", "bid", "client_in", "client_out", "claim", "ping"]:
        r["per_req_" + cls] = sent(cls) / max(issued, 1)
    r["per_req_log"] = r["per_req_vote"] + r["per_req_append"]
    for k in ["late_bids", "late_bid_stops", "already_taken", "rebids_suspicion", "wrong_suspicions", "jobs_cancelled",
              "accept_conflicts", "not_taken", "take_resends", "take_unacked", "log_lag_ms", "proposals", "slots_lost",
              "paxos_rejects", "slow_fsyncs", "fsync_ms", "answered_late", "duplicate_replies", "cpu_cores"]:
        r[k] = s.get(k)
    ev = collections.Counter()
    path = os.path.join(d, "events.txt")
    if os.path.exists(path):
        for line in open(path):
            for k, v in re.findall(r"(\w+)=(\d+)", line):
                ev[k] += int(v)
    for k in ["slow_loop", "backlog", "slow_events", "slow_fsync"]:
        r["ev_" + k] = ev[k]
    return r


def collect():
    data = collections.defaultdict(list)
    for build, _ in BUILDS:
        for d in sorted(glob.glob(os.path.join(OUT, build, "u*", "r*"))):
            if not os.path.exists(os.path.join(d, "summary.json")):
                continue
            users = int(os.path.basename(os.path.dirname(d))[1:])
            data[(build, users)].append(load_run(d))
    return data


def table(data, levels, title, cols):
    print(f"\n### {title}\n")
    print("| Users | Build | " + " | ".join(c[0] for c in cols) + " |")
    print("|---:|---|" + "---:|" * len(cols))
    for u in levels:
        for build, name in BUILDS:
            runs = data.get((build, u))
            if not runs:
                continue
            cells = [fmt([r.get(c[1]) for r in runs], c[2]) for c in cols]
            print(f"| {u} | {name} ({len(runs)}) | " + " | ".join(cells) + " |")


def main():
    data = collect()
    if not data:
        sys.exit(f"no runs under {OUT}")
    levels = sorted({u for _, u in data})
    table(data, levels, "Request delay and throughput", [("req/s", "throughput", 0), ("p50 ms", "p50", 1), ("p99 ms", "p99", 1), ("failed", "failed", 0), ("answered late", "answered_late", 0)])
    table(data, levels, "Messages per request (sent, all three servers, warm-up included)",
          [("log (Paxos)", "per_req_log", 2), ("bid", "per_req_bid", 2), ("client in", "per_req_client_in", 2), ("client out", "per_req_client_out", 2), ("claim", "per_req_claim", 2)])
    table(data, levels, "Event loop and disk (events per run, all three servers)",
          [("slow_loop", "ev_slow_loop", 1), ("backlog", "ev_backlog", 1), ("slow_events", "ev_slow_events", 1), ("slow fsyncs", "ev_slow_fsync", 1), ("fsync ms", "fsync_ms", 1), ("CPU cores", "cpu_cores", 2)])
    table(data, levels, "The shared log (Paxos) and how far it falls behind",
          [("proposals", "proposals", 0), ("slots lost", "slots_lost", 0), ("rejects", "paxos_rejects", 0), ("log lag ms (max)", "log_lag_ms", 0)])
    table(data, levels, "Directory mode without the log: new counters",
          [("late bids", "late_bids", 0), ("late-bid stops", "late_bid_stops", 1), ("already taken", "already_taken", 1), ("cancelled", "jobs_cancelled", 1),
           ("not taken", "not_taken", 1), ("Take re-sent", "take_resends", 1), ("unacked", "take_unacked", 1), ("conflicts", "accept_conflicts", 0)])

    print("\n### Reading: the cost of recording in the background (A against Off) and of the waits (Today against A)\n")
    print("| Users | p99 A / Off | A within 10% of Off | p99 Today / A | req/s A / Off | req/s Today / A |")
    print("|---:|---:|---|---:|---:|---:|")
    for u in levels:
        m = {b: ci([r["p99"] for r in data.get((b, u), [])])[0] for b, _ in BUILDS}
        t = {b: ci([r["throughput"] for r in data.get((b, u), [])])[0] for b, _ in BUILDS}
        ratio = lambda x, y: f"{x / y:.2f}" if x and y else "–"
        within = "yes" if m["a"] and m["off"] and m["a"] <= 1.10 * m["off"] else ("no" if m["a"] and m["off"] else "–")
        print(f"| {u} | {ratio(m['a'], m['off'])} | {within} | {ratio(m['today'], m['a'])} | {ratio(t['a'], t['off'])} | {ratio(t['today'], t['a'])} |")


if __name__ == "__main__":
    main()
