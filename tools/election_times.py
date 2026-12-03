#!/usr/bin/env python3
"""Election duration and queue behaviour of scripts/election-lab.sh (design log D161).

  python3 tools/election_times.py DIR [--csv]

DIR/traces/election-<point>-r<run>/*.jsonl are the request traces of the three servers. On the server that
wins a request, the trace has the moment its event loop took the client's request (ipc.node_dequeued), the
moment the decided work was queued (ipc.planner_queued, with the queue ahead of it), and the planner's start
and finish; all on that server's own monotonic clock. The election is the first to the second: it contains the
bids' round trip. One run is one sample; every ± is the 95% half-width over the runs (Student's t).
A request whose first attempt was decided elsewhere, or that started outside the trace's retention, is not
counted. The queue, CPU and memory of every server come from client1's nodes_timeline.csv.
"""
import collections
import csv
import glob
import json
import math
import os
import re
import statistics as st
import sys

T = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}


def q(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))]


def ci(xs):
    if len(xs) < 2:
        return f"{xs[0]:.2f}" if xs else "n/a"
    return f"{st.mean(xs):.2f} ± {T[len(xs) - 1] * st.stdev(xs) / math.sqrt(len(xs)):.2f}"


def run_traces(d):
    """Per run: the elections (ms), the queue ahead of each, the wait for a planner and the planning time."""
    first, queued, start, finish = {}, {}, {}, {}
    dropped = 0
    for f in glob.glob(os.path.join(d, "*.status.json")):
        dropped += json.load(open(f)).get("dropped", 0)
    for f in sorted(glob.glob(os.path.join(d, "*.jsonl"))):
        for line in open(f, errors="replace"):
            try:
                e = json.loads(line)
            except ValueError:
                continue
            k = (e["clock"], e["request"])
            t = e["mono_ns"] / 1e6
            s = e["stage"]
            if s == "ipc.node_dequeued" and (k not in first or t < first[k]):
                first[k] = t
            elif s in ("ipc.planner_queued", "planner.start", "planner.finish") and e["details"].get("attempt") == 1:
                {"ipc.planner_queued": queued, "planner.start": start, "planner.finish": finish}[s].setdefault(k, (t, e["details"]))
    el, ahead, wait, service = [], [], [], []
    for k, (t, det) in queued.items():
        if k in first and t >= first[k]:
            el.append(t - first[k])
            ahead.append(det.get("queue_before", 0))
            if k in start:
                wait.append(start[k][0] - t)
                if k in finish:
                    service.append(finish[k][0] - start[k][0])
    return el, ahead, wait, service, dropped


def main():
    out = sys.argv[1]
    runs = collections.OrderedDict()
    for d in sorted(glob.glob(os.path.join(out, "traces", "election-*-r*"))):
        m = re.match(r"election-(.+)-r(\d+)$", os.path.basename(d))
        if not m:
            continue
        runs.setdefault(m[1], []).append((m[2], d))
    rows = []
    for point, rs in runs.items():
        acc = collections.defaultdict(list)
        for r, d in rs:
            el, ahead, wait, service, dropped = run_traces(d)
            if not el:
                print(f"no election found in {d}", file=sys.stderr)
                continue
            acc["n"].append(len(el)); acc["dropped"].append(dropped)
            for name, p in (("p50", .5), ("p95", .95), ("p99", .99)):
                acc["el_" + name].append(q(el, p))
            acc["el_mean"].append(st.mean(el)); acc["ahead_mean"].append(st.mean(ahead)); acc["ahead_p95"].append(q(ahead, .95))
            acc["wait_p50"].append(q(wait, .5) if wait else 0); acc["wait_p99"].append(q(wait, .99) if wait else 0)
            acc["service"].append(st.mean(service) if service else 0)
            # Over the client machines: the request rate, the bids, the CPU; from client 1: the servers' samples.
            label = os.path.basename(d)
            s = [json.load(open(f)) for f in glob.glob(os.path.join(out, "client*", label, "summary.json")) + glob.glob(os.path.join(out, "client*", "client*", label, "summary.json"))]
            if s:
                done = sum(x["completed"] for x in s)
                acc["rps"].append(sum(x["throughput"] for x in s)); acc["failed"].append(sum(x["failed"] for x in s))
                acc["cpu"].append(max(x["cpu_cores"] for x in s)); acc["rss"].append(max(x["rss_mb"] for x in s))
                acc["rounds"].append(max(x["bid_rounds"] for x in s) / max(1, done) / 3 if len(s) else 0)
                acc["rebids"].append(max(x["rebids_suspicion"] for x in s))
            tl = glob.glob(os.path.join(out, "client1", label, "nodes_timeline.csv")) + glob.glob(os.path.join(out, "client1", "client1", label, "nodes_timeline.csv"))
            if tl:
                qs = [float(x["queue"]) for x in csv.DictReader(open(tl[0])) if x.get("queue") not in (None, "")]
                if qs:
                    acc["q_mean"].append(st.mean(qs)); acc["q_max"].append(max(qs))
        rows.append((point, acc))
    def cell(a, k):
        return ci(a[k]) if a.get(k) else "n/a"
    print("| load | runs | elections traced | election p50 ms | p95 ms | p99 ms | queue ahead of it (mean) | p95 | wait for a planner p50 ms | p99 ms | planning mean ms | queue sampled (mean) | largest |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    for p, a in rows:
        if a:
            print(f"| {p} | {len(a['n'])} | {sum(a['n'])} (dropped {sum(a['dropped'])}) | {cell(a,'el_p50')} | {cell(a,'el_p95')} | {cell(a,'el_p99')} | {cell(a,'ahead_mean')} | {cell(a,'ahead_p95')} | {cell(a,'wait_p50')} | {cell(a,'wait_p99')} | {cell(a,'service')} | {cell(a,'q_mean')} | {max(a['q_max']) if a.get('q_max') else 'n/a'} |")
    print("\n| load | requests/s | failed | CPU cores of the three servers | largest server's memory MB | rebids on suspicion |")
    print("|---|---|---|---|---|---|")
    for p, a in rows:
        if a:
            print(f"| {p} | {cell(a,'rps')} | {sum(a['failed']) if a.get('failed') else 'n/a'} | {cell(a,'cpu')} | {cell(a,'rss')} | {cell(a,'rebids')} |")


if __name__ == "__main__":
    main()
