#!/usr/bin/env python3
"""The outages of scripts/election-lab.sh's periodic step (design log D161).

  python3 tools/periodic_times.py DIR

DIR/periodic/*_r<run>/ are runs in which the servers themselves agreed, every 30 s, on a victim that was silent for
up to 20 s. An outage is a stretch of samples in which a server says it is silent (nodes_timeline.csv), so its
length is known to about one sampling interval. Latencies are the users', recomputed from requests.csv: a request
belongs to an outage if it was open at any moment of it. "Works again" is the time from the end of the silence until the
start of the first request that it plans (it must have caught up, and its directory copy must have settled, one
heartbeat of 2 s); "caught up" until it has applied what the others had applied at that moment, read from samples.
"""
import csv
import glob
import os
import statistics as st
import sys


def q(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))] if v else float("nan")


def outages(rows):
    """[(victim, start_ms, end_ms, caught_ms)] with the last sample before and the first after."""
    by = {}
    for r in rows:
        by.setdefault(int(r["node"]), []).append((float(r["t_ms"]), int(r["silent"]), int(r["applied"])))
    found = []
    for n, s in by.items():
        others = sorted((t, a) for m, o in by.items() if m != n for t, _, a in o)
        i = 0
        while i < len(s):
            if s[i][1] == 0:
                i += 1
                continue
            j = i
            while j + 1 < len(s) and s[j + 1][1] == 1:
                j += 1
            start = s[i][0]
            if j + 1 >= len(s):
                found.append((n, start, None, None))   # still silent when the run ended
                break
            end = s[j + 1][0]
            ahead = max((a for t, a in others if t <= end), default=0)
            caught = next((t for t, si, a in s[j + 1:] if si == 0 and a >= ahead), None)
            found.append((n, start, end, caught))
            i = j + 1
    return sorted(found, key=lambda o: o[1])


def main():
    total = {"outages": 0, "requests": 0, "failed": 0}
    print("| run | outage | victim | from s | silent s | requests open in it | p50 ms | p99 ms | longest ms | longest outside outages ms | works again after ms | caught up after ms |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    longest_all, lens, backs = [], [], []
    for d in sorted(glob.glob(os.path.join(sys.argv[1], "periodic", "*_r*"))):
        reqs = [(float(r["start_ms"]), float(r["latency_us"]) / 1e3, r["ok"] == "1", int(r["worker"] or 0)) for r in csv.DictReader(open(os.path.join(d, "requests.csv")))]
        reqs = [r for r in reqs if r[0] >= 0]
        outs = outages(list(csv.DictReader(open(os.path.join(d, "nodes_timeline.csv")))))
        closed = [o for o in outs if o[2] is not None]
        outside = max((l for s, l, ok, _ in reqs if ok and not any(s < o[2] + 3000 and s + l > o[1] - 500 for o in closed)), default=0)
        total["requests"] += len(reqs)
        total["failed"] += sum(not ok for _, _, ok, _ in reqs)
        for i, (n, a, b, caught) in enumerate(outs, 1):
            total["outages"] += 1
            if b is None:
                print(f"| {os.path.basename(d)} | {i} | {n} | {a / 1e3:.1f} | (run ended) | | | | | | | |")
                continue
            inn = [l for s, l, ok, _ in reqs if ok and s < b and s + l > a]
            ready = min((s for s, l, ok, w in reqs if ok and w == n and s > b), default=None)
            lens.append((b - a) / 1e3)
            longest_all.append(max(inn, default=0))
            if ready is not None:
                backs.append(ready - b)
            print(f"| {os.path.basename(d)} | {i} | {n} | {a / 1e3:.1f} | {(b - a) / 1e3:.1f} | {len(inn)} | {q(inn, .5):.1f} | {q(inn, .99):.1f} | {max(inn, default=0):.1f} | {outside:.1f} | {'n/a' if ready is None else f'{ready - b:.0f}'} | {'n/a' if caught is None else f'{caught - b:.0f}'} |")
    print(f"\n{total['outages']} outages in {total['requests']} requests, {total['failed']} failed."
          + (f" Closed outages: {len(lens)}, {min(lens):.1f} to {max(lens):.1f} s (mean {st.mean(lens):.1f}); longest wait in them {max(longest_all):.1f} ms;"
             f" works again after {min(backs):.0f} to {max(backs):.0f} ms." if lens and backs else ""))


if __name__ == "__main__":
    main()
