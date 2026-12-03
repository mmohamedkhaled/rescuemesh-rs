#!/usr/bin/env python3
"""Which requests each server failure interrupted, and who continued them (design log D174).

  python3 tools/failover_ids.py EVENTS_DIR RUN_DIR [RUN_DIR ...]

EVENTS_DIR holds the servers' event logs (`events.jsonl`, any depth: `scripts/ssh-cluster.sh collect` or a local
cluster's data folder). Each RUN_DIR is an rm-load run with `requests.csv` (one per client machine).

An outage is a `silent_start` of a server and its `silent_end`, with the `fault_agreed` that chose the victim and the
length, if the servers agreed on it (the project's fault model). A request is interrupted by it if another server bid
it again without the victim (`rebid`, "suspect") between the start of the silence and its end: the victim had won its
newest attempt and its outcome was not known. Each such request is then looked up by its ID in the clients' rows:
whether it was answered, by which server's plan (the worker), and after how long.

Exit status 1 if an interrupted request failed, or was not continued by another server.
"""
import csv
import glob
import json
import os
import sys


def events(root):
    out = []
    for f in glob.glob(os.path.join(root, "**", "events.jsonl"), recursive=True):
        for line in open(f, errors="replace"):
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return sorted(out, key=lambda e: e.get("t_ms", 0))


def outages(evs):
    """[(victim, start_ms, end_ms or None, agreed_ms or None)]"""
    found, open_at = [], {}
    agreed = [e for e in evs if e.get("ev") == "fault_agreed"]
    for e in evs:
        n = e.get("node")
        if e.get("ev") == "silent_start":
            open_at[n] = e
        elif e.get("ev") == "silent_end" and n in open_at:
            s = open_at.pop(n)
            a = next((x for x in agreed if x.get("victim") == n and abs(x["t_ms"] - s["t_ms"]) < 5_000), None)
            found.append((n, s["t_ms"], e["t_ms"], a["duration_ms"] if a else None))
    for n, s in open_at.items():
        found.append((n, s["t_ms"], None, None))
    return sorted(found, key=lambda o: o[1])


def rows(run_dirs):
    by_id = {}
    for d in run_dirs:
        for r in csv.DictReader(open(os.path.join(d, "requests.csv"))):
            if r.get("request"):
                by_id[r["request"]] = r
    return by_id


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        return 2
    evs = events(sys.argv[1])
    by_id = rows(sys.argv[2:])
    rebids = [e for e in evs if e.get("ev") == "rebid" and e.get("why") == "suspect"]
    t0 = evs[0]["t_ms"] if evs else 0
    bad = 0
    total = {"outages": 0, "interrupted": 0, "answered": 0, "by_others": 0, "failed": 0, "unknown": 0}
    print("| outage | victim | from s | silent s (agreed) | interrupted | answered | by the others' plans | failed | not in the rows | answered after p50 / max ms | for example |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    for k, (victim, start, end, agreed) in enumerate(outages(evs), 1):
        stop = end if end is not None else float("inf")
        ids = {}
        for e in rebids:
            if e.get("without") == victim and start <= e["t_ms"] <= stop:
                ids.setdefault(e["request"], (e["attempt"], e["node"]))
        answered = by_others = failed = unknown = 0
        lat, workers, example = [], {}, []
        for rid, (attempt, by) in sorted(ids.items()):
            r = by_id.get(rid)
            if r is None:
                unknown += 1
                continue
            if r["ok"] != "1":
                failed += 1
                continue
            answered += 1
            lat.append(int(r["latency_us"]) / 1000)
            w = int(r["worker"])
            workers[w] = workers.get(w, 0) + 1
            if w != victim:
                by_others += 1
            if len(example) < 2:
                example.append(f"{rid} (attempt {r['attempt']}, server {w})")
        if failed or answered - by_others:
            bad += 1
        lat.sort()
        silent = f"{(end - start) / 1000:.1f}" if end is not None else "open"
        silent += f" ({agreed / 1000:.1f})" if agreed else ""
        p = f"{lat[len(lat) // 2]:.0f} / {lat[-1]:.0f}" if lat else "-"
        w = ", ".join(f"{n}: {c}" for n, c in sorted(workers.items()))
        print(f"| {k} | {victim} | {(start - t0) / 1000:.1f} | {silent} | {len(ids)} | {answered} | {by_others} ({w}) | {failed} | {unknown} | {p} | {'; '.join(example)} |")
        total["outages"] += 1
        total["interrupted"] += len(ids)
        total["answered"] += answered
        total["by_others"] += by_others
        total["failed"] += failed
        total["unknown"] += unknown
    print(f"\n{total['outages']} outages; {total['interrupted']} requests interrupted (bid again without the silent server); "
          f"{total['answered']} answered, {total['by_others']} of them with another server's plan; {total['failed']} failed; "
          f"{total['unknown']} not in the clients' rows (another client's, or the warm-up).")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
