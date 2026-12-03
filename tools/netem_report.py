#!/usr/bin/env python3
"""The table of scripts/netem-lab.sh, from the raw rows of every run (design log D167).

   tools/netem_report.py DIR

Latencies and failures are recomputed from requests.csv and peers.csv; the fault window of a scenario with
one (8 to 18 s after the warm-up) is given separately. What only summary.json has (wrong suspicions,
presumed aborts, delivery) is marked by its column name and taken from there.
"""
import csv
import glob
import json
import os
import sys

FAULTS = ("badserver", "cutserver", "cutclient", "split12", "flap", "killserver")


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, max(0, -(-len(v) * p // 100) - 1))] if v else float("nan")


def main(d):
    print("| run | requests | failed | p50 / p99 / max ms | in the fault: n, p99 ms | longest gap ms | reports failed | P2P delivered | P2P p50 / p99 ms | suspicions wrong | given up | view conflicts | two plans taken | replicas |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
    order = lambda p: os.path.getmtime(p)
    for path in sorted(glob.glob(os.path.join(d, "*", "summary.json")), key=order):
        run = os.path.dirname(path)
        s = json.load(open(path))
        rows = list(csv.DictReader(open(os.path.join(run, "requests.csv"))))
        ok = [r for r in rows if r["ok"] in ("1", "true")]
        ms = lambda r: float(r["latency_us"]) / 1000
        lat = [ms(r) for r in ok]
        name = os.path.basename(run)
        fault = ""
        if name.startswith(FAULTS):
            f = [ms(r) for r in ok if 8000 <= float(r["start_ms"]) < 18000]
            fault = f"{len(f)}, {pct(f, 99):.0f}"
        ends = sorted(float(r["start_ms"]) + ms(r) for r in ok if float(r["start_ms"]) >= 0)
        gap = max((b - a for a, b in zip(ends, ends[1:])), default=float("nan"))
        p = s.get("peers") or {}
        if os.path.exists(os.path.join(run, "worlds.json")):  # over the peers of all client machines
            p.update(json.load(open(os.path.join(run, "worlds.json"))))
        print(
            f"| {name} | {len(rows)} | {len(rows) - len(ok)} | {pct(lat, 50):.0f} / {pct(lat, 99):.0f} / {max(lat, default=0):.0f} | {fault} | {gap:.0f} "
            f"| {p.get('reports_failed', '-')} / {p.get('reports', '-')} | {p.get('delivered_to', 0)}/{p.get('sent_to', 0)} "
            f"| {p.get('p2p_ms', {}).get('p50', 0):.0f} / {p.get('p2p_ms', {}).get('p99', 0):.0f} | {s.get('wrong_suspicions')} | {s.get('presumed_aborts')} "
            f"| {p.get('view_conflicts')} | {s.get('accept_conflicts')} | {'same' if s.get('consistent') else 'DIFFERENT'} |"
        )
    runs = [(os.path.basename(os.path.dirname(p)), json.load(open(p)).get("peers") or {}) for p in sorted(glob.glob(os.path.join(d, "*", "summary.json")), key=order)]
    if any(n[-3:-1] == "-u" for n, _ in runs):
        print("\nPeers on several machines (each line is one machine's own peers; from summary.json, checked by p2_check):\n")
        print("| run | listeners | envelopes per listener | copies | repairs | not acknowledged | gave up | held, then delivered | P2P p50 / p95 / p99 ms | frames dropped |")
        print("|---|---|---|---|---|---|---|---|---|---|")
        for n, p in runs:
            g = p.get("gossip_listeners") or 0
            print(
                f"| {n} | {g} | {p.get('gossip_envelopes', 0) / g if g else float('nan'):.3f} | {p.get('gossip_duplicates')} | {p.get('gossip_repairs')} "
                f"| {p.get('gossip_unreached')} | {p.get('gave_up')} | {p.get('held_received')} of {p.get('held')} "
                f"| {p['p2p_ms']['p50']:.0f} / {p['p2p_ms']['p95']:.0f} / {p['p2p_ms']['p99']:.0f} | {p.get('p2p_drops')} |"
            )


if __name__ == "__main__":
    main(sys.argv[1])
