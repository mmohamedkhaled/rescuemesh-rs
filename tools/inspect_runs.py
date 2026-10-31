#!/usr/bin/env python3
"""Look closely at single runs: the longest gaps and what the request log says around them.
   tools/inspect_runs.py results/sim-final2            the runs with the largest gaps per experiment
   tools/inspect_runs.py RUN_DIR [RUN_DIR ...]         details of these runs"""
import csv
import glob
import json
import os
import sys


def gaps(run_dir, top=3):
    s = json.load(open(os.path.join(run_dir, "summary.json")))
    rows = list(csv.DictReader(open(os.path.join(run_dir, "requests.csv"))))
    end_ms = s["measured_s"] * 1000
    a = (s.get("fault_at_s") or 0.0) * 1000
    ok = [r for r in rows if r["ok"] == "1" and float(r["start_ms"]) >= 0 and float(r["start_ms"]) + int(r["latency_us"]) / 1000 <= end_ms + 1.0]
    done = sorted(float(r["start_ms"]) + int(r["latency_us"]) / 1000 for r in ok)
    after = [t for t in done if t >= a]
    edges = [a] + after + [end_ms]
    holes = sorted(((y - x, x, y) for x, y in zip(edges, edges[1:])), reverse=True)[:top]
    return s, rows, holes, done


def detail(run_dir):
    s, rows, holes, done = gaps(run_dir)
    print(f"\n### {run_dir}")
    print(f"  users {s['users']}  measured {s['measured_s']:.1f} s  completed {s['completed']}  max_gap {s.get('max_gap_ms')}  fault at {s.get('fault_at_s')} s for {s.get('fault_ms')} ms on node {s.get('fault_node')}")
    # Raft results have elections and leader changes; shared-log results have collisions and gap fills.
    agreement = f"elections {s.get('elections')}  leader_changes {s.get('leader_changes')}" if "elections" in s else f"slots_lost {s.get('slots_lost')}  gap_fills {s.get('gap_fills')}"
    print(f"  {agreement}  reassignments {s.get('reassignments')}  slow_fsyncs {s.get('slow_fsyncs')}  recovery {s.get('last_recovery_ms')} ms")
    for width, x, y in holes:
        print(f"  hole of {width:.1f} ms from {x:.1f} to {y:.1f}")
        # Requests that were open across the hole: who did them, how long they took.
        spanning = [r for r in rows if float(r["start_ms"]) <= x and float(r["start_ms"]) + int(r["latency_us"]) / 1000 >= y]
        for r in spanning[:6]:
            print(f"     open across it: start {float(r['start_ms']):.1f} latency {int(r['latency_us']) / 1000:.1f} ms worker {r['worker']} attempt {r['attempt']} retries {r['retries']} replied_by {r['replied_by']} kind {r['kind']}")
    # Requests that started before the window and ended inside it are not in the window's statistics.
    early = [r for r in rows if float(r["start_ms"]) < 0 and float(r["start_ms"]) + int(r["latency_us"]) / 1000 >= 0]
    print(f"  requests started in the warm-up and finished in the window: {len(early)}")


def worst(base):
    for exp in sorted(os.listdir(base)):
        dirs = [os.path.dirname(p) for p in glob.glob(os.path.join(base, exp, "*", "summary.json"))]
        ranked = []
        for d in dirs:
            s = json.load(open(os.path.join(d, "summary.json")))
            ranked.append((s.get("max_gap_ms") or 0.0, d))
        ranked.sort(reverse=True)
        print(f"{exp:12s} " + "  ".join(f"{g:.0f} ({os.path.basename(d)})" for g, d in ranked[:4]))


if __name__ == "__main__":
    args = sys.argv[1:]
    if len(args) == 1 and not os.path.exists(os.path.join(args[0], "summary.json")):
        worst(args[0])
    else:
        for d in args:
            detail(d)
