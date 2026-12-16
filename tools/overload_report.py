#!/usr/bin/env python3
"""What the service did with offered load beyond its capacity (scripts/overload-lab.sh, design log D162).

  python3 tools/overload_report.py DIR [--csv]

Recomputed from the raw rows of every generator (requests.csv, one row per request). For every run:

  answered/s  plans received while the load lasted, per second of load (the goodput under overload)
  ok, busy, timed out  of the requests started in the load stage: answered with a plan in the end, refused
              with an explicit "busy", or neither (the client's 60 s deadline)
  p50, p99    of the answered ones, from the moment the schedule wanted them started
  told no     how long a refused caller waited before it knew (median, p99)
  probes      the 100 requests/s after the load: how many were answered within 1 s
  recovery    seconds from the end of the load to the first of three windows of 5 s in a row in which at
              least 99% of the probes were answered within 1 s ("never" within the probes)

Requests the generator itself did not start in time are counted apart (late) and are no service result.
"""
import csv
import glob
import json
import os
import re
import sys

WINDOW_US = 5_000_000


def q(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(p * len(v)))] if v else float("nan")


def run_rows(d):
    rows, params = [], None
    for g in sorted(glob.glob(os.path.join(d, "gen*"))):
        params = json.load(open(os.path.join(g, "params.json")))
        for r in csv.DictReader(open(os.path.join(g, "requests.csv"))):
            rows.append(r)
    return rows, params


def one(d):
    rows, params = run_rows(d)
    base, load, rec = [s["duration_ms"] * 1000 for s in params["stages"]]
    t0, t1 = base, base + load
    started = [r for r in rows if r["stage"] == "1" and int(r["dispatch_us"]) >= 0]
    late = sum(1 for r in rows if r["stage"] == "1" and int(r["dispatch_us"]) < 0)
    ok = [r for r in started if r["outcome"] == "ok"]
    busy = [r for r in started if r["outcome"] == "busy"]
    lost = [r for r in started if r["outcome"] not in ("ok", "busy")]
    lat = [(int(r["finished_us"]) - int(r["scheduled_us"])) / 1000 for r in ok]
    told = [(int(r["finished_us"]) - int(r["scheduled_us"])) / 1000 for r in busy]
    within = sum(1 for r in rows if r["outcome"] == "ok" and t0 <= int(r["finished_us"]) < t1)
    probes = [r for r in rows if r["stage"] == "2"]
    good = [r for r in probes if r["outcome"] == "ok" and int(r["finished_us"]) - int(r["scheduled_us"]) <= 1_000_000]
    windows = []
    for k in range(rec // WINDOW_US):
        a, b = t1 + k * WINDOW_US, t1 + (k + 1) * WINDOW_US
        n = [r for r in probes if a <= int(r["scheduled_us"]) < b]
        g = [r for r in good if a <= int(r["scheduled_us"]) < b]
        windows.append(bool(n) and len(g) >= 0.99 * len(n))
    recovery = next((k * WINDOW_US // 1_000_000 for k in range(len(windows) - 2) if all(windows[k:k + 3])), None)
    by_sev = {}
    for r in started:
        s = r.get("severity")
        if s:
            by_sev.setdefault(s, []).append(r["outcome"] == "ok")
    return dict(
        rate=next(s["rate_rps"] for s in params["stages"] if s["name"] == "target"), started=len(started), late=late,
        goodput=within / (load / 1e6), ok=len(ok), busy=len(busy), lost=len(lost), p50=q(lat, 0.5), p99=q(lat, 0.99),
        told50=q(told, 0.5), told99=q(told, 0.99), probes=len(probes), good=len(good), recovery=recovery,
        sev={s: sum(v) / len(v) for s, v in sorted(by_sev.items())})


def main():
    root = sys.argv[1]
    out = []
    for d in sorted(glob.glob(os.path.join(root, "rate*-r*")), key=lambda p: [int(x) for x in re.findall(r"rate(\d+)-r(\d+)", p)[0]]):
        if os.path.isdir(d) and glob.glob(os.path.join(d, "gen*", "requests.csv")):
            out.append((os.path.basename(d), one(d)))
    if "--csv" in sys.argv:
        w = csv.writer(sys.stdout)
        w.writerow(["run", *[k for k in out[0][1] if k != "sev"]])
        for n, r in out:
            w.writerow([n, *[v for k, v in r.items() if k != "sev"]])
        return
    print("| Run | Started | Answered/s during the load | Answered in the end | Busy | Timed out | p50 ms | p99 ms | Told no: p50 / p99 ms | Probes within 1 s | Recovery s | Late |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for n, r in out:
        pc = lambda x: f"{x:,} ({100 * x / max(1, r['started']):.1f}%)"
        told = f"{r['told50']:.0f} / {r['told99']:.0f}" if r["busy"] else "-"
        print(f"| {n} | {r['started']:,} | {r['goodput']:.0f} | {pc(r['ok'])} | {pc(r['busy'])} | {pc(r['lost'])} | {r['p50']:.0f} | {r['p99']:.0f} | {told} | {r['good']}/{r['probes']} | {'never' if r['recovery'] is None else r['recovery']} | {r['late']} |")
    if any(r["sev"] for _, r in out):
        print("\nAnswered, by severity of the incident (1 = lowest):\n")
        print("| Run | " + " | ".join("12345") + " |\n|---|---|---|---|---|---|")
        for n, r in out:
            print(f"| {n} | " + " | ".join(f"{100 * r['sev'][s]:.1f}%" if s in r["sev"] else "-" for s in "12345") + " |")


if __name__ == "__main__":
    main()
