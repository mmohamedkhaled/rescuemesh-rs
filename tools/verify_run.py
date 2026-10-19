#!/usr/bin/env python3
"""Recompute a run's reported numbers from its raw requests.csv, independently of rm-load.

   tools/verify_run.py RUN_DIR [RUN_DIR ...]      one line per run; exit status 1 if any number disagrees
   tools/verify_run.py --all results/sim-full     every run directory below it

Checked against summary.json: completed, failed, throughput, mean, p50, p95, p99, worker shares, and
the longest gap after the fault began. Also reported, because the summary can hide them: requests
that failed or were still unanswered when the measured window closed, and plans with unmet needs.
"""
import csv
import glob
import json
import os
import sys


def percentile(sorted_values, p):
    if not sorted_values:
        return 0.0
    rank = p / 100 * (len(sorted_values) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(sorted_values) - 1)
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * (rank - lo)


def start_of(r):
    # rm-load writes the start time with three decimals, so a request that began a fraction of a
    # microsecond before the window reads "-0.000". It was outside the window; keep it outside.
    v = float(r["start_ms"])
    return min(v, -1e-9) if r["start_ms"].startswith("-") else v


def check(run_dir):
    s = json.load(open(os.path.join(run_dir, "summary.json")))
    rows = list(csv.DictReader(open(os.path.join(run_dir, "requests.csv"))))
    end_ms = s["measured_s"] * 1000
    recs = [(start_of(r), int(r["latency_us"]) / 1000, r["ok"] == "1", int(r["worker"]), r["kind"], int(r["unmet"])) for r in rows]
    started = [r for r in recs if r[0] >= 0]
    # The summary's window: started after the warm-up and answered before the window closed.
    inside = [r for r in started if r[0] + r[1] <= end_ms + 1.0]
    ok = [r for r in inside if r[2]]
    lat = sorted(r[1] for r in ok)
    incidents = [r for r in ok if r[4] == "incident"]
    mine = {
        "completed": len(ok),
        "throughput": len(ok) / max(s["measured_s"], 1e-9),
        "mean": sum(lat) / len(lat) if lat else 0.0,
        "p50": percentile(lat, 50),
        "p95": percentile(lat, 95),
        "p99": percentile(lat, 99),
    }
    theirs = {
        "completed": s["completed"],
        "throughput": s["throughput"],
        "mean": s["latency_ms"]["mean"],
        "p50": s["latency_ms"]["p50"],
        "p95": s["latency_ms"]["p95"],
        "p99": s["latency_ms"]["p99"],
    }
    for n in (1, 2, 3):
        mine[f"share{n}"] = sum(1 for r in incidents if r[3] == n) / max(len(incidents), 1)
        theirs[f"share{n}"] = s["share_by_worker"].get(f"node{n}", 0.0)
    if s.get("max_gap_ms") is not None:
        # From the start of the injected fault, or over the whole window if none was injected.
        a = (s.get("fault_at_s") or 0.0) * 1000
        done = sorted(r[0] + r[1] for r in ok if r[0] + r[1] >= a)
        # Bounded by the start of the fault and by the end of the window: an outage that lasts to
        # the end of the run is an interruption too.
        edges = [a] + done + [end_ms]
        mine["max_gap"] = max(y - x for x, y in zip(edges, edges[1:]))
        theirs["max_gap"] = s.get("max_gap_ms") or 0.0
    if s.get("first_reassigned_done_ms") is not None:
        # First answer for a request that was open when the fault began and was answered as a later attempt.
        a = (s.get("fault_at_s") or 0.0) * 1000
        late = [start_of(r) + int(r["latency_us"]) / 1000 - a for r in rows
                if r["ok"] == "1" and int(r["attempt"]) > 1 and 0 <= start_of(r) <= a <= start_of(r) + int(r["latency_us"]) / 1000 <= end_ms + 1.0]
        mine["first_reassigned"], theirs["first_reassigned"] = (min(late) if late else -1.0), s["first_reassigned_done_ms"]
    failed_any = sum(1 for r in started if not r[2])
    mine["failed"], theirs["failed"] = failed_any, s["failed"]
    bad = [k for k in mine if abs(mine[k] - theirs[k]) > max(0.02, 0.001 * abs(mine[k]))]
    late = sum(1 for r in started if r[2] and r[0] + r[1] > end_ms + 1.0)
    unmet = sum(1 for r in incidents if r[5] > 0)
    extra = f"failed_any_time={failed_any} (summary {s['failed']})  answered_after_window={late}  unmet_plans={unmet}/{len(incidents)}"
    verdict = "OK " if not bad else "DIFF"
    detail = "" if not bad else "  " + "  ".join(f"{k}: mine {mine[k]:.3f} summary {theirs[k]:.3f}" for k in bad)
    print(f"{verdict} {run_dir}: {len(ok)} requests  {extra}{detail}")
    return not bad, failed_any, late, unmet, len(incidents)


def main():
    args = sys.argv[1:]
    if args and args[0] == "--all":
        dirs = sorted(os.path.dirname(p) for p in glob.glob(os.path.join(args[1], "**", "requests.csv"), recursive=True))
    else:
        dirs = args
    if not dirs:
        print(__doc__)
        sys.exit(2)
    results = [check(d) for d in dirs]
    wrong = sum(1 for r in results if not r[0])
    print(f"\n{len(results)} runs checked, {wrong} with a number that disagrees; "
          f"{sum(r[1] for r in results)} requests failed at any time, {sum(r[2] for r in results)} answered after their window closed, "
          f"{sum(r[3] for r in results)} of {sum(r[4] for r in results)} plans had unmet needs")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
