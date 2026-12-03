#!/usr/bin/env python3
"""Check a Phase 2 run against its raw data, independently of rm-load (design log D153).

   tools/p2_check.py RUN_DIR [RUN_DIR ...]      one line per run; exit status 1 if a number disagrees
   tools/p2_check.py --all results/p2/<date>     every run directory below it

For each run:
  1. the Phase 1 numbers (throughput, latency, shares, failures, longest gap) are recomputed from
     requests.csv by tools/verify_run.py;
  2. the peers' numbers are recomputed from peers.csv and compared with summary.json's "peers":
     reports, failed reports, report p50/p99, crashes before Take and their retries (p50/p99, the
     highest attempt, failures), claims granted/refused/none free, moves, offline periods, the
     changes_since read on return (p99) and the incidents it brought;
  3. the invariants are checked, and a broken one is reported as a FINDING (not hidden):
     the replicas agree (consistent), no two plans were taken for one request (accept_conflicts 0),
     no incident view saw two contents at one version (view_conflicts 0), every peer a summary was
     sent to holds it (delivery_ratio 1), every crashed client's retry got a plan.

A DIFF means rm-load reported a number its raw data does not give; a FINDING means the system broke
a rule during the run; a NOTE means a number could not be measured (the delivery ratio of a run whose
peers reported, but whose views were empty when the run ended: the fake network's thread fell behind
and every incident expired first, design log D155). All are kept in the output; none is retried away.
"""
import csv
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import verify_run  # noqa: E402  (the Phase 1 check, from the same directory)


def pct(values, p):
    return verify_run.percentile(sorted(values), p)


def close(a, b):
    return abs(a - b) <= max(0.02, 0.001 * abs(a))


def check_peers(run_dir, s):
    """Returns (diffs, findings) for the peers' part of a run, or None if the run had no peers."""
    p = s.get("peers")
    path = os.path.join(run_dir, "peers.csv")
    if not p or not os.path.exists(path):
        return None
    rows = list(csv.DictReader(open(path)))
    of = lambda op: [r for r in rows if r["op"] == op]
    ok = lambda rs: [float(r["latency_ms"]) for r in rs if r["ok"] == "1"]
    retries = of("crash_retry")
    mine = {
        "reports": len(of("report")),
        "reports_failed": sum(1 for r in of("report") if r["ok"] != "1"),
        "report_p50": pct(ok(of("report")), 50),
        "report_p99": pct(ok(of("report")), 99),
        "crashes": len(of("crash")),
        "crash_retry_p50": pct(ok(retries), 50),
        "crash_retry_p99": pct(ok(retries), 99),
        "crash_retry_attempt_max": max([int(r["attempt"]) for r in retries] or [0]),
        "crash_retries_failed": sum(1 for r in retries if r["ok"] != "1"),
        "claims_granted": len(of("claim")) + len(of("claim_from_offer")),
        "claims_refused": len(of("claim_refused")),
        "claims_no_resource": len(of("claim_none")),
        "moves": len(of("move")),
        "offline": len(of("offline")),
        "reconnect_p99": pct(ok(of("offline")), 99),
        "changes_received": sum(int(r["attempt"]) for r in of("offline")),
    }
    theirs = {
        "reports": p["reports"],
        "reports_failed": p["reports_failed"],
        "report_p50": p["report_ms"]["p50"],
        "report_p99": p["report_ms"]["p99"],
        "crashes": p["crashes"],
        "crash_retry_p50": p["crash_retry_ms"]["p50"],
        "crash_retry_p99": p["crash_retry_ms"]["p99"],
        "crash_retry_attempt_max": p["crash_retry_attempt_max"],
        "crash_retries_failed": p["crash_retries_failed"],
        "claims_granted": p["claims_granted"],
        "claims_refused": p["claims_refused"],
        "claims_no_resource": p["claims_no_resource"],
        "moves": p["moves"],
        "offline": p["offline"],
        "reconnect_p99": p["reconnect_ms"]["p99"],
        "changes_received": p["changes_received"],
    }
    if "claims_from_peer_offers" in p:
        mine["claims_from_peer_offers"] = len(ok(of("claim_from_offer")))
        theirs["claims_from_peer_offers"] = p["claims_from_peer_offers"]
    diffs = [f"{k}: mine {mine[k]:.3f} summary {theirs[k]:.3f}" for k in mine if not close(mine[k], theirs[k])]
    # Ratios the summary derives from its own counters.
    if "delivery_ratio" in p and not close(p["delivery_ratio"], p["delivered_to"] / max(p["sent_to"], 1)):
        diffs.append("delivery_ratio does not follow from delivered_to/sent_to")
    if not close(p["duplicate_rate"], p["duplicates"] / max(p["news"] + p["duplicates"], 1)):
        diffs.append("duplicate_rate does not follow from duplicates/news")
    findings = []
    notes = []
    # Peers spread over several processes: what one of them told peers of another is in no summary. `rm-load
    # worlds` has merged the ends of all of them (--world-out), and its numbers replace this process's.
    merged = os.path.join(run_dir, "worlds.json")
    if os.path.exists(merged):
        p.update(json.load(open(merged)))
    if mine["reports"] and "sent_to" in p and p["sent_to"] == 0:
        notes.append("delivery not measured: no incident left in any view when the run ended")
    if p["view_conflicts"]:
        findings.append(f"{p['view_conflicts']} incident-view conflicts")
    if p.get("sent_to") and p["delivered_to"] < p["sent_to"]:
        why = ", ".join(f"{k} {v}" for k, v in sorted((p.get("p2p_drops") or {}).items(), key=lambda kv: -kv[1]))
        findings.append(f"delivered to {p['delivered_to']} of {p['sent_to']}" + (f" (link drops: {why})" if why else ""))
    if mine["crash_retries_failed"]:
        findings.append(f"{mine['crash_retries_failed']} crashed clients' retries got no plan")
    return diffs, findings, mine, notes


def check(run_dir):
    s = json.load(open(os.path.join(run_dir, "summary.json")))
    # verify_run prints its own line and returns (ok, failed_any, late, unmet, incidents).
    phase1_ok = verify_run.check(run_dir)[0]
    findings = []
    if s.get("consistent") is False:
        findings.append("replicas diverged")
    if s.get("accept_conflicts"):
        findings.append(f"{s['accept_conflicts']} requests with two taken plans")
    peers = check_peers(run_dir, s)
    diffs = []
    notes = []
    detail = "no peers"
    if peers is not None:
        d, f, mine, notes = peers
        diffs += d
        findings += f
        p = s["peers"]
        detail = (f"{mine['reports']} reports, {mine['crashes']} crashes, {mine['offline']} offline, {mine['moves']} moves; "
                  f"delivered {p.get('delivered_to', '?')}/{p.get('sent_to', '?')}, P2P p99 {p['p2p_ms']['p99']:.1f} ms")
    if s.get("presumed_aborts") is not None:
        detail += f"; aborts {s['presumed_aborts']} (released {s['aborts_released']}), refused Takes {s['takes_refused']}"
    verdict = "OK  " if phase1_ok and not diffs else "DIFF"
    if findings:
        verdict = verdict.strip() + "+FINDING"
    if notes:
        verdict = verdict.strip() + "+NOTE"
    print(f"  {verdict} {run_dir}: {detail}" + ("".join(f"\n      diff: {x}" for x in diffs)) + ("".join(f"\n      finding: {x}" for x in findings))
          + ("".join(f"\n      note: {x}" for x in notes)))
    return phase1_ok and not diffs, findings, notes


def main():
    args = sys.argv[1:]
    if args and args[0] == "--all":
        dirs = sorted(os.path.dirname(p) for p in glob.glob(os.path.join(args[1], "**", "summary.json"), recursive=True))
    else:
        dirs = args
    if not dirs:
        print(__doc__)
        sys.exit(2)
    results = [check(d) for d in dirs]
    wrong = sum(1 for r in results if not r[0])
    found = sum(1 for r in results if r[1])
    noted = sum(1 for r in results if r[2])
    print(f"\n{len(results)} runs checked: {wrong} with a number its raw data does not give, {found} with a finding, {noted} with a number not measured")
    sys.exit(1 if wrong else 0)


if __name__ == "__main__":
    main()
