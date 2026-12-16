#!/usr/bin/env python3
"""The Phase 2 campaign's report, from its runs.csv files (design log D153).

   tools/p2_summary.py OUT            Markdown on stdout; OUT is a tools/p2_campaign.sh directory

For each experiment and label: the mean and 95% confidence half-width (Student's t, one sample per run)
of the Phase 1 users' throughput and latency, failures, and the Phase 2 columns. Then the comparison
decided before the campaign: Phase 1 is "not worse" with Phase 2 traffic if, for throughput, p50 and p99
(and, under a fault, the longest gap and the p99 during the fault), the Phase 2 mean is within 10% of
the Phase 1 mean or the two 95% intervals overlap. The checks (checks.txt) are counted at the end.
"""
import csv
import glob
import math
import os
import sys

# Two-sided 95% critical values of Student's t, by degrees of freedom.
T95 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262, 10: 2.228,
       12: 2.179, 15: 2.131, 20: 2.086, 30: 2.042}


def t95(df):
    if df <= 0:
        return float("nan")
    for k in sorted(T95):
        if df <= k:
            return T95[k]
    return 1.96


def ci(values):
    n = len(values)
    if n == 0:
        return (float("nan"), float("nan"))
    m = sum(values) / n
    if n == 1:
        return (m, float("nan"))
    sd = math.sqrt(sum((v - m) ** 2 for v in values) / (n - 1))
    return (m, t95(n - 1) * sd / math.sqrt(n))


def fmt(mc, digits=1):
    m, c = mc
    if math.isnan(m):
        return "-"
    return f"{m:.{digits}f}" if math.isnan(c) else f"{m:.{digits}f} ± {c:.{digits}f}"


def load(out):
    """{experiment: {label: [row, ...]}}"""
    data = {}
    for path in sorted(glob.glob(os.path.join(out, "*", "runs.csv"))):
        exp = os.path.basename(os.path.dirname(path))
        reader = csv.reader(open(path))
        header = next(reader)
        # A name that appears twice (an early build wrote `takes_refused` for the servers and the peers)
        # keeps its first place; the second becomes `<name>_2`.
        seen = {}
        names = []
        for h in header:
            seen[h] = seen.get(h, 0) + 1
            names.append(h if seen[h] == 1 else f"{h}_{seen[h]}")
        for values in reader:
            row = dict(zip(names, values))
            data.setdefault(exp, {}).setdefault(row["label"], []).append(row)
    return data


def col(rows, name):
    out = []
    for r in rows:
        try:
            out.append(float(r[name]))
        except (KeyError, ValueError):
            pass
    return out


PHASE1 = [("throughput", "req/s", 1), ("p50_ms", "p50 ms", 2), ("p99_ms", "p99 ms", 1), ("failed", "failed", 0)]
FAULT = [("max_gap_ms", "longest gap ms", 0), ("p99_during_fault_ms", "p99 during fault ms", 1), ("recovery_ms", "recovery ms", 0)]
PEERS = [("peers", "peers", 0), ("peer_report_rps", "peers' req/s", 1), ("peer_reports", "reports", 0), ("peer_report_p99_ms", "report p99 ms", 1), ("p2p_p50_ms", "P2P p50 ms", 1),
         ("p2p_p99_ms", "P2P p99 ms", 1), ("p2p_delivery_ratio", "delivery", 4), ("p2p_duplicate_rate", "duplicates", 3),
         ("p2p_frames_per_news", "frames/news", 1), ("held", "held", 0), ("held_dropped", "held dropped", 0),
         ("crashes", "crashes", 0), ("crash_retry_p99_ms", "crash retry p99 ms", 0), ("presumed_aborts", "aborts", 0),
         ("takes_refused", "refused Takes (servers)", 0), ("reconnect_p99_ms", "changes_since p99 ms", 1), ("cpu_cores", "server CPU cores", 2)]


def table(title, labels, data, cols):
    lines = [f"### {title}", "", "| label | runs | " + " | ".join(c[1] for c in cols) + " |", "|---|---|" + "---|" * len(cols)]
    for label in labels:
        rows = data.get(label, [])
        if not rows:
            continue
        lines.append(f"| {label} | {len(rows)} | " + " | ".join(fmt(ci(col(rows, c[0])), c[2]) for c in cols) + " |")
    return "\n".join(lines) + "\n"


def not_worse(base_rows, p2_rows, name, higher_is_better):
    b, p = ci(col(base_rows, name)), ci(col(p2_rows, name))
    if math.isnan(b[0]) or math.isnan(p[0]):
        return "-"
    within = abs(p[0] - b[0]) <= 0.10 * abs(b[0]) if b[0] else p[0] == b[0]
    overlap = not (math.isnan(b[1]) or math.isnan(p[1])) and abs(p[0] - b[0]) <= b[1] + p[1]
    better = p[0] >= b[0] if higher_is_better else p[0] <= b[0]
    verdict = "not worse" if (within or overlap or better) else "WORSE"
    return f"{fmt(b, 2)} → {fmt(p, 2)}: {verdict}"


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    out = sys.argv[1]
    data = load(out)
    print(f"# Phase 2 campaign: {os.path.basename(os.path.normpath(out))}\n")
    log = os.path.join(out, "log.txt")
    if os.path.exists(log):
        head = [l.rstrip() for l in open(log) if "campaign in" in l or "nodes:" in l or "git:" in l or "cpus" in l]
        print("```\n" + "\n".join(head) + "\n```\n")
    print("Mean ± 95% confidence half-width over the runs (Student's t). The Phase 1 columns are the users' "
          "requests only; the peers' own reports are in the Phase 2 columns.\n")
    all_labels = lambda exp: sorted(data.get(exp, {}), key=lambda l: (len(l), l))
    for exp in ["baseline", "phase2", "failover", "scale", "stress"]:
        if exp not in data:
            continue
        cols = PHASE1 + (FAULT if exp == "failover" else []) + ([] if exp == "baseline" else PEERS)
        print(table(exp, all_labels(exp), data[exp], cols))
    print("## Does Phase 2 traffic make Phase 1 worse?\n")
    print("Rule, set before the campaign: not worse if the mean with Phase 2 traffic is within 10% of the mean "
          "without, or their 95% intervals overlap, or it is better. \"Normal operation\" and the silenced worker "
          "add the peers' own reports to the cloud's load (column peers' req/s); \"peers without reports\" adds "
          "only the Phase 2 control traffic (subscriptions, moves, offline periods and changes_since, claims).\n")
    rows = []
    if "baseline" in data and "phase2" in data:
        b, p = data["baseline"]["baseline"], data["phase2"]["phase2"]
        rows += [("normal operation", "throughput", not_worse(b, p, "throughput", True)),
                 ("normal operation", "p50 ms", not_worse(b, p, "p50_ms", False)),
                 ("normal operation", "p99 ms", not_worse(b, p, "p99_ms", False)),
                 ("normal operation", "failed", not_worse(b, p, "failed", False))]
    if "baseline" in data and "phase2-noreport" in data.get("phase2", {}):
        b, p = data["baseline"]["baseline"], data["phase2"]["phase2-noreport"]
        rows += [("peers without reports", "throughput", not_worse(b, p, "throughput", True)),
                 ("peers without reports", "p50 ms", not_worse(b, p, "p50_ms", False)),
                 ("peers without reports", "p99 ms", not_worse(b, p, "p99_ms", False))]
    if "failover" in data and {"failover-p1", "failover-p2"} <= set(data["failover"]):
        b, p = data["failover"]["failover-p1"], data["failover"]["failover-p2"]
        rows += [("worker silenced 5 s", "throughput", not_worse(b, p, "throughput", True)),
                 ("worker silenced 5 s", "p99 ms", not_worse(b, p, "p99_ms", False)),
                 ("worker silenced 5 s", "longest gap ms", not_worse(b, p, "max_gap_ms", False)),
                 ("worker silenced 5 s", "p99 during fault ms", not_worse(b, p, "p99_during_fault_ms", False)),
                 ("worker silenced 5 s", "recovery ms", not_worse(b, p, "recovery_ms", False))]
    if rows:
        print("| case | metric | without → with Phase 2 traffic |\n|---|---|---|")
        for r in rows:
            print(f"| {r[0]} | {r[1]} | {r[2]} |")
        print()
    checks = os.path.join(out, "checks.txt")
    if os.path.exists(checks):
        text = open(checks).read()
        ok = sum(1 for l in text.splitlines() if l.startswith("  OK") and "+NOTE" not in l)
        diff = sum(1 for l in text.splitlines() if l.startswith("  DIFF"))
        found = text.count("finding:")
        noted = text.count("note:")
        print(f"## Checks against the raw data\n\n{ok} runs OK, {diff} with a number the raw data does not give, "
              f"{found} findings, {noted} numbers not measured (see checks.txt).\n")
        for l in text.splitlines():
            if "finding:" in l or "diff:" in l or "note:" in l:
                print(f"- {l.strip()}")


if __name__ == "__main__":
    main()
