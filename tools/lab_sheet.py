#!/usr/bin/env python3
"""The lab results sheet, filled in from the runs' own summaries (scripts/lab-all.sh, step `sheet`).

    python3 tools/lab_sheet.py results/lab/<run>        prints the sheet as Markdown

The folder holds what `lab-all.sh fetch` copied: one `clientN/` per client PC, each with the runs of
student 2's dissemination tests (`t3-split/summary.json`, ...), and the outputs of the other steps.
The pass rules are those of docs/p2-gossip-lab-test-plan.md, section 3. A number is read from
`summary.json` (`peers`), never from the printed output.
"""
import json
import os
import sys


def peers(path):
    try:
        with open(os.path.join(path, "summary.json")) as f:
            return json.load(f).get("peers")
    except (OSError, ValueError):
        return None


def per_listener(p):
    return p["gossip_envelopes"] / max(p["gossip_listeners"], 1)


def row(test, pc, p, judge_ratio, verdict):
    if p is None:
        return f"| {test} | {pc} | (no run) | | | | | | missing |"
    ratio = f"{p['delivered_to']}/{p['sent_to']} ({p['delivered_to'] / max(p['sent_to'], 1):.4f})"
    if not judge_ratio:
        ratio = f"(not judged) {ratio}"
    rep = "—" if p.get("gossip") == "random" else p["gossip_repairs"]
    una = "—" if p.get("gossip") == "random" else p["gossip_unreached"]
    lat = f"{p['p2p_ms']['p50']:.0f} / {p['p2p_ms']['p99']:.0f}"
    return f"| {test} | {pc} | {ratio} | {per_listener(p):.2f} | {p['gossip_duplicates']} | {rep} | {una} | {lat} | {verdict} |"


def split_ok(p, ratio=True, lo=1.95, hi=2.05):
    if p is None:
        return "missing"
    why = []
    if ratio and p["delivered_to"] != p["sent_to"]:
        why.append("not every listener")
    if not lo <= per_listener(p) <= hi:
        why.append(f"{per_listener(p):.2f} per listener")
    if p["gossip_duplicates"]:
        why.append("duplicates")
    if p["gossip_repairs"]:
        why.append("repairs")
    if p["gossip_unreached"]:
        why.append("unacknowledged")
    return "PASS" if not why else "FAIL: " + ", ".join(why)


def crash_ok(p):
    if p is None:
        return "missing"
    why = []
    if p["gossip_repairs"] == 0:
        why.append("no repair")
    if p["gossip_unreached"] == 0:
        why.append("no unacknowledged listener after the crash")
    if per_listener(p) > 4:
        why.append(f"{per_listener(p):.2f} per listener, above the bound")
    return "PASS" if not why else "FAIL: " + ", ".join(why)


def text(path, last=3):
    try:
        with open(path) as f:
            lines = [ln.rstrip() for ln in f if ln.strip()]
        return " / ".join(lines[-last:])
    except OSError:
        return "(missing)"


def tally(path):
    """Student 1's lab tests: the count of each result in their summary.tsv, and which did not pass."""
    try:
        with open(path) as f:
            rows = [ln.rstrip("\n").split("\t") for ln in f][1:]
    except OSError:
        return "(not run)"
    n = {}
    for r in rows:
        if len(r) > 2:
            n[r[2]] = n.get(r[2], 0) + 1
    bad = [f"{r[1]} {r[2]}" for r in rows if len(r) > 2 and r[2] in ("FAIL", "ERROR")]
    out = ", ".join(f"{k} {v}" for k, v in sorted(n.items())) or "(empty)"
    return out + (f"; not passed: {', '.join(bad)}" if bad else "")


def main(root):
    c = lambda n, name: peers(os.path.join(root, f"client{n}", name))
    out = ["| Test | PC | Ratio | Per listener | Duplicates | Repairs | Unacknowledged | P2P p50 / p99 (ms) | Pass? |",
           "|---|---|---|---|---|---|---|---|---|"]
    p = c(1, "t3-split")
    out.append(row("T3 split", "CLIENT1", p, True, split_ok(p)))
    out.append(row("T3 random", "CLIENT1", c(1, "t3-random"), True, "record"))
    for n in (1, 2, 3):
        p = c(n, "t4-split")
        out.append(row("T4 split", f"CLIENT{n}", p, False, split_ok(p, ratio=False)))
    for n in (1, 2, 3):
        out.append(row("T4 random", f"CLIENT{n}", c(n, "t4-random"), False, "record"))
    for n in (1, 2):
        p = c(n, "t5-crash")
        out.append(row("T5 crash", f"CLIENT{n}", p, False, crash_ok(p)))
    for size in (100, 500, 1000):
        p = c(1, f"t6-split-{size}")
        verdict = split_ok(p, lo=1.95, hi=2.05)
        if p is not None and p["report_ms"]["p99"] > 1000:
            verdict += " (cloud overloaded: report p99 above 1 s)"
        out.append(row(f"T6 split {size}", "CLIENT1", p, True, verdict))
        out.append(row(f"T6 random {size}", "CLIENT1", c(1, f"t6-random-{size}"), True, "record"))
    for n in (1, 2, 3):
        p = c(n, "t8-spread")
        out.append(row("T8 1,000 over three PCs", f"CLIENT{n}", p, False, split_ok(p, ratio=False)))
    p = c(1, "t9-threads")
    out.append(row("T9 1,000 on four threads", "CLIENT1", p, True, split_ok(p, lo=1.95, hi=2.05)))
    print("\n".join(out))
    print()
    print(f"- T1 suite on CLIENT1: {text(os.path.join(root, 'client1', 'suite.txt'), 6)}")
    print(f"- T1 mutation check (p2-gossip): {text(os.path.join(root, 'client1', 'mutation-gossip.txt'), 2)}")
    print(f"- T7 demo scenario 2: {text(os.path.join(root, 'client1', 't7-demo.txt'), 2)}")
    print(f"- rm-p2pbench across CLIENT1 and CLIENT2: {text(os.path.join(root, 'client1', 'p2pbench.txt'), 2)}")
    print(f"- offline measurement: {text(os.path.join(root, 'client1', 'offline', 'summary.txt'), 8)}")
    print(f"- campaign: {text(os.path.join(root, 'client1', 'campaign', 'log.txt'), 3)}")
    print(f"- student 4's conflicting claim (time shown and cleared on all three servers): "
          f"{text(os.path.join(root, 'client1', 'conflict', 'summary.txt'), 5)}")
    print(f"- student 5's lab tests (D146, in dir-lab/): {text(os.path.join(root, 'dir-lab', 'summary.md'), 20)}")
    print(f"- student 1's lab tests of the P2P link (D105, in client1/peer-lab/): "
          f"{tally(os.path.join(root, 'client1', 'peer-lab', 'summary.tsv'))}")
    print(f"- clock offsets: {text(os.path.join(root, 'clocks.txt'), 8)}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
