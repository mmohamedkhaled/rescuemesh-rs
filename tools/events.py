#!/usr/bin/env python3
"""Print the merged node event logs around the end of the last silence.
   tools/events.py [data-dir] [seconds-before] [seconds-after]"""
import json, glob, sys
d = sys.argv[1] if len(sys.argv) > 1 else "data"
before = float(sys.argv[2]) if len(sys.argv) > 2 else 9
after = float(sys.argv[3]) if len(sys.argv) > 3 else 6
ev = []
for f in glob.glob(f"{d}/node*/events.jsonl"):
    for l in open(f):
        try: ev.append(json.loads(l))
        except ValueError: pass
ev.sort(key=lambda e: e["t_ms"])
se = [e for e in ev if e["ev"] == "silent_end"]
if se:
    t0 = se[-1]["t_ms"]
    for e in ev:
        if t0 - before * 1000 <= e["t_ms"] <= t0 + after * 1000 and e["ev"] not in ("leader", "slow_loop", "gap_fill"):
            x = {k: v for k, v in e.items() if k not in ("t_ms", "node", "ev")}
            print(e["t_ms"] - t0, "n%d" % e["node"], e["ev"], x)
