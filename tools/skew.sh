#!/usr/bin/env bash
# Agreed fault injection with machine clocks 10 s apart (c1 ahead, c3 behind). The victim must be
# silent for the agreed duration whichever machine it is, and replicas must stay consistent.
. /root/env6.sh
export SKEW_c1=+10 SKEW_c3=-10
scripts/sim6.sh clean; scripts/sim6.sh start >/dev/null; sleep 3
for n in 1 2 3; do
  target/release/rm-ctl --nodes $NODES fault --victim $n --ms 5000 >/dev/null
  sleep 8
done
target/release/rm-ctl --nodes $NODES check | tail -1
python3 - <<PY
import json,glob
for f in sorted(glob.glob("data-sim/node*/events.jsonl")):
    ev=[json.loads(l) for l in open(f)]
    s=[e for e in ev if e["ev"]=="silent_start"]; e_=[e for e in ev if e["ev"]=="silent_end"]
    print(f.split("/")[1], [(a["duration_ms"], b["t_ms"]-a["t_ms"]) for a,b in zip(s,e_)])
PY
