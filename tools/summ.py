import csv,sys,collections
base=sys.argv[1]
import os
for e in ["imbalance","failure","recovery","periodic","prevote","scale","durability","cpuload"]:
    if not os.path.exists(f"{base}/{e}/runs.csv"): continue
    rows=list(csv.DictReader(open(f"{base}/{e}/runs.csv")))
    bad=[r for r in rows if r["consistent"]!="yes"]
    print("==",e,len(rows),"runs, not consistent:",len(bad),"failed reqs:",sum(int(r["failed"]) for r in rows),"slow_fsyncs:",sum(int(r["slow_fsyncs"]) for r in rows))
    if "recovered" in rows[0]:
        f=[r for r in rows if int(r["fault_ms"])>0]
        print("   nodes compared <3:",sum(int(r["consistent_nodes"])<3 for r in rows),"| answered after window:",sum(int(r["answered_late"]) for r in rows),"| unmet plans:",sum(int(r["unmet_plans"]) for r in rows),"| faults where the node recovered in the run:",sum(int(r["recovered"]) for r in f),"of",len(f))
    g=collections.defaultdict(list)
    for r in rows: g[(r["label"],int(r["users"]))].append(r)
    for k,v in sorted(g.items()):
        # Raft results (tag raft-final) have `elections`; shared-log results have `slots_lost`.
        m=lambda c:sum(float(x.get(c) or 0) for x in v)/len(v)
        mx=lambda c:max(float(x.get(c) or 0) for x in v)
        extra=f"elect={m('elections'):5.1f}" if "elections" in v[0] else f"lost={m('slots_lost'):6.1f} gaps={m('gap_fills'):4.1f}"
        print(f"  {k[0]:28s} u={k[1]:3d} n={len(v):2d} thr={m('throughput'):7.0f} p99={m('p99_ms'):6.0f} share3={m('share3'):.2f} fsync={m('fsync_ms'):.1f}ms {extra} gap={m('max_gap_ms'):5.0f} (max {mx('max_gap_ms'):.0f}) rec={m('recovery_ms'):5.0f} reassign={m('reassignments'):4.1f}")
