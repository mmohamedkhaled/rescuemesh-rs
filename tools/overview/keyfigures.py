"""The numbers the overview quotes, computed from the runs (data.py). Each value is a mean over
runs, with the half-width of its 95% confidence interval where that is useful."""
import data


def m(rows, c):
    return data.ci(data.col(rows, c))[0]


def mh(rows, c):
    return data.ci(data.col(rows, c))


def key_numbers():
    K = {}
    K.update(data.summary_counts())

    sc = data.by_label_users(data.experiment("scale"))
    for pol in ("metric", "random", "static"):
        for u in (1, 4, 8, 16, 32, 64, 128):
            r = sc.get((pol, u), [])
            if r:
                K[f"scale_{pol}_{u}_thr"] = m(r, "throughput")
                K[f"scale_{pol}_{u}_p99"] = m(r, "p99_ms")
                K[f"scale_{pol}_{u}_p50"] = m(r, "p50_ms")
    K["scale_metric_peak"] = max(K[f"scale_metric_{u}_thr"] for u in (1, 4, 8, 16, 32, 64, 128))
    K["scale_bid_per_req_16"] = m(sc[("metric", 16)], "bid_msgs") / max(m(sc[("metric", 16)], "completed"), 1)

    pv = data.by_label(data.experiment("prevote"))
    for n in pv:
        K[f"prevote_{n}_elections"] = m(pv[n], "elections")
        K[f"prevote_{n}_gap"] = m(pv[n], "max_gap_ms")
        K[f"prevote_{n}_gapmax"] = max(data.col(pv[n], "max_gap_ms"))

    du = data.by_label_users(data.experiment("durability"))
    for lab in ("fsync", "no-fsync"):
        for u in (1, 16, 128):
            K[f"dur_{lab}_{u}"] = m(du[(lab, u)], "throughput")

    im = data.by_label(data.experiment("imbalance"))
    for pol in im:
        K[f"imb_{pol}_thr"], K[f"imb_{pol}_thr_ci"] = mh(im[pol], "throughput")
        K[f"imb_{pol}_p95"] = m(im[pol], "p95_ms")
        K[f"imb_{pol}_p99"] = m(im[pol], "p99_ms")
        K[f"imb_{pol}_share"] = m(im[pol], "share3")

    cl = data.by_label(data.experiment("cpuload"))
    for pol in cl:
        K[f"cpu_{pol}_thr"], K[f"cpu_{pol}_thr_ci"] = mh(cl[pol], "throughput")
        K[f"cpu_{pol}_p99"] = m(cl[pol], "p99_ms")
        K[f"cpu_{pol}_share"] = m(cl[pol], "share3")

    fa = data.by_label_users(data.experiment("failure"))
    for (lab, u), r in fa.items():
        K[f"fail_{u}_gap"], K[f"fail_{u}_gap_ci"] = mh(r, "max_gap_ms")
        K[f"fail_{u}_gapmax"] = max(data.col(r, "max_gap_ms"))
        K[f"fail_{u}_rec"] = m(r, "recovery_ms")
        K[f"fail_{u}_rec_entries"] = m(r, "recovery_entries")
        K[f"fail_{u}_p99f"] = m(r, "p99_during_fault_ms")
        K[f"fail_{u}_reassign"] = m(r, "reassignments")
        K[f"fail_{u}_elections"] = m(r, "elections")
        K[f"fail_{u}_votes"] = m(r, "vote_msgs")
        if "coordinator_gap_ms" in r[0]:
            K[f"fail_{u}_cgap"] = m(r, "coordinator_gap_ms")
        if "first_reassigned_done_ms" in r[0]:
            vals = [float(x["first_reassigned_done_ms"]) for x in r if float(x["first_reassigned_done_ms"]) > 0]
            K[f"fail_{u}_first"] = sum(vals) / len(vals) if vals else 0.0
        if "cpu_cores" in r[0]:
            K[f"fail_{u}_cpu"] = m(r, "cpu_cores")
            K[f"fail_{u}_rss"] = m(r, "rss_mb")
    pe = data.by_label_users(data.experiment("periodic"))
    for (lab, u), r in pe.items():
        K[f"per_{u}_gap"] = m(r, "max_gap_ms")
        K[f"per_{u}_gapmax"] = max(data.col(r, "max_gap_ms"))
        K[f"per_{u}_thr"] = m(r, "throughput")
        K[f"per_{u}_n"] = len(r)

    w = data.by_label(data.runs("study30", "weights"))
    for n, key in (("default", "old"), ("service-heavy", "new")):
        if n in w:
            K[f"w_{key}_thr"], K[f"w_{key}_thr_ci"] = mh(w[n], "throughput")
            K[f"w_{key}_p99"] = m(w[n], "p99_ms")
            K[f"w_{key}_share"] = m(w[n], "share3")
    wh = data.by_label(data.runs("study3", "weights-healthy"))
    for n, key in (("old-default", "old"), ("new-default", "new")):
        if n in wh:
            K[f"wh_{key}_thr"], K[f"wh_{key}_thr_ci"] = mh(wh[n], "throughput")
            K[f"wh_{key}_p99"] = m(wh[n], "p99_ms")

    el = data.by_label(data.runs("study2", "election") + data.runs("study3", "election"))
    K["election"] = {n.replace("election", ""): (m(r, "max_gap_ms"), m(r, "elections"), max(data.col(r, "elections")), len(r)) for n, r in el.items()}
    bu = data.by_label(data.runs("study2", "bucket"))
    bh = data.by_label(data.runs("study2", "bucket-healthy"))
    K["bucket"] = {n.replace("bucket", ""): (m(r, "throughput"), m(r, "p99_ms"), m(r, "share3"), m(bh[n], "throughput") if n in bh else 0) for n, r in bu.items()}
    tr = data.by_label(data.runs("study2", "transfer"))
    if tr:
        K["tr_gap"], K["tr_gap_ci"] = mh(tr["transfer"], "max_gap_ms")
        K["tr_fail_gap"], K["tr_fail_gap_ci"] = mh(tr["failure"], "max_gap_ms")
    lo = data.by_label(data.runs("study2", "lossy"))
    K["lossy"] = {int(n[4:]): (m(r, "throughput"), m(r, "p99_ms"), sum(int(x["failed"]) for x in r)) for n, r in lo.items()}
    cs = data.coldstart()
    if cs:
        K["cold_n"] = len(cs)
        K["cold_ms"] = sum(c[0] for c in cs) / len(cs)
        K["cold_max"] = max(c[0] for c in cs)
        K["cold_term1"] = sum(c[1] == 1 for c in cs)
        K["cold_multi"] = sum(c[2] > 1 for c in cs)
    gs = data.growth_summary()
    tl = data.growth_timeline()
    if gs and tl:
        K["g_req"] = gs["completed"]
        K["g_thr"] = gs["throughput"]
        K["g_cpu"] = gs.get("cpu_cores", 0)
        K["g_rss"] = max(int(r["rss_kb"]) for r in tl) / 1024
        K["g_rss_late"] = max(int(r["rss_kb"]) for r in tl if float(r["t_ms"]) > 120000) / 1024
        K["g_log"] = max(int(r["log_bytes"]) for r in tl) / 1e6
        K["g_records"] = max(int(r["requests_kept"]) for r in tl)
        K["g_applied"] = max(int(r["applied"]) for r in tl)
    return K
