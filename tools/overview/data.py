"""Load the result sets the overview document is built from, and reduce them to the numbers it
quotes. Every number in the document comes from here, so the text and the figures cannot drift
apart. Run sets are read from results/ in the Windows checkout (tools/fetch_results.sh)."""
import collections
import csv
import json
import math
import os

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RES = os.path.join(ROOT, "results")

# Where each experiment's final runs are. The first three were repeated on a quiet machine
# (design log D64); the rest come from the full campaign on the same code.
SOURCES = {
    "imbalance": "sim-final3",
    "failure": "sim-final3",
    "periodic": "sim-final3",
    "prevote": "sim-final2",
    "scale": "sim-final2",
    "durability": "sim-final2",
    "cpuload": "sim-final4",
}

T95 = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228, 2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
       2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042]


def ci(values):
    """Mean and half-width of the 95% confidence interval, each value one run."""
    v = [float(x) for x in values]
    n = len(v)
    if n == 0:
        return float("nan"), 0.0
    m = sum(v) / n
    if n < 2:
        return m, 0.0
    sd = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1))
    t = T95[n - 2] if n - 2 < len(T95) else 2.0
    return m, t * sd / math.sqrt(n)


def runs(*parts):
    p = os.path.join(RES, *parts, "runs.csv")
    if not os.path.exists(p):
        return []
    return list(csv.DictReader(open(p, newline="")))


def by_label(rows):
    g = collections.OrderedDict()
    for r in rows:
        g.setdefault(r["label"], []).append(r)
    return g


def by_label_users(rows):
    g = collections.defaultdict(list)
    for r in rows:
        g[(r["label"], int(r["users"]))].append(r)
    return g


def col(rows, name):
    return [float(r[name]) for r in rows]


USED = {}


def experiment(name):
    """The final runs of an experiment. Until the repeated runs are copied over, the first full
    campaign's runs stand in, and USED says so (the document prints where each set came from)."""
    rows = runs(SOURCES[name], name)
    USED[name] = SOURCES[name]
    if not rows:
        rows = runs("sim-final2", name)
        USED[name] = "sim-final2"
    return rows


def summary_counts():
    """Totals over every run the document uses."""
    total = failed = inconsistent = requests = 0
    for name in SOURCES:
        for r in experiment(name):
            total += 1
            requests += int(r["completed"])
            failed += int(r["failed"])
            inconsistent += r["consistent"] != "yes"
    studies = 0
    for d in ("study2", "study3", "study30"):
        base = os.path.join(RES, d)
        if os.path.isdir(base):
            for sub in os.listdir(base):
                studies += len(runs(d, sub))
    return {"runs": total, "requests": requests, "failed": failed, "inconsistent": inconsistent, "study_runs": studies}


def growth_timeline():
    p = os.path.join(RES, "study2", "growth", "r1", "nodes_timeline.csv")
    if not os.path.exists(p):
        return []
    return list(csv.DictReader(open(p, newline="")))


def growth_summary():
    p = os.path.join(RES, "study2", "growth", "r1", "summary.json")
    return json.load(open(p)) if os.path.exists(p) else {}


def coldstart():
    """Per cold start: (ms from the last peer starting to a coordinator, its term, elections started)."""
    out = []
    base = os.path.join(RES, "study2", "coldstart")
    if not os.path.isdir(base):
        return out
    for f in sorted(os.listdir(base)):
        ev = [json.loads(line) for line in open(os.path.join(base, f)) if line.strip()]
        starts = [e["t_ms"] for e in ev if e["ev"] == "start"]
        leaders = sorted((e for e in ev if e["ev"] == "became_leader"), key=lambda e: e["t_ms"])
        if starts and leaders:
            real = sum(1 for e in ev if e["ev"] == "election_started" and not e.get("pre_vote") and e["t_ms"] <= leaders[0]["t_ms"])
            out.append((leaders[0]["t_ms"] - max(starts), leaders[0]["term"], real))
    return out
