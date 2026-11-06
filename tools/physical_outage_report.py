"""Evidence for the 20-second outage runs of scripts/outage-20s.sh (six lab PCs, Direct mode).

Reads the unpacked controller folder (~/rm-outage-20s on -04, plus the client folders copied from
-06 and -03) and writes:
  results.json      one record per run: client summaries, final consistency check, outages
  outage-gaps.json  one record per outage: longest wait for an answer, rate and p99 around it
and prints the per-outage table.

A gap is measured on each client PC's own clock (its completions only), so it needs no clock
alignment between PCs; the outage window [silent_start, caught up + 1 s] comes from the victim's
event log (NTP-synchronized clocks, tens of ms apart). Completion wall time is
load_started_unix_ms + warmup_ms + start_ms + latency.

    python3 tools/physical_outage_report.py ROOT OUT_DIR
"""
import bisect
import csv
import json
import re
import sys
from pathlib import Path

CLIENT_DIRS = {1: 'results', 2: 'results-from-10.7.57.225', 3: 'results-from-10.7.57.21'}
SUMMARY_KEYS = ['completed', 'failed', 'throughput', 'answered_late', 'unmet_plans', 'share_by_worker', 'fairness',
                'fault_node', 'fault_ms', 'fault_at_s', 'max_gap_ms', 'recovered', 'last_recovery_ms', 'last_recovery_entries',
                'reassignments', 'rebids_suspicion', 'wrong_suspicions', 'late_bids', 'late_bid_stops', 'already_taken',
                'not_taken', 'take_resends', 'take_unacked', 'log_lag_ms', 'accept_conflicts', 'consistent', 'cpu_cores']


def p99(xs):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(0.99 * len(xs)))] if xs else None


def longest_gap(done, a, b):
    i, j = bisect.bisect_left(done, a), bisect.bisect_right(done, b)
    pts = [a] + done[i:j] + [b]
    return max(y - x for x, y in zip(pts, pts[1:]))


def load_clients(root, run):
    out = {}
    for c, base in CLIENT_DIRS.items():
        d = root / base / run / f'c{c}'
        start = json.loads((d / 'run-start.json').read_text())
        summary = json.loads((d / 'summary.json').read_text())
        t0 = start['load_started_unix_ms'] + start['warmup_ms']
        done, rows, failed = [], [], 0
        with open(d / 'requests.csv') as f:
            for r in csv.DictReader(f):
                s = t0 + float(r['start_ms'])
                e = s + int(r['latency_us']) / 1000
                if r['ok'] == '1':
                    done.append(e)
                    rows.append((s, e))
                else:
                    failed += 1
        done.sort()
        out[c] = dict(start=start, summary=summary, done=done, rows=rows, failed_rows=failed, t0=t0,
                      t1=t0 + start['measured_duration_ms'])
    return out


def load_events(root, run):
    ev = []
    for n in (1, 2, 3):
        for line in (root / 'events' / run / f'node{n}' / 'events.jsonl').read_text().splitlines():
            if line.strip():
                ev.append(json.loads(line))
    return ev


def outages(ev):
    found = []
    for s in sorted((e for e in ev if e['ev'] == 'silent_start'), key=lambda e: e['t_ms']):
        node, a = s['node'], s['t_ms']
        end = min((e['t_ms'] for e in ev if e['ev'] == 'silent_end' and e['node'] == node and e['t_ms'] >= a), default=None)
        rec = min((e for e in ev if e['ev'] == 'recovered' and e['node'] == node and e.get('after_silence') and e['t_ms'] >= a),
                  key=lambda e: e['t_ms'], default=None)
        found.append(dict(victim=node, silent_start_unix_ms=a, duration_ms=s['duration_ms'], silent_end_unix_ms=end,
                          caught_up_unix_ms=rec['t_ms'] if rec else None, catch_up_ms=rec['recovery_ms'] if rec else None,
                          entries_replayed=rec['entries_replayed'] if rec else None))
    return found


def check(root, run):
    text = (root / 'out' / f'{run}-check.txt').read_text()
    applied = re.findall(r'node (\d) applied (\d+) hash (\w+)', text)
    known = re.search(r'on every node (\d+); recorded differently (\d+)', text)
    return dict(state='CONSISTENT' if 'CONSISTENT' in text and 'DIVERGED' not in text else 'NOT CONSISTENT',
                outcomes_agree='OUTCOMES AGREE' in text,
                nodes=[dict(node=int(n), applied=int(i), hash=h) for n, i, h in applied],
                outcomes_on_every_node=int(known.group(1)) if known else None,
                recorded_differently=int(known.group(2)) if known else None)


def main():
    root, out = Path(sys.argv[1]), Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    runs = sorted(p.name for p in (root / 'events').iterdir())
    results, gaps = [], []
    print(f"{'run':<11} {'victim':>6} {'outage_s':>8} {'catchup_ms':>10} {'gap_before_ms':>13} {'gap_outage_ms':>13} "
          f"{'rate_before':>11} {'rate_outage':>11} {'p99_before':>10} {'p99_outage':>10}")
    for run in runs:
        cl = load_clients(root, run)
        ev = load_events(root, run)
        outs = outages(ev)
        test = 'A' if run.startswith('A-') else ('B-first-attempt' if run.startswith('B-') else 'B')
        for o in outs:
            a = o['silent_start_unix_ms']
            ready = o['caught_up_unix_ms'] or o['silent_end_unix_ms'] or a + o['duration_ms']
            b = min(ready + 1000, cl[1]['t1'])
            before = (a - 5000, a)
            lat = lambda lo, hi: [e - s for c in cl.values() for s, e in c['rows'] if lo <= s < hi]
            row = dict(run=run, test=test, users_per_client=cl[1]['start']['users'], victim=o['victim'],
                       outage_ms=o['duration_ms'], catch_up_ms=o['catch_up_ms'], entries_replayed=o['entries_replayed'],
                       window_ms=round(b - a),
                       longest_gap_before_ms=round(max(longest_gap(c['done'], *before) for c in cl.values()), 1),
                       longest_gap_during_ms=round(max(longest_gap(c['done'], a, b) for c in cl.values()), 1),
                       answers_per_s_before=round(sum(sum(1 for t in c['done'] if before[0] <= t < before[1]) for c in cl.values()) / 5, 1),
                       answers_per_s_during=round(sum(sum(1 for t in c['done'] if a <= t < b) for c in cl.values()) / ((b - a) / 1000), 1),
                       p99_before_ms=round(p99(lat(*before)), 1), p99_during_ms=round(p99(lat(a, b)), 1))
            gaps.append(row)
            print(f"{run:<11} {row['victim']:>6} {row['outage_ms'] / 1000:>8.1f} {row['catch_up_ms'] or -1:>10} "
                  f"{row['longest_gap_before_ms']:>13.0f} {row['longest_gap_during_ms']:>13.0f} {row['answers_per_s_before']:>11.0f} "
                  f"{row['answers_per_s_during']:>11.0f} {row['p99_before_ms']:>10.0f} {row['p99_during_ms']:>10.0f}")
        clients = []
        for c, d in cl.items():
            s = d['summary']
            rec = {k: s.get(k) for k in SUMMARY_KEYS}
            rec.update(client=c, label=s['label'], users=s['users'], seed=s['seed'], measured_s=s['measured_s'],
                       latency_ms={k: s['latency_ms'][k] for k in ('mean', 'p50', 'p95', 'p99', 'max')},
                       failed_rows_in_requests_csv=d['failed_rows'])
            for k in ('before_fault_ms', 'during_fault_ms', 'after_fault_ms'):
                if s.get(k):
                    rec[k.replace('_ms', '_p99_ms')] = s[k]['p99']
            clients.append(rec)
        whole = max(longest_gap(d['done'], d['t0'], d['t1']) for d in cl.values())
        results.append(dict(run=run, test=test, users_per_client=cl[1]['start']['users'],
                            measured_s=cl[1]['start']['measured_duration_ms'] / 1000,
                            load_started_unix_ms=min(d['start']['load_started_unix_ms'] for d in cl.values()),
                            answers_per_s_total=round(sum(c['throughput'] for c in clients), 1),
                            failed_requests=sum(c['failed'] for c in clients),
                            longest_gap_whole_run_ms=round(whole, 1),
                            check=check(root, run), outages=outs, clients=clients))
        print(f"  {run}: outages {len(outs)}, failed requests {results[-1]['failed_requests']}, "
              f"longest gap anywhere in the measured window {whole:.0f} ms")
    (out / 'results.json').write_text(json.dumps(results, indent=1) + '\n')
    (out / 'outage-gaps.json').write_text(json.dumps(gaps, indent=1) + '\n')


if __name__ == '__main__':
    main()
