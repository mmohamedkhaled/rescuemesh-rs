#!/usr/bin/env python3
"""Independently measure the physical scale / stress / recovery / soak campaign.

The experimental unit is one fresh three-server, three-client trial. Client
streams are pooled for within-trial latency, never counted as repetitions.
Raw storage replay is deliberately a separate audit, not inferred from hashes.
"""
import argparse
from collections import defaultdict
import csv
import hashlib
import html
import json
import math
from pathlib import Path
import re
import statistics

from verify_run import percentile, start_of

ENGINES = ('raft', 'paxos', 'direct')
TITLES = {'raft': 'Raft cloud', 'paxos': 'Paxos cloud', 'direct': 'Direct directory'}
COLORS = {'raft': '#5279ba', 'paxos': '#df7055', 'direct': '#218678'}
POLICIES = {'metric': 'Metric', 'random': 'Random', 'static': 'StaticId'}
REVISIONS = {'raft': '09c328a2ab3f842f3c4a012ccea4804a463f6686',
             'direct': '60e1a26ba763796314a6731cfeb410b213971be7'}
T95 = {2: 12.706204736, 3: 4.302652730, 4: 3.182446305, 5: 2.776445105,
       6: 2.570581836, 7: 2.446911851, 8: 2.364624252, 9: 2.306004135,
       10: 2.262157163}


def read_json(path):
    return json.loads(path.read_text())


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as file:
        for block in iter(lambda: file.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def mean_ci(values):
    """Student-t half width over independent trials; no CI for a single trial."""
    values = [v for v in values if v is not None and math.isfinite(v)]
    n = len(values)
    if not n:
        return dict(mean=None, ci95=None, n=0)
    ci = T95[n] * statistics.stdev(values) / math.sqrt(n) if n in T95 else None
    return dict(mean=statistics.mean(values), ci95=ci, n=n)


def fairness(counts):
    return sum(counts) ** 2 / (len(counts) * sum(x * x for x in counts)) if any(counts) else None


def close_enough(a, b):
    return abs(a - b) <= max(.02, .001 * abs(a))


def argument(argv, flag):
    return argv[argv.index(flag) + 1] if flag in argv and argv.index(flag) + 1 < len(argv) else None


def command_problems(directory, trial):
    problems = []
    commands = read_json(directory / 'node-commands.json')
    count = trial.get('server_count', 3)
    if set(commands) != {str(n) for n in range(1, count + 1)}:
        problems.append('Node command evidence does not cover exact server membership')
    for node, argv in commands.items():
        if argument(argv, '--id') != node or argument(argv, '--workers') != str(trial.get('workers', 2)):
            problems.append(f'node{node}: wrong recorded identity or planner-worker count')
        if '--no-fsync' in argv:
            problems.append(f'node{node}: fsync was disabled')
        if argument(argv, '--snapshot-every') != '2000':
            problems.append(f'node{node}: wrong snapshot interval')
        peers = (argument(argv, '--cluster') or '').split(',')
        if len(peers) != count or {p.split('=', 1)[0] for p in peers} != set(commands):
            problems.append(f'node{node}: wrong cluster membership in process command')
        if trial['engine'] == 'direct' and argument(argv, '--resources') != 'directory':
            problems.append(f'node{node}: expected directory resource mode')
    return problems


def measure_client(directory, trial, client):
    """Recompute summary arithmetic from requests, retaining censored requests."""
    summary = read_json(directory / 'summary.json')
    marker = read_json(directory / 'run-start.json')
    problems, warnings = [], []
    if marker.get('warmup_ms') != trial['warmup'] * 1000:
        problems.append('timing marker warm-up differs from trial')
    if not isinstance(marker.get('load_started_unix_ms'), (int, float)):
        raise ValueError('Timing marker has no numeric load_started_unix_ms')
    if marker.get('seed') != trial['seed'] * 10 + client or marker.get('users') != trial['users']:
        problems.append('timing marker seed or concurrency differs from trial')
    if 'duration' in trial and marker.get('measured_duration_ms') != trial['duration'] * 1000:
        problems.append('timing marker duration differs from trial')
    calibration = marker.get('load_elapsed_at_marker_ms', 0)
    if not isinstance(calibration, (int, float)) or calibration < 0 or not math.isfinite(calibration):
        raise ValueError('Invalid elapsed-at-marker timing calibration')
    start = marker['load_started_unix_ms'] - calibration + marker['warmup_ms']
    end = summary['measured_s'] * 1000
    records, good, warmup_failed = [], [], 0
    workers = [0] * trial.get('server_count', 3)
    with (directory / 'requests.csv').open() as file:
        for row in csv.DictReader(file):
            t, latency = start_of(row), int(row['latency_us']) / 1000
            ok, worker = row['ok'] == '1', int(row['worker'])
            if t < 0:
                warmup_failed += not ok
                continue
            rec = dict(start_ms=t, latency_ms=latency, done_ms=t + latency,
                       unix_ms=start + t + latency, ok=ok, worker=worker,
                       incident=row['kind'] == 'incident', unmet=int(row['unmet']),
                       retries=int(row['retries']), client=client)
            records.append(rec)
            if ok and t + latency <= end + 1:
                good.append(rec)
                if rec['incident']:
                    if 1 <= worker <= len(workers):
                        workers[worker - 1] += 1
                    else:
                        problems.append('successful incident has invalid worker')
    latencies = sorted(r['latency_ms'] for r in good)
    incidents = [r for r in good if r['incident']]
    failed = sum(not r['ok'] for r in records)
    late = sum(r['ok'] and r['done_ms'] > end + 1 for r in records)
    unmet = sum(r['unmet'] > 0 for r in incidents)
    mine = {'completed': len(good), 'failed': failed,
            'throughput': len(good) / summary['measured_s'],
            'answered_late': late, 'unmet_plans': unmet,
            'retried': sum(r['retries'] > 0 for r in good)}
    for key, value in mine.items():
        if key in summary and not close_enough(value, summary[key]):
            problems.append(f'{key}: raw {value}, summary {summary[key]}')
    for key, value in dict(mean=statistics.mean(latencies) if latencies else 0,
                           p50=percentile(latencies, 50), p95=percentile(latencies, 95),
                           p99=percentile(latencies, 99)).items():
        if not close_enough(value, summary['latency_ms'][key]):
            problems.append(f'{key} latency differs from raw requests')
    for node, count in enumerate(workers, 1):
        if not close_enough(count / max(len(incidents), 1), summary['share_by_worker'].get(f'node{node}', 0)):
            problems.append(f'node{node} worker share differs from raw requests')
    if summary['policy'] != POLICIES[trial['policy']] or summary['plan_effort'] != trial['effort']:
        problems.append('wrong policy or planner effort')
    if summary['seed'] != trial['seed'] * 10 + client or summary['users'] != trial['users']:
        problems.append('wrong seed or concurrency')
    if 'duration' in trial and abs(summary['measured_s'] - trial['duration']) > max(.5, trial['duration'] * .01):
        problems.append('measured duration differs materially from intended trial window')
    if summary.get('accept_conflicts', 0) or summary.get('take_unacked', 0):
        problems.append('conflicting outcomes or an unacknowledged Take')
    if warmup_failed:
        warnings.append(f'{warmup_failed} warm-up requests failed')
    mine.update(started=len(records), censored_at_boundary=sum(r['done_ms'] > end + 1 for r in records),
                incident_completions=len(incidents), fulfilled=len(incidents) - unmet,
                retries_total=sum(r['retries'] for r in records), worker_counts=workers,
                warmup_failed=warmup_failed, measured_s=summary['measured_s'],
                marker_setup_offset_calibrated='load_elapsed_at_marker_ms' in marker,
                measured_start_unix_ms=start, measured_end_unix_ms=start + end,
                failed_requests=failed)
    return mine, records, good, problems, warnings


def node_metrics(directory, server_count=3):
    """Use only client1's cluster sampler: the other clients see the same nodes."""
    path = directory / 'client1/nodes_timeline.csv'
    by_node, by_time = defaultdict(list), defaultdict(list)
    with path.open() as file:
        for row in csv.DictReader(file):
            parsed = {key: float(row[key]) for key in ['t_ms', 'cpu_centis', 'rss_kb', 'log_bytes', 'queue', 'applied']}
            parsed['node'] = int(row['node'])
            parsed['state'] = row.get('state', row.get('role', 'unknown'))
            by_node[parsed['node']].append(parsed)
            by_time[parsed['t_ms']].append(parsed)
    nodes, resets = {}, 0
    for node, rows in sorted(by_node.items()):
        rows.sort(key=lambda r: r['t_ms'])
        cpu, elapsed, reset_count = 0, 0, 0
        for a, b in zip(rows, rows[1:]):
            delta, ms = b['cpu_centis'] - a['cpu_centis'], b['t_ms'] - a['t_ms']
            if ms > 0 and delta >= 0:
                cpu += delta / 100
                elapsed += ms / 1000
            elif delta < 0:
                reset_count += 1
        resets += reset_count
        nodes[str(node)] = dict(cpu_mean_cores=cpu / elapsed if elapsed else None,
                               observed_cpu_seconds=cpu,
                               sampled_seconds=elapsed, cpu_counter_resets=reset_count,
                               sampler_wall_span_s=(rows[-1]['t_ms'] - rows[0]['t_ms']) / 1000,
                               peak_rss_mb=max(r['rss_kb'] for r in rows) / 1024,
                               peak_log_mb=max(r['log_bytes'] for r in rows) / 1048576,
                               final_log_mb=rows[-1]['log_bytes'] / 1048576,
                               max_queue=max(r['queue'] for r in rows), samples=len(rows))
    series = [dict(second=t / 1000, rss_mb=sum(r['rss_kb'] for r in rows) / 1024,
                   log_mb=sum(r['log_bytes'] for r in rows) / 1048576,
                   max_queue=max(r['queue'] for r in rows), nodes=len(rows))
              for t, rows in sorted(by_time.items())]
    complete = [r for r in series if r['nodes'] == server_count]
    slope = None
    if len(complete) > 1:
        xs, ys = [r['second'] / 60 for r in complete], [r['rss_mb'] for r in complete]
        mx, my = statistics.mean(xs), statistics.mean(ys)
        variance = sum((x - mx) ** 2 for x in xs)
        slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / variance if variance else None
    return dict(nodes=nodes, cluster_cpu_mean_cores=sum(n['cpu_mean_cores'] or 0 for n in nodes.values()),
                cluster_peak_rss_mb=max((r['rss_mb'] for r in complete), default=None),
                cluster_peak_log_mb=max((r['log_mb'] for r in complete), default=None),
                cluster_final_log_mb=complete[-1]['log_mb'] if complete else None,
                max_queue=max((n['max_queue'] for n in nodes.values()), default=None),
                rss_fitted_mb_per_min=slope, cpu_counter_resets=resets,
                complete_cluster_samples=len(complete), partial_cluster_samples=len(series) - len(complete),
                series=series)


def bin_completions(good, start_ms, first, last):
    bins = {n: [] for n in range(first, last)}
    for record in good:
        n = math.floor((record['unix_ms'] - start_ms) / 1000)
        if n in bins:
            bins[n].append(record['latency_ms'])
    return [dict(second=n, completed=len(values), p95_ms=percentile(sorted(values), 95) if values else None)
            for n, values in sorted(bins.items())]


def first_three(bins, predicate, earliest):
    """Return both the qualifying start and the end when 3 seconds prove it."""
    for i in range(len(bins) - 2):
        window = bins[i:i + 3]
        if window[0]['second'] < earliest or any(b['second'] != window[0]['second'] + j for j, b in enumerate(window)):
            continue
        if all(predicate(b) for b in window):
            return dict(window_start_s=window[0]['second'], confirmed_at_s=window[-1]['second'] + 1)
    return None


def control_times(event):
    values = []
    for control in event.get('controls', {}).values():
        changed = control.get('changed')
        if isinstance(changed, (int, float)):
            values.append(float(changed))
        elif isinstance(changed, list) and changed:
            values.append(float(changed[-1]['at']))
    fallback = float(event['time'])
    return (min(values), max(values)) if values else (fallback, fallback)


def recovery_metrics(trial, events, good, clients):
    """Wall-align independent native streams before computing service recovery."""
    problems = []
    if isinstance(events, dict):
        events = events.get('events', []) + events.get('observations', [])
    kinds = defaultdict(list)
    for event in events:
        kinds[event.get('kind', event.get('event', 'sample'))].append(event)
    crash = trial['scenario'] == 'crash-recovery'
    on_kind, off_kind = ('kill', 'restart') if crash else ('isolate-all-peers', 'restore-all-peers')
    if len(kinds[on_kind]) != 1 or len(kinds[off_kind]) != 1:
        return dict(problems=['Missing unique actual fault and restore events'])
    on, off = kinds[on_kind][0], kinds[off_kind][0]
    on_first, on_last = control_times(on)
    off_first, off_last = control_times(off)
    fault_ms, heal_ms = on_last * 1000, off_last * 1000
    if off_first <= on_last:
        problems.append('fault/restore ordering is invalid')
    victim = on.get('node')
    before = kinds['before-fault'][0]['nodes'] if kinds['before-fault'] else []
    if crash:
        if on.get('signal') != 'SIGKILL' or on.get('pid') == off.get('pid') or on.get('data', '!') not in off.get('argv', []):
            problems.append('SIGKILL / new process / original data directory evidence is incomplete')
        if trial['engine'] == 'raft':
            leaders = [n['id'] for n in before if n and str(n.get('role', '')).lower() == 'leader']
            if leaders != [victim]:
                problems.append('The killed Raft process was not the unique observed leader')
        elif victim != trial.get('victim'):
            problems.append('The killed node differs from the planned rotating victim')
    else:
        for source in ['1', '2', '3']:
            expected = {str(target): dict(blocked=True) for target in [1, 2, 3] if str(target) != source}
            a, b = on.get('controls', {}).get(source, {}), off.get('controls', {}).get(source, {})
            if a.get('rules') != expected or b.get('rules') != {}:
                problems.append(f'node{source}: missing complete peer isolation and healing rules')
            for target in expected:
                if b.get('stats', {}).get(target, {}).get('dropped', 0) <= a.get('stats', {}).get(target, {}).get('dropped', 0):
                    problems.append(f'{source}->{target}: no dropped-frame evidence during isolation')
    common_start = max(c['measured_start_unix_ms'] for c in clients)
    common_end = min(c['measured_end_unix_ms'] for c in clients)
    first = math.ceil((common_start - fault_ms) / 1000)
    last = math.floor((common_end - fault_ms) / 1000)
    bins = bin_completions(good, fault_ms, first, last)
    baseline = [b for b in bins if -10 <= b['second'] < 0]
    baseline_lat = sorted(r['latency_ms'] for r in good if fault_ms - len(baseline) * 1000 <= r['unix_ms'] < fault_ms)
    rate = statistics.mean(b['completed'] for b in baseline) if baseline else None
    p95 = percentile(baseline_lat, 95) if baseline_lat else None
    if len(baseline) < 3 or not rate or p95 is None:
        problems.append('Insufficient complete prefault baseline for recovery measurement')
    rate_ok = lambda b: rate is not None and rate > 0 and b['completed'] >= .9 * rate
    latency_ok = lambda b: p95 is not None and b['p95_ms'] is not None and b['p95_ms'] <= 2 * p95
    restored_second = math.ceil((heal_ms - fault_ms) / 1000)
    service = first_three(bins, rate_ok, 0)
    restored = first_three(bins, rate_ok, restored_second)
    latency = first_three(bins, latency_ok, restored_second)
    both = first_three(bins, lambda b: rate_ok(b) and latency_ok(b), restored_second)
    completions = sorted(r['unix_ms'] for r in good if fault_ms <= r['unix_ms'] <= common_end)
    gap_edges = [fault_ms] + completions + [common_end]
    gap = max((b - a for a, b in zip(gap_edges, gap_edges[1:])), default=None)
    observations = sorted(kinds['sample'], key=lambda e: e['time'])
    sampled = {}
    hash_observations = []
    watermark = max((n['applied'] for n in before if n), default=None)
    first_restored = next((e for e in observations if e['time'] >= off_last and e.get('nodes')), None)
    restore_watermark = max((n['applied'] for n in first_restored['nodes'] if n and (not crash or n['id'] != victim)), default=None) if first_restored else None
    if not crash:
        fully_isolated = [e for e in observations if on_last + 2 <= e['time'] and e.get('completed_at', e['time']) <= off_first]
        if len(fully_isolated) < 2 or fully_isolated[-1]['time'] - fully_isolated[0]['time'] < 1:
            problems.append('Insufficient post-drain samples while all six peer links are blocked')
        else:
            key = 'commit' if trial['engine'] == 'raft' else 'chosen_upto'
            first_nodes = {n['id']: n for n in fully_isolated[0]['nodes'] if n}
            last_nodes = {n['id']: n for n in fully_isolated[-1]['nodes'] if n}
            if set(first_nodes) != {1, 2, 3} or set(last_nodes) != {1, 2, 3}:
                problems.append('Missing node status during post-drain isolation interval')
            elif any(first_nodes[n][key] != last_nodes[n][key] for n in first_nodes):
                problems.append('A chosen/committed log advanced after two-second drain with all peer links blocked')
    last_failed_request = {}
    for i, observation in enumerate(observations):
        when = float(observation['time'])
        nodes = observation.get('nodes', [])
        by_id = {n['id']: n for n in nodes if n}
        # Same-index divergence is a finding even during the fault.
        hashes = defaultdict(set)
        for node in by_id.values():
            hashes[node['applied']].add(node['state_hash'])
        if any(len(values) > 1 for values in hashes.values()):
            hash_observations.append(dict(time=when, nodes=[{k:n.get(k) for k in ['id','applied','state_hash','requests_kept','requests_open']} for n in by_id.values()]))
            problems.append('Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application' if trial['engine']=='raft' else 'same-index state divergence in a recovery observation')
        if when < off_last:
            continue
        target = by_id.get(victim) if crash else None
        caught_up = bool(restore_watermark is not None and len(by_id) == 3 and
                         all(n.get('ready') and set(n.get('eligible', [])) == {1, 2, 3} and n['applied'] >= restore_watermark
                             for n in ([target] if crash and target else by_id.values())))
        predicates = {
            'all_ready': len(by_id) == 3 and all(n.get('ready') and not n.get('silent') for n in by_id.values()),
            'all_eligible': len(by_id) == 3 and all(set(n.get('eligible', [])) == {1, 2, 3} for n in by_id.values()),
            'prefault_watermark': watermark is not None and target is not None and target.get('applied', -1) >= watermark,
            'target_ready': target is not None and target.get('ready') and not target.get('silent'),
            'restore_frontier_ready_eligible': caught_up,
        }
        # Old samples recorded call start. A later event is a conservative
        # completion bound; new samples can carry an explicit completed_at.
        completion_bound = observation.get('completed_at')
        if completion_bound is None:
            following = [e['time'] for e in events if e['time'] > when]
            completion_bound = min(following) if following else None
        for key, holds in predicates.items():
            if not holds:
                last_failed_request[key] = observation.get('requested_at', when)
            if holds and key not in sampled:
                sampled[key] = dict(first_observed_s=when - off_last,
                                    upper_bound_s=max(0, completion_bound - off_last) if completion_bound is not None else None,
                                    lower_bound_s=max(0, last_failed_request.get(key, off_last) - off_last),
                                    timestamp='admin call start; bound includes next controller event' if 'completed_at' not in observation else 'admin response completion')
    def relative(result):
        if result is None:
            return None
        return dict(**result, after_restore_s=result['confirmed_at_s'] - (heal_ms - fault_ms) / 1000)
    return dict(problems=problems, victim=victim, fault_start_unix_ms=fault_ms, restore_unix_ms=heal_ms,
                fault_start_range_unix_ms=[on_first * 1000, on_last * 1000],
                restore_range_unix_ms=[off_first * 1000, off_last * 1000],
                fully_injected_s=off_first - on_last,
                interval_scope='kill command completion to restart command completion; approximate process downtime' if crash else 'all peer cuts active, after last block and before first restore',
                prefault_seconds=len(baseline), prefault_throughput=rate, prefault_p95_ms=p95,
                throughput_90pct=relative(service), throughput_90pct_after_restore=relative(restored),
                latency_2x_after_restore=relative(latency), throughput_and_latency_after_restore=relative(both),
                longest_completion_gap_ms=gap, readiness=sampled, prefault_applied_watermark=watermark,
                first_postrestore_survivor_applied_watermark=restore_watermark,
                complete_postfault_seconds=max(0, last), zero_completion_seconds=sum(b['completed'] == 0 for b in bins if b['second'] >= 0),
                live_hash_observations=hash_observations,bins=bins)


def audit_trial(directory):
    trial = read_json(directory / 'result.json')
    server_count, client_count = trial.get('server_count', 3), trial.get('client_count', 3)
    expected_nodes = set(range(1, server_count + 1))
    problems, warnings, clients, records, good = [], [], [], [], []
    if trial['status'] != 'passed':
        problems.append('Trial runner did not pass: ' + str(trial.get('error', trial['status'])))
    problems.extend(command_problems(directory, trial))
    check = (directory / 'check.txt').read_text()
    hashes = re.findall(r'node (\d+) applied (\d+) hash (\w+)', check)
    if len(hashes) != server_count or {int(n) for n, _, _ in hashes} != expected_nodes or len({(i, h) for _, i, h in hashes}) != 1 or 'DIVERGED' in check:
        problems.append('All requested peers do not have one independently recorded applied index and hash')
    if trial['engine'] == 'direct':
        counts = re.search(r'outcomes known: (.*?); on every node (\d+); recorded differently (\d+)', check)
        pairs = {int(n): int(c) for n, c in re.findall(r'node (\d+) (\d+)', counts[1])} if counts else {}
        if not counts or set(pairs) != expected_nodes or len(set(pairs.values()) | {int(counts[2])}) != 1 or int(counts[3]) != 0 or 'OUTCOMES AGREE' not in check:
            problems.append('Complete direct outcome inventories do not agree across all requested peers')
    after = read_json(directory / 'nodes-after.json')
    if len(after) != server_count or {n['id'] for n in after if n} != expected_nodes or not all(n and n['ready'] and not n['silent'] and set(n.get('eligible', [])) == expected_nodes for n in after):
        problems.append('Final admin sample does not include every requested peer ready')
    sampled_hashes = defaultdict(set)
    for node in after:
        if node:
            sampled_hashes[node['applied']].add(node['state_hash'])
    if any(len(values) > 1 for values in sampled_hashes.values()):
        problems.append('Same-index final admin sample state differs across peers')
    expected_config = {'plan_effort': trial['effort'], 'policy': POLICIES[trial['policy']]}
    for field in ['lease_ms', 'retain_ms']:
        flag = '--' + field.replace('_', '-')
        flags = trial.get('config_flags', [])
        if flag in flags:
            expected_config[field] = int(flags[flags.index(flag) + 1])
        elif field in trial:
            expected_config[field] = trial[field]
    if any(n and any(n.get('config', {}).get(k) != value for k, value in expected_config.items()) for n in after):
        problems.append('Final server configuration differs from intended policy, effort or lease/retention')
    starts = read_json(directory / 'load-starts.json')
    for client in range(1, client_count + 1):
        measured, raw, inside, issues, notes = measure_client(directory / f'client{client}', trial, client)
        clients.append(measured)
        records.extend(raw)
        good.extend(inside)
        problems.extend(f'client{client}: {p}' for p in issues)
        warnings.extend(f'client{client}: {p}' for p in notes)
        if starts.get(str(client)) != read_json(directory / f'client{client}/run-start.json'):
            problems.append(f'client{client}: controller and retained native timing markers differ')
    latencies = sorted(r['latency_ms'] for r in good)
    workers = [sum(c['worker_counts'][i] for c in clients) for i in range(server_count)]
    fulfilled = sum(c['fulfilled'] for c in clients)
    incident_n = sum(c['incident_completions'] for c in clients)
    started = sum(c['started'] for c in clients)
    metrics = dict(completed=len(good), started=started, failed_requests=sum(c['failed_requests'] for c in clients),
                   throughput=sum(c['throughput'] for c in clients), answered_late=sum(c['answered_late'] for c in clients),
                   censored_at_boundary=sum(c['censored_at_boundary'] for c in clients),
                   pooled_p50_ms=percentile(latencies, 50), pooled_p95_ms=percentile(latencies, 95),
                   pooled_p99_ms=percentile(latencies, 99), mean_latency_ms=statistics.mean(latencies) if latencies else None,
                   incident_completions=incident_n, fully_fulfilled_plans=fulfilled,
                   fulfilled_plans_per_s=sum(c['fulfilled'] / c['measured_s'] for c in clients),
                   fulfilled_percent=100 * fulfilled / incident_n if incident_n else None,
                   unmet_plans=incident_n - fulfilled, retried_requests=sum(c['retried'] for c in clients),
                   retries_total=sum(c['retries_total'] for c in clients),
                   retry_percent=100 * sum(c['retried'] for c in clients) / len(good) if good else None,
                   worker_counts=workers, worker_shares=[v / sum(workers) if sum(workers) else 0 for v in workers],
                   fairness=fairness(workers), warmup_failed=sum(c['warmup_failed'] for c in clients),
                   measured_s_mean=statistics.mean(c['measured_s'] for c in clients),
                   marker_start_spread_ms=max(c['measured_start_unix_ms'] for c in clients) - min(c['measured_start_unix_ms'] for c in clients))
    metrics['final_admin_applied_spread'] = max((n['applied'] for n in after if n), default=0) - min((n['applied'] for n in after if n), default=0)
    metrics['in_window_success_percent'] = 100 * len(good) / started if started else None
    metrics['eventual_success_percent'] = 100 * (started - metrics['failed_requests']) / started if started else None
    for key in ['completed', 'failed_requests', 'throughput', 'answered_late', 'unmet_plans']:
        if key in trial and not close_enough(metrics[key], trial[key]):
            problems.append(f'Trial {key} differs from independently pooled requests')
    nodes = node_metrics(directory, server_count)
    if set(map(int, nodes['nodes'])) != expected_nodes or not nodes['complete_cluster_samples']:
        problems.append('Cluster resource samples do not cover every requested server')
    recovery = None
    if trial['scenario'].endswith('-recovery'):
        recovery = recovery_metrics(trial, read_json(directory / 'recovery-events.json'), good, clients)
        problems.extend(recovery['problems'])
        if trial['scenario'] == 'crash-recovery':
            victim = recovery.get('victim')
            native = [read_json_line for line in (directory / f'node{victim}/events.jsonl').read_text().splitlines()
                      if line.strip() for read_json_line in [json.loads(line)]]
            if sum(e.get('ev') == 'start' for e in native) != 2:
                problems.append('Actual restart not corroborated by two native process start events')
    common_start = max(c['measured_start_unix_ms'] for c in clients)
    common_end = min(c['measured_end_unix_ms'] for c in clients)
    timeline = bin_completions(good, common_start, 0, max(0, math.floor((common_end - common_start) / 1000)))
    soak = None
    if trial['scenario'] == 'soak':
        width = min(60, len(timeline) // 2)
        first, last = timeline[:width], timeline[-width:]
        early = statistics.mean(b['completed'] for b in first) if first else None
        late = statistics.mean(b['completed'] for b in last) if last else None
        soak = dict(first_window_s=width, first_window_throughput=early, last_window_throughput=late,
                    throughput_change_percent=100 * (late / early - 1) if early else None,
                    rss_fitted_mb_per_min=nodes['rss_fitted_mb_per_min'])
    # Hash all analysis inputs, excluding large binary WALs retained on the lab.
    evidence = {str(p.relative_to(directory)): digest(p) for p in sorted(directory.rglob('*'))
                if p.is_file() and p.suffix in {'.csv', '.json', '.jsonl', '.txt'} and p.name != 'audit.json'}
    return dict(**{k: v for k, v in trial.items() if k not in set(metrics) | {'total_users', 'server_count', 'client_count', 'resources'}}, **metrics,
                resource_pool_size=trial.get('resources', trial.get('seed_resources')),
                execution_started_unix_s=trial['started'], execution_ended_unix_s=trial['ended'],
                total_users=client_count * trial['users'], server_count=server_count,
                client_count=client_count, audit_problems=sorted(set(problems)), warnings=warnings,
                clients=clients, resources=nodes, recovery=recovery, soak=soak, timeline=timeline,
                evidence_sha256=evidence)


GROUP_METRICS = ['throughput', 'pooled_p50_ms', 'pooled_p95_ms', 'pooled_p99_ms', 'fulfilled_plans_per_s',
                 'fulfilled_percent', 'retry_percent', 'fairness', 'in_window_success_percent',
                 'eventual_success_percent', 'cluster_cpu_mean_cores', 'cluster_peak_rss_mb', 'cluster_peak_log_mb']


def aggregate(records):
    groups = defaultdict(list)
    for trial in records:
        key = (trial['engine'], trial['scenario'], trial['policy'], trial['users'], trial['effort'],
               trial.get('server_count', 3), trial.get('client_count', 3),
               trial.get('workers', 2), trial.get('duration'), tuple(trial.get('config_flags', [])), tuple(trial.get('node_flags', [])))
        groups[key].append(trial)
    rows = []
    for key, trials in sorted(groups.items(), key=lambda item: str(item[0])):
        engine, scenario, policy, users, effort, server_count, client_count, workers, duration, config, flags = key
        # Duplicate repetition IDs / seeds are never extra independent evidence.
        identities = {(t['repetition'], t['seed']) for t in trials}
        if len(identities) != len(trials) or len({t['repetition'] for t in trials}) != len(trials):
            raise ValueError(f'Duplicate repetition or seed identity in condition {key}')
        row = dict(engine=engine, scenario=scenario, policy=policy, users_per_client=users,
                   total_users=client_count * users, server_count=server_count, client_count=client_count,
                   planner_effort=effort, workers_per_server=workers,
                   duration_s=duration, config_flags=' '.join(config), node_flags=' '.join(flags),
                   repetitions=len(trials), audit_failed=sum(bool(t['audit_problems']) for t in trials),
                   completed=sum(t['completed'] for t in trials), failed_requests=sum(t['failed_requests'] for t in trials),
                   answered_late=sum(t['answered_late'] for t in trials),
                   censored_at_boundary=sum(t['censored_at_boundary'] for t in trials),
                   unmet_plans=sum(t['unmet_plans'] for t in trials))
        for metric in GROUP_METRICS:
            stats = mean_ci([t.get(metric, t['resources'].get(metric)) for t in trials])
            row[metric + '_mean'], row[metric + '_ci95'] = stats['mean'], stats['ci95']
            row[metric + '_n'] = stats['n']
        for i in range(server_count):
            row[f'worker{i + 1}_share_mean'] = statistics.mean(t['worker_shares'][i] for t in trials)
        rows.append(row)
    return rows


def quantitative_observations(rows, records):
    """Describe point estimates and their scope without inventing a ranking."""
    observations = []
    for engine in ENGINES:
        for policy in POLICIES:
            data = sorted([r for r in rows if r['scenario'] == 'scale' and r['engine'] == engine and r['policy'] == policy and not r['audit_failed']], key=lambda r: r['total_users'])
            if not data:
                continue
            base, high = data[0], data[-1]
            peak = max(data, key=lambda r: r['throughput_mean'])
            observations.append(dict(kind='user-scale', engine=engine, policy=policy,
                                     scale_points=len(data), minimum_repetitions=min(r['repetitions'] for r in data),
                                     complete_condition_set=len(data) == 4 and all(r['repetitions'] == 3 for r in data),
                                     base_users=base['total_users'], high_users=high['total_users'],
                                     base_throughput=base['throughput_mean'], high_throughput=high['throughput_mean'],
                                     peak_throughput=peak['throughput_mean'], peak_ci95=peak['throughput_ci95'], peak_users=peak['total_users'],
                                     smallest_tested_users_at_90pct_observed_peak=min(r['total_users'] for r in data if r['throughput_mean'] >= .9 * peak['throughput_mean']),
                                     high_to_base_throughput_ratio=high['throughput_mean'] / base['throughput_mean'] if base['throughput_mean'] else None,
                                     base_p99_ms=base['pooled_p99_ms_mean'], high_p99_ms=high['pooled_p99_ms_mean'],
                                     high_to_base_p99_ratio=high['pooled_p99_ms_mean'] / base['pooled_p99_ms_mean'] if base['pooled_p99_ms_mean'] else None,
                                     high_load_worker_shares=[high[f'worker{i}_share_mean'] for i in [1, 2, 3]],
                                     high_load_fairness=high['fairness_mean'],
                                     high_load_fulfilled_percent=high['fulfilled_percent_mean']))
        data = sorted([r for r in rows if r['scenario'] == 'membership-scale' and r['engine'] == engine and not r['audit_failed']], key=lambda r: r['server_count'])
        if data:
            base, high = data[0], data[-1]
            observations.append(dict(kind='membership', engine=engine,
                                     minimum_repetitions=min(r['repetitions'] for r in data),
                                     complete_condition_set=len(data) == 3 and all(r['repetitions'] == 3 for r in data),
                                     base_servers=base['server_count'], high_servers=high['server_count'],
                                     base_throughput=base['throughput_mean'], high_throughput=high['throughput_mean'],
                                     throughput_ratio=high['throughput_mean'] / base['throughput_mean'] if base['throughput_mean'] else None,
                                     base_p99_ms=base['pooled_p99_ms_mean'], high_p99_ms=high['pooled_p99_ms_mean'],
                                     p99_ratio=high['pooled_p99_ms_mean'] / base['pooled_p99_ms_mean'] if base['pooled_p99_ms_mean'] else None,
                                     high_fairness=high['fairness_mean']))
        stress = [r for r in rows if r['scenario'] == 'stress' and r['engine'] == engine and not r['audit_failed']]
        for r in stress:
            observations.append(dict(kind='stress', engine=engine, repetitions=r['repetitions'],
                                     throughput=r['throughput_mean'], throughput_ci95=r['throughput_ci95'],
                                     p99_ms=r['pooled_p99_ms_mean'], failed_requests=r['failed_requests'],
                                     answered_late=r['answered_late'], censored_at_boundary=r['censored_at_boundary'],
                                     completed=r['completed'], fulfilled_plans_per_s=r['fulfilled_plans_per_s_mean']))
        for r in [t for t in records if t['engine'] == engine and t['scenario'] == 'soak' and not t['audit_problems']]:
            observations.append(dict(kind='soak', engine=engine, **r['soak'],
                                     measured_s=r['measured_s_mean'], peak_rss_mb=r['resources']['cluster_peak_rss_mb'],
                                     first_rss_mb=next((b['rss_mb'] for b in r['resources']['series'] if b['nodes'] == 3), None),
                                     last_rss_mb=next((b['rss_mb'] for b in reversed(r['resources']['series']) if b['nodes'] == 3), None),
                                     failed_requests=r['failed_requests'], answered_late=r['answered_late']))
    return observations


def observation_text(observation):
    r = observation
    prefix = TITLES[r['engine']]
    if r['kind'] == 'user-scale':
        precision = ' ± ' + display(r['peak_ci95']) + ' (95% trial interval)' if r['peak_ci95'] is not None else '; no interval from a single trial'
        scope = 'Complete three-repetition scale set.' if r['complete_condition_set'] else 'Partial scale set; these are provisional observed points.'
        return (f"{prefix}, {r['policy']}: highest observed mean {display(r['peak_throughput'])} completed/s at {r['peak_users']} users{precision}. "
                f"The smallest tested load reaching 90% of that observed point maximum was {r['smallest_tested_users_at_90pct_observed_peak']} users. "
                f"From {r['base_users']} to {r['high_users']} users, throughput changed {display(r['high_to_base_throughput_ratio'], 2)}× "
                f"and p99 changed from {display(r['base_p99_ms'])} to {display(r['high_p99_ms'])} ms "
                f"({display(r['high_to_base_p99_ratio'], 2)}×). At the largest observed load, worker shares were "
                + ' / '.join(f'{100 * s:.1f}%' for s in r['high_load_worker_shares'])
                + f"; Jain fairness {display(r['high_load_fairness'], 3)}; fully fulfilled incident plans {display(r['high_load_fulfilled_percent'])}%. {scope}")
    if r['kind'] == 'membership':
        return (f"{prefix}: {r['base_servers']}→{r['high_servers']} physical servers changed mean throughput from "
                f"{display(r['base_throughput'])} to {display(r['high_throughput'])} completed/s ({display(r['throughput_ratio'], 2)}×), "
                f"and mean trial p99 from {display(r['base_p99_ms'])} to {display(r['high_p99_ms'])} ms ({display(r['p99_ratio'], 2)}×). "
                f"Jain fairness at {r['high_servers']} servers: {display(r['high_fairness'], 3)}. "
                + ('All three repetitions are present at each membership.' if r['complete_condition_set'] else 'Partial membership evidence; point estimates are provisional.'))
    if r['kind'] == 'stress':
        return (f"{prefix}, 3072 users: {display(r['throughput'])} completed/s, mean trial p99 {display(r['p99_ms'])} ms, "
                f"{r['failed_requests']} failed and {r['answered_late']} successful late answers across {r['repetitions']} trial(s); "
                f"{r['censored_at_boundary']} requests were unanswered at the measured boundary. "
                f"Fully fulfilled incident plans: {display(r['fulfilled_plans_per_s'])}/s. Late answers are retained separately from failed requests.")
    if r['kind'] == 'soak':
        return (f"{prefix}, one {r['measured_s'] / 60:.1f}-minute effort-3000 run: first/last {r['first_window_s']}-second throughput "
                f"{display(r['first_window_throughput'])} / {display(r['last_window_throughput'])} completed/s "
                f"({display(r['throughput_change_percent'])}% change). All-server RSS first/last "
                f"{display(r['first_rss_mb'])} / {display(r['last_rss_mb'])} MiB, peak {display(r['peak_rss_mb'])} MiB; "
                f"observed RSS fit {display(r['rss_fitted_mb_per_min'], 2)} MiB/min. "
                'This includes state retained for 30 minutes and does not identify a memory leak; one run provides no confidence interval.')
    raise ValueError('Unknown quantitative observation kind')


def clock_audit(path, expected_hosts):
    """Recompute offset intervals from timestamp exchanges, not copied claims."""
    raw = read_json(path)
    problems, intervals = [], {}
    if set(raw['hosts']) != set(expected_hosts):
        problems.append('Clock audit does not cover all six experiment hosts')
    for host, result in raw['hosts'].items():
        bounds = []
        for sample in result['samples']:
            start, end, remote = sample['reference_started_ns'], sample['reference_finished_ns'], sample['remote_unix_ns']
            if end < start:
                problems.append(f'{host}: negative reference round-trip interval')
            low, high = (remote - end) / 1e6, (remote - start) / 1e6
            bounds.append((low, high))
            if abs(low - sample['offset_low_ms']) > 1e-6 or abs(high - sample['offset_high_ms']) > 1e-6:
                problems.append(f'{host}: reported offset bounds differ from raw exchange')
        if not bounds:
            problems.append(f'{host}: no clock samples')
            continue
        low, high = max(a for a, _ in bounds), min(b for _, b in bounds)
        intervals[host] = [low, high]
        if low > high:
            problems.append(f'{host}: no consistent intersection across sampled clock exchanges')
        if any(abs(a - b) > 1e-6 for a, b in zip([low, high], result['intersected_offset_interval_ms'])):
            problems.append(f'{host}: reported intersection differs from independently computed bounds')
    span = max((b for _, b in intervals.values()), default=0) - min((a for a, _ in intervals.values()), default=0)
    if abs(span - raw['conservative_pairwise_interval_width_ms']) > 1e-6:
        problems.append('Reported across-host clock offset span differs from raw intervals')
    return dict(file=path.name, sha256=digest(path), collected_unix_ms=raw.get('collected_unix_ms'),
                max_possible_pairwise_offset_ms=span, intervals_ms=intervals,
                scope=raw.get('scope'), problems=problems)


def provenance_audit(identities, hosts):
    problems = []
    if set(identities) != set(hosts):
        problems.append('Binary provenance does not cover the exact six lab hosts')
    for host in hosts:
        for engine in ['raft', 'direct']:
            identity = identities.get(host, {}).get(engine, {})
            if identity.get('node_source_revision') != REVISIONS[engine]:
                problems.append(f'{host}/{engine}: unexpected node source revision')
            for name in ['rm-node', 'rm-load', 'rm-ctl', 'rm-audit-log', 'load_source_sha256']:
                if not re.fullmatch(r'[0-9a-f]{64}', identity.get(name, '')):
                    problems.append(f'{host}/{engine}: missing measured {name} SHA-256')
    for engine in ['raft', 'direct']:
        sources = {identities.get(host, {}).get(engine, {}).get('load_source_sha256') for host in hosts}
        if len(sources) != 1:
            problems.append(f'{engine}: timing-instrumented client source differs across hosts')
    return problems


def write_csv(path, rows):
    if not rows:
        return
    keys = list(dict.fromkeys(k for row in rows for k in row))
    with path.open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=keys)
        writer.writeheader()
        writer.writerows(rows)


def figures(rows, records, out):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.spines.top': False,
                         'axes.spines.right': False, 'axes.titleweight': 'bold', 'svg.fonttype': 'none'})
    generated = []
    policy_colors = {'metric': '#218678', 'random': '#df7055', 'static': '#5279ba'}
    for metric, ylabel, name in [('throughput', 'Completed requests / s', 'scale-throughput.svg'),
                                ('pooled_p99_ms', 'Mean trial p99 latency (ms)', 'scale-latency.svg'),
                                ('fulfilled_plans_per_s', 'Fully fulfilled incident plans / s', 'scale-fulfilled.svg'),
                                ('cluster_cpu_mean_cores', 'Mean utilized process CPU cores, all 3 servers', 'scale-cpu.svg'),
                                ('cluster_peak_rss_mb', 'Peak sampled server RSS, all 3 nodes (MiB)', 'scale-memory.svg')]:
        if not any(r['scenario']=='scale' for r in rows):continue
        fig, axes = plt.subplots(1, 3, figsize=(14, 4.2), layout='constrained', sharey=True)
        for ax, engine in zip(axes, ENGINES):
            for policy, color in policy_colors.items():
                data = sorted([r for r in rows if r['scenario'] == 'scale' and r['engine'] == engine and r['policy'] == policy], key=lambda r: r['total_users'])
                if data:
                    ax.errorbar([r['total_users'] for r in data], [r[metric + '_mean'] for r in data],
                                yerr=[r[metric + '_ci95'] or 0 for r in data], marker='o',
                                color=color, capsize=3, linewidth=1.8, label=policy)
            ax.set(title=TITLES[engine], xlabel='Concurrent users across 3 client PCs', xscale='log')
            ax.set_xscale('log', base=2)
            ax.set_xticks([12, 96, 384, 1536], ['12', '96', '384', '1,536'])
            ax.grid(alpha=.17)
            ax.set_ylim(bottom=0)
            if ax.lines:
                ax.legend(frameon=False)
        axes[0].set_ylabel(ylabel)
        fig.suptitle('Fixed membership: 3 servers · effort 300 · error bars: trial-level 95% t intervals')
        fig.savefig(out / name)
        plt.close(fig)
        generated.append(name)
    stress = [r for r in records if r['scenario'] == 'stress']
    if stress:
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), layout='constrained')
        for engine in ENGINES:
            trials = [r for r in stress if r['engine'] == engine]
            for r in trials:
                axes[0].plot([b['second'] for b in r['timeline']], [b['completed'] for b in r['timeline']], color=COLORS[engine], alpha=.55, linewidth=1)
            if trials:
                axes[0].plot([], [], color=COLORS[engine], label=TITLES[engine])
            for i, r in enumerate(trials):
                x = ENGINES.index(engine) + (i - 1) * .13
                axes[1].scatter(x, r['pooled_p99_ms'], color=COLORS[engine], s=45)
        axes[0].set(xlabel='Complete measured second (common client window)', ylabel='Completed requests / s', title='3,072 closed-loop users')
        axes[0].legend(frameon=False)
        axes[1].set(xticks=range(3), xticklabels=[TITLES[e] for e in ENGINES], ylabel='Pooled trial p99 latency (ms)', title='Every stress repetition shown')
        for ax in axes:
            ax.grid(alpha=.17)
        name = 'stress.svg'
        fig.savefig(out / name)
        plt.close(fig)
        generated.append(name)
    recovery = [r for r in records if r.get('recovery') and r['recovery'].get('bins')]
    if recovery:
        fig, axes = plt.subplots(2, 3, figsize=(14, 7.8), layout='constrained', sharex=True)
        for row, scenario in enumerate(['crash-recovery', 'quorum-recovery']):
            for col, engine in enumerate(ENGINES):
                ax = axes[row][col]
                for r in [t for t in recovery if t['engine'] == engine and t['scenario'] == scenario]:
                    rec = r['recovery']
                    ax.plot([b['second'] + .5 for b in rec['bins']], [100 * b['completed'] / rec['prefault_throughput'] for b in rec['bins']], color=COLORS[engine], alpha=.65)
                    ax.axvspan(0, (rec['restore_unix_ms'] - rec['fault_start_unix_ms']) / 1000, color='#df7055', alpha=.045)
                ax.axhline(90, color='#687784', linestyle='--', linewidth=.8)
                ax.axvline(0, color='#223750', linewidth=.8)
                ax.set(title=TITLES[engine] + (' · process crash' if row == 0 else ' · all peer links cut'), xlabel='Seconds from completed fault injection')
                ax.grid(alpha=.17)
                ax.set_ylim(bottom=0)
        axes[0][0].set_ylabel('% of own prefault throughput')
        axes[1][0].set_ylabel('% of own prefault throughput')
        name = 'recovery.svg'
        fig.savefig(out / name)
        plt.close(fig)
        generated.append(name)
    soaks = [r for r in records if r['scenario'] == 'soak']
    if soaks:
        fig, axes = plt.subplots(2, 1, figsize=(12, 7), layout='constrained')
        for r in soaks:
            engine = r['engine']
            # Five-second non-overlapping means make the ten-minute trend readable.
            bins = r['timeline']
            windows = [bins[i:i + 5] for i in range(0, len(bins) - 4, 5)]
            axes[0].plot([w[0]['second'] / 60 for w in windows], [statistics.mean(b['completed'] for b in w) for w in windows], color=COLORS[engine], label=TITLES[engine])
            series = r['resources']['series']
            axes[1].plot([b['second'] / 60 for b in series if b['nodes'] == 3], [b['rss_mb'] for b in series if b['nodes'] == 3], color=COLORS[engine])
        axes[0].set(ylabel='Completed requests / s (5 s means)', title='10 minute runs · 48 users · effort 3000 · one trial per engine')
        axes[0].legend(frameon=False)
        axes[1].set(xlabel='Measured minutes', ylabel='All-server sampled RSS (MiB)')
        for ax in axes:
            ax.grid(alpha=.17)
            ax.set_ylim(bottom=0)
        name = 'soak.svg'
        fig.savefig(out / name)
        plt.close(fig)
        generated.append(name)
    membership = [r for r in rows if r['scenario'] == 'membership-scale']
    if membership:
        fig, axes = plt.subplots(1, 3, figsize=(14, 4.3), layout='constrained')
        for ax, metric, label in zip(axes, ['throughput', 'pooled_p99_ms', 'fairness'],
                                    ['Completed requests / s', 'Mean trial p99 latency (ms)', 'Jain worker fairness']):
            for engine in ENGINES:
                data = sorted([r for r in membership if r['engine'] == engine], key=lambda r: r['server_count'])
                if data:
                    ax.errorbar([r['server_count'] for r in data], [r[metric + '_mean'] for r in data],
                                yerr=[r[metric + '_ci95'] or 0 for r in data], color=COLORS[engine],
                                label=TITLES[engine], marker='o', capsize=3)
            ax.set(xlabel='Physical server PCs', ylabel=label, xticks=[3, 4, 5])
            ax.grid(alpha=.17)
            ax.set_ylim(bottom=0)
        axes[0].legend(frameon=False)
        fig.suptitle('Membership scaling · 1,024 users · one dedicated client PC · effort 300')
        name = 'membership-scale.svg'
        fig.savefig(out / name)
        plt.close(fig)
        generated.append(name)
    return generated


METHODOLOGY = """This campaign uses three physical server PCs and three physical client PCs. Scaling changes closed-loop concurrent users, not replica membership or geographic distribution. At saturation, closed-loop clients wait rather than maintain an independently scheduled arrival rate; these latency results do not measure open-loop queueing or correct for coordinated omission.

Each scaling condition has three fresh-cluster repetitions, paired workload seeds by repetition, and shuffled trial order. Latency percentiles pool successful in-window requests from the three clients within each trial. Condition estimates average independent trial values; two-sided 95% Student-t intervals use n=3 and two degrees of freedom. Client streams and individual requests are not independent repetitions. Intervals can be wide and do not establish a universal method ranking. Soak conditions have one run each and no confidence interval.

Native requests carry start_ms relative to the end of their own warm-up. An additive run-start.json marker records a Unix-millisecond timestamp before users spawn. The report aligns each client by load_started_unix_ms + warmup_ms. The marker is captured after output-directory creation, whereas the monotonic request clock starts just before that creation; this unmeasured local setup offset is an additional alignment uncertainty. NTP-synchronized status, sampled clock-offset bounds and marker granularity do not establish exact request-wall alignment or a continuous drift bound. Recovery timing includes these uncertainties, controller/SSH delay, and one-second bins. SIGKILL timestamps are recorded after the remote signal command returns, not at the exact kernel termination instant. Restart timestamps likewise follow the remote launch command, rather than marking the exact process start. Proxy control timestamps bound the gradual application and removal of the six directed cuts.

Throughput sums the three independently recomputed client completion rates. Successful requests must start in the measured window and finish by its end (native CSV rounding tolerance: 1 ms). Successful answers after the window are counted separately. Boundary-censored requests include all requests still unanswered at window close, including eventual failures. Failed requests, warm-up failures, retries and unmet resource needs are retained; zero request failures does not mean every incident obtained all requested resources. Fully fulfilled plans/s counts incident responses with zero unmet needs, excluding offer responses.

Recovery uses complete one-second bins in the intersection of the three measured client windows. The baseline is the last ten available complete seconds before injection. Service return requires three consecutive bins at or above 90% of that trial's prefault completion rate; latency return requires three bins with a nonempty p95 at or below twice its prefault pooled p95. Both window start and its confirming end are recorded. After-restore searches start at the first complete bin following final restore. A null result means the finite observed window did not demonstrate that criterion, not infinite recovery. Ready, eligibility and prefault-watermark catch-up are separate sampled admin observations. Catching a prefault index is not catching a moving live frontier. Final convergence is checked only after load ends.

Resource use comes from client1's node sampler only, avoiding triplicate cluster samples. CPU is process CPU time differentiated over sampled wall time, expressed as utilized cores; reset intervals are excluded. For restart trials this is the mean over observed non-reset intervals, rather than a whole-trial average that includes downtime. Observed CPU seconds and sampled durations are retained per node. RSS is sampled resident memory, not allocator usage, and log_bytes measures retained log size, not disk write bandwidth or total storage including snapshots. Missing-node samples are excluded from whole-cluster memory peaks. Soak RSS trend is an observed linear fit, not proof of a memory leak.

All methods use two planner workers per server, 500 ms leases, 30 minute retained outcomes, 3000 seeded cloud resources or 1000 owners per directory client, and snapshot interval 2000. Scale/stress/recovery effort is 300; ten-minute soak effort is 3000 and must not be pooled with the lighter workload. Fault trials alone use fixed-destination frame proxies. Peer isolation leaves clients, admin and resource owners reachable, and does not emulate a NIC or switch failure. SIGKILL preserves the original WAL directory; it is not a power-loss or disk-loss test.

The separate membership experiment varies physical server PCs from three to four to five, while holding one dedicated sixth-PC client at 1024 closed-loop users, effort 300, 3000 resources, and 25 measured seconds after five warm-up seconds. Each configuration has three independently restarted repetitions. The controller PC also hosts server four when membership is four or five. More servers also add planner workers and physical CPU capacity; this measures the deployed system as membership grows, not consensus overhead in isolation. One client can become a bottleneck. These results are kept separate from the three-client user-scaling conditions.

Raft node source is pinned to 09c328a2ab3f842f3c4a012ccea4804a463f6686; Paxos/direct nodes are pinned to 60e1a26ba763796314a6731cfeb410b213971be7. Native load clients only add the timing marker; per-host binary and source hashes are retained. This compares these implementations and request paths, not a controlled consensus-only microbenchmark. Direct replies can precede background replicated durability. Resource-owner grants remain volatile across owner restart and are not fenced across incarnations. These experiments neither prove history linearizability nor crash-safe owner leases. Retained WAL replay has its own scope and results in storage-audit.json; final equal-state fingerprints alone do not prove durable history."""


def display(value, decimals=1):
    return 'not demonstrated' if value is None else f'{value:,.{decimals}f}'


def publish(evidence, out, provenance=None, interim=False, topology=None, allow_findings=False):
    manifest = read_json(evidence / 'manifest.json')
    diagnostic_retest=manifest.get('kind')=='physical-raft-status-diagnostic-retest'
    methodology=METHODOLOGY
    if diagnostic_retest:
        methodology='''This separate six-trial retest repeats every Raft recovery condition from the primary campaign: quorum isolation and leader SIGKILL/restart, each with three repetitions. It preserves each original condition's seed, workload, policy, effort, duration, warm-up, worker count, resources, lease, retention and compaction settings. Three physical servers serve three clients with 128 users each, effort 300, five-second warm-up and a 50-second measurement window.

The historical Raft source is 09c328a2ab3f842f3c4a012ccea4804a463f6686 plus one diagnostic correction: NodeStatus.applied reports self.sm.applied, matching the state machine that supplied its hash. The old value used the Raft core's already-queued apply frontier, before the event batch was consumed by the state machine. An isolated regression fails on the old field and passes on the corrected field on all six lab PCs. Agreement, planning, persistence and client binaries are unchanged. Source and binary identities retain the diagnostic variant separately.

Original findings remain in the primary report. Corrected retests are separate observations and are never pooled as extra repetitions of the original measurements. Request counts and latency percentiles are independently recomputed from all three native CSVs per trial. Late answers and unmet needs remain visible. Confidence intervals use the three complete trials, not clients or requests.

Recovery definitions and limitations match the primary report: three complete one-second bins at 90% of prefault throughput, and a separate p95 criterion at twice prefault latency. Node readiness, eligibility and a captured catch-up frontier are sampled separately. Native start markers have filesystem/setup and wall-clock alignment uncertainty; controller timing and one-second bins add uncertainty. No submillisecond recovery precision is claimed.

Peer proxies cut only directed server links, leaving clients, admin and resource owners reachable. SIGKILL preserves the original WAL and does not establish power-loss durability. Final replica convergence and stopped retained-log replay are checked separately. This is a finite diagnostic retest, not a proof of history linearizability or arbitrary fault tolerance.'''
    records, errors = [], []
    campaigns = [(evidence, manifest)]
    if topology:
        campaigns.append((topology, read_json(topology / 'manifest.json')))
    for root, plan in campaigns:
        for trial in plan['plan']:
            directory = root / trial['id']
            if not (directory / 'result.json').exists():
                continue
            try:
                measured = audit_trial(directory)
                recorded=read_json(directory / 'result.json')
                if read_json(directory / 'trial.json') != trial or any(recorded.get(key) != value for key, value in trial.items()):
                    measured['audit_problems'].append('Recorded trial identity or parameters differ from immutable campaign manifest')
                records.append(measured)
            except (OSError, ValueError, KeyError, TypeError) as error:
                errors.append(dict(id=trial['id'], error=str(error)))
    failures = [r for r in records if r['audit_problems']]
    identities = read_json(provenance) if provenance else {}
    issues = provenance_audit(identities, manifest['cloud'] + manifest['clients']) if provenance else ['Binary provenance file not supplied']
    topology_identities = {}
    if topology:
        identity_path = topology / 'source-identities.json'
        if identity_path.exists():
            topology_identities = read_json(identity_path)
            issues.extend('Membership: ' + p for p in provenance_audit(topology_identities, manifest['cloud'] + manifest['clients']))
            if topology_identities != identities:
                issues.append('Membership and primary per-host binary/source provenance differ')
        else:
            issues.append('Membership binary provenance file not supplied')
    environment = read_json(evidence / 'environment.json')
    ntp = {host: 'NTPSynchronized=yes' in environment.get(host, '') for host in manifest['cloud'] + manifest['clients']}
    if not all(ntp.values()):
        issues.append('One or more lab hosts did not report NTP synchronization at preflight')
    clocks = [clock_audit(path, manifest['cloud'] + manifest['clients']) for path in sorted(evidence.glob('clock-audit-stream-*.json'))]
    for clock in clocks:
        issues.extend(clock['file'] + ': ' + p for p in clock['problems'])
    if topology:
        topology_environment = read_json(topology / 'environment.json')
        if any('NTPSynchronized=yes' not in topology_environment.get(h, '') for h in manifest['cloud'] + manifest['clients']):
            issues.append('Membership-scaling preflight lacks six-host NTP synchronization')
    planned = sum(len(plan['plan']) for _, plan in campaigns)
    finished = len(records) + len(errors) == planned
    verified = finished and not (failures or errors or issues)
    status = 'verified' if verified else 'completed-with-findings' if finished else 'interim'
    rows = aggregate(records)
    observations = quantitative_observations(rows, records)
    totals = dict(trials=len(records), planned=planned, client_streams=sum(r['client_count'] for r in records),
                  audited_trials=sum(not r['audit_problems'] for r in records),
                  audit_failed=len(failures), unreadable_trials=len(errors),
                  completed=sum(r['completed'] for r in records), failed_requests=sum(r['failed_requests'] for r in records),
                  answered_late=sum(r['answered_late'] for r in records),
                  censored_at_boundary=sum(r['censored_at_boundary'] for r in records),
                  fully_fulfilled_plans=sum(r['fully_fulfilled_plans'] for r in records),
                  unmet_plans=sum(r['unmet_plans'] for r in records),
                  measured_trial_seconds=sum(r['measured_s_mean'] for r in records),
                  measured_server_seconds=sum(r['measured_s_mean'] * r['server_count'] for r in records),
                  measured_client_stream_seconds=sum(c['measured_s'] for r in records for c in r['clients']),
                  user_scale=[12, 96, 384, 1536], stress_users=3072,
                  primary_server_count=3, primary_client_count=3,
                  membership_trials=sum(r['scenario'] == 'membership-scale' for r in records))
    totals['uncalibrated_client_start_markers'] = sum(not c['marker_setup_offset_calibrated'] for r in records for c in r['clients'])
    totals['campaign_execution_span_seconds'] = max((r['execution_ended_unix_s'] for r in records), default=0) - min((r['execution_started_unix_s'] for r in records), default=0)
    summary = dict(status=status, totals=totals, conditions=rows, campaign_problems=issues,
                   unreadable_trials=errors, ntp_synchronized_at_preflight=ntp,
                   quantitative_observations=observations, clock_alignment=clocks,
                   recovery=[dict(id=r['id'], engine=r['engine'], scenario=r['scenario'], repetition=r['repetition'],
                                  audit_problems=r['audit_problems'], **r['recovery']) for r in records if r['recovery']],
                   soaks=[dict(id=r['id'], engine=r['engine'], **r['soak']) for r in records if r['soak']],
                   methodology=methodology, revisions=REVISIONS)
    out.mkdir(parents=True, exist_ok=True)
    plots = figures(rows, records, out)
    summary['figures'] = plots
    (out / 'summary.json').write_text(json.dumps(summary, indent=2, allow_nan=False) + '\n')
    (out / 'audit.json').write_text(json.dumps(dict(status=status, totals=totals, campaign_problems=issues,
                                                  unreadable_trials=errors, provenance=identities,
                                                  topology_provenance=topology_identities,
                                                  manifests_sha256={str(root): digest(root / 'manifest.json') for root, _ in campaigns},
                                                  environments_sha256={str(root): digest(root / 'environment.json') for root, _ in campaigns},
                                                  clock_alignment=clocks,
                                                  trials=records), indent=2, allow_nan=False) + '\n')
    write_csv(out / 'conditions.csv', rows)
    write_csv(out / 'trials.csv', [{k: v for k, v in r.items() if not isinstance(v, (dict, list))} for r in records])
    design=('This separate six-trial diagnostic retest repeats both Raft recovery conditions with three repetitions. It changes only the status applied-index field to match the hashed state-machine frontier. All original findings and performance measurements remain in the parent report; these retests are not pooled into its condition estimates.' if diagnostic_retest else
            'Primary-campaign membership remains three servers. User scale is 12, 96, 384 and 1536 across three client PCs; stress uses 3072 users. Scale windows are 20 seconds, stress 90 seconds, recovery 50 seconds, and each soak 10 minutes. The primary campaign contains 108 scale trials, 9 stress trials, 18 recovery trials and 3 soak trials. '+('A separate 27-trial experiment varies membership across three, four and five physical servers at a constant 1024 users on one dedicated client.' if topology else 'Membership-scaling evidence has not been included in this report.')+' Finite measured results and original raw evidence are kept separately from earlier correctness campaigns.')
    text = f'''# Physical performance, scale and recovery

Status: **{status}**. {totals['trials']} / {totals['planned']} trials audited; {totals['client_streams']} client streams; {totals['completed']:,} in-window completions; {totals['failed_requests']:,} failed requests; {totals['answered_late']:,} successful late answers; {totals['unmet_plans']:,} incident plans with unmet needs. {totals['audit_failed']} trial audit findings and {len(errors)} unreadable trial records. Source/provenance findings: {len(issues)}.

{design}

## Observed performance

Point ratios below compare observed means. They have no ratio confidence interval and do not establish a universal method ranking. Wider trial intervals and the full condition table should be read alongside them.

'''
    for observation in observations:
        text += '- ' + observation_text(observation) + '\n'
    text += '''
## Condition measurements

| Engine | Condition | Policy | Servers / clients | Users | n | Completed/s mean ± 95% CI | Trial p99 mean (ms) | Fully fulfilled plans/s | Failed |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
'''
    for r in rows:
        rate = display(r['throughput_mean'])
        if r['throughput_ci95'] is not None:
            rate += ' ± ' + display(r['throughput_ci95'])
        text += f"| {r['engine']} | {r['scenario']} | {r['policy']} | {r['server_count']} / {r['client_count']} | {r['total_users']} | {r['repetitions']} | {rate} | {display(r['pooled_p99_ms_mean'])} | {display(r['fulfilled_plans_per_s_mean'])} | {r['failed_requests']} |\n"
    text += '\n## Recovery observations\n\n'
    text += '| Engine / fault / repetition | Recorded control interval (s) | Post-restore throughput criterion confirmed (s) | Post-restore throughput + latency criterion (s) | Longest completion gap (ms) |\n|---|---:|---:|---:|---:|\n'
    for r in summary['recovery']:
        rate, both = r.get('throughput_90pct_after_restore'), r.get('throughput_and_latency_after_restore')
        text += f"| {r['engine']} / {r['scenario']} / {r['repetition']} | {display(r.get('fully_injected_s'), 2)} | {display(rate['after_restore_s'] if rate else None, 2)} | {display(both['after_restore_s'] if both else None, 2)} | {display(r.get('longest_completion_gap_ms'))} |\n"
    if clocks:
        text += '\n## Clock alignment at sampled instants\n\n'
        for clock in clocks:
            text += f"- `{clock['file']}`: raw exchange intervals independently bound the maximum possible pairwise clock offset at {clock['max_possible_pairwise_offset_ms']:.3f} ms for that sampled batch. This is not a continuous campaign-wide drift bound.\n"
    if issues or errors or failures:
        text += '\n## Audit findings\n\n'
        for issue in issues:
            text += '- ' + issue + '\n'
        for error in errors:
            text += f"- `{error['id']}`: {error['error']}\n"
        for r in failures:
            text += f"- `{r['id']}`: " + '; '.join(r['audit_problems']) + '\n'
    text += '\n## Methodology and limits\n\n' + methodology + '\n'
    (out / 'report.md').write_text(text)
    rows_html = ''.join('<tr>' + ''.join('<td>' + html.escape(str(v)) + '</td>' for v in [TITLES[r['engine']], r['scenario'], r['policy'], f"{r['server_count']} / {r['client_count']}", r['total_users'], r['repetitions'], display(r['throughput_mean']) + (' ± ' + display(r['throughput_ci95']) if r['throughput_ci95'] is not None else ''), display(r['pooled_p99_ms_mean']), display(r['fulfilled_plans_per_s_mean']), r['failed_requests']]) + '</tr>' for r in rows)
    header_scope = 'User scale: three servers and three clients. Membership scale: three to five servers and one dedicated client.' if topology else 'Three servers, three clients.'
    body = f'''<header><p class="eyebrow">RESCUEMESH · SIX PHYSICAL PCS</p><h1>Performance under load.<br>Recovery under failure.</h1><p>{header_scope} Independently recomputed from native request histories.</p><span class="badge">{html.escape(status)} · {totals['trials']}/{totals['planned']} trials</span></header><main>
<div class="stats"><article><strong>{totals['completed']:,}</strong><span>in-window completions</span></article><article><strong>{totals['failed_requests']:,}</strong><span>failed requests</span></article><article><strong>{totals['answered_late']:,}</strong><span>successful late answers</span></article><article><strong>{totals['fully_fulfilled_plans']:,}</strong><span>fully fulfilled incident plans</span></article></div>
<p><a href="report.md">Methodology &amp; findings</a> · <a href="summary.json">Summary JSON</a> · <a href="conditions.csv">Condition CSV</a> · <a href="trials.csv">Trial CSV</a> · <a href="audit.json">Independent evidence audit</a> · <a href="../">Earlier physical campaigns</a></p>
<aside>{html.escape(design)}</aside>'''
    body+='<p><a href="../verification.md">Combined verification</a> · <a href="storage-audit.json">Stopped storage audit</a></p>' if diagnostic_retest else '<p><a href="verification.md">Verification, diagnostic findings and limits</a> · <a href="raft-status-retest/">Corrected Raft recovery retest</a> · <a href="storage-audit.json">Primary storage audit</a> · <a href="topology-storage-audit.json">Membership storage audit</a></p>'
    if failures:
        body+='<aside><strong>Audit findings remain explicit.</strong> '+str(len(failures))+' trials contain incomparable historical Raft live diagnostic pairs. See the <a href="verification.md">diagnostic investigation and retest verification</a>; the original observations are retained in audit.json.</aside>'
    for name in plots:
        titles = {'scale-throughput.svg': 'Concurrent-user scale', 'stress.svg': 'Stress at 3,072 users',
                  'recovery.svg': 'Service return and replica catch-up', 'soak.svg': 'Ten minutes under sustained work',
                  'membership-scale.svg': 'Scaling physical server membership'}
        if name in titles:
            body += '<h2>' + titles[name] + '</h2>'
        body += f'<figure><a href="{name}"><img src="{name}" alt="{html.escape(name.removesuffix(".svg").replace("-", " "))}"></a></figure>'
        kinds = {'scale-throughput.svg': 'user-scale', 'stress.svg': 'stress', 'soak.svg': 'soak', 'membership-scale.svg': 'membership'}
        if name in kinds:
            chosen = [r for r in observations if r['kind'] == kinds[name] and r.get('policy', 'metric') == 'metric']
            body += '<ul>' + ''.join('<li>' + html.escape(observation_text(r)) + '</li>' for r in chosen) + '</ul>'
        if name == 'recovery.svg':
            body += '<p>Service return requires three full one-second bins. Ready and catch-up are separate admin observations; see the JSON for their sampling bounds. A missing criterion means this finite window did not demonstrate it.</p><div class="table"><table><thead><tr><th>Engine / fault / repetition</th><th>Control interval (s)</th><th>Throughput return (s after restore)</th><th>Throughput + latency (s)</th><th>Longest answer gap (ms)</th></tr></thead><tbody>'
            for r in summary['recovery']:
                rate, both = r.get('throughput_90pct_after_restore'), r.get('throughput_and_latency_after_restore')
                values = [f"{r['engine']} / {r['scenario']} / {r['repetition']}", display(r.get('fully_injected_s'), 2),
                          display(rate['after_restore_s'] if rate else None, 2),
                          display(both['after_restore_s'] if both else None, 2), display(r.get('longest_completion_gap_ms'))]
                body += '<tr>' + ''.join('<td>' + html.escape(v) + '</td>' for v in values) + '</tr>'
            body += '</tbody></table></div>'
    body += '<h2>All measured conditions</h2><div class="table"><table><thead><tr><th>Engine</th><th>Condition</th><th>Policy</th><th>Servers / clients</th><th>Users</th><th>n</th><th>Completed/s ± 95% CI</th><th>Trial p99 (ms)</th><th>Fulfilled plans/s</th><th>Failed</th></tr></thead><tbody>' + rows_html + '</tbody></table></div><details><summary>How to read these results</summary>' + ''.join('<p>' + html.escape(p) + '</p>' for p in methodology.split('\n\n')) + '</details></main>'
    style = '''body{margin:0;color:#21354d;background:#f5f7fa;font:15px/1.65 system-ui,sans-serif}header{background:#142b45;color:#fff;padding:56px max(24px,calc((100vw - 1200px)/2))}header h1{font-size:clamp(32px,4vw,56px);letter-spacing:-.035em;line-height:1.12;margin:16px 0}header p{color:#cad7e4;max-width:760px}.eyebrow{font-size:12px;letter-spacing:.16em;font-weight:700}.badge{display:inline-block;background:#25435e;border:1px solid #49627a;border-radius:24px;padding:7px 15px}main{max-width:1200px;margin:32px auto;padding:0 24px 56px}.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:16px}.stats article{background:#fff;border:1px solid #dfe6ee;padding:22px;border-radius:14px}.stats strong{display:block;font-size:30px;letter-spacing:-.04em}.stats span{font-size:12px;color:#617385}a{color:#216d86}aside{border-left:4px solid #df7055;padding:12px 20px;background:#fff5ef;margin:24px 0}figure{margin:24px 0;background:#fff;border:1px solid #dfe6ee;border-radius:14px;padding:16px}img{display:block;width:100%;height:auto}table{border-collapse:collapse;width:100%;font-size:13px;background:white}th,td{text-align:left;padding:12px 10px;border-bottom:1px solid #e3e9ef;white-space:nowrap}th{background:#eaf0f5}h2{font-size:24px;letter-spacing:-.025em;margin-top:40px}.table{overflow:auto;border:1px solid #dfe6ee;border-radius:12px}details{margin-top:28px;background:#fff;padding:20px;border:1px solid #dfe6ee;border-radius:12px}summary{cursor:pointer;font-weight:700}@media(max-width:720px){.stats{grid-template-columns:repeat(2,1fr)}header{padding:36px 24px}.stats strong{font-size:24px}main{padding:0 14px 32px}figure{padding:4px}}'''
    (out / 'index.html').write_text('<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>RescueMesh physical performance &amp; recovery</title><style>' + style + '</style>' + body + '</html>\n')
    print(json.dumps(dict(status=status, **totals, campaign_findings=len(issues))))
    if not interim and not verified and not (allow_findings and finished and not errors and not issues):
        raise SystemExit('Final report requires all planned evidence and passing independent audits; review audit.json')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', required=True, type=Path)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--provenance', type=Path)
    parser.add_argument('--topology', type=Path, help='Separate membership-scaling evidence, measured after the primary campaign')
    parser.add_argument('--interim', action='store_true')
    parser.add_argument('--allow-findings',action='store_true',help='Publish a completed report with explicit trial findings; never hides missing evidence or provenance errors')
    args = parser.parse_args()
    publish(args.evidence, args.out, args.provenance, args.interim, args.topology,args.allow_findings)


if __name__ == '__main__':
    main()
