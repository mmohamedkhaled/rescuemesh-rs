#!/usr/bin/env python3
"""Audit the retained six-PC evidence and publish a finite-campaign report.

The unit of replication is a complete three-client trial, not a client stream.
Use --interim for a checkpoint while physical_campaign.py is still running.
"""
import argparse
import csv
import html
import json
import math
from pathlib import Path
import re
import statistics
import sys
from collections import defaultdict

sys.path.insert(0, str(Path(__file__).resolve().parent))
from verify_run import check as verify_raw, percentile, start_of


def snapshot_proof_errors(proof, installed, require_fence=False, engine=None):
    problems=[]
    engine=engine or proof.get('engine','paxos')
    field='last_index' if engine=='raft' else 'max_slot_seen'
    frontier=proof.get('offline_frontier',proof.get('old_'+field,proof['old_applied']))
    boundary=proof['observations'][-1]['healthy']
    if not proof['crossed'] or len(boundary)!=2 or not all(n['base_index']>frontier for n in boundary):
        problems.append('Offline peer was restarted before both healthy peers compacted beyond its position')
    if not installed or max(e['index'] for e in installed)<=frontier:
        problems.append('A newer snapshot was not installed on the returning peer')
    if require_fence:
        status=proof.get('fenced_status',{})
        if (type(frontier) is not int or frontier < proof['old_applied'] or
                not status.get('silent') or status.get(field)!=frontier or
                status.get('applied')!=proof['old_applied'] or
                proof.get('frontier_field',field)!=field or proof.get('engine',engine)!=engine):
            problems.append('Snapshot frontier was not captured after fencing the peer')
    return problems


def audit_trial(directory, require_fence=False):
    result = json.loads((directory / 'result.json').read_text())
    problems = []
    if result['status'] != 'passed':
        problems.append('Trial runner did not pass: ' + str(result))
    checks = (directory / 'check.txt').read_text() if (directory / 'check.txt').exists() else ''
    hashes = re.findall(r'node (\d+) applied (\d+) hash (\w+)', checks)
    if len(hashes) != 3 or {n for n, _, _ in hashes} != {'1', '2', '3'} or len({(i, h) for _, i, h in hashes}) != 1:
        problems.append('Missing same-index, same-hash comparison across all three peers')
    if result['engine'] == 'direct' and 'OUTCOMES AGREE' not in checks:
        problems.append('Direct taken-plan outcomes were not checked')
    if result['engine'] == 'direct':
        counts = re.search(r'outcomes known: node 1 (\d+), node 2 (\d+), node 3 (\d+); on every node (\d+); recorded differently (\d+)', checks)
        if not counts or len(set(map(int, counts.groups()[:4]))) != 1 or int(counts[5]) != 0:
            problems.append('Complete taken-plan inventories do not agree across all three peers')
    summaries = []
    latencies, workers = [], [0, 0, 0]
    for client in range(1, 4):
        local = directory / f'client{client}'
        summary = json.loads((local / 'summary.json').read_text())
        summaries.append(summary)
        ok, failed, late, unmet, incidents = verify_raw(str(local))
        if not ok or failed:
            problems.append(f'client{client}: arithmetic disagreement or failed request')
        expected = {'metric': 'Metric', 'random': 'Random', 'static': 'StaticId'}[result['policy']]
        if summary['policy'] != expected or summary['plan_effort'] != result.get('effort', 100):
            problems.append(f'client{client}: wrong policy or planner effort')
        if summary['seed'] != result['seed'] * 10 + client:
            problems.append(f'client{client}: seed does not match recorded trial')
        if summary.get('accept_conflicts', 0) or summary.get('take_unacked', 0):
            problems.append(f'client{client}: conflicting outcome or unacknowledged Take')
        with (local / 'requests.csv').open() as file:
            warmup_failed = 0
            for row in csv.DictReader(file):
                warmup_failed += row['ok'] != '1' and start_of(row) < 0
                latency = int(row['latency_us']) / 1000
                if start_of(row) >= 0 and row['ok'] == '1' and start_of(row) + latency <= summary['measured_s'] * 1000 + 1:
                    latencies.append(latency)
                    if row['kind'] == 'incident':
                        workers[int(row['worker']) - 1] += 1
            if warmup_failed:
                problems.append(f'client{client}: {warmup_failed} failed warm-up requests')
    events = []
    for node in range(1, 4):
        with (directory / f'node{node}' / 'events.jsonl').open() as file:
            events.extend(json.loads(line) for line in file if line.strip())
    scenario = result['scenario']
    required = {'failure': 'silent_start', 'snapshot': 'silent_start', 'quorum': 'silent_start', 'imbalance': 'slow', 'cpu': 'burn', 'chaos': 'chaos', 'transfer': 'transfer', 'periodic': 'fault_agreed'}.get(scenario)
    observed = [e for e in events if e.get('ev') == required] if required else []
    if required and not observed:
        problems.append(f'Condition was not observed in node logs: {required}')
    if scenario in ['failure', 'snapshot'] and not any(e.get('node') == result.get('victim', 3) and e.get('duration_ms') == 4000 for e in observed):
        problems.append('Intended server silence was not delivered')
    if scenario == 'quorum':
        q = json.loads((directory / 'quorum-observations.json').read_text())
        index = 'commit' if result['engine'] == 'raft' else 'chosen_upto'
        if {e.get('node') for e in observed} != {1, 2} or q['during1'][2][index] != q['during2'][2][index]:
            problems.append('Minority log safety observation did not pass')
    if scenario == 'chaos' and ({e.get('node') for e in observed if e.get('drop_permille') == 100 and e.get('dup_permille') == 100} != {1, 2, 3} or not max(s['chaos_dropped'] for s in summaries) or not max(s['chaos_duplicated'] for s in summaries)):
        problems.append('Loss and duplication were not both observed on the intended cluster')
    if scenario == 'imbalance' and not any(e.get('node') == 3 and e.get('delay_ms') == 60 for e in observed):
        problems.append('Intended worker delay was not observed')
    if scenario == 'cpu' and not any(e.get('node') == 3 and e.get('threads') == 4 for e in observed):
        problems.append('Intended CPU load was not observed')
    if scenario == 'crash':
        crash = json.loads((directory / 'crash.json').read_text())
        restart = json.loads((directory / 'restart.json').read_text())
        starts = [e for e in events if e.get('ev') == 'start' and e.get('node') == 3]
        if crash['signal'] != 'SIGKILL' or crash['pid'] == restart['pid'] or len(starts) != 2:
            problems.append('Owned node 3 was not killed and restarted from its retained data')
    if scenario == 'forced-snapshot':
        proof = json.loads((directory / 'forced-snapshot.json').read_text())
        installed = [e for e in events if e.get('ev') == 'snapshot_installed' and e.get('node') == 3]
        boundary = proof['observations'][-1]['healthy']
        field = 'last_index' if result['engine']=='raft' else 'max_slot_seen'
        frontier = proof.get('offline_frontier',proof.get('old_'+field,proof['old_applied']))
        problems.extend(snapshot_proof_errors(proof,installed,require_fence,result['engine']))
        result.update(offline_applied=proof['old_applied'],offline_frontier=frontier,healthy_base_at_restart=[n['base_index'] for n in boundary],
                      installed_snapshot_index=max((e['index'] for e in installed),default=None))
    if scenario == 'transfer':
        leaders = [e for e in events if e.get('ev') == 'became_leader']
        if not any(e.get('node') == transfer.get('to') and e.get('t_ms', 0) > transfer.get('t_ms', 0) for transfer in observed for e in leaders):
            problems.append('Transfer requested but the target was not observed becoming leader')
    if scenario == 'periodic' and not any(e.get('ev') == 'silent_start' for e in events):
        problems.append('Periodic fault was recorded but silence was not observed')
    snapshots = sum(e.get('ev') == 'snapshot' for e in events)
    installed = sum(e.get('ev') == 'snapshot_installed' for e in events)
    if scenario == 'snapshot' and snapshots == 0:
        problems.append('Frequent-snapshot trial created no snapshots')
    latencies.sort()
    result.update(audit_problems=problems, snapshots_created=snapshots, snapshots_installed=installed,
                  pooled_p99_ms=percentile(latencies, 99), worker_counts=workers,
                  client_max_gap_ms=max((s.get('max_gap_ms') or 0) for s in summaries),
                  max_fsync_ms=max(s['fsync_ms'] for s in summaries),
                  resource_complete_plans=sum(s['completed'] - s.get('unmet_plans', 0) for s in summaries))
    return result


def aggregate(records):
    groups = defaultdict(list)
    for record in records:
        variant = ' '.join(record.get('node_flags', [])) or 'default'
        groups[(record['engine'], record['scenario'], record['policy'], record['users'], record.get('victim', ''), variant, record.get('workers', 2), record.get('effort', 100))].append(record)
    rows = []
    for (engine, scenario, policy, users, victim, variant, workers, effort), values in sorted(groups.items(), key=lambda item: str(item[0])):
        rates = [v['throughput'] for v in values]
        n = len(rates)
        # Campaign default has three independent trials per condition. No client-level pseudo-replication.
        critical = {2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776, 6: 2.571, 7: 2.447, 8: 2.365, 9: 2.306, 10: 2.262}.get(n)
        ci = critical * statistics.stdev(rates) / math.sqrt(n) if critical and n > 1 else None
        completed = sum(v['completed'] for v in values)
        unmet = sum(v['unmet_plans'] for v in values)
        rows.append(dict(engine=engine, scenario=scenario, policy=policy, users_per_client=users,
                         total_users=3*users, victim=victim, variant=variant, workers=workers, effort=effort, repetitions=n, throughput_mean=statistics.mean(rates),
                         throughput_ci95=ci, pooled_p99_mean_ms=statistics.mean(v['pooled_p99_ms'] for v in values),
                         completed=completed, failed=sum(v['failed_requests'] for v in values),
                         answered_late=sum(v['answered_late'] for v in values), unmet_plans=unmet,
                         fulfilled_percent=100*(completed-unmet)/max(completed,1),
                         max_client_gap_ms=max(v['client_max_gap_ms'] for v in values),
                         snapshots_installed=sum(v['snapshots_installed'] for v in values)))
    return rows


def figures(rows, output):
    if not any(r['scenario']=='scale' for r in rows):
        return False
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    palette = {'metric': '#447fc0', 'random': '#e96643', 'static': '#248875'}
    titles = {'raft': 'Raft cloud', 'paxos': 'Paxos cloud', 'direct': 'Direct directory'}
    for metric, label, name in [('throughput_mean', 'Completed requests / second', 'scale.svg'),
                                ('pooled_p99_mean_ms', 'Mean trial p99 latency (ms)', 'latency.svg')]:
        fig, axes = plt.subplots(1, 3, figsize=(13, 4), sharey=True, layout='constrained')
        for ax, engine in zip(axes, ['raft', 'paxos', 'direct']):
            for policy, color in palette.items():
                data = sorted([r for r in rows if r['scenario'] == 'scale' and r['engine'] == engine and r['policy'] == policy], key=lambda r: r['total_users'])
                if not data:
                    continue
                errors = [r['throughput_ci95'] or 0 for r in data] if metric == 'throughput_mean' else None
                ax.errorbar([r['total_users'] for r in data], [r[metric] for r in data], yerr=errors,
                            marker='o', color=color, capsize=3, label=policy)
            ax.set_title(titles[engine])
            ax.set_xlabel('Concurrent users across all 3 clients')
            ax.set_xscale('log', base=2)
            ax.set_xticks([12, 96, 384], labels=['12', '96', '384'])
            ax.set_ylim(bottom=0)
            ax.grid(alpha=.18)
        axes[0].set_ylabel(label)
        axes[-1].legend(title='Worker policy')
        fig.suptitle('Six physical PCs · effort 100 · 2 planner threads · durable fsync')
        fig.savefig(output / name)
        svg=output/name
        svg.write_text('\n'.join(line.rstrip() for line in svg.read_text().splitlines())+'\n')
        plt.close(fig)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--interim', action='store_true')
    args = parser.parse_args()
    manifest = json.loads((args.evidence / 'manifest.json').read_text())
    supplement = 'repeats' not in manifest
    forced_snapshots = manifest.get('kind') == 'forced-snapshot'
    records, missing, issues = [], [], []
    for trial in manifest['plan']:
        directory = args.evidence / trial['id']
        if not (directory / 'result.json').exists():
            missing.append(trial['id'])
            continue
        try:
            record = audit_trial(directory,require_fence=manifest.get('fenced',False))
            records.append(record)
            issues.extend(f'{trial["id"]}: {p}' for p in record['audit_problems'])
        except (OSError, ValueError, KeyError) as error:
            issues.append(f'{trial["id"]}: {error}')
    if missing and not args.interim:
        issues.append(f'{len(missing)} planned trials are missing')
    directory_results = []
    directory_incomplete = False
    if supplement and not forced_snapshots:
        path = args.evidence / 'directory-results.json'
        if path.exists():
            directory_results = json.loads(path.read_text())
        completed_directories = {r['name'] for r in directory_results if not r['returncode']}
        directory_incomplete = completed_directories != {'query','converge','recover'}
        if not args.interim and directory_incomplete:
            issues.append('Directory query/convergence/recovery benchmarks did not all complete')
        if any(r['returncode'] for r in directory_results):
            issues.append('A directory benchmark exited unsuccessfully')
        if directory_results:
            for name, expected_rows in [('query',36),('converge',30),('recover',3)]:
                if name not in completed_directories:
                    continue
                path = args.evidence / ('directory-'+name) / (name+'.csv')
                if not path.exists():
                    issues.append(f'Directory {name}: missing raw CSV')
                else:
                    with path.open() as file:
                        count = len(list(csv.DictReader(file)))
                    if count != expected_rows:
                        issues.append(f'Directory {name}: expected {expected_rows} sample rows, got {count}')
    args.out.mkdir(parents=True, exist_ok=True)
    rows = aggregate(records)
    if rows:
        with (args.out / 'conditions.csv').open('w') as file:
            writer = csv.DictWriter(file, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    summary = dict(status='audit_failed' if issues else 'interim' if missing or directory_incomplete else 'complete', planned_trials=len(manifest['plan']),
                   audited_trials=len(records), native_client_runs=3*len(records),
                   completed_requests=sum(r['completed'] for r in records),
                   failed_requests=sum(r['failed_requests'] for r in records),
                   answered_late=sum(r['answered_late'] for r in records),
                   unmet_plans=sum(r['unmet_plans'] for r in records),
                   snapshots_installed=sum(r['snapshots_installed'] for r in records), issues=issues,
                   directory_benchmarks=directory_results,
                   snapshot_trials_without_install=[r['id'] for r in records if r['scenario']=='snapshot' and not r['snapshots_installed']])
    (args.out / 'audit.json').write_text(json.dumps(dict(summary=summary, trials=records), indent=2) + '\n')
    scope = 'INTERIM CHECKPOINT' if missing or directory_incomplete else 'COMPLETED WITH AUDIT ISSUES' if issues else 'COMPLETED FINITE CAMPAIGN'
    text = [f'# RescueMesh six-PC campaign — 2026-11-03\n\n{scope}\n',
            f"{len(records)}/{len(manifest['plan'])} three-client trials audited; {summary['native_client_runs']} native client runs; "
            f"{summary['completed_requests']:,} measured completions; {summary['failed_requests']:,} failed requests; {len(issues)} audit issues.\n",
            '## What ran\n\nThree separate cloud PCs and three client PCs on the campus LAN. '
            'Raft: `main` at `09c328a2ab3f842f3c4a012ccea4804a463f6686`. '
            'Shared-log cloud and direct directory mode: `direct-bidding` at `7cb854bbcef06042712eaf8fdcb4e74ab5fdebbd`. '
            'Each revision was built and its full Rust suite executed separately on all six PCs. '
            'The finite matrix uses three independent repetitions, three worker policies, 4/32/128 users per client, '
            '60 ms worker delay, four CPU-burn threads, 4 s silence of each server, 10% loss plus 10% duplication, '
            'two-peer silence, and frequent snapshot creation with failure. '
            'Planner effort is 100, worker threads 2, warm-up 1 s, measured windows 6–12 s, durable fsync enabled. '
            'Cloud trials seed 1,200 resources; direct trials use 400 resource clients on each client PC.\n',
            '## Evidence and checks\n\nEvery trial retains exact commands, seeds, native summaries, raw request CSVs, per-node samples, '
            'node event logs, and stopped node storage. `verify_run.py` independently recomputes request counts, '
            'throughput, percentiles, worker shares, failures and gaps. This auditor checks the delivered conditions '
            'against node logs, the expected policy and seed, all three state fingerprints at the same index, '
            'and direct taken-plan outcome agreement. Quorum trials observe the minority log index twice while '
            'two peers are silent. Loss/duplication must appear in both controls and measured counters.\n',
            '## Results by condition\n\n| Engine | Scenario | Policy | Startup variant | Workers / effort | Users/client | Victim | n | req/s mean ± 95% CI | p99 mean ms | Fully resourced % | Failed |\n'
            '|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|']
    if supplement:
        text[0] = text[0].replace('six-PC campaign', 'six-PC focused supplement')
        text[2] = ('## What ran\n\nFocused tests on the same six PCs and pinned protocol revisions as the main campaign: '
                   'three SIGKILL/restart repetitions per engine using the original durable data; three Raft leadership-transfer trials; '
                   'three repetitions each of Raft without pre-vote and without check-quorum; one 18 s periodic-fault run per engine; '
                   'one 3,000-user stress trial per engine; and one 198-user, 8-worker, effort-30 throughput trial per engine. '
                   'Other trials use effort 100 and two workers. Durability stays enabled. Workload windows are 10–18 s plus 1 s warm-up. '
                   'The stress/fast/periodic configurations each have a single trial and no confidence interval. Startup variants are kept separate. '
                   'After workloads, rm-dirbench measures query populations 100/1,000/5,000; five updates at 0%/20% client-message loss; '
                   'and node-2 directory recovery after 4 s silence. Each directory condition has three repetitions. '
                   'The supplement runs after the main campaign, with no overlapping performance loads.\n')
    if forced_snapshots:
        text[0] = text[0].replace('focused supplement', 'forced-snapshot follow-up')
        text[2] = ('## What ran\n\nThree physical repetitions each for Paxos cloud and direct directory mode, using the same pinned '
                   'binary revisions, six PCs and durable settings as the main campaign. Snapshot interval is 200 slots, retained tail '
                   '2,000 slots, effort 100, two workers, 16 users on each client and a 30 s measured window. '
                   'The controller fences only its owned node 3 through the silence control, records its applied index and highest '
                   'known slot, then kills it. It keeps it offline until **both** healthy replicas report a compaction base strictly '
                   'beyond that highest slot. It then restarts node 3 from the same durable data. '
                   'The independent audit requires a newer snapshot installation event on that peer, complete three-peer convergence '
                   'and taken-plan agreement, and independently verifies all three client logs. Every compaction observation and restart '
                   'command is retained. These trials fill the physical snapshot-transfer gap in the shorter main-campaign silences. '
                   'They run after the main and focused campaigns; their timings are recovery checks, not baseline capacity estimates.\n')
        if not manifest.get('fenced'):
            text[0]=text[0].replace('forced-snapshot follow-up','preliminary snapshot attempt')
            text[2]=('## Preliminary method and why it was replaced\n\nThese six runs read the peer’s applied index before sending an SSH kill. '
                     'The peer could advance while SSH connected, so compaction beyond that earlier index did not guarantee that '
                     'a snapshot was needed. Workload and replica checks passed, but a missing installation event fails the intended '
                     'coverage criterion. These results are retained as preliminary attempts, not counted among the six verified '
                     'snapshot repetitions. The replacement fences traffic first and records max_slot_seen before killing the process. '
                     'See the [fenced follow-up](../snapshots/report.md).\n')
    for row in rows:
        ci = f" ± {row['throughput_ci95']:.1f}" if row['throughput_ci95'] is not None else ''
        text.append(f"| {row['engine']} | {row['scenario']} | {row['policy']} | {row['variant']} | {row['workers']} / {row['effort']} | {row['users_per_client']} | {row['victim']} | {row['repetitions']} | {row['throughput_mean']:.1f}{ci} | {row['pooled_p99_mean_ms']:.1f} | {row['fulfilled_percent']:.1f} | {row['failed']} |")
    text.extend(['\n## Interpretation limits\n',
                 '- This is a finite controlled campaign, not a proof over every fault schedule. Matched conditions have three repetitions; single-trial exploratory configurations are labeled. Windows are short; no long-duration soak or physical power-cut test is claimed.',
                 '- A complete trial sums the three near-concurrent native client throughputs. Confidence intervals use independent trial totals. The p99 column averages per-trial percentiles pooled from all three raw client streams. Clients share the same cluster; they are not independent repetitions.',
                 f"- {summary['unmet_plans']:,} measured plans had unmet resource needs. Request success and resource fulfillment are distinct. The resource pool is deliberately finite; high request throughput must not be described as fully resourced response throughput.",
                 f"- {summary['answered_late']:,} requests were answered after their measurement window and are excluded from native throughput/latency statistics. Raw CSVs retain them. No request ID is recorded in requests.csv, so raw CSVs alone cannot prove per-ID at-most-once behavior.",
                 '- These are different deployed request paths, with different resource-authority and durability boundaries. Their throughput comparison is not an isolated benchmark of consensus algorithms.',
                 '- Direct requests can progress without a log majority if resource owners remain reachable. Background outcome durability still requires a majority. Cloud-mode requests require majority log progress.',
                 f"- Snapshot installation was observed {summary['snapshots_installed']} times across retained node logs. {len(summary['snapshot_trials_without_install'])} frequent-snapshot trials recovered via retained entries rather than demonstrating snapshot installation. Snapshot creation alone is not counted as installation.",
                 '- Network faults use application-level silence and message loss/duplication, not switch disconnection or kernel packet reordering. CPU load is real on node 3. Filesystem caches and shared lab host activity affect measurements.',
                 '- Bully and Chang–Roberts ring are simulation baselines in this repository, not deployed consensus engines. Their tests run on each physical PC; this is not a distributed physical implementation of those algorithms.',
                 '- All machines have 24 logical CPUs and roughly 16 GB RAM; kernel versions differ. Exact host and disk details are retained in environment.json. Monitoring samples at 500 ms and has overhead. Compare fsync timings alongside throughput.',
                 '\n## Audit issues\n' + ('\n'.join('- ' + issue for issue in issues) if issues else 'None in the audited trials.')])
    (args.out / 'report.md').write_text('\n'.join(text) + '\n')
    has_figures = figures(rows, args.out)
    table = ''.join('<tr>' + ''.join(f'<td>{html.escape(str(row[key]))}</td>' for key in ['engine','scenario','policy','variant','workers','effort','total_users','repetitions']) + f'<td>{row["throughput_mean"]:.1f}</td><td>{row["pooled_p99_mean_ms"]:.1f}</td><td>{row["fulfilled_percent"]:.1f}</td><td>{row["failed"]}</td></tr>' for row in rows)
    figure_html = '<img src="scale.svg" alt="Throughput by client concurrency, trial-level 95% confidence intervals"><img src="latency.svg" alt="Mean trial p99 latency">' if has_figures else ''
    related_html = '<p><a href="/physical-audit/">Main campaign</a></p>' if supplement else ('<p><a href="supplement/">Focused protocol, stress and directory supplement</a> · <a href="snapshots/">Forced snapshot recovery</a> · <a href="verification.md">Storage and test verification</a></p>' if (args.out/'supplement/index.html').exists() else '')
    rollup_html=''
    if not supplement and (args.out/'verification.json').exists():
        total=json.loads((args.out/'verification.json').read_text())['summary']
        rollup_html=f'<p><strong>Complete evaluation: {total["verified_trials"]} verified trials · {total["verified_client_runs"]} client runs · {total["measured_completions"]:,} measured completions · {total["failed_requests"]} failed requests.</strong> <a href="verification.md">Verification, findings and limits</a>. Six preliminary attempts are retained separately. The main matrix is detailed below.</p>'
    if (args.out/'resilience/verification.json').exists():
        rollup_html=rollup_html.replace('Complete evaluation:', 'Earlier completed evaluation:')
        related_html+='<p><a href="resilience/">New directional faults, whole-cluster restarts and corrected outcome diagnostics</a></p>'
    if (args.out/'performance/index.html').exists():
        related_html+='<p><a href="performance/">Physical performance: stress, user and membership scaling, recovery timing and ten-minute soaks</a></p>'
    (args.out / 'index.html').write_text(f'''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>RescueMesh physical campaign</title><style>body{{font:15px/1.7 system-ui;margin:40px auto;padding:0 22px;max-width:1120px;color:#192b3f;background:#f4f6f8}}a{{color:#32699f}}h1{{line-height:1.2}}table{{border-collapse:collapse;width:100%;font-size:12px;background:white}}th,td{{padding:9px;border-bottom:1px solid #dce3eb;text-align:left}}.scroll{{overflow:auto}}.label{{color:#a63e22;font-size:12px;letter-spacing:1px}}article{{white-space:pre-wrap;background:white;padding:24px;border-radius:10px}}img{{width:100%}}</style><p><a href="/#flow">← How RescueMesh works</a></p><p class="label">{scope}</p><h1>Six PCs. Three request paths.</h1>{rollup_html}<p>{len(records)} trials · {summary['native_client_runs']} native client runs · {summary['completed_requests']:,} measured completions · {summary['failed_requests']} failed requests · {len(issues)} audit issues</p><p><a href="report.md">Full report</a> · <a href="conditions.csv">Condition CSV</a> · <a href="audit.json">Audit JSON</a></p>{figure_html}{related_html}<div class="scroll"><table><thead><tr><th>Engine</th><th>Scenario</th><th>Policy</th><th>Startup</th><th>Workers</th><th>Effort</th><th>Total users</th><th>Repetitions</th><th>req/s</th><th>p99 ms</th><th>Fully resourced %</th><th>Failed</th></tr></thead><tbody>{table}</tbody></table></div><h2>Methodology and limits</h2><article>{html.escape(chr(10).join(text[text.index(chr(10)+'## Interpretation limits'+chr(10)):]))}</article></html>''')
    print(json.dumps(summary, indent=2))
    return int(bool(issues))


if __name__ == '__main__':
    raise SystemExit(main())
