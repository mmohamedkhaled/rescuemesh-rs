#!/usr/bin/env python3
"""Independently audit directional faults and native raw workload evidence."""
import argparse
import csv
import hashlib
import html
import json
import re
from pathlib import Path

from physical_report import audit_trial, aggregate

EDGES = {(s,t) for s in [1,2,3] for t in [1,2,3] if s != t}
NETWORK = {'partition','asymmetric','one-way','delay-loss-duplicate'}


def expected_rules(trial):
    scenario, victim = trial['scenario'], trial['victim']
    result = {str(n): {} for n in [1,2,3]}
    for source, target in sorted(EDGES):
        blocked = (scenario == 'partition' and ((source == victim) != (target == victim))) or (scenario == 'one-way' and source == victim) or (scenario == 'asymmetric' and (source,target) in {(1,2),(2,3),(3,1)})
        if blocked:
            result[str(source)][str(target)] = dict(blocked=True)
        if scenario == 'delay-loss-duplicate':
            result[str(source)][str(target)] = dict(delay_ms=40,drop_permille=50,dup_permille=100)
    return result


def fault_problems(trial, start, end, final, observations):
    problems=[]
    expected=expected_rules(trial)
    for node in ['1','2','3']:
        if start[node]['rules'] != expected[node]:
            problems.append(f'node{node}: wrong directed rules')
        if end[node]['rules'] or final[node]['rules']:
            problems.append(f'node{node}: links not healed')
        for peer, rule in expected[node].items():
            for counter in (['delayed','dropped','duplicated'] if trial['scenario']=='delay-loss-duplicate' else ['dropped']):
                if end[node]['stats'][peer][counter] <= start[node]['stats'][peer][counter]:
                    problems.append(f'{node}->{peer}: no observed {counter} frames during the fault')
    if trial['scenario']=='partition':
        by_label={o['label']:o for o in observations}
        a,b=by_label['fault-settled'],by_label['fault-still-active']
        if b['time']-a['time']<2.5:
            problems.append('minority sampled for too short an interval')
        key='commit' if trial['engine']=='raft' else 'chosen_upto'
        victim=trial['victim']-1
        if a['nodes'][victim][key]!=b['nodes'][victim][key]:
            problems.append('minority log advanced')
        majority=[i for i in range(3) if i!=victim]
        if max(b['nodes'][i][key] for i in majority)<=max(a['nodes'][i][key] for i in majority):
            problems.append('majority log did not advance')
    return problems


def audit(directory):
    result=audit_trial(directory)
    problems=result['audit_problems']
    observations=json.loads((directory/'observations.json').read_text())
    # Equality is compared only at the same applied boundary, including mid-fault samples.
    for observation in observations:
        groups={}
        for node in observation['nodes']:
            if node:
                groups.setdefault(node['applied'],set()).add(node['state_hash'])
        if any(len(hashes)>1 for hashes in groups.values()):
            problems.append(f"same-index divergence at {observation['label']}")
    final=json.loads((directory/'proxy-final.json').read_text())
    if result['scenario'] in NETWORK:
        problems.extend(fault_problems(result,json.loads((directory/'fault-start.json').read_text()),json.loads((directory/'fault-end.json').read_text()),final,observations))
    if result['scenario'] in {'rolling-restart','full-restart'}:
        restarts=json.loads((directory/'restart-events.json').read_text())
        killed=[r for r in restarts if r.get('signal')=='SIGKILL']
        started=[r for r in restarts if 'argv' in r]
        if len(killed)!=3 or len(started)!=3 or {r['node'] for r in killed}!={1,2,3} or {r['node'] for r in started}!={1,2,3}:
            problems.append('missing actual three-peer crash / restart evidence')
        else:
            for kill in killed:
                start=next(s for s in started if s['node']==kill['node'])
                if kill['pid']==start['pid'] or kill['data'] not in start['argv'] or start['time']<=kill['time']:
                    problems.append('restart identity or retained WAL directory mismatch')
            if result['scenario']=='full-restart' and min(s['time'] for s in started)-max(k['time'] for k in killed)<2.5:
                problems.append('whole cluster was not concurrently down for the specified interval')
            if result['scenario']=='rolling-restart':
                for node in [1,2,3]:
                    recovered=[o for o in observations if o['label']==f'node-{node}-restarted' and len(o['nodes'])==3 and all(n and n['ready'] and len(n['eligible'])==3 for n in o['nodes'])]
                    if not recovered:
                        problems.append(f'node{node}: no observed ready recovery before the next crash')
        for node in [1,2,3]:
            starts=[json.loads(line) for line in (directory/f'node{node}'/'events.jsonl').read_text().splitlines() if line.strip()]
            if sum(e.get('ev')=='start' for e in starts)!=2:
                problems.append(f'node{node}: restart not confirmed in native event log')
    if result.get('source_trial') and result['scenario']=='rolling-restart':
        states=json.loads((directory/'nodes-after.json').read_text())
        counts=re.search(r'outcomes known: node 1 (\d+), node 2 (\d+), node 3 (\d+);', (directory/'check.txt').read_text())
        restored=sum(max(0,int(counts[i+1])-node['confirmed']) for i,node in enumerate(states)) if counts else 0
        result['snapshot_inventory_rows_beyond_cache']=restored
        if restored<=0 or not any(n['base_index']>0 for n in states):
            problems.append('Retest did not demonstrate snapshot-restored outcomes beyond volatile caches')
    if result['scenario']=='mixed-soak':
        if result['duration']<60 or not {'policy-random','policy-static','policy-metric'} <= {o['label'] for o in observations}:
            problems.append('missing longer run / policy transitions')
        for policy in ['random','static','metric']:
            if not (directory/f'policy-{policy}.txt').read_text().strip():
                problems.append(f'policy {policy}: no control reply')
    result['proxy_counts']={counter:sum(s[counter] for node in final.values() for s in node['stats'].values()) for counter in ['received','forwarded','dropped','duplicated','delayed']}
    result['evidence_sha256']={}
    for file in sorted(directory.rglob('*')):
        if file.is_file() and file.suffix in {'.csv','.json','.jsonl','.txt'}:
            result['evidence_sha256'][str(file.relative_to(directory))]=hashlib.sha256(file.read_bytes()).hexdigest()
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence',required=True,type=Path)
    parser.add_argument('--out',required=True,type=Path)
    parser.add_argument('--interim',action='store_true')
    parser.add_argument('--allow-findings',action='store_true',help='Publish a completed campaign with explicit failed audit findings')
    args=parser.parse_args()
    manifest=json.loads((args.evidence/'manifest.json').read_text())
    records=[audit(args.evidence/t['id']) for t in manifest['plan'] if (args.evidence/t['id']/'result.json').exists()]
    failures=[r for r in records if r['audit_problems']]
    complete=len(records)==len(manifest['plan']) and not failures
    finished=len(records)==len(manifest['plan'])
    if not args.interim and not (complete or (args.allow_findings and finished)):
        raise SystemExit(f'Campaign incomplete or audit failed: {len(records)}/{len(manifest["plan"])}; {len(failures)} failed audits')
    rows=aggregate(records)
    totals=dict(trials=len(records),planned=len(manifest['plan']),client_streams=3*len(records),completed=sum(r['completed'] for r in records),failed_requests=sum(r['failed_requests'] for r in records),answered_late=sum(r['answered_late'] for r in records),unmet_plans=sum(r['unmet_plans'] for r in records),audit_failed=len(failures),snapshots_installed=sum(r['snapshots_installed'] for r in records),proxy_counts={k:sum(r['proxy_counts'][k] for r in records) for k in ['received','forwarded','dropped','duplicated','delayed']})
    args.out.mkdir(parents=True,exist_ok=True)
    status='verified' if complete else 'completed-with-findings' if finished else 'interim'
    (args.out/'audit.json').write_text(json.dumps(dict(status=status,totals=totals,trials=records),indent=2)+'\n')
    with (args.out/'conditions.csv').open('w') as file:
        writer=csv.DictWriter(file,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    text=f'''# Directional faults and recovery on the six lab PCs

Status: {status}. {totals['trials']} of {totals['planned']} planned trials; {totals['client_streams']} native client streams; {totals['completed']:,} measured completions; {totals['failed_requests']} failed requests; {totals['audit_failed']} failed independent trial audits. Late answers ({totals['answered_late']:,}) are retained separately from in-window completions. Plans with unmet needs: {totals['unmet_plans']:,}.

The three engines are pinned historical Raft cloud, Paxos cloud, and direct bidding with owner resources. The same six physical PCs run three servers and three clients, with 4 users per client, 2 planner threads per server, effort 400, fsync enabled, 5 s resource leases, and snapshot interval 1000. Workload seeds are paired by repetition; three independently restarted repetitions are shuffled with seeds 9412–9414.

Peer TCP links pass through fixed-destination, frame-aware proxies on each server. Rules affect complete peer frames before they reach a destination. Client, admin, and resource-owner links stay reachable. These are directed peer-link partitions, not NIC / switch / kernel failures. Raw proxy counters and exact per-source rules prove injection and healing. Total frames dropped: {totals['proxy_counts']['dropped']:,}; duplicated: {totals['proxy_counts']['duplicated']:,}; delayed: {totals['proxy_counts']['delayed']:,}.

| Condition | Trials | What is checked |
|---|---:|---|
| Bidirectional 1-versus-2 partitions, each possible minority | 27 | After drain, minority log stays still for ≥3 s while the majority advances; all three heal |
| Asymmetric directed cycle cuts | 9 | Three directed links drop frames; equal-index sampled state and final convergence |
| One-way outbound isolation | 9 | All three source victims across repetitions; final convergence (one repetition per victim/engine) |
| 40 ms per-frame delay, 5% drop, 10% duplication | 9 | All six directed links inject each fault, then heal |
| Rolling SIGKILL / original-WAL restart of every peer | 9 | Each peer reaches ready/eligible before the next is killed |
| Whole-cluster SIGKILL / original-WAL restart | 9 | All three simultaneously down ≥3 s; requests recover |
| 60 s runs with metric → random → static → metric | 9 | Policy changes under load; cloud workloads offer resources as well as submit incidents; direct runs use resource-owner clients |

Every trial independently recomputes request arithmetic from all three raw CSV files, checks warm-up failures, expected seeds and planner effort, compares three fingerprints at one applied index, and checks complete direct taken-plan inventories. Native restart events corroborate recorded process identities. Proxy rules, counters, requests, summaries, status observations and event logs have SHA-256 digests in audit.json. Retained WAL replay scope is reported separately in storage-audit.json.

This extends the earlier 204 verified trials; it does not replace or rewrite their evidence. Throughput here describes fault trials and should not be pooled with earlier effort-100 scale runs. Policy-changing runs do not measure a single selection policy. Most conditions have three repetitions; outbound-isolation victim subgroups have one and no confidence interval. Fault windows are 5 s and soak windows 60 s, not a multi-day endurance qualification.

The bounded model campaign additionally enumerates every one of the 64 directed three-peer graphs: 512 Raft configurations (two disk models × four pre-vote/check-quorum settings × 64 graphs) and 128 Paxos configurations (two disk models × 64 graphs). Models check safety on every virtual-time step and progress after healing. They include unsynced-write loss, restarts, compaction, message delay, and Paxos duplication. Model results are distinct from physical trials.

Known boundary found by the expanded tests: owner claim tables are volatile. Restarting a resource owner changes its directory incarnation but does not preserve grants; an earlier external consumer can still believe its old lease is valid. The new characterization test records this explicitly. These campaigns restart cloud peers, not resource owners, and cannot establish crash-safe leases across owner incarnations. See ../../distributed-system-coverage.md for the coverage ledger and remaining limits.
'''
    if failures:
        text+='\n## Independent audit findings\n\n'
        for record in failures:
            text+=f"- `{record['id']}`: "+'; '.join(record['audit_problems'])+'\n'
        text+='\nThe original pinned API reported only its volatile confirmation cache. Snapshot-restored outcomes remained available through the state machine, but were omitted from that diagnostic inventory. The 60 s retention boundary also intersects the 60 s runs. Equal replicated fingerprints and agreeing common cache records do not establish complete retained inventories. These findings remain failed inventory checks in this dataset. A separate 27-trial direct retest includes snapshot-restored outcomes, requires complete inventories before stopping, and uses 300000 ms retention. See retest/report.md; no original evidence was overwritten.\n'
    if manifest.get('kind')=='direct-inventory-retest':
        start=text.index('The three engines are pinned')
        end=text.index('Peer TCP links',start)
        text=text[:start]+"This is the separately pinned 27-trial direct-mode retest after correcting the outcome inventory API and CLI. All direct conditions are repeated, including those that passed the earlier diagnostic check. Retention is 300000 ms, longer than the 60 s windows and settling interval. The request protocol is unchanged; the diagnostic API additionally includes completed snapshot state, and the runner requires complete three-peer inventories before stopping. Seeds, users, effort, workers, leases, snapshot interval and directed fault rules otherwise match the original direct cases.\n\n"+text[end:]
        table_start=text.index('| Condition |')
        table_end=text.index('Every trial independently',table_start)
        text=text[:table_start]+"| Condition | Trials |\n|---|---:|\n| Each possible minority partition | 9 |\n| Asymmetric directed cycle | 3 |\n| Outbound isolation (each victim once) | 3 |\n| Delay / loss / duplication | 3 |\n| Rolling restart of all peers | 3 |\n| Whole-cluster restart | 3 |\n| 60 s policy-changing workloads | 3 |\n\n"+text[table_end:]
        text=text.replace('../../distributed-system-coverage.md','../../../distributed-system-coverage.md')
        text=text.replace('This extends the earlier 204 verified trials; it does not replace or rewrite their evidence.', 'This retests the direct portion of the 81-trial extension; its original evidence and diagnostic findings remain separate.')
    (args.out/'report.md').write_text(text)
    table='<table><tr><th>Engine</th><th>Condition</th><th>Victim</th><th>n</th><th>Completed</th><th>Failed</th><th>Mean requests/s</th></tr>'+''.join('<tr>'+''.join('<td>'+html.escape(str(x))+'</td>' for x in [r['engine'],r['scenario'],r['victim'],r['repetitions'],r['completed'],r['failed'],round(r['throughput_mean'],1)])+'</tr>' for r in rows)+'</table>'
    banner=''
    if (args.out/'verification.json').exists():
        verified=json.loads((args.out/'verification.json').read_text())['summary']
        banner=f'<aside><strong>Verified qualifying matrix: {verified["qualifying_matrix_trials"]} trials.</strong> {verified["executed_trials"]} physical executions include the original matrix and full direct retest. Original diagnostic findings remain explicit. <a href="verification.md">Verification and limits</a> · <a href="retest/">Corrected direct retest</a></aside>'
    body=banner+f'<h1>Directional faults & recovery</h1><p>{totals["trials"]}/{totals["planned"]} trials · {totals["completed"]:,} completions · {totals["failed_requests"]} failed requests · {totals["audit_failed"]} failed audits</p><p><a href="report.md">Full scope & limits</a> · <a href="audit.json">Independent evidence audit</a> · <a href="conditions.csv">Condition data</a> · <a href="storage-audit.json">Retained WAL audit</a> · <a href="../">Earlier six-PC campaigns</a></p>'+table
    (args.out/'index.html').write_text('<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>RescueMesh directional resilience evidence</title><style>body{font:15px/1.7 system-ui;margin:40px auto;padding:0 20px;max-width:1100px;color:#20354b}table{border-collapse:collapse;width:100%;font-size:13px}td,th{text-align:left;padding:9px;border-bottom:1px solid #dfe5ed}a{color:#3d71a9}table{display:block;overflow:auto}</style>'+body+'</html>\n')
    print(json.dumps(totals))


if __name__=='__main__':
    main()
