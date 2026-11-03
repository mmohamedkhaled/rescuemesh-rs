#!/usr/bin/env python3
"""Wait for an autonomous campaign, then independently audit and chart raw results.

The analysis runs after the physical load stops; it never changes a workload,
protocol input, original result, or stopped node store.
"""
import argparse
from collections import defaultdict
import csv
import hashlib
import html
import json
import math
from pathlib import Path
import shlex
import statistics
import subprocess
import time

from physical_24h import HOSTS, hosts_probe, save, ssh
from physical_performance_report import measure_client, percentile, mean_ci, recovery_metrics, node_metrics, digest
from physical_topology import full_inventory, converged


def analyse(directory):
    result=json.loads((directory/'result.json').read_text())
    problems=[];warnings=[];clients=[];good=[]
    for client in range(1,result.get('client_count',3)+1):
        measured,_,inside,issues,notes=measure_client(directory/f'client{client}',result,client)
        clients.append(measured);good.extend(inside)
        problems.extend(f'client{client}: {s}' for s in issues);warnings.extend(notes)
    latencies=sorted(r['latency_ms'] for r in good)
    n=result.get('server_count',3)
    check=(directory/'check.txt').read_text()
    import re
    hashes=re.findall(r'node (\d+) applied (\d+) hash (\w+)',check)
    if len(hashes)!=n or {int(x[0]) for x in hashes}!=set(range(1,n+1)) or len({(x[1],x[2]) for x in hashes})!=1 or 'DIVERGED' in check:
        problems.append('Final independently recorded all-peer state fingerprints do not agree')
    if result['engine']=='direct' and not full_inventory(check,n):
        problems.append('Complete direct outcome inventory does not agree')
    states=json.loads((directory/'nodes-after.json').read_text())
    # Admin reads are sequential; equal fingerprints at the recorded check
    # boundary are authoritative. Different later indices are not divergence.
    if len(states)!=n or not all(s and s['ready'] and not s['silent'] and set(s['eligible'])==set(range(1,n+1)) for s in states):
        problems.append('Final admin readiness / complete eligibility evidence is missing')
    if result['status']!='passed':problems.append('Native trial runner did not pass: '+str(result.get('error',result['status'])))
    resource=node_metrics(directory,n)
    if set(map(int,resource['nodes']))!=set(range(1,n+1)):
        warnings.append('Native resource timeline does not cover every server; aggregate CPU/RSS comparisons are unavailable for this case')
        for k in ['cluster_cpu_mean_cores','cluster_peak_rss_mb','cluster_peak_log_mb','rss_fitted_mb_per_min']:resource[k]=None
    recovery=None
    if result['scenario'].endswith('-recovery'):
        recovery=recovery_metrics(result,json.loads((directory/'recovery-events.json').read_text()),good,clients)
        problems.extend(recovery['problems'])
    snapshot=None
    if result['scenario']=='forced-snapshot':
        from physical_report import snapshot_proof_errors
        proof=json.loads((directory/'forced-snapshot.json').read_text())
        events=[json.loads(line) for line in (directory/'node3/events.jsonl').read_text().splitlines() if line.strip()]
        installed=[e for e in events if e.get('ev')=='snapshot_installed' and e.get('node')==3]
        problems.extend(snapshot_proof_errors(proof,installed,require_fence=True,engine=result['engine']))
        field='last_index' if result['engine']=='raft' else 'max_slot_seen'
        snapshot=dict(frontier_field=proof.get('frontier_field',field),
                      offline_frontier=proof.get('offline_frontier',proof.get('old_'+field,proof['old_applied'])),
                      offline_applied=proof['old_applied'],healthy_base_at_restart=[n['base_index'] for n in proof['observations'][-1]['healthy']],
                      installed_snapshot_index=max((e['index'] for e in installed),default=None))
    if result.get('runner')=='resilience':
        from physical_resilience_report import audit as audit_fault
        problems.extend(audit_fault(directory)['audit_problems'])
    from physical_performance_report import bin_completions
    common_start=max(c['measured_start_unix_ms'] for c in clients);common_end=min(c['measured_end_unix_ms'] for c in clients)
    timeline=bin_completions(good,common_start,0,max(0,math.floor((common_end-common_start)/1000)))
    width=min(60,len(timeline)//2)
    first=timeline[:width];last=timeline[-width:] if width else []
    early=statistics.mean(b['completed'] for b in first) if first else None
    late=statistics.mean(b['completed'] for b in last) if last else None
    output={k:result[k] for k in ['id','engine','scenario','policy','users','duration','warmup','effort','repetition','seed','status']}
    output.update(server_count=n,client_count=len(clients),total_users=result['users']*len(clients),
                  completed=len(good),failed_requests=sum(c['failed_requests'] for c in clients),
                  throughput=sum(c['throughput'] for c in clients),p50_ms=percentile(latencies,50),
                  p95_ms=percentile(latencies,95),p99_ms=percentile(latencies,99),
                  answered_late=sum(c['answered_late'] for c in clients),unmet_plans=sum(c['unmet_plans'] for c in clients),
                  retries_total=sum(c['retries_total'] for c in clients),warmup_failed=sum(c['warmup_failed'] for c in clients),
                  resources=resource,recovery=recovery,snapshot=snapshot,problems=sorted(set(problems)),warnings=warnings,
                  soak=dict(window_s=width,first_window_throughput=early,last_window_throughput=late,
                            change_percent=100*(late/early-1) if early else None) if result['scenario']=='soak' else None,
                  input_sha256={str(p.relative_to(directory)):digest(p) for p in directory.rglob('*') if p.is_file() and p.suffix in ['.csv','.json','.jsonl','.txt']})
    for key in ['completed','failed_requests','throughput','answered_late','unmet_plans']:
        if key in result and abs(output[key]-result[key])>max(1e-5,abs(result[key])*1e-6):output['problems'].append('Raw arithmetic differs from result: '+key)
    return output


def chart(records,scenario,out):
    colors={'raft':'#2563eb','paxos':'#b45309','direct':'#008977'}
    groups=defaultdict(list)
    for r in records:
        if r['scenario']==scenario and r['policy']=='metric' and not r['problems']:
            groups[(r['engine'],r['server_count'] if scenario=='membership-scale' else r['total_users'])].append(r['throughput'])
    if not groups:return False
    xs=sorted({k[1] for k in groups});maxy=max(statistics.mean(v) for v in groups.values())*1.15
    x=lambda n:80+600*xs.index(n)/max(1,len(xs)-1)
    y=lambda n:320-250*n/max(maxy,1)
    parts=['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 760 400" role="img">','<rect width="760" height="400" fill="#fff"/>',f'<text x="30" y="28" font-family="sans-serif" font-size="17">{html.escape(scenario)} · metric policy · condition means</text>','<path d="M80 55V320H700" stroke="#738396" fill="none"/>']
    for step in range(5):
        v=maxy*step/4;parts.append(f'<text x="70" y="{y(v)+4}" text-anchor="end" font-family="sans-serif" font-size="12">{v:.0f}</text>')
    for n in xs:parts.append(f'<text x="{x(n)}" y="343" text-anchor="middle" font-family="sans-serif" font-size="12">{n}</text>')
    for engine,color in colors.items():
        points=[(n,mean_ci(groups[(engine,n)])) for n in xs if (engine,n) in groups]
        parts.append('<polyline fill="none" stroke="'+color+'" stroke-width="2" points="'+' '.join(f'{x(n)},{y(v["mean"])}' for n,v in points)+'"/>')
        for n,v in points:
            parts.append(f'<circle cx="{x(n)}" cy="{y(v["mean"])}" r="4" fill="{color}"/>')
            if v['ci95'] is not None:parts.append(f'<path d="M{x(n)} {y(v["mean"]-v["ci95"])}V{y(v["mean"]+v["ci95"])}" stroke="{color}"/>')
        parts.append(f'<text x="{110+list(colors).index(engine)*170}" y="383" fill="{color}" font-family="sans-serif" font-size="13">{engine}</text>')
    parts.append('</svg>');out.write_text(''.join(parts));return True


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--wait',action='store_true');p.add_argument('--interim',action='store_true')
    a=p.parse_args();r=a.root.resolve()
    if not r.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated root required')
    if a.wait:
        while True:
            state=json.loads((r/'status.json').read_text()) if (r/'status.json').exists() else {}
            if state.get('status') in ['completed','completed-with-findings','cancelled','aborted']:break
            deadline=json.loads((r/'schedule.json').read_text())['deadline_unix_s']
            if time.time()>deadline+4500:raise RuntimeError('Final controller state missing 75 minutes after deadline')
            time.sleep(30)
    if not a.interim and any(h.get('processes') for h in hosts_probe(r)):
        raise RuntimeError('Physical native load must stop before CPU-heavy raw analysis')
    out=r/'report/analysis';out.mkdir(parents=True,exist_ok=True)
    if not a.interim:
        # Verify actual protocol/load binaries again, independently of the
        # preparation manifest. A disconnected PC remains an explicit finding.
        identities=json.loads((r/'source-identities.json').read_text());verification={}
        for host in HOSTS:
            code="import pathlib,hashlib,json; r=pathlib.Path("+repr(str(r))+");print(json.dumps({e:{n:hashlib.sha256((r/e/'target/release'/n).read_bytes()).hexdigest() for n in ['rm-node','rm-load','rm-ctl','rm-audit-log']} for e in ['raft','direct']}))"
            try:
                actual=json.loads(subprocess.run(ssh()+[host,'python3 -c '+shlex.quote(code)],capture_output=True,text=True,timeout=30,check=True).stdout)
                verification[host]=dict(actual=actual,matches=all(actual[e][n]==identities[host][e][n] for e in actual for n in actual[e]))
            except Exception as error:verification[host]=dict(matches=False,error=repr(error))
        save(out/'binary-verification.json',verification)
        with (out/'clock-audit.log').open('w') as log:
            clock=subprocess.run(['python3',str(Path(__file__).parent/'physical_clock_audit.py'),'--out',str(out/'clock-final.json')],stdout=log,stderr=subprocess.STDOUT,timeout=120)
        if clock.returncode:save(out/'clock-error.json',dict(returncode=clock.returncode))
    records=[];errors=[]
    for path in sorted((r/'evidence').glob('*/result.json')):
        try:
            record=analyse(path.parent);records.append(record);save(out/(path.parent.name+'.json'),record)
        except Exception as error:errors.append(dict(trial=path.parent.name,error=repr(error)))
    save(out/'audit.json',dict(analysed=len(records),unanalysed=errors,findings=[dict(trial=x['id'],problems=x['problems']) for x in records if x['problems']],scope='Independent raw arithmetic, calibrated timestamps, all-peer final state / inventory, recovery windows and sampled process resources.'))
    groups=defaultdict(list)
    for t in records:groups[(t['engine'],t['scenario'],t['policy'],t['users'],t['effort'],t['server_count'],t['client_count'],t['duration'])].append(t)
    rows=[]
    for key,ts in groups.items():
        row=dict(zip(['engine','scenario','policy','users_per_client','effort','servers','clients','duration_s'],key));row.update(repetitions=len(ts),findings=sum(bool(t['problems']) for t in ts))
        if len({(t['repetition'],t['seed']) for t in ts})!=len(ts):raise ValueError('Duplicate repetition identity')
        for metric in ['throughput','p50_ms','p95_ms','p99_ms','failed_requests','answered_late','unmet_plans','retries_total']:
            stats=mean_ci([t[metric] for t in ts]);row.update({metric+'_mean':stats['mean'],metric+'_ci95':stats['ci95']})
        rows.append(row)
    save(out/'conditions.json',rows)
    if rows:
        with (out/'conditions.csv').open('w') as f:w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    charts=[scenario for scenario in ['scale','membership-scale','stress'] if chart(records,scenario,out/(scenario+'.svg'))]
    schedule=json.loads((r/'schedule.json').read_text());state=json.loads((r/'status.json').read_text())
    focused=schedule.get('profile')=='focused'
    title='Focused physical campaign' if focused else f"{schedule['hours']:g}-hour campaign"
    md='# Independent '+title+' analysis\n\n'
    md+=f"Controller status: **{state.get('status')}**. Independently analysed {len(records)} executions; {len(errors)} executions could not be analysed.\n\n"
    if focused:
        md+=f"Finite critical-path matrix with a {schedule['hours']*60:g}-minute workload deadline; storage replay and independent analysis run after load stops. The 90-second steady runs do not establish long-term endurance. Each trial uses a fresh cluster.\n\n"
    else:
        md+=f"This is a {schedule['hours']:g}-hour wall-clock workload window, including setup, fault control, collection and cooling. It is not {schedule['hours']:g} hours of continuous load on every engine. One-hour soaks are separate uninterrupted trials. Each repetition uses a fresh cluster. Storage replay and independent analysis follow the workload window.\n\n"
    md+='Latencies are pooled from raw requests inside each trial, then condition means and two-sided 95% t intervals are calculated over repetitions. Three client streams are not three repetitions. A missing interval means insufficient repetitions. Late replies, failed requests and unmet plans are separate. No condition with an audit finding enters the charts.\n\n'
    md+='| Engine / scenario / policy | Users × clients | Servers | Reps | Throughput mean | p99 mean ms | Findings |\n|---|---:|---:|---:|---:|---:|---:|\n'
    for t in rows:md+=f"| {t['engine']} / {t['scenario']} / {t['policy']} | {t['users_per_client']} × {t['clients']} | {t['servers']} | {t['repetitions']} | {t['throughput_mean']:.1f} | {t['p99_ms_mean']:.1f} | {t['findings']} |\n"
    md+='\n## Recovery criteria\n\nService recovery requires three consecutive complete one-second bins at ≥90% of pre-fault throughput. Latency recovery additionally requires p95 ≤2× baseline in three nonempty bins. Values below are confirmation delays after actual restore; null means not demonstrated in the finite trial. Raw fault commands, readiness bounds and both qualifying-window start and confirmation end remain in each analysis JSON. Host clock offset is sampled, not continuously bounded.\n\n'
    for t in records:
        if t['recovery']:
            recovery=t['recovery'];md+=f"- {t['id']}: service {json.dumps(recovery.get('throughput_90pct_after_restore'))}; service + latency {json.dumps(recovery.get('throughput_and_latency_after_restore'))}.\n"
        if t['soak']:md+=f"- {t['id']}: {t['duration']}-second steady run {json.dumps(t['soak'])}; RSS fit {t['resources'].get('rss_fitted_mb_per_min')} MiB/min. Retained outcomes affect memory; slope alone is not proof of a leak.\n"
    md+='\n## Scope and findings\n\n'+json.dumps(dict(unanalysed=errors,findings=[dict(trial=t['id'],problems=t['problems']) for t in records if t['problems']]),indent=2)+'\n\nStatic 3/4/5-server placement adds physical compute; it is not dynamic membership. SIGKILL is not power loss. User-space peer proxies do not model all WAN behavior. Direct owner claims remain volatile across owner restart. Native timelines only expose the first three servers in 4/5-member runs, so aggregate process-resource comparisons for those cases are explicitly unavailable. Final retained-storage replay is reported separately in ../storage-audit.json.\n'
    (out/'report.md').write_text(md)
    page='<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>RescueMesh '+html.escape(title)+'</title><style>body{font:16px/1.7 system-ui;max-width:1100px;margin:40px auto;padding:20px;color:#172e42}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:13px/1.6 monospace}img{width:100%;max-width:760px}a{color:#087b70}</style><h1>RescueMesh · '+html.escape(title)+'</h1><p><a href="report.md">Full report</a> · <a href="conditions.csv">Condition data</a> · <a href="audit.json">Audit findings</a></p>'
    page+=''.join(f'<img src="{c}.svg" alt="{html.escape(c)} throughput condition means and 95 percent intervals">' for c in charts)
    page+='<pre>'+html.escape(md)+'</pre></html>';(out/'index.html').write_text(page)
    save(out/'analysis-provenance.json',dict(generated_unix_s=time.time(),schedule=schedule,script_sha256=digest(Path(__file__)),source_identities_sha256=digest(r/'source-identities.json'),controller_state=state,interim=a.interim))
    print(json.dumps(dict(analysed=len(records),unanalysed=len(errors),findings=sum(bool(t['problems']) for t in records),out=str(out))))


if __name__=='__main__':main()
