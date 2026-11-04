#!/usr/bin/env python3
"""Independently account for every paced arrival and report overload/recovery."""
import argparse
from collections import Counter
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics

from physical_24h import save

UNSENT={'generator_late','generator_task_late','generator_inflight_limit'}
TIMEOUTS={'request_timeout','observer_deadline_overrun'}
SUCCESS={'ok','calibration_ok'}


def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def percentile(values,p):
    if not values:return None
    values=sorted(values);x=(len(values)-1)*p/100;a=math.floor(x);b=math.ceil(x)
    return values[a]+(values[b]-values[a])*(x-a)


def client(path,partial=False):
    params=json.loads((path/'params.json').read_text())
    stages=params['stages'];starts=[];bases=[];offset=seq=0
    for stage in stages:
        starts.append(offset);bases.append(seq)
        seq+=stage['rate_rps']*stage['duration_ms']//1000;offset+=stage['duration_ms']*1000
    rows=[];seen=set();issues=[]
    with (path/'requests.csv').open() as f:
        for row in csv.DictReader(f):
            if not all(row.get(k) is not None for k in ['seq','stage','scheduled_us','dispatch_us','finished_us','outcome','retries','worker','attempt','replied_by','unmet']):
                issues.append('truncated CSV row');continue
            try:
                value={k:int(v) if k!='outcome' else v for k,v in row.items()}
                i=value['stage']
                if not 0<=i<len(stages):raise ValueError('invalid stage index')
                s=stages[i];slot=value['seq']-bases[i]
                if value['seq'] in seen:issues.append('duplicate arrival ID')
                seen.add(value['seq'])
                if not 0<=slot<s['rate_rps']*s['duration_ms']//1000 or slot%params['clients']!=params['client_index']:
                    issues.append('arrival ID is outside its strided client allocation')
                if value['scheduled_us']!=starts[i]+slot*1_000_000//s['rate_rps']:issues.append('scheduled timestamp differs from independently computed slot')
                if value['outcome'] not in UNSENT|TIMEOUTS|SUCCESS|{'unexpected_response'}:issues.append('unknown outcome')
                if value['outcome'] in UNSENT:
                    if value['dispatch_us']!=-1:issues.append('unsent arrival is labeled dispatched')
                else:
                    if value['dispatch_us']<value['scheduled_us']:issues.append('arrival dispatched before its schedule')
                    if value['dispatch_us']>value['scheduled_us']+params['max_lag_us']:issues.append('late arrival was dispatched rather than recorded as a generator miss')
                    if value['finished_us']<value['dispatch_us']:issues.append('negative response time')
                    if value['outcome']=='ok' and value['worker'] not in [1,2,3]:issues.append('successful incident has no valid worker')
                    if value['outcome']=='calibration_ok' and not params['calibrate']:issues.append('synthetic outcome in a physical trial')
                rows.append(value)
            except (ValueError,TypeError,KeyError,IndexError) as error:issues.append('malformed CSV row: '+str(error))
    expected=sum(len(range(params['client_index'],s['rate_rps']*s['duration_ms']//1000,params['clients'])) for s in stages)
    if len(seen)!=expected:issues.append(f'incomplete arrival accounting: {len(seen)}/{expected}')
    journal_path=path/'dispatches.csv';journal={};journal_stages={}
    if journal_path.exists():
        with journal_path.open() as f:
            for raw in csv.DictReader(f):
                try:
                    r={k:int(v) for k,v in raw.items()};i=r['stage']
                    if not 0<=i<len(stages):raise ValueError('invalid journal stage')
                    stage=stages[i];slot=r['seq']-bases[i]
                    if r['seq'] in journal:issues.append('duplicate dispatch journal ID')
                    if not 0<=slot<stage['rate_rps']*stage['duration_ms']//1000 or slot%params['clients']!=params['client_index']:
                        issues.append('journal ID is outside its client allocation')
                    if r['scheduled_us']!=starts[i]+slot*1_000_000//stage['rate_rps'] or not r['scheduled_us']<=r['dispatch_us']<=r['scheduled_us']+params['max_lag_us']:
                        issues.append('journal pacing timestamps disagree with its schedule')
                    journal[r['seq']]=r
                    phase=journal_stages.setdefault(i,dict(dispatched=0,within_window=0))
                    phase['dispatched']+=1
                    phase['within_window']+=starts[i]<=r['dispatch_us']<starts[i]+stage['duration_ms']*1000
                except (ValueError,TypeError,KeyError) as error:issues.append('malformed dispatch journal: '+str(error))
        sent={r['seq']:r for r in rows if r['dispatch_us']>=0}
        for seq,r in sent.items():
            j=journal.get(seq)
            if j is None or any(j[k]!=r[k] for k in ['stage','scheduled_us','dispatch_us']):issues.append('CSV dispatch differs from its independent start journal')
        if not partial and set(journal)!=set(sent):issues.append('dispatch journal and final outcome IDs differ')
    elif params.get('journal_version',0)>=1:issues.append('required dispatch journal missing')
    outcomes=dict(Counter(r['outcome'] for r in rows))
    metrics=dict(rows=len(rows),dispatched=sum(r['dispatch_us']>=0 for r in rows),outcomes=outcomes,
                 generator_dropped=sum(outcomes.get(k,0) for k in UNSENT),timed_out=sum(outcomes.get(k,0) for k in TIMEOUTS))
    summary_path=path/'summary.json'
    native=json.loads(summary_path.read_text()) if summary_path.exists() else None
    if native:
        for key,value in metrics.items():
            if native.get(key)!=value:issues.append('native summary differs from raw CSV: '+key)
        if native.get('peak_inflight',0)>params['max_inflight']:issues.append('native in-flight cap exceeded')
    elif not partial:issues.append('native summary missing')
    return dict(client_index=params['client_index'],expected_arrivals=expected,metrics=metrics,
                issues=sorted(set(issues)),native=native,params=params,
                dispatch_journal=dict(present=journal_path.exists(),rows=len(journal),by_stage=journal_stages,
                    missing_outcomes=len(set(journal)-{r['seq'] for r in rows if r['dispatch_us']>=0}) if journal_path.exists() else None),
                input_sha256={p.name:digest(p) for p in [path/'requests.csv',path/'params.json',summary_path,journal_path] if p.exists()}),rows


def stage_metrics(rows,stage_index,stage,start_us):
    cohort=[r for r in rows if r['stage']==stage_index];end_us=start_us+stage['duration_ms']*1000
    sent=[r for r in cohort if r['dispatch_us']>=0];ok=[r for r in cohort if r['outcome'] in SUCCESS]
    during=[r for r in rows if r['outcome'] in SUCCESS and start_us<=r['finished_us']<end_us]
    in_window=[r for r in sent if start_us<=r['dispatch_us']<end_us]
    planned=stage['rate_rps']*stage['duration_ms']//1000;seconds=stage['duration_ms']/1000
    # Assign each observation once. Scanning every arrival for every second is
    # quadratic in the duration of a fixed-rate run (billions of comparisons for
    # a 30-minute condition), even though the bin definition is unchanged.
    bins=[dict(second=second,dispatched=0,completed=0) for second in range(math.ceil(seconds))]
    for row in in_window:
        bins[(row['dispatch_us']-start_us)//1_000_000]['dispatched']+=1
    for row in during:
        bins[(row['finished_us']-start_us)//1_000_000]['completed']+=1
    lags=[(r['dispatch_us']-r['scheduled_us'])/1000 for r in sent]
    latencies=[(r['finished_us']-r['dispatch_us'])/1000 for r in ok]
    end_to_end=[(r['finished_us']-r['scheduled_us'])/1000 for r in ok]
    return dict(name=stage['name'],target_rps=stage['rate_rps'],duration_s=seconds,planned=planned,dispatched=len(sent),
        dispatched_in_window=len(in_window),actual_rpc_start_rps=len(in_window)/seconds if seconds else None,
        arrival_coverage=len(sent)/planned if planned else None,
        generator_misses=sum(r['outcome'] in UNSENT for r in cohort),outcomes=dict(Counter(r['outcome'] for r in cohort)),
        successful_eventually=len(ok),successful_within_stage=sum(r['finished_us']<end_us for r in ok),successful_after_stage=sum(r['finished_us']>=end_us for r in ok),
        completed_during_window=len(during),completion_rps=len(during)/seconds if seconds else None,
        timeouts=sum(r['outcome'] in TIMEOUTS for r in cohort),native_request_timeouts=sum(r['outcome']=='request_timeout' for r in cohort),observer_deadline_overruns=sum(r['outcome']=='observer_deadline_overrun' for r in cohort),unmet_plans=sum(r['unmet']>0 for r in ok),
        retries=sum(r['retries'] for r in cohort),explicit_server_rejections=None,
        pacing_qualified=bool(planned and len(in_window)>=.99*planned and not any(r['outcome']=='generator_inflight_limit' for r in cohort)),
        scheduling_lag_ms={f'p{p}':percentile(lags,p) for p in [50,95,99,100]},
        response_latency_ms={f'p{p}':percentile(latencies,p) for p in [50,95,99,100]},
        scheduled_to_reply_ms={f'p{p}':percentile(end_to_end,p) for p in [50,95,99,100]},per_second=bins)


def node_timeline(path):
    timeline=[]
    if not path.exists():return timeline
    for line in path.read_text().splitlines():
        if not line.strip():continue
        value=json.loads(line);nodes=value['nodes'];good=[n for n in nodes if n]
        timeline.append(dict(elapsed_us=int(value['observed_elapsed_ms']*1000),sample_started_us=int(value['elapsed_ms']*1000),
            complete=len(nodes)==len(good)==3,queue=sum(n['queue_len'] for n in good),
            max_log_gap=max([max(0,n.get('last_index',n.get('max_slot_seen',n['applied']))-n['applied']) for n in good] or [0]),
            client_in_messages=sum(n['sent']['client_in'][0] for n in good),client_in_bytes=sum(n['sent']['client_in'][1] for n in good),
            replica_rejected_commands=sum(n.get('rejected',0) for n in good),rss_mb=sum(n['rss_kb'] for n in good)/1024,
            accept_conflicts=sum(n.get('accept_conflicts',0) for n in good),nodes=nodes))
    return timeline


def recovery(rows,stages,timeline):
    baseline_end=stages[0]['duration_ms']*1000
    drop_us=baseline_end+stages[1]['duration_ms']*1000
    recovery_end=drop_us+stages[2]['duration_ms']*1000
    baseline=[r for r in rows if r['stage']==0 and r['dispatch_us']>=min(5_000_000,baseline_end//2) and r['outcome'] in SUCCESS]
    baseline_p95=percentile([(r['finished_us']-r['dispatch_us'])/1000 for r in baseline],95)
    threshold=max(20.,2*baseline_p95) if baseline_p95 is not None else None
    baseline_nodes=[s for s in timeline if s['complete'] and 5_000_000<=s['elapsed_us']<baseline_end]
    queue_limit=(max(s['queue'] for s in baseline_nodes)+3) if baseline_nodes else None
    gap_limit=max(100,2*max(s['max_log_gap'] for s in baseline_nodes)) if baseline_nodes else None
    windows=[];run=0;first=None;confirmed=None
    target=[r for r in rows if r['stage']==1 and r['dispatch_us']>=0]
    probes=[r for r in rows if r['stage']==2]
    for low in range(drop_us,recovery_end,5_000_000):
        high=min(recovery_end,low+5_000_000)
        cohort=[r for r in probes if low<=r['scheduled_us']<high]
        on_time=[r for r in cohort if r['outcome'] in SUCCESS and r['finished_us']<=high]
        lat=[(r['finished_us']-r['dispatch_us'])/1000 for r in cohort if r['outcome'] in SUCCESS]
        scheduled=(high-low)*stages[2]['rate_rps']//1_000_000
        pending=sum(r['finished_us']>high for r in target)
        samples=[s for s in timeline if low<=s['elapsed_us']<high]
        node_ok=bool(samples and all(s['complete'] for s in samples) and queue_limit is not None and all(s['queue']<=queue_limit and s['max_log_gap']<=gap_limit for s in samples))
        p95=percentile(lat,95)
        healthy=bool(scheduled and len(on_time)>=.99*scheduled and p95 is not None and threshold is not None and p95<=threshold and pending==0 and node_ok)
        windows.append(dict(from_drop_s=(low-drop_us)/1e6,to_drop_s=(high-drop_us)/1e6,scheduled=scheduled,completed_by_window_end=len(on_time),
                            probe_p95_ms=p95,target_rpc_pending=pending,server_samples=len(samples),server_backlog_healthy=node_ok,healthy=healthy))
        if healthy:
            run+=1
            if run==1:first=(low-drop_us)/1e6
            if run>=3 and confirmed is None:confirmed=dict(first_healthy_window_s=first,confirmed_after_s=(high-drop_us)/1e6)
        else:run=0
    return dict(baseline_p95_ms=baseline_p95,probe_p95_limit_ms=threshold,server_queue_limit=queue_limit,server_log_gap_limit=gap_limit,
        window_s=5,required_consecutive_windows=3,recovered=confirmed is not None,recovery=confirmed,
        observation_window_s=stages[2]['duration_ms']/1000,windows=windows,
        definition='Three consecutive 5s windows: >=99% scheduled low-rate probes finish by window end, p95 <= max(2x baseline p95,20ms), no outstanding target RPCs, and all sampled server queues/log gaps return to baseline bounds. Client timeout is not server recovery.')


def analyse(path,partial=False):
    result=json.loads((path/'result.json').read_text()) if (path/'result.json').exists() else {}
    clients=[];rows=[];issues=[]
    for i in range(1,4):
        try:
            c,r=client(path/f'client{i}',partial);clients.append(c);rows.extend(r)
            issues.extend(f'client{i}: {x}' for x in c['issues'])
        except Exception as error:issues.append(f'client{i}: {type(error).__name__}: {error}')
    stages=clients[0]['params']['stages'] if clients else []
    if clients:
        if {c['params']['client_index'] for c in clients}!={0,1,2}:issues.append('not all three strided client allocations are present')
        for c in clients:
            if c['params']['stages']!=stages or c['params']['clients']!=3:issues.append('incompatible client schedules')
    stage_results=[];start=0
    for i,stage in enumerate(stages):
        metric=stage_metrics(rows,i,stage,start)
        if clients and all(c['dispatch_journal']['present'] for c in clients):
            starts=sum(c['dispatch_journal']['by_stage'].get(i,{}).get('within_window',0) for c in clients)
            metric.update(actual_rpc_start_rps=starts*1000/stage['duration_ms'] if stage['duration_ms'] else None,
                dispatched_in_window=starts,dispatched=sum(c['dispatch_journal']['by_stage'].get(i,{}).get('dispatched',0) for c in clients),
                rate_is_lower_bound=partial)
        if issues:metric['pacing_qualified']=False
        stage_results.append(metric);start+=stage['duration_ms']*1000
    timeline=node_timeline(path/'client1/nodes-timeline.jsonl')
    complete=[s for s in timeline if s['complete']]
    resources=dict(samples=len(timeline),complete_samples=len(complete),missing_peer_samples=sum(not s['complete'] for s in timeline),
        peak_queue=max((s['queue'] for s in complete),default=None),peak_log_gap=max((s['max_log_gap'] for s in complete),default=None),
        peak_cluster_rss_mb=max((s['rss_mb'] for s in complete),default=None),
        received_client_frames_delta=complete[-1]['client_in_messages']-complete[0]['client_in_messages'] if len(complete)>1 else None,
        received_client_bytes_delta=complete[-1]['client_in_bytes']-complete[0]['client_in_bytes'] if len(complete)>1 else None,
        replica_rejected_command_events=complete[-1]['replica_rejected_commands']-complete[0]['replica_rejected_commands'] if len(complete)>1 else None,
        max_accept_conflicts=max((s['accept_conflicts'] for s in complete),default=None))
    recovered=recovery(rows,stages,timeline) if stages else None
    return dict(trial=result.get('id',path.name),engine=result.get('engine'),target_rps=result.get('target_rps'),repetition=result.get('repetition'),
        full_arrival_accounting=not issues,issues=sorted(set(issues)),partial=partial,clients=clients,stages=stage_results,
        resources=resources,recovery=recovered,
        take_unacked=sum(c['native']['take_unacked'] for c in clients) if len(clients)==3 and all(c['native'] and c['native'].get('take_unacked') is not None for c in clients) else None,
        rate_semantics='Actual rate counts application RPC starts within the target window, not server acceptance. Middleware multicasts to peers and retries. Server client-frame counters also include retried requests and direct Take/NotTaken messages.',
        latency_semantics='Successful-response percentiles are conditional on success; request timeouts, generator misses and scheduled-to-response delay are explicit. Timed-out requests are not silently removed from counts.',
        explicit_server_rejections=None,rejection_note='No explicit overload rejection response exists in the public client protocol. Internal rejected-command events are separate and may be replicated.',
        input_sha256={str(p.relative_to(path)):digest(p) for p in [path/'client1/nodes-timeline.jsonl',path/'nodes-before.json',path/'check.txt'] if p.exists()})


def report(root):
    records=[]
    for path in sorted((root/'evidence').glob('*/result.json')):
        r=json.loads(path.read_text())
        if r['status'] in ['running','pending-analysis']:continue
        analysis=path.parent/'analysis.json'
        a=json.loads(analysis.read_text()) if analysis.exists() else dict(full_arrival_accounting=False,stages=[],recovery=None,
            issues=['Independent analysis is missing'],resources=dict(peak_queue=None,peak_log_gap=None,replica_rejected_command_events=None))
        records.append((r,a))
    status=json.loads((root/'status.json').read_text())
    profile=status.get('schedule',{}).get('profile','pulses')
    rows=[]
    for result,a in records:
        target=next((s for s in a['stages'] if s['name']=='target'),{})
        rows.append(dict(trial=result['id'],engine=result['engine'],target_rps=result['target_rps'],repetition=result['repetition'],status=result['status'],
            target_duration_s=result.get('load_ms',20000)/1000,
            full_arrival_accounting=a['full_arrival_accounting'],pacing_qualified=target.get('pacing_qualified'),actual_rpc_start_rps=target.get('actual_rpc_start_rps'),
            completion_rps=target.get('completion_rps'),planned=target.get('planned'),dispatched=target.get('dispatched'),generator_misses=target.get('generator_misses'),
            timeouts=target.get('timeouts'),p95_ms=target.get('response_latency_ms',{}).get('p95'),p99_ms=target.get('response_latency_ms',{}).get('p99'),
            recovered=(a.get('recovery') or {}).get('recovered'),recovery_confirmed_s=((a.get('recovery') or {}).get('recovery') or {}).get('confirmed_after_s'),
            peak_queue=a['resources']['peak_queue'],peak_log_gap=a['resources']['peak_log_gap'],
            explicit_server_rejections=None,replica_rejected_command_events=a['resources']['replica_rejected_command_events']))
    out=root/'report';out.mkdir(exist_ok=True)
    save(out/'summary.json',dict(status=status,executions=len(rows),results=rows,
        totals=dict(planned=sum(r.get('planned') or 0 for r in rows),dispatched=sum(r.get('dispatched') or 0 for r in rows),
                    timeouts=sum(r.get('timeouts') or 0 for r in rows),generator_misses=sum(r.get('generator_misses') or 0 for r in rows)),
        profile=profile,
        limitations=('Finite 30-minute 1k and 5-minute 10k independently paced conditions; not multi-day endurance. ' if profile=='sustained' else 'Short 20-second independently paced overload pulses, not sustained multi-hour capacity. ')+
            'Single-thread/transport/client limits remain visible. Missing or partial evidence never qualifies a rate. Explicit server overload rejection is not exposed by this protocol. Histories do not establish general linearizability.'))
    if rows:
        with (out/'conditions.csv').open('w') as f:
            writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    md='# Independently paced physical overload sweep\n\n'
    md+=f"Status: **{status['status']}**. Recorded trial results: **{len(rows)}**. Missing analysis remains explicit through failed full-arrival accounting.\n\n"
    if profile=='sustained':
        md+='Each fresh cluster receives a 15s/100-rps baseline, 30min at 1k RPC/s or 5min at 10k RPC/s, then 180s/100-rps recovery probes and a 70s drain. RPC targets are >=99.9% eventual successful target arrivals, <=0.1% timeouts, conditional response p99 <=1s and recovery confirmed <=120s. Service target checks are retained per trial. This is finite sustained-load coverage, not multi-day capacity proof.\n\n'
    else:
        md+='Each fresh cluster receives a 15s/100-rps baseline, a 20s target pulse, then 120s/100-rps recovery probes and a 70s drain. Rates are aggregate across three client PCs. Three repetitions are planned per method/rate. Every planned arrival is accounted for, including generator misses.\n\n'
    md+='| Method | Target RPC/s | Rep | Actual RPC starts/s | Completions/s during pulse | Target timeouts | Generator misses | p99 response ms | Recovery confirmed s | Status |\n|---|---:|---:|---:|---:|---:|---:|---:|---:|---|\n'
    def fmt(v):return 'n/a' if v is None else f'{v:.2f}' if isinstance(v,float) else str(v)
    for r in rows:
        md+='| '+' | '.join(fmt(r[k]) for k in ['engine','target_rps','repetition','actual_rpc_start_rps','completion_rps','timeouts','generator_misses','p99_ms','recovery_confirmed_s','status'])+' |\n'
    md+='\nActual input is application RPC starts, not a server-acceptance count. Middleware multicasts to three peers and retries. Server received-frame counters include retried requests and direct Take/NotTaken messages. Explicit server overload rejection is unobservable; internal rejected-command events are reported separately. Successful-response percentiles exclude failures, whose counts and raw records remain explicit. Recovery requires low-rate probes and sampled server backlog to return to baseline bounds for three consecutive 5s windows; a client timeout alone is not recovery.\n\n'
    md+='Full arrival accounting and pacing qualification are separate from performance success. Raw CSVs, source/binary identities, sample times, missed observations, faults/guard stops, final convergence checks and stopped stores remain on the controller. Only completed conditions qualify their recorded duration; no physical power-loss, Byzantine or general history-linearizability claim is made.\n'
    (out/'report.md').write_text(md)
    return rows


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);a=p.parse_args();report(a.root)
if __name__=='__main__':main()
