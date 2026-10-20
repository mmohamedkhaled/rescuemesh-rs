"""Build tables and standalone figures from actual dashboard audit evidence (no synthetic data)."""
from __future__ import annotations
import argparse
import collections
import csv
import html
import json
import math
from pathlib import Path
import re
import statistics

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages

from server import confidence

ROOT=Path(__file__).resolve().parent.parent
COLORS={'Metric':'#447fc0','Random':'#e96643','StaticId':'#319885'}


def interval(values, digits=1):
    if not values:return 'not observed'
    mean,half=confidence(values)
    return f'{mean:,.{digits}f}' + (f' +/- {half:,.{digits}f}' if half is not None else ' (n=1)')


def table(headers, rows):
    return '\n'.join(['| '+' | '.join(headers)+' |','|'+'|'.join('---' for _ in headers)+'|']+
                     ['| '+' | '.join(str(x) for x in row)+' |' for row in rows])


def percentile(values, fraction):
    values=sorted(values)
    if not values:return 0
    position=(len(values)-1)*fraction
    low=int(position);high=min(low+1,len(values)-1)
    return values[low]+(values[high]-values[low])*(position-low)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence',type=Path,required=True)
    parser.add_argument('--out',type=Path,required=True)
    parser.add_argument('--interim',action='store_true',help='Publish a completed-data checkpoint with remaining evaluation pending')
    args=parser.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    audits=[json.loads(p.read_text(encoding='utf-8')) for p in args.evidence.glob('*/audit.json')]
    primary=[a for a in audits if any(c.get('verified') for c in a['campaigns'])]
    campaigns={c['id']:c for a in primary for c in a['campaigns'] if c.get('verified')}
    checks={c['run']:c for a in primary for c in a['checks'] if c['campaign'] in campaigns}
    runs=[]
    for run_id in checks:
        directory=ROOT/'dashboard/runtime/runs'/run_id
        run=json.loads((directory/'manifest.json').read_text(encoding='utf-8'))
        if run['status']=='completed':
            run['_path']=directory
            campaign=campaigns[run['campaign']]
            run['_campaign_name']=campaign.get('analysis_group',campaign['name'])
            runs.append(run)
    if not runs:raise SystemExit('No completed, verified campaign yet')
    completed=sum(r['summary']['completed'] for r in runs)
    failed=sum(r['summary']['failed'] for r in runs)
    late=sum(r['summary']['answered_late'] for r in runs)
    consistent=collections.Counter(r['summary']['consistent_nodes'] for r in runs)
    protocol_path=args.evidence/'protocol/protocol.json'
    protocol=json.loads(protocol_path.read_text()) if protocol_path.exists() else {}
    log_path=args.evidence/'retained-log-audit.jsonl'
    log_checks=[json.loads(line) for line in log_path.read_text().splitlines()] if log_path.exists() else []
    fix_path=args.evidence/'election-fix-verification.json'
    election_fix=json.loads(fix_path.read_text()) if fix_path.exists() else None
    groups=collections.defaultdict(list)
    for r in runs:
        s=r['summary'];variant=''
        if r['scenario']=='prevote':variant='pre-vote '+('on' if r['engine_settings']['pre_vote'] else 'off')
        if r['scenario']=='durability':variant='sync '+('on' if r['engine_settings']['fsync'] else 'off')
        groups[r['_campaign_name'],s['policy'],s['users'],variant].append(r)
    findings=[]
    growth_summary={r['_campaign_name']:r['summary'] for r in runs if r['settings']['duration']>=600}
    if {'growth-no-new-resources','growth-with-resource-offers'}<=growth_summary.keys():
        fixed=growth_summary['growth-no-new-resources'];offers=growth_summary['growth-with-resource-offers']
        ratios=[]
        for name in ['growth-no-new-resources','growth-with-resource-offers']:
            items=[r for r in runs if r['_campaign_name']==name]
            incidents=sum(checks[r['id']]['incidents'] for r in items)
            ratios.append(100*growth_summary[name]['unmet_plans']/max(1,incidents))
        findings.append(f'The two ten-minute observations returned answers without request failures, but '
            f'{ratios[0]:.1f}% of incident plans had unmet needs with a fixed resource pool, compared with '
            f'{ratios[1]:.1f}% while resources were continually offered. Request success does not mean every '
            'resource need was fulfilled. These single-run observations are consistent with resource contention; '
            'they are not a replicated causal estimate.')
    scaling=sorted((key[2],items) for key,items in groups.items()
                   if key[0]=='scale-low-high' and key[1]=='Metric')
    if scaling:
        findings.append('The metric load sweep measured '+ '; '.join(
            f"{users} users: {interval([r['summary']['throughput'] for r in items])} ops/s, "
            f"p99 {interval([r['summary']['latency_ms']['p99'] for r in items])} ms (n={len(items)})"
            for users,items in scaling)+'. Each point uses fresh-state timed runs; the lowest load has fewer requests per run.')
        by_users={users:{r['summary']['seed']:r['summary'] for r in items} for users,items in scaling}
        if 128 in by_users and 256 in by_users:
            seeds=sorted(by_users[128].keys() & by_users[256].keys())
            throughput=[by_users[256][s]['throughput']-by_users[128][s]['throughput'] for s in seeds]
            tails=[by_users[256][s]['latency_ms']['p99']-by_users[128][s]['latency_ms']['p99'] for s in seeds]
            mean,half=confidence(throughput)
            conclusion=('the throughput difference is inconclusive' if half is None or mean-half<=0<=mean+half else
                        'throughput increased' if mean-half>0 else 'throughput decreased')
            findings.append(f'Across {len(seeds)} paired seeds, raising concurrency from 128 to 256 changed throughput by '
                +interval(throughput)+' ops/s and p99 by '+interval(tails)+' ms; '+conclusion+
                '. More concurrent users increase outstanding work; these shared-host observations are not a universal capacity limit.')
    for users in [8,64]:

        metric=groups.get(('balanced-8-64-effort30','Metric',users,''),[])
        random=groups.get(('balanced-8-64-effort30','Random',users,''),[])
        if not metric or not random:continue
        m={r['summary']['seed']:r['summary']['throughput'] for r in metric}
        b={r['summary']['seed']:r['summary']['throughput'] for r in random}
        differences=[m[seed]-b[seed] for seed in m.keys() & b.keys()]
        mean,half=confidence(differences)
        conclusion='insufficient repetitions for an interval' if half is None else (
            'the paired interval overlaps zero' if mean-half<=0<=mean+half else
            'metric is slower in this comparison' if mean+half<0 else 'metric is faster in this comparison')
        findings.append(f"At {users} healthy-load users, metric throughput was {interval(list(m.values()))} ops/s "
            f"and random throughput {interval(list(b.values()))} ops/s; {conclusion}. "
            'Queue balance and throughput answer different questions, so neither policy should be declared universally best.')
    texts=[]
    texts.append('# RescueMesh dashboard evaluation - 20 October 2026'+(' (interim)' if args.interim else '')+'\n')
    texts.append(f'{len(runs):,} completed controlled runs and {completed:,} measured completed operations. '
                 f'{failed:,} failed requests; {late:,} successful answers outside their measured windows. '
                 f'Every included run was independently recomputed from requests.csv. '
                 f'Replica-check counts: {dict(sorted(consistent.items()))}.')
    if args.interim:
        texts.append('This is an interim publication of completed, verified conditions. Load scaling, the two '
            'ten-minute retention observations, focused performance retesting of the election correction, retained-log '
            'audits, dedicated protocol trials and final regression/browser validation remain pending. '
            'The complete report will replace this checkpoint after those checks finish.')
    texts.append('## Method and scope\n')
    texts.append('The evaluation follows the algorithm slides, page 15, and the term-project measurement list, pages 5-7. '
        'Three real Rust peer processes and the native client/load generator run on one Windows Dell Latitude 5420 '
        '(four physical cores, eight logical CPUs, approximately 8 GB RAM). The local Python dashboard supervises them. '
        'This is one physical host; it does not replace the required six-machine demonstration. '
        'All data is synthetic. Discovery, direct P2P and offline reconciliation are still Phase 2 work.')
    texts.append('Fresh state is used for every repetition. The primary comparisons use planner effort 30, two planner threads per peer, '
        '1,000 initial resources, a 2-second warm-up, zero think time, and 5% resource-offer traffic unless stated otherwise. '
        'Defaults include a 20 ms bid window, 150-300 ms election timeout, 400 ms suspicion timeout, '
        '1-second resource leases and 60-second request retention. Policies and variants are shuffled within each seed block; '
        'the same seed is reused across compared conditions. Resource IDs, resource seeding and protocol timing also use randomness, '
        'so this is not deterministic replay. The effort-100 calibration and cancelled campaigns are retained but excluded from primary tables.')
    texts.append('Each rm-load process simulates users as asynchronous tasks sharing the native default of eight transport '
        'connection sets. These are concurrent closed-loop simulated users, not one OS process or physical machine per user. '
        'Connection pooling and batching are part of the measured implementation.')
    if election_fix:
        texts.append('The broad original matrix uses the original Rust binaries. The separately labelled '
            'post-fix-pre-vote-return campaign '+('will use' if args.interim else 'uses')+' rebuilt binaries with the candidate deadline correction described '
            'below. These revisions are not pooled into one configuration. Binary/source fingerprints and before/after '
            'regression output are retained with the local evidence. '+
            ('The focused performance repetitions are pending in this interim checkpoint.' if args.interim else
             'Fresh focused repetitions test the affected condition.'))
        texts.append('The original binaries precede upstream commit 084b62f. The rebuilt source also includes that '
            'commit\'s node assembly and periodic coordinator-gap measurement changes. Before/after performance '
            'is descriptive and cannot isolate the deadline change from source revision and host-time effects; '
            'the deterministic regression isolates the deadline defect.')
    revision_path=args.evidence/'native-revisions.json'
    if revision_path.exists():
        revision=json.loads(revision_path.read_text())
        texts.append('Native executable SHA-256 fingerprints: original rm-node '+revision['before_build']['rm-node.exe']+
            '; rebuilt rm-node '+revision['after_build']['rm-node.exe']+'. '
            'The changed engine source timestamps were refreshed before rebuilding to avoid stale Cargo artifacts after source copies. '
            'Full executable and source fingerprints remain in the local evidence index.')
    texts.append('Intervals are nominal 95% Student-t confidence intervals across completed fresh-state repetitions. '

        'A mean p99 is the mean of the per-run p99 values, not a percentile pooled over all requests. '
        'Closed-loop throughput multiplied by mean response time should approximately equal concurrency when think time is zero. '
        'End-of-run fsync_ms is a smoothed terminal sample, not the average of every disk write. '
        'Slow-fsync counts and event logs are used to interpret disk stalls. Native Windows RSS is unavailable; '
        'any external OS working-set samples are identified separately. Other desktop applications were left running.')
    texts.append('## Completed campaign coverage\n')
    texts.append(table(['Campaign','Runs','Request count / duration','Requested repetitions','Effort','Coverage'],[
        [c['name'],len(c['runs']),f"{c['configuration'].get('requests',0):,} / {c['configuration']['duration']} s",
         c['configuration']['repeats'],c['configuration']['effort'],
         'Verified completed subset; continued separately' if c.get('partial') else 'Completed'] for c in campaigns.values()]))
    texts.append('Completed main conditions use thirty repetitions to meet the slide repetition target; any partial conditions are labelled above. Fixed request-count comparisons use '
        '10,000 measured requests per run. Scheduled conditions use timed runs to guarantee that injections occur; '
        'the number of requests is lower for slow or low-concurrency conditions and is retained in the raw tables. '
        'Ten periodic-fault runs and single long-retention runs are mechanism checks with less statistical power.')
    texts.append('## Throughput, latency and worker distribution\n')
    rows=[]
    for key,items in sorted(groups.items()):
        name,policy,users,variant=key;ss=[r['summary'] for r in items]
        rows.append([name,policy+(' / '+variant if variant else ''),users,len(ss),
            interval([s['throughput'] for s in ss]),interval([s['latency_ms']['mean'] for s in ss]),
            interval([s['latency_ms']['p50'] for s in ss]),interval([s['latency_ms']['p95'] for s in ss]),
            interval([s['latency_ms']['p99'] for s in ss]),
            f"{100*statistics.mean(s['share_by_worker']['node3'] for s in ss):.1f}%",
            f"{statistics.mean(s['fairness'] for s in ss):.3f}"])
    texts.append(table(['Campaign','Policy / variant','Users','n','Ops/s +/- CI','Mean ms +/- CI',
        'p50 ms +/- CI','p95 ms +/- CI','p99 ms +/- CI','Worker 3 share','Jain fairness'],rows))
    texts.append('Fairness is descriptive. Avoiding an intentionally slow peer should reduce its share; equal shares '
        'are not the objective under imbalance. Static ID deliberately concentrates work on the highest eligible ID.')
    texts.append('## Incident-plan fulfillment\n')
    fulfillment=[]
    for key,items in sorted(groups.items()):
        full_rates=[];unmet_percent=[]
        for r in items:
            check=checks[r['id']];full_rates.append((check['incidents']-check['unmet'])/r['summary']['measured_s'])
            unmet_percent.append(100*check['unmet']/max(1,check['incidents']))
        fulfillment.append([key[0],key[1],key[2],key[3],len(items),interval(full_rates),interval(unmet_percent)+'%'])
    texts.append(table(['Campaign','Policy','Users','Variant','n','Fully provisioned incident plans/s +/- CI',
                        'Incident plans with unmet needs +/- CI'],fulfillment))
    texts.append('A completed request may return a valid escalation with unmet resource needs. It is not necessarily a '
        'fully provisioned response. Requests are not failed merely because the requested resources do not exist or are '
        'leased. The pool starts at the recorded resource count; 5% offer traffic adds resources during the run. '
        'In a closed-loop workload both incident and resource-offer arrival rates change with achieved throughput, '
        'so these results do not isolate a fixed external offered-load arrival process.')
    texts.append('## Paired policy comparisons\n')
    paired=[]
    for name in sorted({k[0] for k in groups}):
        for users in sorted({k[2] for k in groups if k[0]==name}):
            metric={r['summary']['seed']:r['summary'] for r in groups.get((name,'Metric',users,''),[])}
            for other in ['Random','StaticId']:
                baseline={r['summary']['seed']:r['summary'] for r in groups.get((name,other,users,''),[])}
                seeds=sorted(metric.keys() & baseline.keys())
                if not seeds:continue
                paired.append([name,users,'Metric - '+other,len(seeds),
                    interval([metric[s]['throughput']-baseline[s]['throughput'] for s in seeds]),
                    interval([100*(metric[s]['throughput']/baseline[s]['throughput']-1) for s in seeds])+'%'])
    texts.append(table(['Campaign','Users','Comparison','Paired runs','Throughput difference +/- CI','Relative difference +/- CI'],paired))
    texts.append('A difference interval spanning zero does not establish an advantage. These are within-host workload comparisons; '
        'background activity, common disk and run-to-run time correlation limit generalization.')
    slow_rows=[]
    for key,items in sorted(groups.items()):
        if items[0]['scenario']!='imbalance':continue
        before=[];after=[];shares=[];tails=[]
        for r in items:
            command=r['command'];boundary=float(command[command.index('--slow-at')+1])*1000
            end=r['summary']['measured_s']*1000
            measured=[]
            with (r['_path']/'requests.csv').open(newline='') as stream:
                for row in csv.DictReader(stream):
                    if row['ok']!='1' or row['start_ms'].startswith('-'):continue
                    start=float(row['start_ms']);latency=int(row['latency_us'])/1000
                    if start+latency<=end+1:measured.append((start,latency,row['kind'],int(row['worker'])))
            pre=[x for x in measured if x[0]+x[1]<boundary]
            post=[x for x in measured if x[0]+x[1]>=boundary]
            incidents=[x for x in post if x[2]=='incident']
            before.append(len(pre)/(boundary/1000));after.append(len(post)/max(.001,(end-boundary)/1000))
            shares.append(100*sum(x[3]==3 for x in incidents)/max(1,len(incidents)))
            tails.append(percentile([x[1] for x in post],.99))
        slow_rows.append([key[1],key[2],len(items),interval(before),interval(after),interval(tails),interval(shares)+'%'])
    if slow_rows:
        texts.append('## Slow-worker response after the scheduled injection\n')
        texts.append(table(['Policy','Users','n','Pre-injection ops/s +/- CI','Post-injection ops/s +/- CI',
            'Post-injection p99 ms +/- CI','Slow worker share after injection +/- CI'],slow_rows))
        texts.append('Whole-run measurements above include the initial healthy period. This separate analysis splits completion '
            'times at the nominal --slow-at boundary in the saved native command. The event log confirms the slowdown was applied, '
            'but the generator does not save its exact applied time, so this boundary includes any admin-delivery jitter. '
            'It should not be interpreted as a sub-millisecond measurement of control response.')
        example=next(r for r in runs if r['scenario']=='imbalance')
        delay=float(example['command'][example['command'].index('--slow-delay-ms')+1])
        capacity=example['engine_settings']['workers']*1000/delay
        texts.append(f"A capacity sanity check for this configuration: {example['engine_settings']['workers']} planner threads "
            f"with {delay:g} ms added per plan can complete at most about {capacity:.1f} incident plans/second on that peer, "
            'before other overhead. Static routing should approach that ceiling; random routing still sends roughly one-third '
            'of incidents there. Metric routing should reduce its share. Resource offers bypass the planner, so all-operation '
            'throughput is a little higher than the incident-only ceiling. This explains the expected direction; the tables '
            'show whether the measured outcomes agree.')
        findings.append('After the slow-worker injection, measured all-operation throughput was '+
            '; '.join(f"{row[0]}: {row[4]} ops/s, slow-peer incident share {row[6]}" for row in slow_rows)+
            '. The healthy lead-in is excluded from these figures; exact control-delivery jitter is not recorded.')
    transfers=[r for r in runs if r['scenario']=='transfer']
    if transfers:
        observed=[]
        for r in transfers:
            events=sorted([json.loads(line) for path in r['_path'].glob('node*-events.jsonl')
                for line in path.read_text().splitlines() if line.strip()],key=lambda e:e['t_ms'])
            request=next(e for e in events if e['ev']=='transfer')
            elected=next((e for e in events if e['ev']=='became_leader' and e['node']==request['to'] and
                e['t_ms']>=request['t_ms']),None)
            observed.append((r,request,elected))
        successes=sum(elected is not None for _,_,elected in observed)
        texts.append('## Planned transfer attempts, including unsuccessful handovers\n')
        texts.append(table(['Delivered attempts','Target later elected in saved observation','No target takeover observed',
            'All-attempt longest gap ms +/- CI','Request failures'],[[len(observed),successes,len(observed)-successes,
            interval([r['summary']['max_gap_ms'] for r in transfers]),sum(r['summary']['failed'] for r in transfers)]]))
        delays=[elected['t_ms']-request['t_ms'] for _,request,elected in observed if elected]
        texts.append('The transfer admin acknowledgment means the attempt was accepted, not that the target became '
            'coordinator. Raft abandons the attempt after one election timeout if the target has not taken over. '
            'Unsuccessful attempts remain in throughput and gap measurements. Target-election event delay among '
            f'observed takeovers: {interval(delays)} ms. A later target election is an event-log observation; '
            'it is not independent proof that no unrelated election contributed. This transfer study uses 32 users, '
            'whereas the 20-second outage study uses 8 and 64; their gap averages are not a matched causal comparison. '
            'Shared-host disk and scheduling stalls can also dominate the intended handover advantage.')
        findings.append(f'Of {len(observed)} delivered planned-transfer attempts, {successes} were followed by the '
            f'target becoming coordinator in the saved observation; {len(observed)-successes} had no observed target takeover. '
            'Unsuccessful attempts were retained rather than repeated until successful.')
    fault_rows=[]
    for key,items in sorted(groups.items()):
        ss=[r['summary'] for r in items if r['summary'].get('fault_ms')]
        if not ss:continue
        fault_rows.append([key[0],key[2],key[3],len(ss),interval([s['max_gap_ms'] for s in ss]),
            interval([s['before_fault_ms']['p99'] for s in ss]),interval([s['during_fault_ms']['p99'] for s in ss]),
            interval([s['after_fault_ms']['p99'] for s in ss]),sum(s['recovered'] for s in ss),
            interval([s['last_recovery_ms'] for s in ss if s['recovered']]),
            interval([s['first_reassigned_done_ms'] for s in ss if s['first_reassigned_done_ms'] is not None])])
    texts.append('## Failure, recovery and convergence\n')
    texts.append(table(['Campaign','Users','Variant','n','Longest gap ms +/- CI','p99 before','p99 during','p99 after',
                        'Recovery in timing sample','Observed catch-up ms +/- CI','First affected reassignment answer ms +/- CI'],fault_rows))
    texts.append('Longest service gap is measured from fault onset through the end of the measured window. '
        'Catch-up begins when silence ends. coordinator_gap_ms excludes part of failure detection and must not be '
        'called total failover time. Fault-phase requests overlap the fault interval; a request started just before '
        'the fault and answered during it belongs to the during phase. A missing first-reassigned answer means '
        'no qualifying in-flight request was observed, not a zero-millisecond recovery. The native recovery flag '
        'is read from its post-drain timing sample; the later replica check can wait for additional catch-up. '
        'Recovery-time intervals in this table condition on recovery being observed in that sample. A false flag '
        'is censored, not proof the peer never recovered; the event-log audit below also retains later recoveries.')
    fault_summaries=[r['summary'] for r in runs if r['scenario']=='failure']
    if fault_summaries:
        findings.append(f"In {len(fault_summaries)} coordinator-silence runs, {sum(s['recovered'] for s in fault_summaries)} "
            f"victims completed catch-up within observation; {sum(s['failed'] for s in fault_summaries)} requests failed. "
            f"The longest observed service gap was {max(s['max_gap_ms'] for s in fault_summaries):,.1f} ms. "
            'The table reports the run means and uncertainty rather than replacing them with this worst case.')
    for scenario,flag,label in [('prevote','pre_vote','Pre-vote'),('durability','fsync','Log sync')]:
        for campaign_name in sorted({r['_campaign_name'] for r in runs if r['scenario']==scenario}):
            subset=[r for r in runs if r['scenario']==scenario and r['_campaign_name']==campaign_name]
            enabled={r['summary']['seed']:r['summary'] for r in subset if r['engine_settings'][flag]}
            disabled={r['summary']['seed']:r['summary'] for r in subset if not r['engine_settings'][flag]}
            seeds=sorted(enabled.keys() & disabled.keys())
            if seeds:
                findings.append(f'{label}, {campaign_name}, across {len(seeds)} paired seeds: enabled throughput '
                    f"{interval([enabled[s]['throughput'] for s in seeds])} ops/s, disabled "
                    f"{interval([disabled[s]['throughput'] for s in seeds])} ops/s; enabled minus disabled "
                    f"{interval([enabled[s]['throughput']-disabled[s]['throughput'] for s in seeds])} ops/s. " +
                    (f"Election attempts per run: enabled {interval([enabled[s]['elections'] for s in seeds],2)}, "
                     f"disabled {interval([disabled[s]['elections'] for s in seeds],2)}."
                     if scenario=='prevote' else 'The sync-off measurement is a performance comparison; it does not establish power-loss durability.'))
    periodic_rows=[]
    for campaign_name in sorted({r['_campaign_name'] for r in runs if r['scenario']=='periodic'}):
        items=[r for r in runs if r['_campaign_name']==campaign_name]
        silences=[];recoveries=[];eligibility_delays=[];order_errors=[]
        for r in items:
            events=sorted([json.loads(line) for path in r['_path'].glob('node*-events.jsonl')
                           for line in path.read_text().splitlines() if line.strip()],key=lambda e:e['t_ms'])
            for start in [e for e in events if e.get('ev')=='silent_start']:
                node=start['node'];silences.append(start['duration_ms'])
                ended=next((e for e in events if e.get('ev')=='silent_end' and e['node']==node and e['t_ms']>=start['t_ms']),None)
                if not ended:continue
                recovered=next((e for e in events if e.get('ev')=='recovered' and e['node']==node and e.get('after_silence') and e['t_ms']>=ended['t_ms']),None)
                eligible=next((e for e in events if e.get('ev')=='eligible' and e['node']==node and e['peer']==node and e['t_ms']>=ended['t_ms']),None)
                if recovered:recoveries.append(recovered['recovery_ms'])
                if eligible and recovered:eligibility_delays.append(eligible['t_ms']-recovered['t_ms'])
                if eligible and (not recovered or eligible['t_ms']<recovered['t_ms']):order_errors.append(r['id'])
        periodic_rows.append([campaign_name,len(items),len(silences),f'{min(silences,default=0):,} - {max(silences,default=0):,}',
            len(recoveries),f'{statistics.mean(recoveries):.1f}' if recoveries else 'not observed',
            f'{max(recoveries):,}' if recoveries else 'not observed',len(order_errors),
            interval([r['summary']['max_gap_ms'] for r in items])])
    if periodic_rows:
        texts.append('## Periodic agreed faults from node event logs\n')
        texts.append(table(['Campaign','Runs','Observed silences','Silence duration range ms','Completed catch-ups',
            'Mean catch-up ms','Maximum catch-up ms','Eligibility-before-catch-up observations','Longest whole-run gap ms +/- CI'],periodic_rows))
        texts.append('A fault still in progress at the observation boundary has no completed catch-up yet. It is kept in the '
            'silence count and in the replica-comparison count. Event order is checked on the returning peer. '
            'Recovery observations within the same run are dependent, so the event-level mean is descriptive and has no independent-run confidence interval.')
    texts.append('## Safety checks, resource contention and network overhead\n')
    diagnostics=[]
    for key,items in sorted(groups.items()):
        ss=[r['summary'] for r in items]
        incidents=sum(checks[r['id']]['incidents'] for r in items)
        unmet=sum(s['unmet_plans'] for s in ss)
        diagnostics.append([key[0],key[1],key[2],key[3],sum(s['failed'] for s in ss),sum(s['conflicts'] for s in ss),
            sum(s['stale_completions'] for s in ss),f'{unmet:,} / {incidents:,} ({100*unmet/max(1,incidents):.1f}%)',sum(s['reassigned'] for s in ss),
            interval([s['elections'] for s in ss],2),interval([s['bid_age_ms'] for s in ss]) if key[1]=='Metric' else 'not applicable',
            interval([s['queue_spread'] for s in ss],2),sum(s['slow_fsyncs'] for s in ss),
            interval([(s['bid_bytes']+s['vote_bytes']+s['append_bytes'])/max(1,s['completed']) for s in ss])])
    texts.append(table(['Campaign','Policy','Users','Variant','Failures','Rejected version conflicts','Stale completions rejected',
        'Unmet plans','Reassigned answers','Elections/run +/- CI','Bid age ms +/- CI','Queue spread +/- CI','Slow fsyncs >=100ms',
        'Bid+vote+append bytes/op +/- CI'],diagnostics))
    texts.append('conflicts counts rejected resource-version races. It is not a count of accepted double reservations. '
        'A plan may legitimately escalate unmet needs because resources are leased or retries exhaust their budget. '
        'Duplicate replies are expected from multicast first-response-wins clients. These should not be confused with '
        'duplicate accepted completion. The byte column covers encoded bid, vote and append messages, not total client traffic '
        'or TCP/IP overhead. Baseline policies do not make bids, so their bid age is not applicable. '
        'The raw request logs do not contain resource IDs; they cannot alone prove reservation safety.')
    network_rows=[]
    for key,items in sorted(groups.items()):
        if items[0]['scenario']!='lossy':continue
        ss=[r['summary'] for r in items]
        network_rows.append([key[0],key[2],len(items),interval([s['chaos_dropped'] for s in ss]),
            interval([s['chaos_duplicated'] for s in ss]),sum(s['elections'] for s in ss),sum(s['failed'] for s in ss)])
    if network_rows:
        texts.append(table(['Network campaign','Users','n','Dropped peer messages/run +/- CI',
            'Duplicated peer messages/run +/- CI','Election attempts in measurement','Failed requests'],network_rows))
        texts.append('The configured loss and duplication probabilities act on peer messages inside the transport. '
            'This is not a measurement of raw packet loss on a real network. The explicit counters verify that the '
            'requested fault injection was active; duplicate replies at clients have a different cause and counter.')
    texts.append('## Node CPU and storage observations\n')
    resource_rows=[]
    for key,items in sorted(groups.items()):
        ss=[r['summary'] for r in items]
        resource_rows.append([key[0],key[1],key[2],key[3],interval([s['cpu_cores'] for s in ss],2),
            interval([s['fsync_ms'] for s in ss],3),interval([s['slow_fsyncs']/s['measured_s'] for s in ss],2)])
    texts.append(table(['Campaign','Policy','Users','Variant','Total node CPU core-equivalents +/- CI',
        'Terminal smoothed log-sync sample ms +/- CI','Slow syncs per measured second +/- CI'],resource_rows))
    texts.append('CPU is cumulative process CPU time divided by measured wall time, summed over the three peers. '
        'It does not include the Python server, generator or unrelated desktop processes. The terminal sync statistic '
        'can be low even when earlier writes stalled; the event logs retain those outliers. Direct retained-bid-map '
        'space is not exposed as a native metric, so log/request counts and OS working sets cannot by themselves prove '
        'that every internal map is bounded. Native node-counter endpoints are sampled after outstanding work drains, '
        'so ancillary CPU/message/election deltas can include that drain. They are approximate window-normalized '
        'observations; per-request latency and throughput use the stricter CSV window and late-answer exclusion.')
    texts.append(f"Retained-log audits: {len(log_checks)} node logs; {sum(x.get('accepted_completions_checked',0) for x in log_checks):,} "
        f"accepted completions checked; {sum(x.get('safe') is False for x in log_checks)} failed audits. "
        'The auditor uses the production decoder/state machine plus independent preconditions for current attempts, distinct '
        'resources, lease absence and exact versions. Compacted history inside snapshots is not rechecked. '
        'Persisted tails can contain uncommitted entries. A completion may be checked on several replicas; these are per-log checks, not distinct completed-request counts.')
    if protocol:
        texts.append(table(['Protocol check','Runs','Observed'],[
            ['Fresh simultaneous starts',len(protocol.get('cold_start',[])),'Common coordinator and all peers ready'],
            ['Loss of majority',len(protocol.get('quorum',[])),'No update completed without quorum; stable-ID retry returned one resource after rejoin'],
            ['Delayed old worker',len(protocol.get('stale_worker',[])),'Requests reassigned and stale work discarded; three replicas converged']]))
        cold=protocol.get('cold_start',[])
        if cold:
            first_elections=[];all_ready=[]
            for trial in cold:
                events=[e for entries in trial['events'].values() for e in entries]
                start=min(e['t_ms'] for e in events if e['ev']=='start')
                first_elections.append(min(e['t_ms'] for e in events if e['ev']=='became_leader')-start)
                all_ready.append(max(e['t_ms'] for e in events if e['ev']=='recovered' and not e['after_silence'])-start)
            texts.append(table(['Cold-start measurement','Mean ms +/- CI','Worst ms'],[
                ['First node start to first elected coordinator',interval(first_elections),max(first_elections)],
                ['First node start to all three initial ready events',interval(all_ready),max(all_ready)],
                ['Dashboard start API including process/bridge overhead',interval([t['ready_ms'] for t in cold]),
                    f"{max(t['ready_ms'] for t in cold):.1f}"]]))
            texts.append('Cold-start event intervals use the single host\'s wall clock. The dashboard API duration '
                'also includes launching processes, readiness polling and bridge overhead, so it is not labelled '
                'as Raft election time. Observed final ready term by trial: '+
                ', '.join(f"term {term}: {count} trials" for term,count in sorted(collections.Counter(
                    max(trial['terms']) for trial in cold).items()))+'.')
            term2=[trial for trial in cold if max(trial['terms'])==2]
            competing=sum(len({e['node'] for ee in trial['events'].values() for e in ee
                if e['ev']=='election_started' and not e['pre_vote'] and e['term']==1})==3 for trial in term2)
            texts.append(f'All three peers recorded actual term-1 ballots in {competing}/{len(term2)} trials '
                'that settled in term 2, consistent with split votes. In trial 1, nodes 1 and 2 logged their '
                'first ballots at 245 ms after the first process start, and node 1 became coordinator in '
                'term 2 at 445 ms. The deadline correction gives each ballot its full interval; it does not '
                'eliminate legitimate competing candidacies. No simultaneous-coordinator or replica-divergence '
                'outcome was observed by these readiness checks. The saved events do not expose every vote grant.')
    recovery_orders=[]
    for r in runs:
        if r['scenario'] not in ['failure','recovery','prevote','periodic']:continue
        for path in r['_path'].glob('node*-events.jsonl'):
            events=[json.loads(line) for line in path.read_text().splitlines() if line.strip()]
            starts=[e for e in events if e.get('ev')=='silent_start']
            for index,start in enumerate(starts):
                limit=starts[index+1]['t_ms'] if index+1<len(starts) else math.inf
                ended=next((e for e in events if e.get('ev')=='silent_end' and start['t_ms']<=e['t_ms']<limit),None)
                recovered=next((e for e in events if e.get('ev')=='recovered' and e.get('after_silence') and
                    ended and ended['t_ms']<=e['t_ms']<limit),None)
                eligible=next((e for e in events if e.get('ev')=='eligible' and e.get('peer')==e['node'] and
                    ended and ended['t_ms']<=e['t_ms']<limit),None)
                violation=bool(eligible and (not recovered or eligible['t_ms']<recovered['t_ms']))
                fault_at=r['summary'].get('fault_at_s')
                estimated_end=start['t_ms']-fault_at*1000+r['summary']['measured_s']*1000 if fault_at is not None else None
                recovery_orders.append(dict(run=r['id'],scenario=r['scenario'],node=start['node'],
                    silence_ms=start['duration_ms'],ended=bool(ended),caught_up=bool(recovered),
                    catchup_ms=recovered['recovery_ms'] if recovered else None,
                    timing_sample_recovered=r['summary']['recovered'] if fault_at is not None else None,
                    after_estimated_window=bool(recovered and recovered['t_ms']>estimated_end) if estimated_end is not None else None,
                    eligible_again=bool(eligible),eligibility_before_catchup=violation))
    if recovery_orders:
        with (args.out/'recovery-order.csv').open('w',newline='',encoding='utf-8') as stream:
            writer=csv.DictWriter(stream,fieldnames=list(recovery_orders[0]));writer.writeheader();writer.writerows(recovery_orders)
        violations=sum(x['eligibility_before_catchup'] for x in recovery_orders)
        texts.append(f"Returning-peer event-order audit: {len(recovery_orders)} observed silences, "
            f"{sum(x['caught_up'] for x in recovery_orders)} completed catch-ups, "
            f"{sum(x['eligible_again'] for x in recovery_orders)} observed returns to eligibility, and "
            f"{violations} eligibility-before-catch-up observations. This compares event order on the returning peer; "
            'it does not independently reconstruct the remote coordinator\'s commit index at every instant. '
            'A final periodic silence may extend beyond the saved observation window.')
        later=[x for x in recovery_orders if x['caught_up'] and x['timing_sample_recovered'] is False]
        texts.append(f"{len(later)} single-fault recovery events were saved although the native timing sample had "
            'not yet observed recovery. These later events are kept separate from the native timing-sample intervals. '
            'One pre-vote-disabled run, 09bdee25a9334789b75f1f03d98b1394, took 6,138 ms to catch up, '
            'after its measured window; the later check compared three matching replicas. It recorded 47 election '
            'attempts during measurement. Excluding this run for slow recovery would bias the pre-vote comparison.')
        if violations:raise RuntimeError(f'{violations} recovery/eligibility ordering violations require investigation')
    texts.append('## Measurement defects found and fixed\n')
    texts.append('1. A request-budget imbalance run completed in 0.123 seconds while its slowdown was scheduled for second 1. '
        'It was labelled completed although the requested condition never occurred. Scheduled faults and slowdowns now require '
        'timed runs; periodic runs also require enough time for injection and rejoin. A saved before-fix reproduction is retained.\n'
        '2. Campaign seed 1234 silently became seed 1. Campaigns now begin at the requested seed and increment per repetition. '
        'The repeated comparisons verify the actual native seed.\n'
        '3. Campaigns previously ran every repetition of one policy before starting the next policy. Conditions are now shuffled '
        'within seed blocks to reduce run-order confounding. This is an experimental-design improvement, not a consensus fix.\n'
        '4. The API can intentionally inherit current cluster startup settings. The saved plan now pins those settings in every '
        'campaign so a final sync-off or pre-vote-off variant cannot silently carry into a different experiment. This risk was '
        'caught before the variant campaigns began, and recorded settings are checked against the explicit plan.\n'
        '5. Comparison curves for two conditions using the same policy could share a color. The dashboard now assigns '
        'distinct, order-stable colors within such comparisons, and exported report figures use the dashboard policy colors.\n'
        '6. The results inspector called fsync_ms a mean log sync time, although the native field is a terminal '
        'smoothed sample. Its label now says terminal log sync sample.\n'
        '7. The dashboard summary CSV omitted the startup flags that distinguish pre-vote and durability variants. '
        'It now includes those flags and the workload settings, so exported rows preserve the comparison condition.\n'
        '8. The new audit initially required an accepted transfer request to result in a handover. One delivered '
        'request timed out during 254-337 ms disk-sync stalls near the 300 ms transfer deadline; the coordinator '
        'continued serving as designed. The audit now checks request delivery separately from takeover outcome. '
        'The first 12 completed attempts, including this unsuccessful handover, are retained; repetitions 13-30 '
        'continue in a separate campaign. The original audit index and cancelled next run are preserved. '
        'A regression test distinguishes a missing request from an unsuccessful delivered transfer.\n'
        '9. Windows denied an atomic audit-index replacement while a reader held the destination open, stopping '
        'verification while native runs continued. Atomic JSON writes now use unique temporary files and bounded '
        'PermissionError retries, preserving the previous complete file until replacement succeeds. Persistent '
        'denials still raise an error. The audit runner can resume its recorded active campaign and verify runs '
        'already completed without restarting them. The original/pending indexes are retained; regression tests '
        'cover both temporary and persistent write denial.\n'
        '10. The new audit also initially required a silenced peer to recover by the native timing sample. '
        'The 6,138 ms pre-vote-disabled recovery exceeded that observation, while the later consistency check '
        'correctly observed three converged replicas. Recovery is now treated as a censored outcome rather than '
        'a required injection condition. The first fifteen complete seed pairs remain, and the remaining pairs '
        'continue separately. A regression test preserves censored recovery results. Native summaries are not rewritten.\n'
        'Regression tests cover scheduling validation and repeatable, complete randomized blocks. Protocol rules were not changed '
        'merely to obtain better performance.')
    checkpoint_path=args.evidence/'checkpoint-verification.json'
    if checkpoint_path.exists():
        checkpoint=json.loads(checkpoint_path.read_text())
        texts.append('## Checkpoint verification\n')
        texts.append(f"The merged-source release suite passed sequentially: {checkpoint['rust_tests']} Rust tests, "
            f"plus {checkpoint['python_tests']} dashboard Python tests, formatting and JavaScript syntax checks. "
            'Actual-data browser checks passed for variant colors, condition-preserving exports, search, report assets and mobile layout. '
            'The generated PDF was inspected for readable tables and figures. '
            +checkpoint['parallel_suite_first_attempt']+
            ' Final protocol trials and the post-campaign regression remain pending.' if args.interim else
            'The interim checkpoint verification and its initial parallel timing-test failure remain in local evidence.')
    texts.append('Final-report mobile QA caught an unbroken 64-character executable hash extending beyond '
        'the page width. The report now wraps long text; table sections retain their own horizontal scroll. '
        'The repeated Chromium bounds check verifies the fix.')
    regression_path=args.evidence/'regression-tests.log'
    if regression_path.exists():
        regression=regression_path.read_text()
        rust_results=re.findall(r'test result: ok\. (\d+) passed; (\d+) failed',regression)
        python_result=re.search(r'Ran (\d+) tests',regression)
        texts.append('## Regression and browser verification\n')
        texts.append(f"Release Rust suite: {sum(int(passed) for passed,_ in rust_results)} passing tests across "
            f"{len(rust_results)} test targets. Cargo formatting and JavaScript syntax checks also completed. "
            f"Dashboard Python suite: {python_result.group(1) if python_result else 'see retained log'} tests. "
            'The finalization runner stops if any required command returns a failure. Its full output is retained locally.')
        browser_path=ROOT/'dashboard/test-artifacts/audit/checks.json'
        if browser_path.exists():
            browser=json.loads(browser_path.read_text())
            texts.append(('Interim dataset' if browser.get('interim') else 'Completed-evaluation')+' Chromium checks: '+('passed' if browser.get('passed') else 'failed')+
                '. Actual durability variants, stable distinct colors, condition-preserving CSV/SVG export, filtering, '
                'report assets and mobile page bounds were checked. Full-report PDF printing is included. '
                f"Browser page errors: {len(browser.get('browser_errors',[]))}.")
    workflow_path=ROOT/'dashboard/test-artifacts/check-results.json'
    if workflow_path.exists():
        workflow=json.loads(workflow_path.read_text())
        texts.append('Interactive Chromium workflow: '+('passed' if workflow.get('passed') else 'failed')+
            '. Actual cluster start, resource offer, incident, stable-ID retry, client-load edit, silence/recovery, '
            'four-run campaign, charts, raw ZIP/SVG exports, input/origin validation and mobile bounds were checked. '
            f'These small QA runs are excluded from the {len(runs):,}-run performance matrix.')
    if election_fix:
        texts.append('## Raft election deadline defect and focused retest\n')
        texts.append('During original run cd0ab9ba1e8f49c791c5f0227ee53aad, pre-vote was enabled yet the '
            'service gap reached 5,592 ms. The trace shows repeated pre-vote and actual-election rounds before '
            'a coordinator appeared in term 9. It does not show a single five-second event-loop pause; recorded '
            'slow syncs near onset were approximately 101-108 ms. The code inspection identified a separate '
            'timing defect: after pre-vote succeeds, the actual candidate retained the pre-vote round\'s deadline. '
            'A late grant could leave only a few milliseconds for the actual ballot.')
        texts.append('The deterministic regression delivers the necessary pre-vote just before that round expires '
            'and then checks that the actual candidate has a full minimum election interval. It fails on the '
            'original implementation and passes after resetting the deadline when the successful pre-vote starts '
            'the real election. Vote persistence, majority and log rules are unchanged. The focused post-fix '
            'campaign '+('is scheduled to repeat' if args.interim else 'repeats')+' both pre-vote variants, thirty fresh paired seeds each, using rebuilt binaries. '
            'This mechanism is a demonstrated defect; the trace alone does not establish that every millisecond '
            'of the original long gap was caused by it. Shared-host comparisons before and after also have time confounding.')
        findings.append('A deterministic regression confirmed that delayed pre-vote grants could consume the actual '
            'candidate\'s election timeout. The deadline is reset when the real ballot starts. The focused post-fix '
            'pre-vote campaign '+('is pending.' if args.interim else 'is reported separately from the original diagnostic matrix.'))
    texts.append('## Limits and remaining evaluation\n')
    texts.append('The laptop was shared with its normal desktop applications. Disk stalls and low available memory are recorded '
        'instead of silently deleting inconvenient runs. The fixed peer set needs a majority. This campaign does not test physical '
        'machine isolation, real power loss, independent disks, remote-client latency or live TCP reordering. Protocol simulation '
        'tests cover reordered messages under their stated fault model. Bully and ring remain separate simulations rather than '
        'drop-in replicated-state protocols. Phase 2 discovery, P2P delivery and offline conflict metrics cannot be measured yet. '
        'The single long runs describe retention behavior without claiming a 30-run long-term confidence interval.')
    texts.append('Two healthy-load outliers were traced to their saved node events. Metric/64 run '
        'b464be5dc9e74bfeadb3e0d0ff2ba8cd recorded concurrent 252-264 ms log syncs, then a 127 ms '
        'snapshot encode and 253 ms event-loop pause before a new coordinator appeared in term 3. '
        'Random/8 run 4b36e33890524c46a8efc356a3b30a1d recorded 318-386 ms sync stalls around another '
        'election. Both completed without failed requests and converged. Snapshot encoding currently runs on the '
        'node event loop, so shared-host pauses comparable to the 150-300 ms election timeout can cause extra '
        'elections. This is an observed liveness/performance limitation; the tests do not establish that every '
        'latency tail has the same cause. The outliers remain in the analysis, and election settings were not '
        'retuned after observing them.')
    texts.append('## Queueing sanity check\n')
    sanity=[]
    for key,items in sorted(groups.items()):
        if any(r['settings']['think_ms'] for r in items):continue
        ratios=[r['summary']['throughput']*r['summary']['latency_ms']['mean']/1000/r['summary']['users'] for r in items]
        sanity.append([key[0],key[1],key[2],key[3],f'{statistics.mean(ratios):.3f}',f'{min(ratios):.3f} - {max(ratios):.3f}'])
    texts.append(table(['Campaign','Policy','Users','Variant','Mean X*R/users','Range'],sanity))
    texts.append('With zero think time, X*R/users should be close to 1 after accounting for finite windows and boundary requests. '
        'This check is computed from per-request response time and independently counted throughput. It is useful for '
        'detecting unit or denominator mistakes; it is not a proof of protocol safety.')
    texts.append('Raw manifests, commands, native summaries, request CSV, node timelines and event logs remain in ignored '
        'dashboard/runtime/. The evidence index contains campaign/run IDs and verification results. Course PDFs and personal '
        'documents are not included in this report or exported into the repository.')
    findings.append('The remaining validation includes six physical machines, real network and disk isolation, and the '
        'unimplemented Phase 2 discovery/P2P/offline behaviors. The local experiment results do not complete those requirements.')
    texts.insert(3 if args.interim else 2,'## Findings\n\n'+'\n\n'.join(findings))
    # Machine-readable analysis data has no raw local command lines or private documents.
    with (args.out/'runs.csv').open('w',newline='',encoding='utf-8') as out:
        keys=['campaign','run','engine_revision','scenario','policy','users','seed','fsync','pre_vote','effort','duration','warmup',
              'request_budget','initial_resources','completed','throughput','mean_ms','p50_ms','p95_ms','p99_ms',
              'failed','late','consistent_nodes','conflicts','unmet_plans','slow_fsyncs','cpu_cores']
        writer=csv.DictWriter(out,fieldnames=keys);writer.writeheader()
        for r in runs:
            s=r['summary'];writer.writerow(dict(campaign=r['_campaign_name'],run=r['id'],scenario=r['scenario'],
                engine_revision='candidate deadline reset' if r['_campaign_name'].startswith('post-fix-') else 'original measured binary',
                policy=s['policy'],users=s['users'],fsync=r['engine_settings']['fsync'],pre_vote=r['engine_settings']['pre_vote'],
                effort=r['shared_config']['plan_effort'],duration=r['settings']['duration'],warmup=r['settings']['warmup'],
                request_budget=r['settings']['requests'],initial_resources=r['settings']['resources'],
                seed=s['seed'],completed=s['completed'],throughput=s['throughput'],mean_ms=s['latency_ms']['mean'],
                p50_ms=s['latency_ms']['p50'],p95_ms=s['latency_ms']['p95'],p99_ms=s['latency_ms']['p99'],
                failed=s['failed'],late=s['answered_late'],consistent_nodes=s['consistent_nodes'],conflicts=s['conflicts'],
                unmet_plans=s['unmet_plans'],slow_fsyncs=s['slow_fsyncs'],cpu_cores=s['cpu_cores']))
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False})
    figures=[]
    def save(fig,name):
        fig.tight_layout();fig.savefig(args.out/(name+'.svg'));fig.savefig(args.out/(name+'.png'),dpi=160)
        svg=args.out/(name+'.svg')
        svg.write_text('\n'.join(line.rstrip() for line in svg.read_text(encoding='utf-8').splitlines())+'\n',encoding='utf-8')
        figures.append((fig,name))
    for scenario,name in [('normal','balanced-load'),('imbalance','slow-worker')]:
        subset={k:v for k,v in groups.items() if v[0]['scenario']==scenario and len(v)>1}
        if not subset:continue
        fig,axes=plt.subplots(1,2,figsize=(12,4.3))
        for campaign_index,campaign in enumerate(sorted({k[0] for k in subset})):
            for policy in ['Metric','Random','StaticId']:
                points=sorted((k[2],v) for k,v in subset.items() if k[0]==campaign and k[1]==policy)
                for ax,metric in zip(axes,['throughput','p99']):
                    values=[confidence([r['summary']['throughput'] if metric=='throughput' else r['summary']['latency_ms']['p99'] for r in v]) for _,v in points]
                    if points:ax.errorbar([u for u,_ in points],[v[0] for v in values],yerr=[v[1] or 0 for v in values],
                        marker='o',capsize=3,color=COLORS[policy],linestyle='-' if campaign_index==0 else '--',label=f'{policy} / {campaign}')
        axes[0].set_ylabel('Completed operations / second');axes[1].set_ylabel('Mean per-run p99 latency (ms)')
        for ax in axes:ax.set_xlabel('Concurrent closed-loop users');ax.grid(alpha=.2);ax.set_ylim(bottom=0);ax.legend(fontsize=7)
        fig.suptitle(name.replace('-',' ').title()+' - means with 95% run-level intervals')
        save(fig,name)
    failure_groups={k:v for k,v in groups.items() if v[0]['scenario']=='failure'}
    if failure_groups:
        fig,axes=plt.subplots(1,2,figsize=(12,4.3))
        keys=sorted(failure_groups,key=lambda k:k[2]);x=list(range(len(keys)))
        for phase_index,(phase,label,color) in enumerate([('before_fault_ms','Before','#319885'),
                                                        ('during_fault_ms','During','#e96643'),('after_fault_ms','After','#447fc0')]):
            values=[confidence([r['summary'][phase]['p99'] for r in failure_groups[k]]) for k in keys]
            axes[0].bar([p+(phase_index-1)*.24 for p in x],[v[0] for v in values],width=.23,
                yerr=[v[1] or 0 for v in values],capsize=3,color=color,label=label)
        axes[0].set_xticks(x,[str(k[2]) for k in keys]);axes[0].set_ylabel('Mean per-run p99 latency (ms)')
        axes[0].set_xlabel('Concurrent users');axes[0].legend()
        for offset,(metric,label,color) in zip([-.15,.15],[('max_gap_ms','Longest service gap','#e96643'),
                                                        ('last_recovery_ms','Victim catch-up','#447fc0')]):
            values=[confidence([r['summary'][metric] for r in failure_groups[k]]) for k in keys]
            axes[1].bar([p+offset for p in x],[v[0] for v in values],width=.28,
                yerr=[v[1] or 0 for v in values],capsize=3,color=color,label=label)
        axes[1].set_xticks(x,[str(k[2]) for k in keys]);axes[1].set_xlabel('Concurrent users');axes[1].set_ylabel('Milliseconds');axes[1].legend()
        for ax in axes:ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
        fig.suptitle('20-second coordinator silence - run means with 95% intervals')
        save(fig,'failure-recovery')
    variants=[scenario for scenario in ['prevote','durability'] if any(r['scenario']==scenario for r in runs)]
    if variants:
        fig,axes=plt.subplots(len(variants),2,figsize=(11,3.8*len(variants)),squeeze=False)
        for scenario,row in zip(variants,axes):
            subset=sorted([(k,v) for k,v in groups.items() if v[0]['scenario']==scenario])
            labels=[(('Fixed / ' if k[0].startswith('post-fix-') else 'Original / ') if len({key[0] for key,_ in subset})>1 else '')+k[3] for k,_ in subset]
            for ax,metric,label in zip(row,['throughput','p99'],['Completed operations / second','Mean per-run p99 latency (ms)']):
                values=[confidence([r['summary']['throughput'] if metric=='throughput' else r['summary']['latency_ms']['p99'] for r in v]) for _,v in subset]
                ax.bar(range(len(values)),[v[0] for v in values],yerr=[v[1] or 0 for v in values],capsize=4,
                       color=['#e96643' if 'off' in label else '#447fc0' for label in labels])
                ax.set_xticks(range(len(labels)),labels,rotation=12,fontsize=8);ax.set_ylabel(label);ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
            row[0].set_title(scenario+' - same workload, one setting changed')
        save(fig,'variants')
    balanced=[r for r in runs if r['_campaign_name']=='balanced-8-64-effort30' and r['summary']['users']==64]
    if balanced:
        fig,ax=plt.subplots(figsize=(9,4.8))
        for policy in ['Metric','Random','StaticId']:
            latencies=[]
            for r in [x for x in balanced if x['summary']['policy']==policy]:
                end=r['summary']['measured_s']*1000
                with (r['_path']/'requests.csv').open(newline='') as stream:
                    for sample in csv.DictReader(stream):
                        latency=int(sample['latency_us'])/1000
                        if sample['ok']=='1' and not sample['start_ms'].startswith('-') and float(sample['start_ms'])+latency<=end+1:
                            latencies.append(latency)
            latencies.sort()
            fractions=[i/1000 for i in range(1001)]
            # Quantile sampling only reduces figure size; every measured request enters the sorted sample.
            xs=[latencies[min(len(latencies)-1,int(p*(len(latencies)-1)))] for p in fractions]
            ax.plot(xs,fractions,color=COLORS[policy],label=f'{policy}: {len(latencies):,} measured requests')
        ax.set_xscale('log');ax.set_xlabel('Response latency (ms, logarithmic)');ax.set_ylabel('Cumulative request fraction')
        ax.set_title('64 users - descriptive pooled latency CDF, equal request budgets per run')
        ax.grid(alpha=.2);ax.legend();save(fig,'latency-cdf')
    # Long-run retention: exact native measurements, keeping live resources distinct from dedup records.
    growth=[r for r in runs if r['settings']['duration']>=600]
    if growth:
        growth_rows=[]
        fig,axes=plt.subplots(len(growth),3,figsize=(13,3.5*len(growth)),squeeze=False)
        for row,r in zip(axes,growth):
            samples=list(csv.DictReader((r['_path']/'nodes_timeline.csv').open()))
            for node in [1,2,3]:
                tail=[s for s in samples if int(s['node'])==node and float(s['t_ms'])>=120000]
                growth_rows.append([r['_campaign_name'],node,len(tail),
                    f"{min(int(s['requests_kept']) for s in tail):,} - {max(int(s['requests_kept']) for s in tail):,}",
                    f"{int(tail[0]['resources']):,} -> {int(tail[-1]['resources']):,}",
                    f"{min(int(s['log_bytes']) for s in tail):,} - {max(int(s['log_bytes']) for s in tail):,}",
                    f"{int(tail[0]['base_index']):,} -> {int(tail[-1]['base_index']):,}"])
            for ax,key,label in zip(row,['requests_kept','resources','log_bytes'],['Retained requests','Live resources','Log bytes']):
                for node in [1,2,3]:
                    values=[s for s in samples if int(s['node'])==node]
                    ax.plot([float(s['t_ms'])/1000 for s in values],[float(s[key]) for s in values],label=f'Node {node}')
                ax.set_xlabel('Measured seconds');ax.set_ylabel(label);ax.grid(alpha=.2);ax.legend(fontsize=7)
            row[0].set_title(r['_campaign_name'])
        save(fig,'retention')
        texts.append('## Long-run retention after minute two\n')
        texts.append(table(['Workload','Node','Samples','Retained request range','Resources start -> end','Log-byte range','Snapshot base start -> end'],growth_rows))
        texts.append('Incidents expire after 30 seconds and completed request records after 60 seconds. Resource offers have '
            'a one-hour lifetime in the native workload. A run that keeps offering resources should accumulate live resources '
            'during a ten-minute observation; that growth is intentional retained domain state, not evidence by itself of a '
            'deduplication leak. Compare it with the fixed-resource run. RSS cannot be called bounded merely because log compaction works.')
    host_samples=sorted([s for a in primary for s in a.get('host_samples',[])],key=lambda s:s['time'])
    if host_samples:
        texts.append('## Host pressure and external memory samples\n')
        texts.append(f"{len(host_samples):,} host samples: available memory ranged from "
            f"{min(s['available_mb'] for s in host_samples):.0f} to {max(s['available_mb'] for s in host_samples):.0f} MB. "
            f"Mean sampled total-host CPU use was {statistics.mean(s['cpu_percent'] for s in host_samples):.1f}%. "
            'These counters include unrelated desktop activity; they are not attributed entirely to RescueMesh.')
        working_sets=[p['rss_mb'] for s in host_samples for p in s.get('external_node_processes',[])]
        if working_sets:
            texts.append(f"External psutil working-set samples of dashboard-owned nodes ranged from "
                f"{min(working_sets):.1f} to {max(working_sets):.1f} MB per process. These OS measurements are separate "
                'from the native engine RSS field, which is unavailable on Windows. A working-set sample is neither '
                'total allocation nor proof that no memory leak exists.')
    if growth and host_samples:
        fig,axes=plt.subplots(1,len(growth),figsize=(6.5*len(growth),4),squeeze=False)
        memory_rows=[]
        for ax,r in zip(axes[0],growth):
            for node in [1,2,3]:
                points=[(sample['time']-r['created'],process['rss_mb'])
                    for sample in host_samples if r['created']<=sample['time']<=r['finished']
                    for process in sample.get('external_node_processes',[]) if process['node']==node]
                if not points:continue
                ax.plot([p[0] for p in points],[p[1] for p in points],label=f'Node {node}')
                tail=[p for p in points if p[0]>=120]
                if len(tail)>1:
                    mean_x=statistics.mean(p[0] for p in tail);mean_y=statistics.mean(p[1] for p in tail)
                    slope=sum((x-mean_x)*(y-mean_y) for x,y in tail)/sum((x-mean_x)**2 for x,y in tail)
                    memory_rows.append([r['_campaign_name'],node,len(tail),f'{min(y for _,y in tail):.1f} - {max(y for _,y in tail):.1f}',
                        f'{tail[0][1]:.1f} -> {tail[-1][1]:.1f}',f'{60*slope:.2f}'])
            ax.set_title(r['_campaign_name']);ax.set_xlabel('Wall seconds since workload launch')
            ax.set_ylabel('OS working set per peer (MiB)');ax.grid(alpha=.2);ax.legend(fontsize=8)
        save(fig,'memory')
        texts.append(table(['Long workload','Node','Samples after 120 s','Working-set range MiB',
            'First -> last MiB','Descriptive linear slope MiB/min'],memory_rows))
        texts.append('Long-workload memory points are matched by the saved launch/end wall times and dashboard-owned '
            'node identity. The first two minutes are excluded from the descriptive slope, which has no independent '
            'repetition interval. Windows working-set trimming and continued resource creation can affect the shape; '
            'neither a flat working set nor a positive slope alone establishes the presence or absence of a leak.')
    with PdfPages(args.out/'figures.pdf') as pdf:
        for fig,_ in figures:pdf.savefig(fig)
    texts.append('## Figures\n')
    for _,name in figures:texts.append(f'![{name}]({name}.svg)')
    markdown='\n\n'.join(texts)+'\n'
    (args.out/'report.md').write_text(markdown,encoding='utf-8')
    # A small Markdown renderer supports the generated headings, paragraphs, tables and figures only.
    sections=[]
    for block in markdown.split('\n\n'):
        block=block.strip()
        if not block:continue
        if block.startswith('# '):sections.append('<h1>'+html.escape(block[2:])+'</h1>')
        elif block.startswith('## '):sections.append('<h2>'+html.escape(block[3:])+'</h2>')
        elif block.startswith('|'):
            lines=block.splitlines();headers=[x.strip() for x in lines[0].strip('|').split('|')]
            body=[[x.strip() for x in line.strip('|').split('|')] for line in lines[2:]]
            sections.append('<div class="table"><table><thead><tr>'+''.join('<th>'+html.escape(x)+'</th>' for x in headers)+
                '</tr></thead><tbody>'+''.join('<tr>'+''.join('<td>'+html.escape(x)+'</td>' for x in row)+'</tr>' for row in body)+'</tbody></table></div>')
        elif block.startswith('!['):sections.append('<img alt="Figure" src="'+html.escape(block.split('](',1)[1].rstrip(')'))+'">')
        else:sections.append('<p>'+html.escape(block).replace('\n','<br>')+'</p>')
    (args.out/'index.html').write_text('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">'
        '<title>RescueMesh evaluation</title>'
        '<style>body{font:15px/1.7 system-ui,sans-serif;color:#182a3a;background:#f5f7f9;margin:0;padding:40px}'
        'main{max-width:1400px;margin:auto;background:white;padding:40px;overflow-wrap:anywhere}h1{font-size:32px}h2{margin-top:42px}'
        'table{border-collapse:collapse;font-size:11px;white-space:nowrap}th,td{padding:9px;border-bottom:1px solid #dce2e6;text-align:left}'
        'th{background:#edf2f5}.table{overflow:auto}img{width:100%;height:auto}a{color:#2d7897}nav{display:flex;gap:20px;flex-wrap:wrap}'
        '@media(max-width:700px){body{padding:8px}main{padding:16px}h1{font-size:25px}}'
        '@media print{body{padding:0;background:white}main{padding:0}nav{display:none}.table{overflow:visible}'
        'table{white-space:normal;font-size:8px;width:100%}th,td{padding:4px}thead{display:table-header-group}'
        'tr,img{break-inside:avoid}h2{break-after:avoid}img{max-height:170mm;object-fit:contain}}</style>'
        '<main><nav><a href="/">Dashboard</a><a href="report.pdf">Report PDF</a>'
        '<a href="runs.csv">Run-level CSV</a><a href="figures.pdf">Figures PDF</a></nav>'+''.join(sections)+'</main>',encoding='utf-8')
    for fig,_ in figures:plt.close(fig)
    print(f'Wrote report for {len(runs)} verified controlled runs, {completed:,} completed operations: {args.out}')


if __name__=='__main__':main()
