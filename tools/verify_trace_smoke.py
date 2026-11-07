#!/usr/bin/env python3
"""Independently verify retained observability-smoke files, not a dashboard screenshot."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path

REQUIRED={'middleware.request','middleware.complete','tcp.client_buffered','tcp.server_decoded',
    'ipc.node_dequeued','ipc.planner_queued','planner.start','planner.priority','planner.finish',
    'agreement.applied','ipc.reply_queued','tcp.response_decoded'}


def verify(root):
    root=Path(root);findings=[];trials=[]
    def check(condition,text):
        if not condition:findings.append(text)
    for trial in sorted((root/'evidence').iterdir()):
        if not trial.is_dir():continue
        summaries=[json.loads((trial/f'client{i}/summary.json').read_text()) for i in range(1,4)]
        expected=sum(s['dispatched'] for s in summaries)
        check(all(s['timed_out']==s['generator_dropped']==0 for s in summaries),trial.name+': timeouts or missed arrivals')
        with_rows=0
        for i in range(1,4):
            with (trial/f'client{i}/requests.csv').open() as f:
                rows=list(csv.DictReader(f));with_rows+=len(rows)
            check(all(row['outcome']=='ok' for row in rows),trial.name+': non-success CSV outcome')
        check(with_rows==expected,trial.name+': CSV/summary accounting mismatch')
        groups=defaultdict(list);identities=set();duplicates=0;count=0;silenced=0;priority_checks=0
        for file in sorted(trial.glob('*/trace/*.jsonl')):
            for line in file.read_text().splitlines():
                event=json.loads(line);key=(file.parent.parent.name,event['clock'],event['seq'])
                if key in identities:duplicates+=1
                identities.add(key);groups[event['request']].append(event);count+=1
                if event['stage']=='tcp.server_decoded' and event['details'].get('silent'):silenced+=1
                if event['stage']=='planner.priority':
                    d=event['details'];priority_checks+=1
                    check(sum(d[k] for k in ['severity_term','age_term','congestion_term','category_term'])==d['priority'],trial.name+': priority calculation differs')
        complete=[key for key,events in groups.items() if REQUIRED<={v['stage'] for v in events}]
        check(len(complete)==expected,trial.name+': not every generated request has the required observed stages')
        check(duplicates==0,trial.name+': duplicate event identities')
        check(silenced>0,trial.name+': no silently discarded frame observed during the injected silence')
        statuses=[json.loads(f.read_text()) for f in trial.glob('*/trace/*.status.json')]
        check(len(statuses)==6,trial.name+': expected six trace writer statuses')
        loss={k:sum(s[k] for s in statuses) for k in ['dropped','write_errors','retention_evictions']}
        check(not any(loss.values()),trial.name+': trace writer reports loss')
        # The native check compares the actual final applied index/fingerprint (and Direct outcomes).
        state=(trial/'check.txt').read_text()
        check('CONSISTENT' in state and 'DIVERGED' not in state,trial.name+': final replica check failed')
        if 'direct' in trial.name:check('OUTCOMES AGREE' in state,trial.name+': Direct outcomes do not agree')
        trials.append(dict(id=trial.name,dispatched=expected,csv_outcomes=with_rows,correlated_requests=len(complete),
            events=count,priority_checks=priority_checks,silently_discarded_frames=silenced,writer_loss=loss))
    check(len(trials)==2,'Expected two physical smoke trials')
    clean=json.loads((root/'cleanup-latest.json').read_text())
    check(clean.get('clean') is True,'Owned processes not confirmed stopped')
    return {'passed':not findings,'trials':trials,'findings':findings,'cleanup_clean':clean.get('clean'),
        'scope':'Low-rate six-PC instrumentation smoke, with 100% request sampling and a 3s protocol silence. No overload-capacity or tracing-overhead qualification is inferred.'}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('root',type=Path);parser.add_argument('--out',type=Path)
    args=parser.parse_args();result=verify(args.root);text=json.dumps(result,indent=2)
    if args.out:args.out.parent.mkdir(parents=True,exist_ok=True);args.out.write_text(text+'\n')
    print(text);raise SystemExit(0 if result['passed'] else 1)
