"""Run a saved evaluation plan through the dashboard HTTP API and verify every raw run.

Example: python -B dashboard/audit_campaigns.py --plan plan.json --out dashboard/runtime/audit
The plan is a JSON list of {name, configuration} entries. Results remain local.
"""
from __future__ import annotations
import argparse
import contextlib
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import platform
import time
import urllib.error
import urllib.request

from server import save_json

ROOT = Path(__file__).resolve().parent.parent


def api(base, path, data=None):
    req = urllib.request.Request(base + path, data=json.dumps(data).encode() if data is not None else None,
                                 headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=45) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise RuntimeError(exc.read().decode()) from exc


def write(path, value):
    save_json(path,value)


def condition_errors(run, directory):
    events=[json.loads(line) for path in directory.glob('node*-events.jsonl')
            for line in path.read_text(encoding='utf-8').splitlines() if line.strip()]
    names={event.get('ev') for event in events}
    summary=run['summary'];scenario=run['scenario'];errors=[]
    if scenario=='imbalance' and 'slow' not in names:errors.append('Scheduled slowdown was not observed')
    if scenario in ['failure','recovery','prevote']:
        if 'silent_start' not in names or not summary.get('fault_ms'):errors.append('Scheduled silence was not observed')
    if scenario=='periodic' and ('fault_agreed' not in names or 'silent_start' not in names):
        errors.append('No agreed periodic fault and delivered silence observed')
    if scenario=='lossy':
        for flag,counter in [('--chaos-drop','chaos_dropped'),('--chaos-dup','chaos_duplicated')]:
            if float(run['command'][run['command'].index(flag)+1])>0 and not summary[counter]:
                errors.append(f'The requested {flag} condition was not observed')
    if scenario=='transfer' and 'transfer' not in names:
        errors.append('The planned transfer request was not observed')
    if summary['seed']!=run['settings']['seed']:errors.append('Native seed differs from the manifest')
    return errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--base', default='http://127.0.0.1:8765')
    parser.add_argument('--after-campaign', help='Wait for this existing campaign before starting the plan')
    parser.add_argument('--after-audit', type=Path, help='Wait for a preceding audit to verify and finish, before changing campaigns')
    parser.add_argument('--resume-active', action='store_true', help='Resume verifying this plan\'s recorded current campaign without restarting its native runs')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    if args.after_audit:
        while True:
            try:
                preceding=json.loads(args.after_audit.read_text(encoding='utf-8'))
                if preceding.get('finished'):break
            except FileNotFoundError:
                pass
            time.sleep(5)
    if args.after_campaign:
        while True:
            campaign = api(args.base, '/api/state').get('campaign') or {}
            if campaign.get('id') != args.after_campaign or campaign.get('status') != 'running':
                if campaign.get('id') == args.after_campaign and campaign.get('status') != 'completed':
                    raise RuntimeError(f'Preceding campaign did not complete: {campaign}')
                break
            time.sleep(15)
    spec = importlib.util.spec_from_file_location('raw_verifier', ROOT / 'tools/verify_run.py')
    verifier = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(verifier)
    try:
        import psutil
    except ImportError:
        psutil = None
    report_path = args.out / 'audit.json'
    report = json.loads(report_path.read_text(encoding='utf-8')) if report_path.exists() else dict(
        started=time.time(), platform=platform.platform(), logical_cpus=os.cpu_count(),
        memory_bytes=psutil.virtual_memory().total if psutil else None, campaigns=[], checks=[], host_samples=[])
    report['source_sha256'] = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in [ROOT/'dashboard/server.py', ROOT/'src/bin/rm-load.rs', ROOT/'src/bin/rm-dashboard-bridge.rs',
                  ROOT/'src/raft/mod.rs',ROOT/'target/release'/('rm-node.exe' if os.name=='nt' else 'rm-node')]}
    completed = {c['name'] for c in report['campaigns'] if c.get('verified')}
    for entry in json.loads(args.plan.read_text(encoding='utf-8')):
        if entry['name'] in completed:
            continue
        before = api(args.base, '/api/state')
        current=before.get('campaign') or {}
        resume=next((c for c in report['campaigns'] if c['name']==entry['name'] and c['id']==current.get('id')
                     and not c.get('verified')),None) if args.resume_active else None
        if current.get('status') == 'running' and not resume:
            raise RuntimeError('Another campaign is active; finish or cancel it first')
        config = entry['configuration']
        if resume:
            if resume['configuration']!=config:raise RuntimeError('Resume configuration differs from the recorded campaign')
            record=resume;campaign=current
        else:
            campaign = api(args.base, '/api/campaign', config)
            record = dict(name=entry['name'], analysis_group=entry.get('analysis_group',entry['name']),
                          configuration=config, id=campaign['id'], started=time.time())
            report['campaigns'].append(record)
        write(report_path, report)
        print(f"{'RESUME' if resume else 'START'} {entry['name']}: {campaign['total']} runs, id {campaign['id']}", flush=True)
        seen = {c['run'] for c in report['checks'] if c['campaign']==record['id']}
        last_print = last_sample = 0
        while True:
            state = api(args.base, '/api/state')
            campaign = state['campaign']
            if campaign['id'] != record['id']:
                raise RuntimeError('Active campaign changed unexpectedly')
            for run in state['runs']:
                if run.get('campaign') != record['id'] or run['status'] == 'running' or run['id'] in seen:
                    continue
                if run['status'] != 'completed':
                    raise RuntimeError(f"Run {run['id']} {run['status']}: {run.get('error')}")
                directory = ROOT / 'dashboard/runtime/runs' / run['id']
                with contextlib.redirect_stdout(io.StringIO()) as log:
                    correct, failed, late, unmet, incidents = verifier.check(str(directory))
                with (args.out/'raw-verification.log').open('a', encoding='utf-8') as stream:
                    stream.write(log.getvalue())
                summary = run['summary']
                conditions=condition_errors(run,directory)
                if 'engine' in config:
                    for key,value in config['engine'].items():
                        if (run['scenario']=='prevote' and key=='pre_vote') or (run['scenario']=='durability' and key=='fsync'):
                            continue
                        if run['engine_settings'].get(key)!=value:
                            conditions.append(f'Unexpected engine setting {key}: {run["engine_settings"].get(key)}')
                check = dict(run=run['id'], campaign=record['id'], correct=correct, failed=failed, late=late,
                             unmet=unmet, incidents=incidents, completed=summary['completed'],
                             consistent=summary['consistent'], compared=summary['consistent_nodes'],condition_errors=conditions)
                report['checks'].append(check)
                seen.add(run['id'])
                write(report_path, report)
                if not correct or failed or summary['consistent'] is not True or conditions:
                    api(args.base, '/api/campaign/stop', {})
                    raise RuntimeError(f'Numeric or correctness audit failed: {check}')
            now = time.time()
            if now-last_sample >= 15 and psutil:
                owned=[]
                for process in psutil.process_iter(['pid','name']):
                    if (process.info['name'] or '').lower() not in ('rm-node','rm-node.exe'):
                        continue
                    try:
                        command=process.cmdline()
                        if '--data' in command and str(ROOT/'dashboard'/'runtime') in command[command.index('--data')+1]:
                            owned.append(dict(pid=process.pid,node=int(command[command.index('--id')+1]),
                                rss_mb=process.memory_info().rss/2**20,cpu_seconds=sum(process.cpu_times()[:2])))
                    except (psutil.Error,ValueError,IndexError):
                        pass
                report['host_samples'].append(dict(time=now, cpu_percent=psutil.cpu_percent(),
                    available_mb=psutil.virtual_memory().available/2**20,external_node_processes=owned,
                    rss_source='psutil OS working set; separate from native unavailable Windows RSS'))
                last_sample = now
            if now-last_print >= 30:
                current = next((r for r in state['runs'] if r['id']==campaign['current']), None)
                print(f"PROGRESS {entry['name']} {campaign['done']}/{campaign['total']} {campaign['status']} "
                      f"{current['name'] if current else 'preparing'}", flush=True)
                last_print = now
                write(report_path, report)
            if campaign['status'] != 'running':
                record.update(status=campaign['status'], finished=time.time(), runs=campaign['runs'],
                              verified=campaign['status']=='completed' and len(seen)==campaign['total'])
                write(report_path, report)
                if not record['verified']:
                    raise RuntimeError(f'Campaign did not finish: {campaign}')
                print(f"VERIFIED {entry['name']}: {len(seen)} runs", flush=True)
                break
            time.sleep(2)
    report['finished'] = time.time()
    write(report_path, report)
    print(f"DONE {len(report['checks'])} raw runs verified", flush=True)


if __name__ == '__main__':
    main()
