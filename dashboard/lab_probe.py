"""Read-only bounded file probe, sent over SSH on stdin. No project install needed remotely."""
import concurrent.futures
import json
import re
import shlex
import subprocess
import sys
import time
from pathlib import Path

CLOUD = ['10.7.57.146', '10.7.57.18', '10.7.57.72']
CLIENTS = ['10.7.57.215', '10.7.57.225', '10.7.57.21']
TERMINAL = {'completed', 'completed-with-findings', 'aborted', 'cancelled', 'failed'}

# This small probe also runs on each data host. Incomplete trailing lines are omitted by the reader.
HOST_SCRIPT = r'''
import json,sys,time
from pathlib import Path
def read(p, limit=65536, tail=False):
    try:
        with p.open('rb') as f:
            stat=__import__('os').fstat(f.fileno())
            if not tail and stat.st_size>limit:return {'error':'file exceeds read bound'}
            offset=max(0,stat.st_size-limit) if tail else 0
            f.seek(offset);data=f.read(limit)
        if offset:data=data.partition(b'\n')[2]
        return {'text':data.decode('utf-8',errors='replace'),'mtime':stat.st_mtime,'size':stat.st_size}
    except OSError as e:return {'error':str(e)}
def traces(p):
    # Most recently written two processes, four rotating segments each; total <=512 KiB/host.
    files=sorted(p.glob('*.status.json'),key=lambda x:x.stat().st_mtime,reverse=True)[:2] if p.exists() else []
    statuses=[];events=[]
    for f in files:
        statuses.append(read(f,8192))
        clock=f.name.removesuffix('.status.json')
        for segment in range(4):
            q=p/(clock+'.'+str(segment)+'.jsonl')
            if q.exists():events.append(read(q,65536,True))
    return {'statuses':statuses,'segments':events,'process_limit':2}
def collect(p,role):
    result={'role':role,'path':str(p),'observed_unix_s':time.time(),'traces':traces(p/'trace')}
    if role=='client':
        result['files']={n:read(p/n,tail=n.endswith(('.csv','.jsonl'))) for n in ['params.json','client-timeline.csv','nodes-timeline.jsonl','timeline.csv','nodes_timeline.csv']}
    return result
if __name__=='__main__':
    config=json.loads(sys.argv[1]);print(json.dumps(collect(Path(config['path']),config['role']),allow_nan=False))
'''


def collect(config):
    namespace = {'__name__': 'lab_probe_helpers'}
    exec(HOST_SCRIPT, namespace)
    read, data_host = namespace['read'], namespace['collect']
    parent = Path(config.get('parent', '/home/cse1'))
    roots = sorted((p for p in parent.glob('rescuemesh-rs-campaign-*') if p.is_dir()), key=lambda p: p.name, reverse=True)[:24]
    campaigns = []
    for root in roots:
        raw = read(root/'status.json')
        try: state = json.loads(raw.get('text', ''))
        except ValueError: state = {}
        campaigns.append({'name': root.name, 'status': state.get('status', 'unknown'), 'phase': state.get('phase'), 'completed': state.get('completed')})
    result = {'schema': 1, 'observed_unix_s': time.time(), 'campaigns': campaigns}
    name = config.get('campaign')
    if not name:
        return result
    if not re.fullmatch(r'rescuemesh-rs-campaign-[A-Za-z0-9_-]{1,100}', name):
        raise ValueError('Invalid campaign name')
    root = parent/name
    raw = read(root/'status.json')
    if 'error' in raw: raise ValueError(raw['error'])
    state = json.loads(raw['text'])
    result.update(campaign=name, status=state, status_mtime=raw['mtime'], guard=read(root/'guard-samples.jsonl', tail=True))
    trial = config.get('trial') or (state.get('current') or {}).get('id') or (state.get('last_result') or {}).get('id')
    evidence = root/'evidence'
    # Completed runs retain the original trial files; never call them a live source.
    trials = sorted(p.name for p in evidence.iterdir() if p.is_dir() and re.fullmatch(r'[A-Za-z0-9_-]{1,150}', p.name)) if evidence.exists() else []
    result['trials'] = trials[-200:]
    if not trial and trials: trial = trials[-1]
    if not trial: return result
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,150}', trial): raise ValueError('Invalid trial ID')
    result['trial'] = trial
    result['trial_metadata'] = read(evidence/trial/'trial.json')
    recorded = state.get('status') in TERMINAL or trial != (state.get('current') or {}).get('id')
    result['recorded'] = recorded
    def host(item):
        role, index, address = item
        path = evidence/trial/f'{role}{index}' if recorded else root/('client-data' if role == 'client' else 'node-data')/trial/f'{role}{index}'
        try:
            if recorded or address == CLIENTS[0]:
                value = data_host(path, role)
            else:
                args = json.dumps({'path': str(path), 'role': role})
                proc = subprocess.run(['ssh', '-i', '/home/cse1/.ssh/rescuemesh_rs', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=2', '-o', 'LogLevel=ERROR', 'cse1@'+address,
                    'python3 - '+shlex.quote(args)], input=HOST_SCRIPT, text=True, capture_output=True, timeout=5)
                if proc.returncode: raise ValueError(proc.stderr.strip()[:300] or 'Remote probe failed')
                value = json.loads(proc.stdout)
            value.update(host=address, index=index)
            return value
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            return {'role': role, 'index': index, 'host': address, 'error': str(exc)[:300]}
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        result['sources'] = list(pool.map(host, [('client', i, h) for i, h in enumerate(CLIENTS, 1)] + [('node', i, h) for i, h in enumerate(CLOUD, 1)]))
    return result


if __name__ == '__main__':
    print(json.dumps(collect(json.loads(sys.argv[1])), allow_nan=False))
