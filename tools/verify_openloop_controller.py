#!/usr/bin/env python3
"""Exercise the complete trial worker locally, including gate, rsync and analysis.

A loopback-only SSH adapter replaces transport to physical hosts. This is a
controller integration check, never a physical capacity result.
"""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import physical_campaign
import physical_openloop
from physical_24h import save


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--build-root',type=Path,required=True);parser.add_argument('--out',type=Path,required=True);parser.add_argument('--engine',choices=['raft','paxos','direct']);parser.add_argument('--base-port',type=int,default=29100)
    args=parser.parse_args();build=args.build_root.resolve();out=args.out.resolve();out.mkdir(parents=True,exist_ok=True)
    root=out/'rescuemesh-rs-campaign-controller-smoke';root.mkdir(exist_ok=False);(root/'evidence').mkdir()
    adapter=root/'loopback-ssh.py'
    adapter.write_text('#!/usr/bin/python3\nimport os,sys\na=sys.argv[2:]\nif len(a)==1:os.execvp("bash",["bash","-c",a[0]])\nos.execvp(a[0],a)\n');adapter.chmod(0o755)
    for engine in ['raft','direct']:
        target=root/engine/'target/release';target.mkdir(parents=True)
        for name in ['rm-node','rm-ctl','rm-load','rm-openloop']:shutil.copy2(build/engine/'target/release'/name,target/name)
    base=args.base_port
    original=physical_campaign.Campaign
    class LocalCampaign(original):
        def __init__(self,args):
            super().__init__(args);self.ssh=[str(adapter)]
            self.nodes=','.join(f'127.0.0.1:{base+i}' for i in range(1,4))
            self.cluster=','.join(f'{i}=127.0.0.1:{base+i}' for i in range(1,4))
    def clean(root):
        killed=[]
        for file in Path('/proc').glob('[0-9]*/cmdline'):
            try:
                argv=file.read_bytes().decode().split('\0')
                if argv and argv[0].startswith(str(root)+'/') and Path(argv[0]).name in ['rm-node','rm-load','rm-openloop']:
                    os.kill(int(file.parent.name),signal.SIGTERM);killed.append(int(file.parent.name))
            except (OSError,UnicodeError):pass
        return dict(clean=True,terminated=killed,scope='loopback integration smoke only')
    results=[]
    with patch('physical_openloop.Campaign',LocalCampaign),patch('physical_openloop.CLOUD',['127.0.0.1']*3),patch('physical_openloop.CLIENTS',['127.0.0.1']*3),\
         patch('physical_campaign.CLOUD',['127.0.0.1']*3),patch('physical_campaign.CLIENTS',['127.0.0.1']*3),patch('physical_openloop.cleanup',side_effect=clean):
        for engine in ([args.engine] if args.engine else ['raft','paxos','direct']):
            trial=next(t for t in physical_openloop.matrix(1) if t['engine']==engine)
            trial.update(id='controller-smoke-'+engine,baseline_ms=2000,load_ms=2000,recovery_ms=1000,drain_ms=70000,resource_clients=20)
            path=root/'evidence'/trial['id'];path.mkdir();save(path/'scheduled-trial.json',trial)
            code=physical_openloop.worker(SimpleNamespace(root=root,port=base+10,trial=path/'scheduled-trial.json'))
            result=json.loads((path/'result.json').read_text());analysis=json.loads((path/'analysis.json').read_text())
            if code or result['status'] not in ['passed','performance-findings'] or not analysis['full_arrival_accounting']:
                raise RuntimeError('Full trial-worker integration failed: '+str(result))
            if not result.get('convergence_passed'):raise RuntimeError('Integration smoke did not converge')
            value=dict(engine=engine,status=result['status'],full_arrival_accounting=True,converged=True,target=analysis['stages'][1],
                       scope='Complete controller worker on loopback; recovery observation deliberately shorter than qualification interval. Not a physical capacity measurement.')
            results.append(value);save(out/'verification.json',dict(status='running',results=results))
            print(json.dumps(dict(engine=engine,status=result['status'],target_dispatched=analysis['stages'][1]['dispatched'],converged=True)),flush=True)
    save(out/'verification.json',dict(status='passed',results=results))

if __name__=='__main__':main()
