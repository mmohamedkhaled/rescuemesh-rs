#!/usr/bin/env python3
"""Exercise the physical-history controller through a loopback SSH adapter.

Real native binaries, remote-launch commands, abrupt restart, collection and WAL
audits run locally. This validates orchestration, not physical hardware coverage.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch

import physical_campaign
import physical_history_preflight
from physical_24h import save


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--build-root',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    a=p.parse_args();build=a.build_root.resolve();out=a.out.resolve();out.mkdir(exist_ok=False,parents=True)
    root=out/'rescuemesh-rs-campaign-history-smoke';root.mkdir();(root/'evidence').mkdir();history=root/'history-preflight';history.mkdir()
    adapter=root/'loopback-ssh.py'
    adapter.write_text('#!/usr/bin/python3\nimport os,sys\na=sys.argv[2:]\nif len(a)==1:os.execvp("bash",["bash","-c",a[0]])\nos.execvp(a[0],a)\n');adapter.chmod(0o755)
    for engine in ['raft','direct']:
        target=root/engine/'target/release';target.mkdir(parents=True)
        for name in ['rm-node','rm-ctl','rm-load','rm-history','rm-audit-log']:
            shutil.copy2(build/engine/'target/release'/name,target/name)
    base=29600
    original=physical_campaign.Campaign
    class LocalCampaign(original):
        def __init__(self,args):
            super().__init__(args);self.ssh=[str(adapter)]
            self.nodes=','.join(f'127.0.0.1:{base+i}' for i in range(1,4))
            self.cluster=','.join(f'{i}=127.0.0.1:{base+i}' for i in range(1,4))
    def processes(root):
        active=[]
        for f in Path('/proc').glob('[0-9]*/cmdline'):
            try:
                argv=f.read_bytes().split(bytes([0]))
                if argv and argv[0].startswith((str(root)+'/').encode()) and Path(argv[0].decode()).name in ['rm-node','rm-load','rm-history']:
                    active.append(int(f.parent.name))
            except (OSError,UnicodeError):pass
        return active
    def clean(root):
        terminated=processes(root)
        for pid in terminated:
            try:os.kill(pid,signal.SIGTERM)
            except ProcessLookupError:pass
        until=time.monotonic()+5
        while processes(root) and time.monotonic()<until:time.sleep(.02)
        return dict(clean=not processes(root),terminated=terminated,scope='loopback orchestration smoke')
    plan=[];results=[]
    for condition in ['baseline','silence','chaos','wal-restart']:
        for engine in ['raft','paxos','direct']:
            plan.append(dict(id=f'{engine}-{condition}',engine=engine,condition=condition,repetition=1,
                scenario='semantic-history',workers=2,node_flags=['--snapshot-every','100']))
    save(history/'manifest.json',dict(plan=plan))
    with patch('physical_history_preflight.Campaign',LocalCampaign),patch('physical_history_preflight.CLOUD',['127.0.0.1']*3),\
         patch('physical_campaign.CLOUD',['127.0.0.1']*3),patch('physical_campaign.CLIENTS',['127.0.0.1']*3),\
         patch('physical_history_preflight.cleanup',side_effect=clean):
        for trial in plan:
            result=physical_history_preflight.run(root,base,trial)
            results.append(result);save(out/'verification.json',dict(status='running',results=results))
            if result['status']!='passed':raise RuntimeError('physical history controller smoke failed: '+str(result))
            print(trial['id'],'passed',flush=True)
    script=Path(__file__).with_name('physical_storage_audit.py')
    subprocess.run([sys.executable,str(script),'--evidence',str(history),'--direct-binary',str(root/'direct/target/release/rm-audit-log'),
        '--raft-binary',str(root/'raft/target/release/rm-audit-log'),'--out',str(out/'storage-audit.json'),'--applied-prefix-on-gap'],check=True,timeout=180)
    audit=json.loads((out/'storage-audit.json').read_text())
    if audit['stopped_nodes']!=36 or audit['unresolved_failures']:raise RuntimeError('controller-smoke storage evidence is incomplete')
    save(out/'verification.json',dict(status='passed',results=results,stopped_nodes_audited=36,
        scope='Complete physical-history controller on loopback only. Not physical-PC evidence.'))


if __name__=='__main__':main()
