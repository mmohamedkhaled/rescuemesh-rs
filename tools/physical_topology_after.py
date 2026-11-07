#!/usr/bin/env python3
"""Wait for the performance campaign, then run isolated membership scaling."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess
import time

from physical_campaign import CLOUD, CLIENTS
from physical_topology import Topology


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',required=True,type=Path);p.add_argument('--after',required=True,type=Path)
    p.add_argument('--port',type=int,default=17701);p.add_argument('--repeats',type=int,default=3)
    a=p.parse_args();root=a.root.resolve();source=a.after.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-') or not source.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated campaign roots required')
    root.mkdir(exist_ok=True)
    while True:
        f=source/'evidence/progress.json';s=json.loads(f.read_text()) if f.exists() else {}
        (root/'followup-progress.json').write_text(json.dumps(dict(status='waiting',previous=s),indent=2))
        if s.get('status')=='failed':raise RuntimeError('Preceding campaign failed; diagnose first')
        if s.get('status')=='completed':break
        time.sleep(5)
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    script='''import pathlib,shutil,json,hashlib
r=pathlib.Path(ROOT);s=pathlib.Path(SOURCE)
r.mkdir(exist_ok=True)
for engine in ['raft','direct']:
 d=r/engine/'target/release';d.mkdir(parents=True,exist_ok=True)
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:
  a=s/engine/'target/release'/name;b=d/name
  if b.exists():assert hashlib.sha256(a.read_bytes()).digest()==hashlib.sha256(b.read_bytes()).digest()
  else:shutil.copy2(a,b)
t=r/'direct/tools';t.mkdir(parents=True,exist_ok=True)
shutil.copy2(s/'direct/tools/verify_run.py',t/'verify_run.py')
identities=json.loads((s/'binary-identities.json').read_text())
for engine in ['raft','direct']:
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:
  measured=hashlib.sha256((r/engine/'target/release'/name).read_bytes()).hexdigest()
  assert measured==identities[engine][name]
  identities[engine][name]=measured
(r/'binary-identities.json').write_text(json.dumps(identities,indent=2)+'\\n')
print(json.dumps(identities))
'''.replace('ROOT',repr(str(root))).replace('SOURCE',repr(str(source)))
    def prepare(host):
        r=subprocess.run(ssh+[host,'python3 -c '+shlex.quote(script)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,check=True,timeout=120)
        return host,json.loads(r.stdout)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:identities=dict(pool.map(prepare,CLOUD+CLIENTS))
    (root/'source-identities.json').write_text(json.dumps(identities,indent=2)+'\n')
    (root/'followup-progress.json').write_text(json.dumps(dict(status='running')))
    c=Topology(a)
    try:code=c.run()
    finally:c.stop()
    (root/'followup-progress.json').write_text(json.dumps(dict(status='completed' if code==0 else 'failed')))
    return code


if __name__=='__main__':raise SystemExit(main())
