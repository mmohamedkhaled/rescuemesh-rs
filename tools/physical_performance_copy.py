#!/usr/bin/env python3
"""Prepare fresh physical roots using pinned binaries and deploy all proxy tools."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess

from physical_campaign import CLOUD, CLIENTS


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,required=True);p.add_argument('--source',type=Path,required=True)
    a=p.parse_args();root=a.root.resolve();source=a.source.resolve()
    if root==source or not all(x.name.startswith('rescuemesh-rs-campaign-') for x in [root,source]):p.error('distinct dedicated campaign roots required')
    script='''import pathlib,shutil,hashlib,json
r=pathlib.Path(ROOT);s=pathlib.Path(SOURCE);r.mkdir(exist_ok=True)
for engine in ['raft','direct']:
 d=r/engine/'target/release'
 if d.exists():raise RuntimeError('fresh binary directory required')
 d.mkdir(parents=True)
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:shutil.copy2(s/engine/'target/release'/name,d/name)
t=r/'direct/tools';t.mkdir(parents=True);shutil.copy2(s/'direct/tools/verify_run.py',t/'verify_run.py')
(r/'tools').mkdir()
for f in pathlib.Path('/home/cse1/rescuemesh-rs-performance-tools').glob('*.py'):
 shutil.copy2(f,r/'tools'/f.name)
# The controller's source tools are sent separately to the other PCs below.
shutil.copy2(s/'binary-identities.json',r/'binary-identities.json')
print((r/'binary-identities.json').read_text())
'''.replace('ROOT',repr(str(root))).replace('SOURCE',repr(str(source)))
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def copy(host):
        result=subprocess.run(ssh+[host,'python3 -c '+shlex.quote(script)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,check=True,timeout=120)
        subprocess.run(['rsync','-az','-e',shlex.join(ssh),'/home/cse1/rescuemesh-rs-performance-tools/',f'{host}:{root}/tools/'],check=True,timeout=60)
        subprocess.run(ssh+[host,'test -r '+shlex.quote(str(root/'tools/frame_proxy.py'))],check=True)
        return host,json.loads(result.stdout)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:identities=dict(pool.map(copy,CLOUD+CLIENTS))
    (root/'source-identities.json').write_text(json.dumps(identities,indent=2)+'\n')
    (root/'input-origin.json').write_text(json.dumps(dict(binary_origin=str(source),variant='native load-start marker only; node binaries unchanged',tools_sha256={f.name:__import__('hashlib').sha256(f.read_bytes()).hexdigest() for f in (root/'tools').glob('*.py')}),indent=2)+'\n')
    print('All six hosts prepared; proxy scripts verified',flush=True)


if __name__=='__main__':main()
