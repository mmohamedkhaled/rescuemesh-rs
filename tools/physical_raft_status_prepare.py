#!/usr/bin/env python3
"""Prepare an isolated historical diagnostic fix; preserve all original evidence."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess

from physical_campaign import CLOUD, CLIENTS


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True,type=Path)
    a=p.parse_args();root=a.root.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated root required')
    root.mkdir(exist_ok=True)
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    fragment=(Path(__file__).parent/'raft_status_regression.rs').read_text()
    script='''import pathlib,shutil,json,hashlib,subprocess
r=pathlib.Path(ROOT);r.mkdir(exist_ok=True)
old=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-performance01')
origin=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-performance02')
if not (r/'raft').exists():shutil.copytree(old/'raft',r/'raft')
if not (r/'direct').exists():
 d=r/'direct/target/release';d.mkdir(parents=True)
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:shutil.copy2(origin/'direct/target/release'/name,d/name)
 (r/'direct/tools').mkdir();shutil.copy2(origin/'direct/tools/verify_run.py',r/'direct/tools/verify_run.py')
source=r/'raft/src/node.rs';code=source.read_text()
if 'status_frontier_must_match_state_hash' not in code:
 i=code.rfind('\\n}');assert i>0;code=code[:i]+'\\n'+FRAGMENT+code[i:];source.write_text(code)
cargo=str(pathlib.Path.home()/'.cargo/bin/cargo');cwd=r/'raft';logs=r/'diagnostic-logs';logs.mkdir(exist_ok=True)
needle='            applied: self.raft.applied_index(),'
if ORIGINAL_TEST and needle in code:
 result=subprocess.run([cargo,'test','--offline','--release','--lib','status_frontier_must_match_state_hash','--','--nocapture'],cwd=cwd,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
 (logs/'original-regression.txt').write_text(result.stdout)
 assert result.returncode and 'status_frontier_must_match_state_hash ... FAILED' in result.stdout, result.stdout
 assert 'status index must identify its hashed state' in result.stdout, result.stdout
 assert 'fixture must expose queued' not in result.stdout, result.stdout
elif ORIGINAL_TEST:
 text=(logs/'original-regression.txt').read_text()
 assert 'status index must identify its hashed state' in text and '0 passed; 1 failed' in text
if needle in code:
 assert code.count(needle)==1;code=code.replace(needle,'            applied: self.sm.applied,');source.write_text(code)
result=subprocess.run([cargo,'test','--offline','--release','--lib','status_frontier_must_match_state_hash'],cwd=cwd,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
(logs/'corrected-regression.txt').write_text(result.stdout);assert not result.returncode,result.stdout
subprocess.run([cargo,'build','--offline','--release','--bin','rm-node'],cwd=cwd,check=True)
identity=json.loads((origin/'binary-identities.json').read_text())
identity['raft']['rm-node']=hashlib.sha256((r/'raft/target/release/rm-node').read_bytes()).hexdigest()
identity['raft']['diagnostic_variant']='state-machine-applied-index'
identity['raft']['diagnostic_node_source_sha256']=hashlib.sha256(source.read_bytes()).hexdigest()
(r/'binary-identities.json').write_text(json.dumps(identity,indent=2)+'\\n')
(r/'tools').mkdir(exist_ok=True)
print(json.dumps(identity))
'''.replace('ROOT',repr(str(root))).replace('FRAGMENT',repr(fragment))
    logs=root/'preparation';logs.mkdir(exist_ok=True)
    def prepare(host):
        code=script.replace('ORIGINAL_TEST','True' if host==CLIENTS[0] else 'False')
        v=subprocess.run(ssh+[host,'python3 -c '+shlex.quote(code)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=600)
        (logs/(host+'.txt')).write_text(v.stdout)
        if v.returncode:raise RuntimeError(host+': '+v.stdout[-4000:])
        toolsdir=Path(__file__).resolve().parent
        names=['physical_campaign.py','physical_resilience.py','physical_performance.py','physical_raft_status_retest.py','frame_proxy.py']
        subprocess.run(['rsync','-az','-e',shlex.join(ssh),*[str(toolsdir/n) for n in names],f'{host}:{root}/tools/'],check=True,timeout=60)
        print(host,'prepared',flush=True)
        return host,json.loads(v.stdout.splitlines()[-1])
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:identities=dict(pool.map(prepare,CLOUD+CLIENTS))
    (root/'source-identities.json').write_text(json.dumps(identities,indent=2)+'\n')


if __name__=='__main__':main()
