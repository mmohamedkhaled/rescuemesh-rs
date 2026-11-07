#!/usr/bin/env python3
"""Freeze corrected protocol binaries, rebuild calibrated native timing clients."""
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import argparse
from physical_campaign import CLOUD, CLIENTS
from physical_performance_prepare import MARKER


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True)
    a=p.parse_args();root=a.root.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated root required')
    root.mkdir(exist_ok=True)
    (root/'preparation').mkdir(exist_ok=True)
    script='''import pathlib,shutil,subprocess,hashlib,json
r=pathlib.Path(ROOT);r.mkdir(exist_ok=True)
s=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-raftstatus01')
b=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-performance01')
ident=json.loads((s/'binary-identities.json').read_text())
for engine in ['raft','direct']:
 d=r/engine/'target/release'
 if d.exists():raise RuntimeError('Fresh root required')
 d.mkdir(parents=True)
 for name in ['rm-node','rm-ctl','rm-audit-log']:shutil.copy2(s/engine/'target/release'/name,d/name)
 src=r/'build'/engine
 shutil.copytree(b/engine,src,ignore=shutil.ignore_patterns('.git','node_modules'))
 f=src/'src/bin/rm-load.rs';code=f.read_text()
 start=code.index('    // Physical campaign instrumentation:')
 # Preserve any intervening declarations after the previous marker.
 marker_end=code.index('.expect("write load marker");',start)+len('.expect("write load marker");')
 code=code[:start]+MARKER.strip('\\n')+code[marker_end:]
 f.write_text(code)
 subprocess.run([str(pathlib.Path.home()/'.cargo/bin/cargo'),'build','--offline','--locked','--release','--bin','rm-load'],cwd=src,check=True)
 shutil.copy2(src/'target/release/rm-load',d/'rm-load')
 ident[engine]['load_source_sha256']=hashlib.sha256(f.read_bytes()).hexdigest()
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:ident[engine][name]=hashlib.sha256((d/name).read_bytes()).hexdigest()
 ident[engine]['load_instrumentation']='elapsed-calibrated run-start marker; protocol binaries unchanged from corrected status campaign'
v=r/'direct/tools';v.mkdir(parents=True);shutil.copy2(s/'direct/tools/verify_run.py',v/'verify_run.py')
(r/'tools').mkdir(exist_ok=True);(r/'evidence').mkdir(exist_ok=True)
(r/'binary-identities.json').write_text(json.dumps(ident,indent=2)+'\\n')
print(json.dumps(ident))
'''.replace('ROOT',repr(str(root))).replace('MARKER',repr(MARKER))
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def one(host):
        v=subprocess.run(ssh+[host,'python3 -c '+shlex.quote(script)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=900)
        (root/'preparation'/f'{host}.log').write_text(v.stdout)
        if v.returncode:raise RuntimeError(f'Preparation failed: {host}; inspect retained log')
        subprocess.run(['rsync','-az','-e',shlex.join(ssh),str(Path(__file__).parent)+'/',f'{host}:{root}/tools/'],check=True,timeout=90)
        print(host,'prepared',flush=True)
        return host,json.loads(v.stdout.splitlines()[-1])
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:ids=dict(pool.map(one,CLOUD+CLIENTS))
    (root/'source-identities.json').write_text(json.dumps(ids,indent=2)+'\n')
    (root/'input-origin.json').write_text(json.dumps(dict(protocol_origin='/home/cse1/rescuemesh-rs-campaign-20261103-raftstatus01',
        tools_sha256={f.name:hashlib.sha256(f.read_bytes()).hexdigest() for f in (root/'tools').glob('*.py')}),indent=2)+'\n')


if __name__=='__main__':main()
