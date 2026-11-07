#!/usr/bin/env python3
"""Deploy the queued sweep only after the preceding physical campaign is idle."""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import tarfile
import time

from physical_24h import save,ssh
from physical_campaign import CLOUD,CLIENTS


def verify_frozen_harness(root,expected):
    changed=[]
    for name,digest in expected.items():
        path=root/name
        actual=hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None
        if actual!=digest:changed.append(dict(file=name,expected=digest,actual=actual))
    if changed:
        raise RuntimeError('Frozen harness identity mismatch; create a new campaign instead of modifying queued files: '+json.dumps(changed))


def prepare(root,origin,port=18201):
    archive=root/'openloop-artifacts.tar.gz'
    expected=json.loads((root/'protocol-identities.json').read_text())
    harness=json.loads((root/'harness-identities.json').read_text())
    staged=json.loads((root/'preparation.json').read_text())
    verify_frozen_harness(root,harness['sha256'])
    if hashlib.sha256(archive.read_bytes()).hexdigest()!=staged['archive_sha256']:
        raise RuntimeError('Staged archive identity changed while queued')
    with tarfile.open(archive) as tar:
        selected=[m for m in tar.getmembers() if m.name.startswith(('staged-bin/','build-inputs/'))]
        tar.extractall(root,members=selected,filter='data')
    binary_hashes={e:hashlib.sha256((root/'staged-bin'/e/'rm-openloop').read_bytes()).hexdigest() for e in ['raft','direct']}
    if binary_hashes!=harness['generator_sha256']:
        raise RuntimeError('Compiled generator identity differs from the frozen harness')
    code=r'''
import hashlib,json,pathlib,shutil,subprocess
root=pathlib.Path(ROOT);origin=pathlib.Path(ORIGIN)
busy=[]
for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
 try:
  argv=p.read_bytes().decode().split('\0')
  if argv[0].startswith('/home/cse1/rescuemesh-rs-campaign-') and pathlib.Path(argv[0]).name in ['rm-node','rm-load','rm-openloop']:busy.append(int(p.parent.name))
 except (OSError,UnicodeError):pass
assert not busy,'Another campaign owns native load on this host: '+repr(busy)
if HOST!='10.7.57.215' and root.exists():raise RuntimeError('Unexpected existing remote root; do not reuse an earlier sweep')
root.mkdir(exist_ok=True)
if list((root/'evidence').glob('*/result.json')):raise RuntimeError('Existing trial results; refusing to overwrite')
ports={int(line.split()[3].rsplit(':',1)[-1]) for line in subprocess.check_output(['ss','-H','-ltn'],text=True).splitlines()}
assert not ports.intersection(range(PORT,PORT+20)), 'campaign ports are occupied'
mem=int(next(x.split()[1] for x in pathlib.Path('/proc/meminfo').read_text().splitlines() if x.startswith('MemAvailable:')))
assert mem>=2*1024**2 and shutil.disk_usage(root).free>=30*1024**3,'capacity prerequisite'
ident={}
for engine in ['raft','direct']:
 dest=root/engine/'target/release';dest.mkdir(parents=True,exist_ok=True)
 ident[engine]=dict(EXPECTED[HOST][engine])
 for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:
  source=origin/engine/'target/release'/name
  assert hashlib.sha256(source.read_bytes()).hexdigest()==EXPECTED[HOST][engine][name],'protocol source binary changed'
  shutil.copy2(source,dest/name)
  assert hashlib.sha256((dest/name).read_bytes()).hexdigest()==EXPECTED[HOST][engine][name],'protocol binary copy differs'
(root/'evidence').mkdir(exist_ok=True);(root/'report').mkdir(exist_ok=True)
print(json.dumps(dict(host=HOST,available_kb=mem,disk_free_bytes=shutil.disk_usage(root).free,binaries=ident)))
'''
    def copy_protocol(host):
        prefix='ROOT='+repr(str(root))+'\nORIGIN='+repr(str(origin))+'\nHOST='+repr(host)+'\nEXPECTED='+repr(expected)+'\nPORT='+repr(port)+'\n'
        p=subprocess.run(ssh()+[host,'python3 -c '+shlex.quote(prefix+code)],text=True,capture_output=True,check=True,timeout=120)
        return json.loads(p.stdout)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:records=list(pool.map(copy_protocol,CLOUD+CLIENTS))
    def deploy(host):
        if host!='10.7.57.215':
            for name in ['tools','docs','harness-identities.json','local-validation.json']:
                subprocess.run(['rsync','-az','-e',shlex.join(ssh()),str(root/name),f'{host}:{root}/'],capture_output=True,check=True,timeout=60)
        for engine in ['raft','direct']:
            dest=root/engine/'target/release/rm-openloop'
            if host=='10.7.57.215':shutil.copy2(root/'staged-bin'/engine/'rm-openloop',dest)
            else:subprocess.run(['rsync','-az','-e',shlex.join(ssh()),str(root/'staged-bin'/engine/'rm-openloop'),f'{host}:{dest}'],capture_output=True,check=True,timeout=60)
            if harness.get('history_sha256'):
                history=root/engine/'target/release/rm-history'
                if host=='10.7.57.215':shutil.copy2(root/'staged-bin'/engine/'rm-history',history)
                else:subprocess.run(['rsync','-az','-e',shlex.join(ssh()),str(root/'staged-bin'/engine/'rm-history'),f'{host}:{history}'],check=True,capture_output=True,timeout=60)
        if harness.get('owner_check_sha256'):
            dest=root/'durable'
            if host=='10.7.57.215':
                dest.mkdir(exist_ok=True);shutil.copy2(root/'staged-bin/durable/rm-owner-check',dest/'rm-owner-check')
            else:
                subprocess.run(ssh()+[host,'mkdir -p '+shlex.quote(str(dest))],check=True,capture_output=True,timeout=15)
                subprocess.run(['rsync','-az','-e',shlex.join(ssh()),str(root/'staged-bin/durable/rm-owner-check'),f'{host}:{dest}/'],check=True,capture_output=True,timeout=60)
        probe='''import pathlib,hashlib,json,subprocess
root=pathlib.Path(ROOT)
expected=json.loads((root/'harness-identities.json').read_text())['sha256']
assert all(hashlib.sha256((root/p).read_bytes()).hexdigest()==v for p,v in expected.items()),'harness differs'
for engine,digest in BINARIES.items():
 p=root/engine/'target/release/rm-openloop'
 assert hashlib.sha256(p.read_bytes()).hexdigest()==digest,'generator differs'
 subprocess.run([str(p),'--help'],check=True,stdout=subprocess.DEVNULL,timeout=10)
owner=json.loads((root/'harness-identities.json').read_text()).get('owner_check_sha256')
if owner:
 p=root/'durable/rm-owner-check'
 assert hashlib.sha256(p.read_bytes()).hexdigest()==owner,'persistent owner executable differs'
 subprocess.run([str(p),'--help'],check=True,stdout=subprocess.DEVNULL,timeout=10)
histories=json.loads((root/'harness-identities.json').read_text()).get('history_sha256') or {}
for engine,digest in histories.items():
 p=root/engine/'target/release/rm-history'
 assert hashlib.sha256(p.read_bytes()).hexdigest()==digest,'native history recorder differs'
 subprocess.run([str(p),'--help'],check=True,stdout=subprocess.DEVNULL,timeout=10)
print(json.dumps(dict(host=HOST,harness_files=len(expected),generator_hashes=BINARIES,exec_help_passed=True)))
'''
        probe='ROOT='+repr(str(root))+'\nHOST='+repr(host)+'\nBINARIES='+repr(binary_hashes)+'\n'+probe
        p=subprocess.run(ssh()+[host,'python3 -c '+shlex.quote(probe)],text=True,capture_output=True,timeout=45)
        if p.returncode:raise RuntimeError('Deployment verification failed on '+host+': '+p.stderr[-6000:]+p.stdout[-2000:])
        return json.loads(p.stdout)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:deployed=list(pool.map(deploy,CLOUD+CLIENTS))
    identities={r['host']:r['binaries'] for r in records}
    for host,engines in identities.items():
        for engine in ['raft','direct']:engines[engine]['rm-openloop']=binary_hashes[engine]
    save(root/'source-identities.json',identities)
    save(root/'preparation.json',dict(status='prepared',prepared_unix_s=time.time(),protocol_origin=str(origin),
         archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(),harness_revision=harness['revision'],hosts=records,deployment=deployed,
         overlap_policy='All six-host binary copies and calibration start only after the preceding load, storage replay and analysis have ended.'))


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--origin',type=Path,required=True)
    p.add_argument('--port',type=int,default=18201)
    a=p.parse_args();root=a.root.resolve();origin=a.origin.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-') or not origin.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated roots required')
    prepare(root,origin,a.port)
if __name__=='__main__':main()
