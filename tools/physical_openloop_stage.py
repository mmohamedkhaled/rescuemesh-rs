#!/usr/bin/env python3
"""Stage immutable native artifacts and queue the lab sweep without overlapping load.

Run locally after building the same rm-openloop source against frozen Raft and
Paxos/Direct library snapshots. Only the controller receives a small archive now;
six-host deployment happens after the predecessor's load and audits finish.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
import tarfile
import time


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary-root',type=Path,required=True);p.add_argument('--validation',type=Path,required=True)
    p.add_argument('--root',required=True);p.add_argument('--origin',required=True)
    p.add_argument('--controller',default='cse1@10.7.57.215');p.add_argument('--ssh-key',type=Path,default=Path.home()/'.ssh/flagship_fanout')
    p.add_argument('--out',type=Path,required=True);p.add_argument('--port',type=int,default=18201);p.add_argument('--repeats',type=int,default=3)
    p.add_argument('--profile',choices=['pulses','sustained'],default='pulses');p.add_argument('--after-root')
    p.add_argument('--owner-binary',type=Path,default=Path('target/release/rm-owner-check'));p.add_argument('--owner-validation',type=Path)
    p.add_argument('--history-validation',type=Path)
    p.add_argument('--fresh-window',action='store_true',help='Use a new bounded window for a separately recorded replacement campaign')
    a=p.parse_args();repo=Path(__file__).resolve().parents[1];build=a.binary_root.resolve();out=a.out.resolve();out.mkdir(parents=True,exist_ok=True)
    if not Path(a.root).name.startswith('rescuemesh-rs-campaign-') or not Path(a.origin).name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated roots required')
    if a.port!=(18301 if a.profile=='sustained' else 18201):p.error('pulses reserve 18201..18220; sustained reserves 18301..18320')
    predecessor=a.after_root or a.origin
    if not Path(predecessor).name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated predecessor root required')
    def git(*args):return subprocess.check_output(['git','-C',str(repo),*args],text=True).strip()
    if git('status','--porcelain','--untracked-files=no','--','tools','src/bin/rm-openloop.rs'):raise RuntimeError('Commit the harness before freezing it')
    revision=git('rev-parse','HEAD');paths=git('ls-files','tools').splitlines();paths=[n for n in paths if n.endswith(('.py','.c'))]
    identities={n:hashlib.sha256((repo/n).read_bytes()).hexdigest() for n in paths}
    program=(repo/'src/bin/rm-openloop.rs').read_bytes()
    for engine in ['raft','direct']:
        if (build/engine/'src/bin/rm-openloop.rs').read_bytes()!=program:raise RuntimeError('Built program source differs from committed source: '+engine)
    validation=json.loads(a.validation.read_text())
    if validation['status']!='passed':raise RuntimeError('Pre-deployment validation is not passing')
    actual_binaries={e:hashlib.sha256((build/e/'target/release/rm-openloop').read_bytes()).hexdigest() for e in ['raft','direct']}
    owner_hash=None;owner_validation=None
    if a.profile=='sustained':
        if not a.owner_validation:p.error('--owner-validation required for sustained physical preflight')
        owner_validation=json.loads(a.owner_validation.read_text())
        owner_hash=hashlib.sha256(a.owner_binary.read_bytes()).hexdigest()
        if owner_validation.get('status')!='passed' or owner_validation.get('binary_sha256')!=owner_hash:
            raise RuntimeError('Persistent owner validation does not identify this executable')
        if not a.history_validation:p.error('--history-validation required for sustained physical preflight')
        history_validation=json.loads(a.history_validation.read_text())
        if history_validation.get('status')!='passed':raise RuntimeError('Native history compatibility is not passing')
        for engine in ['raft','direct']:
            program_history=(repo/'src/bin/rm-history.rs').read_bytes()
            if (build/engine/'src/bin/rm-history.rs').read_bytes()!=program_history:raise RuntimeError('History recorder source differs')
            digest=hashlib.sha256((build/engine/'target/release/rm-history').read_bytes()).hexdigest()
            expected_engines=['raft'] if engine=='raft' else ['paxos','direct']
            if any(not any(r['engine']==e and r.get('binaries',{}).get('rm-history')==digest for r in history_validation['results']) for e in expected_engines):
                raise RuntimeError('History validation does not identify both matching native recorder builds')
    if validation['binary_sha256']!=actual_binaries or validation['program_sha256']!=hashlib.sha256(program).hexdigest():
        raise RuntimeError('Validation does not identify these exact compiled generators')
    ssh=['ssh','-i',str(a.ssh_key.resolve()),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5',a.controller]
    protocol=json.loads(subprocess.check_output(ssh+['cat '+shlex.quote(a.origin+'/source-identities.json')],text=True))
    archive=out/'openloop-artifacts.tar.gz'
    def metadata(tar,name,value):
        data=(json.dumps(value,indent=2)+'\n').encode();info=tarfile.TarInfo(name);info.size=len(data);info.mode=0o644;info.mtime=int(time.time());tar.addfile(info,io.BytesIO(data))
    with tarfile.open(archive,'w:gz') as tar:
        for name in paths:tar.add(repo/name,arcname=name)
        fixture='docs/physical-audit-2026-11-03/autonomous-24h/failed-trial/nodes-before.json';tar.add(repo/fixture,arcname=fixture)
        for engine in ['raft','direct']:
            binary=build/engine/'target/release/rm-openloop';tar.add(binary,arcname=f'staged-bin/{engine}/rm-openloop')
            for name in ['Cargo.toml','Cargo.lock','src']:tar.add(build/engine/name,arcname=f'build-inputs/{engine}/{name}')
        if owner_hash:
            tar.add(a.owner_binary,arcname='staged-bin/durable/rm-owner-check')
            for name in ['Cargo.toml','Cargo.lock','src']:tar.add(repo/name,arcname=f'build-inputs/durable/{name}')
            metadata(tar,'owner-local-validation.json',owner_validation)
            metadata(tar,'history-local-validation.json',history_validation)
            for engine in ['raft','direct']:tar.add(build/engine/'target/release/rm-history',arcname=f'staged-bin/{engine}/rm-history')
        metadata(tar,'protocol-identities.json',protocol)
        metadata(tar,'harness-identities.json',dict(revision=revision,sha256=identities,program_sha256=hashlib.sha256(program).hexdigest(),
            generator_sha256={e:hashlib.sha256((build/e/'target/release/rm-openloop').read_bytes()).hexdigest() for e in ['raft','direct']},
            owner_check_sha256=owner_hash,
            history_sha256={e:hashlib.sha256((build/e/'target/release/rm-history').read_bytes()).hexdigest() for e in ['raft','direct']} if owner_hash else None))
        metadata(tar,'local-validation.json',validation)
    archive_sha=hashlib.sha256(archive.read_bytes()).hexdigest()
    subprocess.run(ssh+['test ! -e '+shlex.quote(a.root)+' && mkdir '+shlex.quote(a.root)],check=True)
    subprocess.run(ssh+['cat > '+shlex.quote(a.root+'/openloop-artifacts.tar.gz')],input=archive.read_bytes(),check=True)
    code=r'''
import hashlib,json,os,pathlib,subprocess,tarfile,time
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
root=pathlib.Path(ROOT);origin=pathlib.Path(ORIGIN)
archive=root/'openloop-artifacts.tar.gz'
assert hashlib.sha256(archive.read_bytes()).hexdigest()==ARCHIVE_SHA
with tarfile.open(archive) as tar:
 selected=[m for m in tar.getmembers() if not m.name.startswith(('staged-bin/','build-inputs/'))]
 tar.extractall(root,members=selected,filter='data')
(root/'evidence').mkdir();(root/'report').mkdir()
harness=json.loads((root/'harness-identities.json').read_text())
assert harness['revision']==REVISION
assert all(hashlib.sha256((root/p).read_bytes()).hexdigest()==value for p,value in harness['sha256'].items())
(root/'preparation.json').write_text(json.dumps(dict(status='staged-on-controller-only',queued_unix_s=time.time(),harness_revision=REVISION,
 archive_sha256=ARCHIVE_SHA,archive_bytes=archive.stat().st_size,protocol_origin=str(origin),
 note='Six-host deployment, native execution calibration and all fixed-rate physical trials wait until predecessor load, storage audit and analysis finish.'),indent=2)+'\n')
with (root/'prelaunch-regressions.log').open('w') as log:
 p=subprocess.run(['python3','-m','unittest','discover','-s','tools','-p','test_physical*.py','-v'],cwd=root,env=dict(os.environ,PYTHONPATH=str(root/'tools')),stdout=log,stderr=subprocess.STDOUT)
assert p.returncode==0,'controller regression check failed'
predecessor=pathlib.Path(PREDECESSOR)
original_schedule=(predecessor/'schedule.json').read_bytes()
command=['python3','-u',str(root/'tools/physical_openloop.py'),'--root',str(root),'--after-root',str(predecessor),'--origin',str(origin),'--port',str(PORT),'--repeats',str(REPEATS),'--profile',PROFILE,'--wait-for-staging']
if FRESH_WINDOW:command.append('--fresh-window')
with (root/'controller.log').open('a') as log:
 supervisor=subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
for _ in range(100):
 if (root/'schedule.json').exists() and (root/'status.json').exists() and (root/'guard-heartbeat.json').exists():break
 assert supervisor.poll() is None,'queued supervisor exited'
 time.sleep(.1)
else:raise RuntimeError('queued supervisor/guard startup did not complete')
schedule=json.loads((root/'schedule.json').read_text());state=json.loads((root/'status.json').read_text())
assert schedule['planned_trials']==(6 if PROFILE=='sustained' else 15)*REPEATS
assert state['status']=='queued' and state['phase']=='waiting-for-predecessor'
assert (predecessor/'schedule.json').read_bytes()==original_schedule,'predecessor schedule changed'
processes=[]
for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
 try:
  argv=p.read_bytes().decode().strip('\0').split('\0')
  if str(root/'tools/physical_openloop.py') in argv:
   pid=int(p.parent.name);processes.append(dict(pid=pid,argv=argv,session_id=os.getsid(pid),process_group=os.getpgid(pid)))
 except (OSError,UnicodeError):pass
assert len(processes)==2 and all(p['session_id']==p['pid']==p['process_group'] for p in processes)
prior=json.loads(original_schedule)
cairo=lambda t:datetime.fromtimestamp(t,timezone.utc).astimezone(ZoneInfo('Africa/Cairo')).isoformat()
proof=dict(captured_unix_s=time.time(),command=command,status=state,processes=processes,harness_revision=REVISION,
 archive_sha256=ARCHIVE_SHA,predecessor_schedule_sha256=hashlib.sha256(original_schedule).hexdigest(),
 predecessor_deadline_cairo=cairo(prior.get('deadline_unix_s',prior.get('absolute_hard_deadline_unix_s'))),prior_schedule_unchanged=True,
 staged_on_controller_only=True,six_host_deployment_deferred=True)
(root/'scheduler-proof.json').write_text(json.dumps(proof,indent=2)+'\n')
marker=dict(scheduler_proof_sha256=hashlib.sha256((root/'scheduler-proof.json').read_bytes()).hexdigest(),
 completed_unix_s=time.time(),note='Scheduler proof and frozen artifact checks completed before six-host deployment may begin.')
temporary=root/'STAGING_COMPLETE.tmp';temporary.write_text(json.dumps(marker,indent=2)+'\n');temporary.replace(root/'STAGING_COMPLETE.json')
print(json.dumps(proof))
'''
    prefix='ROOT='+repr(a.root)+'\nORIGIN='+repr(a.origin)+'\nARCHIVE_SHA='+repr(archive_sha)+'\nREVISION='+repr(revision)+'\nPORT='+repr(a.port)+'\nREPEATS='+repr(a.repeats)+'\nPREDECESSOR='+repr(predecessor)+'\nPROFILE='+repr(a.profile)+'\nFRESH_WINDOW='+repr(a.fresh_window)+'\n'
    launched=json.loads(subprocess.check_output(ssh+['python3 -'],input=(prefix+code).encode()))
    (out/'scheduler-proof.json').write_text(json.dumps(launched,indent=2)+'\n')
    print(json.dumps(dict(status=launched['status']['status'],root=a.root,planned_trials=launched['status']['schedule']['planned_trials'],
                         predecessor_deadline_cairo=launched['predecessor_deadline_cairo'],processes=[p['pid'] for p in launched['processes']],archive_bytes=archive.stat().st_size)))

if __name__=='__main__':main()
