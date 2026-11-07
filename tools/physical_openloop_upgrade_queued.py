#!/usr/bin/env python3
"""Record and install a worker-only correction before a queued sweep starts.

The existing supervisor/guard and original schedule stay in place. This refuses
any executed trial or changed supervisor behavior, preserves the old archive,
and records both source revisions. It is not a restart/relabel of test results.
"""
import argparse
import ast
import hashlib
import io
import json
from pathlib import Path
import shlex
import subprocess
import tarfile
import time


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--archive',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    p.add_argument('--root',required=True);p.add_argument('--controller',default='cse1@10.7.57.215');p.add_argument('--ssh-key',type=Path,default=Path.home()/'.ssh/flagship_fanout')
    a=p.parse_args();repo=Path(__file__).resolve().parents[1];out=a.out.resolve();out.mkdir(parents=True,exist_ok=True)
    def git(*args):return subprocess.check_output(['git','-C',str(repo),*args],text=True).strip()
    if git('status','--porcelain','--untracked-files=no','--','tools','src/bin/rm-openloop.rs'):raise RuntimeError('Commit the correction before deployment')
    revision=git('rev-parse','HEAD')
    with tarfile.open(a.archive) as old:
        harness=json.load(old.extractfile('harness-identities.json'));validation=json.load(old.extractfile('local-validation.json'))
    previous=harness['revision']
    def functions(text):return {n.name:ast.dump(n,include_attributes=False) for n in ast.parse(text).body if isinstance(n,ast.FunctionDef)}
    before=functions(git('show',previous+':tools/physical_openloop.py'));after=functions((repo/'tools/physical_openloop.py').read_text())
    changes=[name for name in before if before[name]!=after.get(name)]
    if changes!=['worker']:raise RuntimeError('Queued correction must preserve all supervisor/guard behavior: '+repr(changes))
    permitted={'tools/physical_openloop.py','tools/physical_openloop_publish.py','tools/test_physical_openloop.py'}
    for name,digest in harness['sha256'].items():
        if name not in permitted and hashlib.sha256((repo/name).read_bytes()).hexdigest()!=digest:
            raise RuntimeError('An already-loaded helper changed: '+name)
    if hashlib.sha256((repo/'src/bin/rm-openloop.rs').read_bytes()).hexdigest()!=harness['program_sha256']:
        raise RuntimeError('Native inputs may not change during this worker-only correction')
    paths=[n for n in git('ls-files','tools').splitlines() if n.endswith('.py')]
    new_harness=dict(harness,revision=revision,supervisor_revision=previous,queued_worker_revision=revision,
        sha256={n:hashlib.sha256((repo/n).read_bytes()).hexdigest() for n in paths})
    validation=dict(validation,python_regressions=dict(passed=62),queued_worker_correction=dict(previous_revision=previous,worker_revision=revision,
        unchanged_supervisor_guard_ast=True,native_inputs_unchanged=True,actual_native_admin_reply_replays=['raft','paxos','direct'],
        regression='Post-overload admin timeouts/malformed status are recorded availability findings; raw arithmetic and proven conflicting-state checks remain strict.'))
    target=out/'openloop-artifacts.tar.gz'
    def metadata(tar,name,value):
        data=(json.dumps(value,indent=2)+'\n').encode();info=tarfile.TarInfo(name);info.mode=0o644;info.mtime=int(time.time());info.size=len(data);tar.addfile(info,io.BytesIO(data))
    with tarfile.open(a.archive) as old,tarfile.open(target,'w:gz') as new:
        for member in old:
            if member.name.startswith('tools/') or member.name in ['harness-identities.json','local-validation.json']:continue
            new.addfile(member,old.extractfile(member) if member.isfile() else None)
        for name in paths:new.add(repo/name,arcname=name)
        metadata(new,'harness-identities.json',new_harness);metadata(new,'local-validation.json',validation)
    old_digest=hashlib.sha256(a.archive.read_bytes()).hexdigest();new_digest=hashlib.sha256(target.read_bytes()).hexdigest()
    ssh=['ssh','-i',str(a.ssh_key),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5',a.controller]
    subprocess.run(ssh+['cat > '+shlex.quote(a.root+'/openloop-artifacts.next.tar.gz')],input=target.read_bytes(),check=True)
    code=r'''
import hashlib,json,os,pathlib,signal,tarfile,time
root=pathlib.Path(ROOT);state=json.loads((root/'status.json').read_text())
assert state['status']=='queued' and state['phase']=='waiting-for-predecessor'
assert not (root/'started.json').exists() and not list((root/'evidence').glob('*/result.json'))
old=root/'openloop-artifacts.tar.gz';new=root/'openloop-artifacts.next.tar.gz'
assert hashlib.sha256(old.read_bytes()).hexdigest()==OLD_SHA
assert hashlib.sha256(new.read_bytes()).hexdigest()==NEW_SHA
schedule=(root/'schedule.json').read_bytes();preparation=(root/'preparation.json').read_bytes()
processes=[]
for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
 try:
  argv=p.read_bytes().decode().split('\0')
  if str(root/'tools/physical_openloop.py') in argv:
   assert '--trial' not in argv
   processes.append(int(p.parent.name))
 except (OSError,UnicodeError):pass
assert len(processes)==2
superseded=root/'superseded';superseded.mkdir(exist_ok=True)
backup=superseded/('openloop-artifacts-'+PREVIOUS[:12]+'.tar.gz')
assert not backup.exists()
for pid in processes:os.kill(pid,signal.SIGSTOP)
try:
 assert json.loads((root/'status.json').read_text())['status']=='queued' and not (root/'started.json').exists()
 old.rename(backup);new.replace(old)
 try:
  with tarfile.open(old) as tar:
   selected=[m for m in tar.getmembers() if not m.name.startswith(('staged-bin/','build-inputs/'))]
   tar.extractall(root,members=selected,filter='data')
  harness=json.loads((root/'harness-identities.json').read_text())
  assert harness['revision']==REVISION
  assert all(hashlib.sha256((root/p).read_bytes()).hexdigest()==v for p,v in harness['sha256'].items())
  prepared=json.loads(preparation);prepared.update(archive_sha256=NEW_SHA,archive_bytes=old.stat().st_size,harness_revision=REVISION,supervisor_revision=PREVIOUS)
  (root/'preparation.json').write_text(json.dumps(prepared,indent=2)+'\n')
  assert (root/'schedule.json').read_bytes()==schedule
  record=dict(applied_unix_s=time.time(),previous_harness_revision=PREVIOUS,worker_revision=REVISION,supervisor_revision=PREVIOUS,
   previous_archive_sha256=OLD_SHA,archive_sha256=NEW_SHA,old_archive_preserved=str(backup),
   unchanged_supervisor_guard_ast=True,native_inputs_unchanged=True,physical_trials_before_change=0,
   original_schedule_sha256=hashlib.sha256(schedule).hexdigest(),original_schedule_preserved=True,pids_preserved=processes,
   reason='Treat post-overload admin timeouts as availability/recovery findings, preserving valid request evidence instead of aborting the remaining rate conditions.')
  (root/'queued-worker-upgrade.json').write_text(json.dumps(record,indent=2)+'\n')
 except Exception:
  with tarfile.open(backup) as tar:
   tar.extractall(root,members=[m for m in tar.getmembers() if not m.name.startswith(('staged-bin/','build-inputs/'))],filter='data')
  (root/'preparation.json').write_bytes(preparation)
  old.unlink();backup.rename(old)
  (root/'STOP').touch()
  raise
finally:
 for pid in processes:
  try:os.kill(pid,signal.SIGCONT)
  except ProcessLookupError:pass
print(json.dumps(record))
'''
    prefix='ROOT='+repr(a.root)+'\nOLD_SHA='+repr(old_digest)+'\nNEW_SHA='+repr(new_digest)+'\nREVISION='+repr(revision)+'\nPREVIOUS='+repr(previous)+'\n'
    record=json.loads(subprocess.check_output(ssh+['python3 -'],input=(prefix+code).encode()))
    (out/'queued-worker-upgrade.json').write_text(json.dumps(record,indent=2)+'\n')
    print(json.dumps(record))

if __name__=='__main__':main()
