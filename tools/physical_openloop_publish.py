#!/usr/bin/env python3
"""Publish queued/running/final overload checkpoints from an isolated clone.

Installed in a stable local state directory and invoked by cron. GitHub and SSH
use the user's existing authentication; no keys/tokens are copied to lab hosts.
"""
import argparse
from datetime import datetime,timezone
import fcntl
import hashlib
import io
import json
from pathlib import Path
import shlex
import shutil
import subprocess
import tarfile
import time
from zoneinfo import ZoneInfo

FINAL={'completed','completed-with-findings','aborted','cancelled'}
DOC='docs/physical-audit-2026-11-04/openloop'
REMOTE=r'''
import json,pathlib,sys,tarfile,time
root=pathlib.Path(ROOT)
state=json.loads((root/'status.json').read_text())
include=['status.json','schedule.json','started.json','preparation.json','source-identities.json','harness-identities.json',
 'scheduler-proof.json','STAGING_COMPLETE.json','guard-heartbeat.json','guard-result.json','supervisor-error.json','local-validation.json','clock-before.json','clock-final.json','protocol-identities.json','preparation.log','queued-worker-upgrade.json','queued-report-upgrade.json',
 'evidence/manifest.json','evidence/results.json','report/summary.json','report/report.md','report/conditions.csv','report/storage-audit.json','calibration/qualification.json',
 'owner-preflight.json','owner-preflight','owner-local-validation.json','history-preflight.json','history-local-validation.json','history-preflight/storage-audit.json','report-upgrade']
for case in (root/'evidence').glob('*'):
 if case.is_dir() and (case/'analysis.json').exists():
  for name in ['result.json','analysis.json','check.txt','capacity-stop.json','commands.json','nodes-after.json','service-targets.json']:
   if (case/name).exists():include.append(str((case/name).relative_to(root)))
for case in (root/'history-preflight').glob('*'):
 if case.is_dir():
  for name in ['result.json','check.txt','command.json','nodes-before.json','restart-before.json','restart-after.json',
               'killed-processes.json','client/history-check.json','client/negative-control.json','client/summary.json']:
   if (case/name).exists():include.append(str((case/name).relative_to(root)))
with tarfile.open(fileobj=sys.stdout.buffer,mode='w|gz') as tar:
 for name in include:
  if (root/name).exists():tar.add(root/name,arcname=name)
'''
RAW=r'''
import pathlib,sys,tarfile
root=pathlib.Path(ROOT)
with tarfile.open(fileobj=sys.stdout.buffer,mode='w|gz') as tar:
 for name in ['status.json','schedule.json','started.json','STAGING_COMPLETE.json','source-identities.json','protocol-identities.json','harness-identities.json','preparation.json','openloop-artifacts.tar.gz','queued-worker-upgrade.json','queued-report-upgrade.json','report-upgrade','owner-preflight.json','owner-preflight','owner-local-validation.json','history-preflight.json','history-preflight/manifest.json','history-preflight/storage-audit.json','report']:
  if (root/name).exists():tar.add(root/name,arcname=name)
 for case in sorted((root/'evidence').iterdir()):
  if not case.is_dir():continue
  for file in sorted(case.rglob('*')):
   if not file.is_file():continue
   relative=file.relative_to(case)
   # Retained WALs and node event logs stay on the controller, explicitly outside this release.
   if len(relative.parts)>1 and relative.parts[0] in ['node1','node2','node3']:continue
   if file.suffix in ['.json','.jsonl','.csv','.txt','.log']:tar.add(file,arcname=str(file.relative_to(root)))
 for case in (root/'history-preflight').glob('*'):
  if not case.is_dir():continue
  for file in case.rglob('*'):
   if file.is_file() and file.relative_to(case).parts[0] not in ['node1','node2','node3'] and file.suffix in ['.json','.jsonl','.txt','.log']:
    tar.add(file,arcname=str(file.relative_to(root)))
'''


def run(args,**kwargs):return subprocess.run(args,check=True,text=True,capture_output=True,**kwargs).stdout.strip()


def ssh(config):return ['ssh','-i',config['ssh_key'],'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=8',config['host']]


def capture(config,out):
    code=REMOTE.replace('ROOT',repr(config['root']))
    proc=subprocess.run(ssh(config)+['python3 -'],input=code.encode(),stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=90,check=True)
    out.mkdir(parents=True,exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(proc.stdout),mode='r:gz') as tar:tar.extractall(out,filter='data')
    return json.loads((out/'status.json').read_text())


def readme(out,state,config,release=None):
    schedule=json.loads((out/'schedule.json').read_text())
    if schedule.get('profile')=='sustained':
        return sustained_readme(out,state,config,release)
    summary=json.loads((out/'report/summary.json').read_text()) if (out/'report/summary.json').exists() else {}
    rows=summary.get('results',[]);at=datetime.now(timezone.utc).astimezone(ZoneInfo('Africa/Cairo')).isoformat()
    text='# Independently paced six-PC overload tests\n\n'
    text+=f"**Status: {state['status']}**, captured **{at}**. Recorded trial results: **{len(rows)}/{schedule['planned_trials']}**.\n\n"
    if state['status']=='queued':text+='This sweep is installed and queued behind the existing eight-hour campaign. It starts only after the preceding workloads, native storage audit and analysis have stopped. The physical rate trials have not run yet.\n\n'
    else:text+=f"Current phase: `{state.get('phase')}`. See [native controller state](status.json) and [per-trial report](report/report.md).\n\n"
    text+='The plan covers **1,000, 2,000, 5,000, 10,000 and 20,000 aggregate RPC starts per second**, across **Raft, Paxos and Direct**, with **three repetitions** per condition: **45 fresh-cluster trials**. Each uses a **15s/100-rps baseline**, **20s target pulse**, **120s/100-rps recovery probes**, and **70s final drain**. This tests short independently paced overload pulses, not sustained multi-hour 10k/20k capacity.\n\n'
    text+='A slow response never delays the next scheduled arrival. The three generators split one strided schedule exactly. Every planned arrival is accounted for as dispatched, late-generator miss or in-flight-cap miss. Actual application RPC starts are measured from raw timestamps. Middleware multicast and retries produce additional wire traffic; these rates do not imply server acceptance. Every physical condition is independently checked for >=99% of target arrivals starting within its target window. A synthetic slow-response calibration on the physical generators must first sustain the highest rate.\n\n'
    text+='Recorded metrics include actual starts, successful completions, native request timeouts, generator misses, retries, p50/p95/p99 and scheduled-to-response delay, server queue/log backlog, process memory, internal rejected-command events and post-load recovery. **The protocol exposes no explicit overload-rejection response**; server rejection counts are **unobservable**, rather than reported as zero or inferred from internal rejected commands. Successful-response percentiles are conditional on success; failed/timed-out requests remain explicit.\n\n'
    text+='Recovery requires three consecutive 5s windows with >=99% low-rate probes completing by window end, p95 <= max(2x baseline p95,20ms), no outstanding target RPCs, and sampled server queues/log gaps back within baseline bounds. Missing samples cannot establish recovery. A client timeout alone is not server recovery. An unrecovered case is reported as not recovered within 120 seconds. Final convergence and stopped-store replay are recorded separately.\n\n'
    if (out/'queued-worker-upgrade.json').exists():text+='A [recorded worker correction](queued-worker-upgrade.json) was applied while queued, before any physical rate trial. Original supervisor/guard behavior and the preceding eight-hour schedule are preserved. Post-overload admin timeouts remain recorded availability findings.\n\n'
    text+='The new suite has its own exact-root guard, a five-hour maximum workload budget and scoped cleanup. It preserves all performance findings, generator-limited cases and controlled capacity stops. Demonstrated conflicting replica state, invalid accounting, unreachable hosts or failed cleanup stop the sweep. Protocol binaries and existing request deadlines are unchanged. The preceding eight-hour schedule is not restarted or extended.\n\n'
    text+=f"Controller: `{config['host']}`. Root: `{config['root']}`. GitHub checkpoints are published from a separate clone using existing local authentication; no lab password or GitHub token is copied to the lab. Source/binary hashes, the complete plan and launch proof are retained in [schedule](schedule.json), [preparation](preparation.json), [frozen source and generator hashes](harness-identities.json) and [scheduler proof](scheduler-proof.json).\n\n"
    if release:
        text+=f"[Download raw request evidence]({release['url']}). The release contains original client CSVs/timelines, trial metadata and staged source/build artifacts in a SHA-256-verified archive. Follow archive-manifest.json to concatenate parts in order when multipart. Node WALs/events remain on the controller and are outside this downloadable archive.\n\n"
    else:text+='Raw client traces and stopped WALs are retained on the controller. Downloadable raw request evidence is published after finalization; an active run is not a completed overload result.\n\n'
    if (out/'local-validation.json').exists():text+='[Pre-deployment validation](local-validation.json) records the native 1k→20k slow-response scheduler check, explicit generator-cap accounting and local protocol compatibility smoke. These checks are separate from physical server-capacity results.\n'
    (out/'README.md').write_text(text)


def sha256(path):
    digest=hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda:stream.read(1024*1024),b''):digest.update(block)
    return digest.hexdigest()


def archive_assets(archive,state_dir,limit=512*1024**2):
    """Split a finished archive without changing it; retries retain exact bytes."""
    if limit<=0:raise ValueError('Asset size limit must be positive')
    paths=[]
    if archive.stat().st_size<=limit:paths=[archive]
    else:
        if shutil.disk_usage(state_dir).free<archive.stat().st_size+512*1024**2:
            raise RuntimeError('Insufficient publisher disk headroom for archive parts; finished archive and lab originals preserved')
        with archive.open('rb') as stream:
            index=0
            while True:
                block=stream.read(limit)
                if not block:break
                index+=1;path=state_dir/(archive.name+f'.part{index:03d}')
                expected=hashlib.sha256(block).hexdigest()
                if path.exists():
                    if sha256(path)!=expected:raise RuntimeError('Retained archive part has different bytes')
                else:
                    temporary=path.with_suffix(path.suffix+'.tmp')
                    temporary.write_bytes(block);temporary.replace(path)
                paths.append(path)
    manifest=dict(archive=archive.name,archive_sha256=sha256(archive),bytes=archive.stat().st_size,
        parts=[dict(name=p.name,bytes=p.stat().st_size,sha256=sha256(p)) for p in paths],
        reconstruction='If multipart, concatenate the listed parts in manifest order into the archive, verify its SHA-256, then extract with tar -xzf.')
    manifest_path=state_dir/'archive-manifest.json';manifest_path.write_text(json.dumps(manifest,indent=2)+'\n')
    checksum=state_dir/'raw-requests.sha256'
    checksum.write_text(manifest['archive_sha256']+'  '+archive.name+'\n')
    return paths+[manifest_path,checksum],manifest


def publish_assets(config,state_dir,paths,manifest):
    tag=config.get('release_tag','physical-evidence-20261104-openloop01');repo=config['repo']
    query=['gh','api',f'repos/{repo}/releases/tags/{tag}']
    p=subprocess.run(query,capture_output=True,text=True)
    if p.returncode:
        notes=state_dir/'release-notes.md'
        notes.write_text('Original request CSVs/timelines and trial metadata for the independently paced physical campaign.\n\n'
            'Use archive-manifest.json for ordered parts, reconstruction and SHA-256 verification. Archive SHA-256: `'+manifest['archive_sha256']+'`. '
            'Node WALs and node events remain on the controller and are excluded. See the branch report for actual completed coverage and findings.\n')
        run(['gh','release','create',tag,'--repo',repo,'--target',config['branch'],'--title','Physical request evidence — 4 November 2026','--notes-file',str(notes),'--prerelease'])
    release=json.loads(run(query));existing={asset['name']:asset for asset in release['assets']}
    for path in paths:
        asset=existing.get(path.name)
        if asset and asset['size']!=path.stat().st_size:raise RuntimeError('Existing immutable evidence asset has a different size')
        if not asset:run(['gh','release','upload',tag,str(path),'--repo',repo])
    release=json.loads(run(query));existing={asset['name']:asset for asset in release['assets']}
    for path in paths:
        asset=existing[path.name];expected=sha256(path)
        if asset['size']!=path.stat().st_size:raise RuntimeError('GitHub evidence asset size differs')
        if asset.get('digest'):
            if asset['digest']!='sha256:'+expected:raise RuntimeError('GitHub evidence asset digest differs: '+path.name)
        else:
            verify=state_dir/'download-verification';verify.mkdir(exist_ok=True)
            run(['gh','release','download',tag,'--repo',repo,'--pattern',path.name,'--dir',str(verify),'--clobber'])
            if sha256(verify/path.name)!=expected:raise RuntimeError('Downloaded evidence asset digest differs: '+path.name)
    return dict(url=release['html_url'],tag=tag,archive_sha256=manifest['archive_sha256'],bytes=manifest['bytes'],
        parts=manifest['parts'],all_assets_verified=True,verified=True)


def capture_raw(config,temporary):
    """Bound export time and disk use without depending on the next cron tick."""
    if shutil.disk_usage(temporary.parent).free<1024**3:
        raise RuntimeError('Insufficient publisher disk headroom; lab originals preserved')
    log=temporary.parent/'raw-export.log'
    with temporary.open('wb') as output,log.open('wb') as errors:
        proc=subprocess.Popen(ssh(config)+['python3 -'],stdin=subprocess.PIPE,stdout=output,stderr=errors)
        try:
            proc.stdin.write(RAW.replace('ROOT',repr(config['root'])).encode());proc.stdin.close()
            deadline=time.monotonic()+1800
            while True:
                if shutil.disk_usage(temporary.parent).free<512*1024**2:
                    raise RuntimeError('Publisher disk safety floor reached; partial export and lab originals preserved')
                if time.monotonic()>deadline:raise RuntimeError('Raw export exceeded 30-minute bound')
                try:
                    code=proc.wait(timeout=1);break
                except subprocess.TimeoutExpired:pass
            if code:raise RuntimeError('Raw export failed; inspect '+str(log))
        finally:
            if proc.poll() is None:proc.kill();proc.wait(timeout=10)
            if proc.stdin and not proc.stdin.closed:proc.stdin.close()


def export_raw(config,state_dir):
    archive=state_dir/'raw-requests.tar.gz'
    if not archive.exists():
        temporary=archive.with_suffix('.part')
        capture_raw(config,temporary)
        temporary.replace(archive)
    paths,manifest=archive_assets(archive,state_dir)
    scope=state_dir/'evidence-scope.json'
    scope.write_text(json.dumps(dict(root=config['root'],archive_sha256=manifest['archive_sha256'],bytes=manifest['bytes'],
        includes='Original client requests/timelines, trial metadata, source/binary identities and staged build artifacts',
        excludes='Node WALs and node events remain on the lab controller; this is not a full storage download.'),indent=2)+'\n')
    return publish_assets(config,state_dir,paths+[scope],manifest)


def quiescent(config):
    code='''import pathlib,json
script=SCRIPT
active=[]
for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
 try:
  if script.encode() in p.read_bytes().split(bytes([0])):active.append(int(p.parent.name))
 except OSError:pass
print(json.dumps(not active))
'''.replace('SCRIPT',repr(config['root']+'/tools/physical_openloop.py'))
    return json.loads(run(ssh(config)+['python3 -c '+shlex.quote(code)]))


def retire(state_dir):
    record=state_dir/'scheduler.json'
    if not record.exists():return
    line=json.loads(record.read_text())['cron_line']
    current=run(['crontab','-l']);kept=[s for s in current.splitlines() if s!=line]
    subprocess.run(['crontab','-'],input='\n'.join(kept)+'\n',text=True,check=True)


def finalized_marker(config,record):
    if not record.get('terminal_published') or not (record.get('release') or {}).get('verified'):
        raise RuntimeError('Cannot release the successor before verified final publication')
    value=json.dumps(record,indent=2)+'\n'
    code='from pathlib import Path; p=Path('+repr(config['root'])+')/"PUBLISH_FINALIZED.json"; t=p.with_suffix(".tmp"); t.write_text('+repr(value)+'); t.replace(p)'
    run(ssh(config)+['python3 -c '+shlex.quote(code)])


def sustained_readme(out,state,config,release):
    schedule=json.loads((out/'schedule.json').read_text())
    text='# Sustained independently paced six-PC campaign\n\n'
    text+=f"Status: **{state['status']}**, phase {state.get('phase')}, completed **{state.get('completed',0)}/{schedule['planned_trials']}**. Captured {datetime.now(timezone.utc).isoformat()}.\n\n"
    text+='The plan is three methods × two rates × three repetitions: **18 fresh clusters**. Each 1k-RPC/s condition lasts **30 minutes**; each 10k-RPC/s overload condition lasts **5 minutes**. Each includes a 15s/100-rps baseline, 180s/100-rps recovery period and 70s drain. The nine-hour workload budget is a maximum, not a completed endurance claim.\n\n'
    text+='It waits for the preceding sweep, final storage audit and verified GitHub evidence publication. Protocol binaries and native request deadlines are preserved; the generator cap is 250,000 outstanding RPCs per client PC. Every planned arrival is accounted for. Actual RPC starts differ from completions and server acceptance; explicit rejection is unobservable.\n\n'
    text+='Before sustained load it runs owner process-crash/storage-error checks on all six PCs, then 36 client histories against the three physical cloud servers, including full-cluster WAL restart. Those semantic trials have their own recorded preflight results and stopped-store audit; they are not counted as rate trials.\n\n'
    if (out/'queued-report-upgrade.json').exists():
        text+='A [recorded report-only optimization](queued-report-upgrade.json) was applied while queued. It assigns arrivals to time bins in one pass, preserving every measured field and the original frozen source; no protocol, load schedule, request deadline, service target or supervisor behavior changes.\n\n'
    text+='Predefined RPC targets: at least 99.9% eventual successful target arrivals, at most 0.1% timeouts, conditional successful-response p99 at most 1s, and recovery confirmed within 120s. Generator qualification, full accounting, convergence, resource-plan fulfillment, queue growth and memory are reported separately. Missed targets remain findings; an active or stopped case is never presented as sustained-capacity proof.\n\n'
    text+='See [per-trial measurements](report/report.md), [controller state](status.json), [immutable schedule](schedule.json) and [plan](evidence/manifest.json). Retained-history storage replay runs after load. Safety or invalid evidence stops the suite; performance findings continue as failed conditions.\n\n'
    if release:text+=f"[Download verified raw request evidence]({release['url']}). Reconstruct multipart archives in archive-manifest.json order and verify the complete SHA-256. Node WALs/events remain on the controller.\n\n"
    text+=f"Controller: {config['host']}. Dedicated root: {config['root']}. These tests do not establish physical power-cut safety, external actuator fencing or general service linearizability.\n"
    (out/'README.md').write_text(text)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--state',type=Path,required=True);p.add_argument('--force',action='store_true');p.add_argument('--capture-only',action='store_true')
    a=p.parse_args();state_dir=a.state.resolve();config=json.loads((state_dir/'config.json').read_text())
    lock=(state_dir/'publisher.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    last_path=state_dir/'last-publication.json';last=json.loads(last_path.read_text()) if last_path.exists() else {}
    if last.get('terminal_published'):
        finalized_marker(config,last)
        retire(state_dir);return
    code='import pathlib,json; print((pathlib.Path('+repr(config['root'])+')/"status.json").read_text())'
    state=json.loads(run(ssh(config)+['python3 -c '+shlex.quote(code)]))
    if state['status'] in FINAL and not quiescent(config):return
    changed=state['status']!=last.get('campaign_status')
    if not a.force and not changed and time.time()-last.get('published_unix_s',0)<3600:return
    clone=state_dir/'checkout'
    run(['git','-C',str(clone),'fetch','origin',config['branch']])
    run(['git','-C',str(clone),'merge','--ff-only','origin/'+config['branch']])
    doc=config.get('doc_path',DOC);out=clone/doc;state=capture(config,out)
    if a.capture_only:
        print(json.dumps(dict(status=state['status'],directory=str(out))));return
    release=None
    if state['status'] in FINAL:
        release=export_raw(config,state_dir)
        (out/'raw-evidence-release.json').write_text(json.dumps(release,indent=2)+'\n')
    readme(out,state,config,release)
    run(['git','-C',str(clone),'add',doc])
    if run(['git','-C',str(clone),'diff','--cached','--name-only']):
        run(['git','-C',str(clone),'commit','-m',f"Publish physical overload checkpoint: {state['status']}, {state.get('completed',0)} trials"])
        push=subprocess.run(['git','-C',str(clone),'push','origin',config['branch']],capture_output=True,text=True)
        if push.returncode:
            run(['git','-C',str(clone),'fetch','origin',config['branch']])
            run(['git','-C',str(clone),'rebase','origin/'+config['branch']])
            run(['git','-C',str(clone),'push','origin',config['branch']])
    commit=run(['git','-C',str(clone),'rev-parse','HEAD'])
    remote=run(['git','-C',str(clone),'ls-remote','origin','refs/heads/'+config['branch']]).split()[0]
    if remote!=commit:raise RuntimeError('GitHub branch does not match the published checkpoint')
    record=dict(published_unix_s=time.time(),commit=commit,campaign_status=state['status'],completed=state.get('completed',0),terminal_published=state['status'] in FINAL,release=release)
    last_path.write_text(json.dumps(record,indent=2)+'\n')
    if record['terminal_published']:
        finalized_marker(config,record)
        retire(state_dir)
    print(json.dumps(record))

if __name__=='__main__':main()
