#!/usr/bin/env python3
"""Queue a fixed-arrival-rate physical sweep after the existing campaign is idle.

Only this dedicated root's processes are managed. Frozen protocol binaries are
unchanged. Request timeouts/overload findings remain results; invalid accounting
or demonstrated conflicting replica state stops the sweep.
"""
import argparse
from collections import Counter
import concurrent.futures
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

from physical_campaign import Campaign,CLOUD,CLIENTS,complete_check,trace_command
from physical_24h import cleanup,hosts_probe,save,ssh
from physical_openloop_report import analyse,client,report

HOSTS=CLOUD+CLIENTS
TERMINAL={'completed','completed-with-findings','aborted','cancelled'}


def staging_ready(root):
    marker=root/'STAGING_COMPLETE.json'
    if not marker.exists():return False
    ready=json.loads(marker.read_text())
    proof_path=root/'scheduler-proof.json';proof=json.loads(proof_path.read_text())
    if ready.get('scheduler_proof_sha256')!=hashlib.sha256(proof_path.read_bytes()).hexdigest():
        raise RuntimeError('Staging completion does not identify the scheduler proof')
    if proof['status']['schedule']['controller_pid']!=os.getpid():
        raise RuntimeError('Staging proof identifies a different supervisor')
    return True


def launch_limits(prior_deadline,queued,hours,fresh_window=False):
    anchor=queued if fresh_window else prior_deadline
    return dict(latest_start_unix_s=anchor+7200,absolute_hard_deadline_unix_s=anchor+(hours+2)*3600,
                window_anchor='new-campaign-queue-time' if fresh_window else 'predecessor-deadline')


def matrix(repeats=3,profile='pulses'):
    plan=[]
    for rep in range(1,repeats+1):
        engines=['raft','paxos','direct'];engines=engines[rep%3:]+engines[:rep%3]
        for rate in ([1000,10000] if profile=='sustained' else [1000,2000,5000,10000,20000]):
            for engine in engines:
                plan.append(dict(id=f'{len(plan)+1:04d}-{engine}-{rate}rps-r{rep}',engine=engine,target_rps=rate,
                    repetition=rep,seed=51000+rep,scenario='openloop-overload-recovery',policy='metric',
                    workers=2,seed_resources=3000,resource_clients=1000,
                    baseline_ms=15000,load_ms=20000,recovery_ms=120000,drain_ms=70000,
                    node_flags=['--snapshot-every','2000'],config_flags=['--lease-ms','500','--retain-ms','900000']))
                if profile=='sustained':
                    plan[-1].update(scenario='sustained-openloop-recovery',load_ms=1_800_000 if rate==1000 else 300_000,
                        recovery_ms=180000,max_inflight=250000,
                        service_targets=dict(p99_ms=1000,maximum_timeout_fraction=.001,recovery_confirmed_s=120))
    return plan


def generator_bound(trial):
    return max(400,sum(trial[k] for k in ['baseline_ms','load_ms','recovery_ms','drain_ms'])/1000+120)


def trial_bound(trial):
    return max(900,generator_bound(trial)+450)


def service_target_check(trial,analysis):
    targets=trial.get('service_targets')
    if not targets:return None
    target=analysis['stages'][1];planned=target['planned']
    latency=target.get('response_latency_ms',{}).get('p99')
    recovery=(analysis.get('recovery') or {}).get('recovery') or {}
    recovered=recovery.get('confirmed_after_s')
    fraction=target['timeouts']/planned if planned else None
    success=target['successful_eventually']/planned if planned else None
    checks=dict(qualified_input=bool(target['pacing_qualified']),
        successful_fraction=success is not None and success>=1-targets['maximum_timeout_fraction'],
        timeout_fraction=fraction is not None and fraction<=targets['maximum_timeout_fraction'],
        p99_ms=latency is not None and latency<=targets['p99_ms'],
        recovery=recovered is not None and recovered<=targets['recovery_confirmed_s'])
    return dict(passed=all(checks.values()),checks=checks,targets=targets,
        observed=dict(successful_fraction=success,timeout_fraction=fraction,p99_ms=latency,recovery_confirmed_s=recovered),
        scope='RPC availability and latency. Successful-response p99 is conditional; misses/timeouts are independently counted. Resource-plan fulfillment is reported separately.')


def same_index_conflict(check):
    outcomes=re.search(r'recorded differently (\d+)',check)
    if outcomes and int(outcomes[1])>0:return True
    hashes=re.findall(r'node (\d+) applied (\d+) hash (\w+)',check)
    by_index={}
    for node,index,digest in hashes:
        by_index.setdefault(index,set()).add(digest)
    return any(len(values)>1 for values in by_index.values())


def controller_alive(pid,root):
    try:
        args=Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
        return str(root/'tools/physical_openloop.py').encode() in args and str(root).encode() in args
    except OSError:return False


def start_guard(root):
    with (root/'guard.log').open('a') as log:
        return subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--root',str(root),'--guard',
            '--controller-pid',str(os.getpid())],stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)


def guard(args):
    root=args.root;misses=0
    while True:
        state=json.loads((root/'status.json').read_text())
        schedule=json.loads((root/'schedule.json').read_text())
        if state['status'] in TERMINAL or state.get('phase')=='finalizing':
            save(root/'guard-result.json',dict(reason='supervisor-finished',time=time.time(),cleanup=cleanup(root)));return
        reason=None
        if not controller_alive(args.controller_pid,root):reason='supervisor-exit'
        if (root/'STOP').exists():reason='operator-stop'
        if time.time()>=schedule['absolute_hard_deadline_unix_s']:reason='absolute-deadline'
        if (root/'started.json').exists():
            started=json.loads((root/'started.json').read_text())
            if time.time()>=started['deadline_unix_s']:reason='workload-deadline'
        # Queued work owns no native load. Do not add probes during the existing soak.
        if state.get('phase') in ['waiting-for-predecessor','preparing'] and not reason:
            save(root/'guard-heartbeat.json',dict(time=time.time(),phase='queued',controller_alive=True))
            time.sleep(20);continue
        samples=hosts_probe(root)
        with (root/'guard-samples.jsonl').open('a') as f:f.write(json.dumps(dict(time=time.time(),hosts=samples))+'\n')
        misses=0 if all(h['reachable'] for h in samples) else misses+1
        if misses>=3:reason='three-consecutive-host-probe-failures'
        low=any(h['reachable'] and (h['available_kb']<1536*1024 or h['disk_free_bytes']<30*1024**3) for h in samples)
        if low and state.get('phase')=='trial':
            marker=root/'TRIAL_STOP.json'
            if not marker.exists():save(marker,dict(reason='capacity-floor',time=time.time(),trial=state.get('current',{}).get('id'),hosts=samples))
            elif time.time()-marker.stat().st_mtime>20:cleanup(root)
        elif low and state.get('phase') not in ['finalizing','collection']:reason='capacity-floor-between-trials'
        if state.get('phase')=='trial' and time.time()>state.get('worker_deadline_unix_s',float('inf'))+30:
            reason='worker-exceeded-deadline'
        if reason:
            save(root/'GUARD_STOP.json',dict(reason=reason,time=time.time()))
            clean=cleanup(root)
            # Give the supervisor time to collect evidence and finalize.
            for _ in range(6):
                if json.loads((root/'status.json').read_text()).get('phase')=='finalizing':break
                time.sleep(5)
            else:
                if controller_alive(args.controller_pid,root):os.kill(args.controller_pid,signal.SIGTERM)
                save(root/'status.json',dict(state,status='cancelled' if reason=='operator-stop' else 'aborted',reason=reason,cleanup=clean))
                report(root)
            save(root/'guard-result.json',dict(reason=reason,time=time.time(),cleanup=clean));return
        save(root/'guard-heartbeat.json',dict(time=time.time(),phase=state.get('phase'),controller_alive=True))
        time.sleep(5)


def prior_ready(root):
    state=json.loads((root/'status.json').read_text())
    if state['status'] not in TERMINAL:return False
    # Native storage replay and independent postprocessing must also finish.
    for p in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            argv=p.read_bytes().decode().split('\0')
            if any(a in argv for a in [str(root/'tools/physical_24h.py'),str(root/'tools/physical_24h_analysis.py')]):return False
        except (OSError,UnicodeError):pass
    probes=hosts_probe(root)
    return all(h['reachable'] and not h['processes'] for h in probes)


def verify_capacity(root):
    samples=hosts_probe(root)
    if not all(h['reachable'] and not h['processes'] and h['available_kb']>=2*1024**2 and h['disk_free_bytes']>=30*1024**3 for h in samples):
        raise RuntimeError('Clean six-host capacity prerequisite did not pass')
    return samples


def predecessor_ready(root,require_publication=False):
    if not prior_ready(root):return False
    if not require_publication:return True
    marker=root/'PUBLISH_FINALIZED.json'
    if not marker.exists():return False
    try:
        record=json.loads(marker.read_text())
        return bool(record.get('terminal_published') and (record.get('release') or {}).get('verified'))
    except (OSError,ValueError):
        return False


def fetch(c,trial,path):
    def one(item):
        kind,index,host=item
        source=c.root/('client-data' if kind=='client' else 'node-data')/trial['id']/f'{kind}{index}'
        dest=path/f'{kind}{index}';dest.mkdir(exist_ok=True)
        result=subprocess.run(['rsync','-az','-e',shlex.join(c.ssh),f'{host}:{source}/',str(dest)+'/'],capture_output=True,text=True,timeout=180)
        return dict(kind=kind,index=index,host=host,returncode=result.returncode,error=result.stderr if result.returncode else None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        records=list(pool.map(one,[('client',i,h) for i,h in enumerate(CLIENTS,1)]+[('node',i,h) for i,h in enumerate(CLOUD,1)]))
    save(path/'collection.json',records)
    return all(r['returncode']==0 for r in records)


def command(c,trial,index,host,calibrate=False):
    out=c.root/'client-data'/trial['id']/f'client{index}'
    args=[c.binary(trial['engine'],'rm-openloop'),'--nodes',c.nodes,'--target-rps',str(trial['target_rps']),
        '--client-index',str(index-1),'--clients','3','--seed',str(trial['seed']*10+index),'--out',str(out),'--go-file',str(out/'go.json'),
        '--baseline-ms',str(trial['baseline_ms']),'--load-ms',str(trial['load_ms']),'--recovery-ms',str(trial['recovery_ms']),
        '--drain-ms',str(trial['drain_ms']),'--transports','16','--max-inflight',str(trial.get('max_inflight',150000)),'--max-lag-us','20000']
    if calibrate:args+=['--calibrate','--synthetic-latency-ms','1000']
    elif trial['engine']=='direct':args+=['--directory','--resource-clients',str(trial['resource_clients']),
        '--claims-listen',f'0.0.0.0:{c.args.port+index}','--claims-advertise',f'{host}:{c.args.port+index}']
    return trace_command(trial,out/"trace",f"client{index}")+args


def gate(c,trial,processes,logs,path,calibrate=False):
    deadline=time.monotonic()+90
    ready={}
    while len(ready)!=3:
        for index,host in enumerate(CLIENTS,1):
            if index in ready:continue
            remote=c.root/'client-data'/trial['id']/f'client{index}/ready.json'
            p=c.remote(host,'cat '+shlex.quote(str(remote)),check=False,timeout=15)
            if p.returncode==0:ready[index]=json.loads(p.stdout)
        if any(p.poll() is not None for p in processes):raise RuntimeError('Generator exited before start gate')
        if time.monotonic()>deadline:raise RuntimeError('Generator readiness timed out')
        time.sleep(.1)
    if trial['engine']=='direct' and not calibrate:
        while True:
            nodes=json.loads(c.ctl('json',check=False))
            if all(n and n['dir_settled'] and n['dir_rows']>=3*(trial['resource_clients']+256) for n in nodes):break
            if time.monotonic()>deadline:raise RuntimeError('Complete resource directory did not settle before start gate')
            time.sleep(.25)
    start_ms=int(time.time()*1000)+4000
    payload=json.dumps(dict(start_unix_ms=start_ms))+'\n'
    def go(item):
        index,host=item;file=c.root/'client-data'/trial['id']/f'client{index}/go.json'
        script='import pathlib; p=pathlib.Path('+repr(str(file))+'); t=p.with_suffix(".tmp"); t.write_text('+repr(payload)+'); t.replace(p)'
        c.remote(host,'python3 -c '+shlex.quote(script),timeout=15)
    c.parallel(go,enumerate(CLIENTS,1))
    save(path/'start-gate.json',dict(start_unix_ms=start_ms,ready=ready))
    return start_ms/1000


def final_convergence(c,path,engine,seconds=90):
    """A saturated admin endpoint is an availability finding, not bad CSV data."""
    deadline=time.monotonic()+seconds;last='';consistent=conflict=False
    while time.monotonic()<deadline:
        observation=dict(time=time.time())
        try:
            last=c.ctl('check',check=False);observation['check']=last
            conflict=same_index_conflict(last)
            if not conflict and complete_check(last,engine=='direct'):
                raw=c.ctl('json',check=False);observation['admin_response']=raw
                states=json.loads(raw);save(path/'nodes-after.json',states)
                consistent=isinstance(states,list) and len(states)==3 and all(isinstance(n,dict) and n.get('ready') is True and not n.get('silent',True) and set(n.get('eligible') or [])=={1,2,3} for n in states)
                if not consistent:observation['availability_error']='Incomplete or unready peer status response'
        except (subprocess.TimeoutExpired,json.JSONDecodeError) as error:
            observation['availability_error']=repr(error)
        with (path/'convergence-observations.jsonl').open('a') as f:f.write(json.dumps(observation)+'\n')
        if consistent or conflict:break
        time.sleep(2)
    (path/'check.txt').write_text(last or 'No complete admin convergence response within the observation window.\n')
    return consistent,conflict


def worker(args):
    trial=json.loads(args.trial.read_text());root=args.root;path=root/'evidence'/trial['id']
    env=SimpleNamespace(root=str(root),port=args.port,total=1,repeats=1)
    c=Campaign(env);processes=[];logs=[];result=dict(trial,status='running',started_unix_s=time.time())
    save(path/'trial.json',trial);save(path/'result.json',result)
    try:
        nodes=c.start(trial);save(path/'nodes-before.json',nodes)
        (path/'config.txt').write_text(c.ctl('config','--policy','metric','--effort','300',*trial['config_flags']))
        if trial['engine']!='direct':
            with (path/'seed.txt').open('w') as log:
                subprocess.run([c.binary(trial['engine'],'rm-load'),'--nodes',c.nodes,'seed','--resources','3000','--seed',str(trial['seed'])],stdout=log,stderr=subprocess.STDOUT,check=True,timeout=90)
        commands=[]
        for index,host in enumerate(CLIENTS,1):
            argv=command(c,trial,index,host);commands.append(dict(host=host,argv=argv))
            log=(path/f'client{index}.log').open('w');logs.append(log)
            processes.append(subprocess.Popen(c.ssh+[host,shlex.join(argv)],stdout=log,stderr=subprocess.STDOUT,start_new_session=True))
        save(path/'commands.json',commands)
        gate(c,trial,processes,logs,path)
        deadline=time.monotonic()+generator_bound(trial)
        while any(p.poll() is None for p in processes):
            if any((root/name).exists() for name in ['STOP','GUARD_STOP.json','TRIAL_STOP.json']):raise RuntimeError('Recorded supervisor/guard stop during load')
            if time.monotonic()>deadline:raise RuntimeError('Generators exceeded completion bound')
            time.sleep(.5)
        if any(p.returncode for p in processes):raise RuntimeError('Generator exited unsuccessfully; inspect native logs')
        consistent,conflict=final_convergence(c,path,trial['engine'])
        result.update(convergence_passed=consistent,proven_state_conflict=conflict,status='pending-analysis')
    except Exception as error:
        result.update(status='aborted-capacity' if (root/'TRIAL_STOP.json').exists() else 'invalid',error=repr(error))
    finally:
        if (root/'TRIAL_STOP.json').exists():save(path/'capacity-stop.json',json.loads((root/'TRIAL_STOP.json').read_text()))
        # All metrics are retained even for a capacity stop or failed convergence.
        for p in processes:
            if p.poll() is None:
                os.killpg(p.pid,signal.SIGTERM)
                try:p.wait(timeout=5)
                except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL)
        for log in logs:log.close()
        c.stop();clean=cleanup(root);result['cleanup_clean']=clean['clean']
        collected=fetch(c,trial,path);result['collection_complete']=collected
        result['finished_unix_s']=time.time();save(path/'result.json',result)
        partial=result['status']=='aborted-capacity'
        try:
            a=analyse(path,partial=partial);save(path/'analysis.json',a)
            service=service_target_check(trial,a)
            if service is not None:save(path/'service-targets.json',service)
            if result.get('proven_state_conflict') or a['resources'].get('max_accept_conflicts',0):result['status']='safety-finding'
            elif result['status']=='pending-analysis':
                if not a['full_arrival_accounting']:result['status']='invalid'
                elif not a['stages'][1]['pacing_qualified']:result['status']='generator-limited'
                else:
                    target=a['stages'][1]
                    findings=bool(target['timeouts'] or target['successful_within_stage']<.99*target['planned'] or
                        target['outcomes'].get('unexpected_response') or not a['recovery']['recovered'] or
                        not result.get('convergence_passed') or a['take_unacked'])
                    findings=findings or service is not None and not service['passed']
                    result['status']='performance-findings' if findings else 'passed'
            if not collected or not clean['clean']:result['status']='invalid'
        except Exception as error:result.update(status='invalid',analysis_error=repr(error))
        save(path/'result.json',result)
    return int(result['status'] in ['invalid','safety-finding'])


def calibrate(root,port):
    """All physical generators must first demonstrate the highest aggregate rate."""
    trial=dict(id='calibration-20000rps',engine='direct',target_rps=20000,seed=51000,
               baseline_ms=0,load_ms=15000,recovery_ms=0,drain_ms=2000)
    path=root/'calibration';path.mkdir(exist_ok=True)
    c=Campaign(SimpleNamespace(root=str(root),port=port));processes=[];logs=[]
    try:
        for i,host in enumerate(CLIENTS,1):
            argv=command(c,trial,i,host,calibrate=True)
            log=(path/f'client{i}.log').open('w');logs.append(log)
            processes.append(subprocess.Popen(c.ssh+[host,shlex.join(argv)],stdout=log,stderr=subprocess.STDOUT,start_new_session=True))
        gate(c,trial,processes,logs,path,calibrate=True)
        for p in processes:p.wait(timeout=45)
        if any(p.returncode for p in processes):raise RuntimeError('Physical generator calibration process failed')
        result=[]
        for i,host in enumerate(CLIENTS,1):
            dest=path/f'client{i}';dest.mkdir(exist_ok=True)
            source=root/'client-data'/trial['id']/f'client{i}'
            subprocess.run(['rsync','-az','-e',shlex.join(c.ssh),f'{host}:{source}/',str(dest)+'/'],check=True,timeout=60,capture_output=True)
            checked,rows=client(dest)
            target=[r for r in rows if r['stage']==1 and 0<=r['dispatch_us']<15_000_000]
            result.append(dict(client=i,full_accounting=not checked['issues'],issues=checked['issues'],actual_rpc_start_rps=len(target)/15,
                               generator_misses=checked['metrics']['generator_dropped'],expected=checked['expected_arrivals'],dispatched=len(target)))
        qualified=all(x['full_accounting'] and x['dispatched']>=.99*x['expected'] for x in result)
        save(path/'qualification.json',dict(qualified=qualified,target_aggregate_rps=20000,actual_aggregate_rpc_start_rps=sum(x['actual_rpc_start_rps'] for x in result),
             synthetic_latency_ms=1000,clients=result,note='Synthetic response delay validates pacing/accounting on physical client PCs, not server capacity. Every physical trial is independently qualified again.'))
        if not qualified:raise RuntimeError('Physical generators cannot sustain the requested highest rate; do not substitute a lower rate silently')
    finally:
        for p in processes:
            if p.poll() is None:os.killpg(p.pid,signal.SIGTERM)
        for log in logs:log.close()
        cleanup(root)


def supervise(args):
    root=args.root;lock=(root/'campaign.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if (root/'schedule.json').exists():raise RuntimeError('Existing immutable schedule; refusing silent restart')
    predecessor=args.after_root;prior=json.loads((predecessor/'schedule.json').read_text())
    profile=getattr(args,'profile','pulses');plan=matrix(args.repeats,profile);queued=time.time()
    prior_deadline=prior.get('deadline_unix_s',prior.get('absolute_hard_deadline_unix_s'))
    if prior_deadline is None:raise RuntimeError('Predecessor has no bounded deadline')
    hours=9 if profile=='sustained' else 5
    origin=getattr(args,'origin',None) or predecessor
    limits=launch_limits(prior_deadline,queued,hours,getattr(args,'fresh_window',False))
    schedule=dict(queued_unix_s=queued,predecessor=str(predecessor),protocol_origin=str(origin),profile=profile,**limits,
                  max_workload_hours=hours,wait_for_staging=getattr(args,'wait_for_staging',False),
                  controller_pid=os.getpid(),port=args.port,planned_trials=len(plan),repeats=args.repeats,
                  rate_targets=sorted({t['target_rps'] for t in plan}),arrival_semantics='aggregate unique application RPC starts across three physical client PCs')
    save(root/'schedule.json',schedule);save(root/'evidence/manifest.json',dict(kind='physical-openloop',plan=plan,cloud=CLOUD,clients=CLIENTS,schedule=schedule))
    save(root/'status.json',dict(status='queued',phase='waiting-for-predecessor',completed=0,schedule=schedule))
    guardian=start_guard(root);restarts=0
    def ensure_guard():
        nonlocal guardian,restarts
        if guardian.poll() is not None and not (root/'GUARD_STOP.json').exists():
            restarts+=1
            if restarts>3:raise RuntimeError('Independent guard repeatedly exits; stop instead of running unguarded')
            guardian=start_guard(root)
            with (root/'guard-restarts.jsonl').open('a') as f:f.write(json.dumps(dict(time=time.time(),pid=guardian.pid,restart=restarts))+'\n')
    report(root)
    outcome='completed';results=[];began=False
    try:
        while (getattr(args,'wait_for_staging',False) and not staging_ready(root)) or not predecessor_ready(predecessor,profile=='sustained'):
            ensure_guard()
            if (root/'STOP').exists():outcome='cancelled';return 1
            if (root/'GUARD_STOP.json').exists():raise RuntimeError('Guard stopped queued work')
            if time.time()>schedule['latest_start_unix_s']:raise RuntimeError('Predecessor did not become idle before the recorded latest start')
            time.sleep(20)
        prior_state=json.loads((predecessor/'status.json').read_text())
        if prior_state.get('storage_audit_returncode')!=0:raise RuntimeError('Predecessor storage audit has findings; investigate before new load')
        save(root/'status.json',dict(status='running',phase='preparing',completed=0,schedule=schedule))
        with (root/'preparation.log').open('w') as log:
            subprocess.run([sys.executable,str(root/'tools/physical_openloop_prepare.py'),'--root',str(root),'--origin',str(origin),'--port',str(args.port)],check=True,timeout=600,stdout=log,stderr=subprocess.STDOUT)
        samples=verify_capacity(root)
        started=time.time();deadline=min(started+hours*3600,schedule['absolute_hard_deadline_unix_s']);began=True
        save(root/'started.json',dict(started_unix_s=started,deadline_unix_s=deadline,predecessor_final_state=prior_state,capacity=samples))
        if profile=='sustained':
            save(root/'status.json',dict(status='running',phase='owner-recovery-preflight',completed=0,schedule=schedule))
            with (root/'owner-preflight.log').open('w') as log:
                subprocess.run([sys.executable,str(root/'tools/physical_owner_preflight.py'),'--root',str(root)],check=True,timeout=600,stdout=log,stderr=subprocess.STDOUT)
            save(root/'status.json',dict(status='running',phase='history-preflight',completed=0,schedule=schedule))
            with (root/'history-preflight.log').open('w') as log:
                subprocess.run([sys.executable,str(root/'tools/physical_history_preflight.py'),'--root',str(root),'--port',str(args.port)],check=True,timeout=3600,stdout=log,stderr=subprocess.STDOUT)
        save(root/'status.json',dict(status='running',phase='calibration',completed=0,schedule=schedule))
        subprocess.run([sys.executable,str(root/'tools/physical_clock_audit.py'),'--out',str(root/'clock-before.json')],check=True,timeout=120,capture_output=True)
        calibrate(root,args.port)
        c=Campaign(SimpleNamespace(root=str(root),port=args.port));c.preflight()
        for trial in plan:
            ensure_guard()
            if (root/'STOP').exists():outcome='cancelled';break
            if (root/'GUARD_STOP.json').exists():raise RuntimeError('Independent guard stop')
            if time.time()+trial_bound(trial)>deadline:raise RuntimeError('Remaining budget cannot admit a complete bounded trial')
            samples=verify_capacity(root)
            if (root/'TRIAL_STOP.json').exists():(root/'TRIAL_STOP.json').unlink()
            path=root/'evidence'/trial['id'];path.mkdir();save(path/'scheduled-trial.json',trial)
            timeout=min(deadline,time.time()+trial_bound(trial))
            save(root/'status.json',dict(status='running',phase='trial',completed=len(results),current=trial,worker_deadline_unix_s=timeout,schedule=schedule))
            print('Starting '+trial['id'],flush=True)
            with (path/'worker.log').open('w') as log:
                p=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--root',str(root),'--port',str(args.port),'--trial',str(path/'scheduled-trial.json')],stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
                stop_grace=None
                while p.poll() is None and time.time()<timeout:
                    ensure_guard()
                    if any((root/name).exists() for name in ['STOP','GUARD_STOP.json']):break
                    if (root/'TRIAL_STOP.json').exists():
                        if stop_grace is None:stop_grace=time.time()+240
                        if time.time()>stop_grace:break
                    time.sleep(1)
                if p.poll() is None:
                    os.killpg(p.pid,signal.SIGTERM)
                    try:p.wait(timeout=10)
                    except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL)
                    cleanup(root)
            rp=path/'result.json'
            result=json.loads(rp.read_text()) if rp.exists() else dict(trial,status='invalid',error='Worker ended without a result')
            if result['status'] in ['running','pending-analysis']:
                result.update(original_status=result['status'],status='invalid',error='Worker ended before final evidence collection/analysis')
            save(rp,result);results.append(result)
            save(root/'evidence/results.json',results)
            save(root/'status.json',dict(status='running',phase='collection',completed=len(results),last_result=result,schedule=schedule))
            report(root)
            if not cleanup(root)['clean']:raise RuntimeError('Exact-root cleanup failed')
            if result['status'] in ['invalid','safety-finding','running','pending-analysis']:raise RuntimeError('Stop on invalid accounting or demonstrated safety finding: '+trial['id'])
        if len(results)!=len(plan) and outcome=='completed':outcome='aborted'
        if outcome=='completed' and any(r['status']!='passed' for r in results):outcome='completed-with-findings'
    except Exception as error:
        outcome='aborted';save(root/'supervisor-error.json',dict(time=time.time(),error=repr(error)))
    finally:
        save(root/'status.json',dict(status='finalizing',phase='finalizing',outcome=outcome,completed=len(results),schedule=schedule))
        cleanup(root)
        audit_code=None
        if began and results:
            try:
                subprocess.run([sys.executable,str(root/'tools/physical_clock_audit.py'),'--out',str(root/'clock-final.json')],check=True,timeout=120,capture_output=True)
            except Exception as error:
                save(root/'clock-final-error.json',dict(error=repr(error)))
                if outcome=='completed':outcome='completed-with-findings'
            try:
                with (root/'storage-audit.log').open('w') as log:
                    p=subprocess.run([sys.executable,str(root/'tools/physical_storage_audit.py'),'--evidence',str(root/'evidence'),
                        '--direct-binary',str(root/'direct/target/release/rm-audit-log'),'--raft-binary',str(root/'raft/target/release/rm-audit-log'),
                        '--out',str(root/'report/storage-audit.json'),'--applied-prefix-on-gap'],stdout=log,stderr=subprocess.STDOUT,timeout=3600)
                audit_code=p.returncode
            except Exception as error:save(root/'storage-audit-error.json',dict(error=repr(error)));audit_code=1
            if audit_code and outcome=='completed':outcome='completed-with-findings'
        save(root/'status.json',dict(status=outcome,phase='finished',completed=len(results),schedule=schedule,finished_unix_s=time.time(),storage_audit_returncode=audit_code))
        report(root)
    return int(outcome!='completed')


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--after-root',type=Path)
    p.add_argument('--port',type=int,default=18201);p.add_argument('--repeats',type=int,default=3)
    p.add_argument('--profile',choices=['pulses','sustained'],default='pulses');p.add_argument('--origin',type=Path)
    p.add_argument('--wait-for-staging',action='store_true');p.add_argument('--fresh-window',action='store_true',help='Anchor this new campaign window at its queue time; never changes the predecessor schedule')
    p.add_argument('--trial',type=Path);p.add_argument('--guard',action='store_true');p.add_argument('--controller-pid',type=int)
    a=p.parse_args();a.root=a.root.resolve()
    if not a.root.name.startswith('rescuemesh-rs-campaign-') or not 1<=a.repeats<=5 or not 1024<=a.port<=65520:p.error('dedicated root, bounded repeats and valid port required')
    if not a.guard and not a.trial and a.after_root is None:p.error('--after-root is required for a new physical sweep')
    return guard(a) if a.guard else worker(a) if a.trial else supervise(a)

if __name__=='__main__':raise SystemExit(main())
