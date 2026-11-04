#!/usr/bin/env python3
"""Client histories against three physical cloud PCs before sustained load.

All API observations use one controller's monotonic recorder. These are semantic
trials, not a claim about independent multi-PC load-generator capacity.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

from check_client_history import check
from physical_24h import cleanup,save
from physical_campaign import Campaign,CLOUD
from physical_openloop import final_convergence


def validate(path,keys):
    events=[json.loads(line) for line in (path/'history.jsonl').read_text().splitlines()]
    result=check(events);result['input_sha256']=hashlib.sha256((path/'history.jsonl').read_bytes()).hexdigest()
    save(path/'history-check.json',result)
    native=json.loads((path/'summary.json').read_text())
    if result['status']!='passed' or not result['raw_inputs_verified'] or result['pending_operations'] or native['request_errors']:
        raise RuntimeError('client history is invalid, inconsistent, incomplete or unavailable')
    if result['successful_submits']<2*keys or result['successful_reads']<4*keys:
        raise RuntimeError('insufficient observed operation coverage')
    mutant=copy.deepcopy(events);calls={};acks={};changed=False
    for event in mutant:
        if event['type']=='invoke':calls[event['op_id']]=event
        elif event['type']=='ok':
            invocation=calls[event['op_id']];key=invocation['key']
            if invocation['kind']=='submit':acks[key]=event['time_ns']
            elif key in acks and invocation['time_ns']>acks[key] and event['value']['completed']:
                event['value']=dict(completed=False,result=dict(Status='Unknown'));changed=True;break
    if not changed or check(mutant)['status']!='violation':
        raise RuntimeError('stale-read negative control was not detected')
    save(path/'negative-control.json',dict(caught=True,mutation='stale read after acknowledged completion'))
    return result


def run(root,port,trial):
    out=root/'history-preflight'/trial['id'];out.mkdir()
    c=Campaign(SimpleNamespace(root=str(root),port=port))
    driver=None;log=None;result=dict(trial,status='running')
    save(out/'result.json',result)
    try:
        save(out/'nodes-before.json',c.start(trial))
        c.ctl('config','--effort','10','--retain-ms','900000')
        if trial['engine']!='direct':
            subprocess.run([c.binary(trial['engine'],'rm-load'),'--nodes',c.nodes,'seed','--resources','100'],check=True,stdout=subprocess.DEVNULL,timeout=60)
        argv=[c.binary(trial['engine'],'rm-history'),'--nodes',c.nodes,'--out',str(out/'client'),
            '--keys','8','--seed',str(trial['repetition']),'--fault',trial['condition'] if trial['condition'] in ['silence','chaos'] else 'none']
        if trial['engine']=='raft':argv.append('--multicast-reads')
        if trial['condition']=='wal-restart':argv.append('--pause-for-restart')
        save(out/'command.json',argv)
        log=(out/'client.log').open('w');driver=subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT)
        if trial['condition']=='wal-restart':
            until=time.monotonic()+120
            while not (out/'client/ready-for-restart.json').exists():
                if driver.poll() is not None or time.monotonic()>until:raise RuntimeError('history did not reach restart gate')
                time.sleep(.05)
            if trial['engine']=='direct':
                until=time.monotonic()+30
                while True:
                    states=json.loads(c.ctl('json'))
                    if len(states)==3 and all(s and s['confirmed']==8 and s['log_backlog']==0 and s['requests_open']==0
                            and sum(n for _,n in s['completed_by_node'])==8 for s in states):break
                    if time.monotonic()>until:raise RuntimeError('Direct background recording did not drain')
                    time.sleep(.1)
            save(out/'restart-before.json',json.loads(c.ctl('json')))
            owned=list(c.owned);save(out/'killed-processes.json',[dict(host=h,pid=p,data=str(d)) for h,p,d in owned])
            def kill(item):
                host,pid,data=item
                code='import os,pathlib,signal; p=pathlib.Path("/proc/'+str(pid)+'/cmdline"); a=p.read_bytes().split(bytes([0])); assert '+repr(str(data).encode())+' in a; os.kill('+str(pid)+',signal.SIGKILL)'
                c.remote(host,'python3 -c '+shlex.quote(code))
            c.parallel(kill,owned);c.owned.clear()
            save(out/'restart-after.json',c.start(trial))
            (out/'client/resume-after-restart').touch()
        if driver.wait(timeout=180):raise RuntimeError('history recorder failed')
        checked=validate(out/'client',8)
        converged,conflict=final_convergence(c,out,trial['engine'])
        if not converged or conflict:raise RuntimeError('physical history did not converge or showed conflicting state')
        result.update(status='passed',operations=checked['operations'],negative_control_caught=True,
            read_routing='multicast' if trial['engine']=='raft' else 'single-peer',
            restart_contract='Direct after recorded outcomes drain; Raft/Paxos after successful replies')
    except Exception as error:
        result.update(status='failed',error=repr(error))
    finally:
        if driver and driver.poll() is None:driver.kill();driver.wait(timeout=10)
        if log:log.close()
        c.stop();clean=cleanup(root)
        result['cleanup_clean']=clean['clean']
        try:
            for n,host in enumerate(CLOUD,1):
                dest=out/f'node{n}';dest.mkdir(exist_ok=True)
                subprocess.run(['rsync','-az','-e',shlex.join(c.ssh),f'{host}:{root}/node-data/{trial["id"]}/node{n}/',str(dest)+'/'],
                    check=True,capture_output=True,timeout=90)
        except Exception as error:result.update(status='failed',collection_error=repr(error))
        if not clean['clean']:result['status']='failed'
        save(out/'result.json',result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True);p.add_argument('--port',type=int,default=18301)
    a=p.parse_args();root=a.root.resolve();out=root/'history-preflight';out.mkdir(exist_ok=False)
    plan=[]
    for repetition in range(1,4):
        for condition in ['baseline','silence','chaos','wal-restart']:
            for engine in ['raft','paxos','direct']:
                plan.append(dict(id=f'{len(plan)+1:04d}-{engine}-{condition}-r{repetition}',engine=engine,condition=condition,
                    repetition=repetition,scenario='semantic-history',workers=2,node_flags=['--snapshot-every','100']))
    save(out/'manifest.json',dict(plan=plan,scope='Physical three-server histories; one monotonic client recorder. Not a load benchmark.'))
    results=[]
    for trial in plan:
        if (root/'STOP').exists() or (root/'GUARD_STOP.json').exists():raise RuntimeError('recorded campaign stop')
        result=run(root,a.port,trial);results.append(result)
        save(root/'history-preflight.json',dict(status='running',planned=len(plan),completed=len(results),results=results))
        if result['status']!='passed':raise RuntimeError('physical semantic history failed; evidence retained')
    subprocess.run([sys.executable,str(root/'tools/physical_storage_audit.py'),'--evidence',str(out),
        '--direct-binary',str(root/'direct/target/release/rm-audit-log'),'--raft-binary',str(root/'raft/target/release/rm-audit-log'),
        '--out',str(out/'storage-audit.json'),'--applied-prefix-on-gap'],check=True,timeout=1800)
    save(root/'history-preflight.json',dict(status='passed',planned=len(plan),completed=len(results),results=results,
        scope='36 three-physical-server histories with 2304 operations, 36 caught stale-read negative controls and 108 stopped stores audited. No general service-linearizability claim.'))


if __name__=='__main__':main()
