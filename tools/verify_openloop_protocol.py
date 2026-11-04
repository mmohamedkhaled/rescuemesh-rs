#!/usr/bin/env python3
"""Local protocol compatibility smoke, not a physical performance measurement."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import signal
import subprocess
import time

from physical_24h import save
from physical_campaign import complete_check
from physical_openloop_report import analyse


def run(engine,binaries,out,base):
    out.mkdir(parents=True,exist_ok=False)
    nodes=','.join(f'127.0.0.1:{base+i}' for i in range(1,4))
    cluster=','.join(f'{i}=127.0.0.1:{base+i}' for i in range(1,4))
    procs=[];files=[];generators=[]
    def ctl(*args):
        return subprocess.check_output([str(binaries/'rm-ctl'),'--nodes',nodes,*map(str,args)],text=True,timeout=20)
    try:
        for i in range(1,4):
            data=out/f'node{i}';data.mkdir();log=(data/'stderr.log').open('w');files.append(log)
            argv=[str(binaries/'rm-node'),'--id',str(i),'--cluster',cluster,'--data',str(data),'--workers','2','--snapshot-every','200']
            if engine=='direct':argv+=['--resources','directory']
            procs.append(subprocess.Popen(argv,stdout=log,stderr=subprocess.STDOUT,start_new_session=True))
        until=time.monotonic()+30
        while True:
            try:
                states=json.loads(ctl('json'))
                if len(states)==3 and all(s and s['ready'] and len(s['eligible'])==3 for s in states):break
            except (ValueError,subprocess.SubprocessError):pass
            if time.monotonic()>until:raise RuntimeError(engine+' smoke cluster not ready')
            time.sleep(.1)
        save(out/'nodes-before.json',states)
        ctl('config','--policy','metric','--effort','10','--lease-ms','500','--retain-ms','900000')
        if engine!='direct':
            subprocess.run([str(binaries/'rm-load'),'--nodes',nodes,'seed','--resources','100'],stdout=subprocess.DEVNULL,check=True,timeout=30)
        gate=out/'go.json'
        for i in range(1,4):
            path=out/f'client{i}';log=(out/f'client{i}.log').open('w');files.append(log)
            args=[str(binaries/'rm-openloop'),'--nodes',nodes,'--out',str(path),'--go-file',str(gate),'--client-index',str(i-1),'--clients','3',
                '--baseline-ms','3000','--target-rps','1000','--load-ms','2000','--recovery-ms','4000','--drain-ms','70000']
            if engine=='direct':args+=['--directory','--resource-clients','20','--claims-listen',f'127.0.0.1:{base+10+i}','--claims-advertise',f'127.0.0.1:{base+10+i}']
            generators.append(subprocess.Popen(args,stdout=log,stderr=subprocess.STDOUT,start_new_session=True))
        until=time.monotonic()+40
        while not all((out/f'client{i}/ready.json').exists() for i in range(1,4)):
            if time.monotonic()>until or any(p.poll() is not None for p in generators):raise RuntimeError(engine+' generators not ready')
            time.sleep(.1)
        if engine=='direct':
            while True:
                states=json.loads(ctl('json'))
                if all(s['dir_settled'] and s['dir_rows']>=3*(20+256) for s in states):break
                if time.monotonic()>until:raise RuntimeError('smoke directory not settled')
                time.sleep(.1)
        save(gate,dict(start_unix_ms=int(time.time()*1000)+500))
        for p in generators:
            if p.wait(timeout=110):raise RuntimeError(engine+' native generator failed')
        check=ctl('check');(out/'check.txt').write_text(check)
        if not complete_check(check,engine=='direct'):raise RuntimeError(engine+' smoke did not converge')
        save(out/'nodes-after.json',json.loads(ctl('json')))
        save(out/'result.json',dict(id='local-smoke-'+engine,engine=engine,target_rps=1000,repetition=1,status='smoke-only'))
        a=analyse(out);save(out/'analysis.json',a)
        if not a['full_arrival_accounting']:raise RuntimeError(str(a['issues']))
        if a['stages'][1]['successful_eventually']==0:raise RuntimeError('no successful native incident response')
        if a['take_unacked']:raise RuntimeError('unacknowledged direct takes in smoke')
        result=dict(engine=engine,full_arrival_accounting=True,target_scheduled=a['stages'][1]['planned'],
                    target_dispatched=a['stages'][1]['dispatched'],successful_eventually=a['stages'][1]['successful_eventually'],
                    timeouts=a['stages'][1]['timeouts'],converged=True,scope='Local concurrent compatibility smoke. Not a six-PC capacity result.')
        save(out/'verification.json',result);return result
    finally:
        for p in generators+procs:
            if p.poll() is None:os.killpg(p.pid,signal.SIGTERM)
        for p in generators+procs:
            try:p.wait(timeout=5)
            except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL);p.wait()
        for f in files:f.close()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--build-root',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    a=p.parse_args();base=a.build_root.resolve();out=a.out.resolve();out.mkdir(parents=True,exist_ok=True)
    def one(item):
        engine,port=item
        binary=base/('raft' if engine=='raft' else 'direct')/'target/release'
        return run(engine,binary,out/engine,port)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        results=list(pool.map(one,[('raft',28400),('paxos',28600),('direct',28800)]))
    save(out/'verification.json',dict(status='passed',results=results))
    print(json.dumps(results))
if __name__=='__main__':main()
