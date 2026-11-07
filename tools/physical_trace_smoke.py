#!/usr/bin/env python3
"""Bounded six-PC observability smoke on isolated, explicitly staged current binaries.

Run on the controller. This is a low-rate instrumentation smoke, not an overload
benchmark. Uses the existing campaign layout so the dashboard can follow it live.
"""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace
from physical_campaign import Campaign, CLOUD, CLIENTS, complete_check
from physical_openloop import command, gate
from physical_24h import hosts_probe, cleanup


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,required=True)
    parser.add_argument('--port',type=int,default=18461)
    parser.add_argument('--watchdog',action='store_true')
    args=parser.parse_args();root=args.root.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'): raise ValueError('Use an isolated campaign root')
    if args.watchdog:
        deadline=time.monotonic()+300
        while time.monotonic()<deadline:
            try:
                state=json.loads((root/'status.json').read_text())
                clean=json.loads((root/'cleanup-latest.json').read_text()) if (root/'cleanup-latest.json').exists() else {}
                if state.get('status') in ['completed','aborted'] and clean.get('clean'): return
            except (OSError,ValueError): pass
            time.sleep(1)
        result=cleanup(root)
        (root/'WATCHDOG_STOP.json').write_text(json.dumps({'reason':'five-minute-smoke-deadline','cleanup':result}))
        return
    # Refuse any attempt to reuse a run or write over retained evidence.
    if (root/'status.json').exists(): raise ValueError('Campaign root already has a status file')
    c=Campaign(SimpleNamespace(root=str(root),port=args.port,total=2))
    def save(name,value): c.save(root/name,value)
    binaries=['rm-node','rm-load','rm-openloop','rm-ctl']
    save('source-identities.json',{'binaries':{n:hashlib.sha256(Path(c.binary('paxos',n)).read_bytes()).hexdigest() for n in binaries},
        'purpose':'Low-rate instrumentation smoke. Not an overload result.', 'trace_sample_permille':1000})
    results=[];started=time.time();clients=[];logs=[]
    save('status.json',dict(status='running',phase='preflight',completed=0,schedule={'planned_trials':2,'hard_deadline_unix_s':started+300}))
    with (root/'watchdog.log').open('w') as log:
        watchdog=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),'--root',str(root),'--watchdog'],stdout=log,stderr=subprocess.STDOUT,start_new_session=True,stdin=subprocess.DEVNULL)
    save('watchdog.json',dict(pid=watchdog.pid,deadline_unix_s=started+300))
    try:
        probes=hosts_probe(root)
        if len(probes)!=6 or not all(h['reachable'] for h in probes): raise RuntimeError('All six physical hosts must be reachable')
        for host in CLOUD+CLIENTS:
            if c.remote(host,f"ss -H -ltn 'sport = :{args.port}'").stdout.strip(): raise RuntimeError('Dedicated port already in use on '+host)
            # Do not overlap any native campaign; ignore the probe's own shell arguments.
            busy=c.remote(host,"ps -eo stat=,comm= | python3 -c "+shlex.quote("import sys; print('\\n'.join(x.strip() for x in sys.stdin if len(x.split())==2 and not x.split()[0].startswith('Z') and x.split()[1] in ('rm-node','rm-load','rm-openloop','rm-history')))" )).stdout.strip()
            if busy: raise RuntimeError('Native load is already active on '+host+': '+busy)
        for index,engine in enumerate(['paxos','direct'],1):
            if time.time()-started>180: raise RuntimeError('Smoke admission deadline')
            trial=dict(id=f'{index:04d}-{engine}-trace-smoke',engine=engine,scenario='openloop-trace-smoke',policy='metric',workers=2,
                seed=63100+index,target_rps=30,baseline_ms=5000,load_ms=20000,recovery_ms=5000,drain_ms=70000,
                resource_clients=20,trace_sample_permille=1000,node_flags=[])
            dest=root/'evidence'/trial['id'];dest.mkdir();c.save(dest/'trial.json',trial)
            save('status.json',dict(status='running',phase='trial',completed=len(results),current=trial,schedule={'planned_trials':2}))
            c.start(trial);c.ctl('config','--effort','50','--lease-ms','500','--retain-ms','120000')
            if engine=='paxos':
                subprocess.run([c.binary(engine,'rm-load'),'--nodes',c.nodes,'seed','--resources','30','--seed','8'],capture_output=True,check=True,timeout=30)
            clients=[];logs=[];commands=[]
            for i,host in enumerate(CLIENTS,1):
                argv=command(c,trial,i,host);commands.append(dict(host=host,argv=argv))
                log=(dest/f'client{i}.log').open('w');logs.append(log)
                clients.append(subprocess.Popen(c.ssh+[host,'timeout --signal=TERM 140s '+shlex.join(argv)],stdout=log,stderr=subprocess.STDOUT))
            c.save(dest/'commands.json',commands)
            gate(c,trial,clients,logs,dest)
            deadline=time.monotonic()+135;fault=False;next_probe=0
            anchor=time.monotonic()
            while any(p.poll() is None for p in clients):
                if time.monotonic()>deadline or time.time()>started+280: raise RuntimeError('Native generators exceeded the smoke bound')
                if not fault and time.monotonic()-anchor>10:
                    c.ctl('silence','--node','1','--ms','3000');fault=True
                    c.save(dest/'fault.json',dict(kind='protocol-silence',node=1,duration_ms=3000,issued_unix_s=time.time()))
                if time.monotonic()>next_probe:
                    with (root/'guard-samples.jsonl').open('a') as out: out.write(json.dumps(dict(time=time.time(),hosts=hosts_probe(root)))+'\n')
                    next_probe=time.monotonic()+5
                time.sleep(.2)
            if any(p.returncode for p in clients): raise RuntimeError('A native generator exited unsuccessfully')
            check=c.ctl('check');(dest/'check.txt').write_text(check)
            if not complete_check(check,engine=='direct'): raise RuntimeError('Final replica check did not confirm agreement')
            time.sleep(.3)
            c.stop()
            def fetch(item):
                role,i,host=item;src=root/('client-data' if role=='client' else 'node-data')/trial['id']/f'{role}{i}'
                (dest/f'{role}{i}').mkdir()
                subprocess.run(['rsync','-az','-e',shlex.join(c.ssh),f'{host}:{src}/',str(dest/f'{role}{i}')+'/'],capture_output=True,check=True,timeout=30)
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(fetch,[('client',i,h) for i,h in enumerate(CLIENTS,1)]+[('node',i,h) for i,h in enumerate(CLOUD,1)]))
            summary=[json.loads((dest/f'client{i}/summary.json').read_text()) for i in range(1,4)]
            result=dict(id=trial['id'],engine=engine,status='passed',summaries=summary,fault_delivered=fault)
            c.save(dest/'result.json',result);results.append(result);save('results.json',results)
            for log in logs: log.close()
        save('status.json',dict(status='completed',phase='finished',completed=len(results),finished_unix_s=time.time(),schedule={'planned_trials':2}))
    except Exception as error:
        save('status.json',dict(status='aborted',phase='finished',completed=len(results),error=str(error),finished_unix_s=time.time()))
        raise
    finally:
        c.stop()
        cleanup(root)
        if watchdog.poll() is None:
            watchdog.terminate();watchdog.wait(timeout=3)
        for p in clients:
            if p.poll() is None:
                p.terminate()
                try:p.wait(timeout=3)
                except subprocess.TimeoutExpired:p.kill();p.wait()
        for log in logs: log.close()


if __name__=='__main__': main()
