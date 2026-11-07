#!/usr/bin/env python3
"""Exercise the real Rust scheduler with slow synthetic responses, no lab access."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time

from physical_openloop_report import client
from physical_24h import save


def exercise(binary,out,rate,clients=3,duration_ms=2000,latency_ms=1000,max_inflight=150000):
    out.mkdir(parents=True,exist_ok=False);gate=out/'go.json';processes=[];logs=[]
    try:
        for index in range(clients):
            path=out/f'client{index+1}';log=(out/f'client{index+1}.log').open('w');logs.append(log)
            args=[str(binary),'--calibrate','--synthetic-latency-ms',str(latency_ms),'--target-rps',str(rate),
                '--clients',str(clients),'--client-index',str(index),'--baseline-ms','0','--load-ms',str(duration_ms),
                '--recovery-ms','0','--drain-ms',str(latency_ms+1000),'--max-inflight',str(max_inflight),'--out',str(path),'--go-file',str(gate)]
            processes.append(subprocess.Popen(args,stdout=log,stderr=subprocess.STDOUT))
        until=time.monotonic()+15
        while not all((out/f'client{i+1}/ready.json').exists() for i in range(clients)):
            if time.monotonic()>until or any(p.poll() is not None for p in processes):raise RuntimeError('native generator did not become ready')
            time.sleep(.01)
        save(gate,dict(start_unix_ms=int(time.time()*1000)+250))
        for p in processes:
            if p.wait(timeout=20):raise RuntimeError('native generator failed; inspect logs')
        checked=[];all_rows=[]
        for i in range(clients):
            c,rows=client(out/f'client{i+1}');checked.append(c);all_rows.extend(rows)
        target=[r for r in all_rows if r['stage']==1]
        dispatched=[r for r in target if 0<=r['dispatch_us']<duration_ms*1000]
        return dict(rate_rps=rate,planned=rate*duration_ms//1000,dispatched_in_window=len(dispatched),
                    actual_rpc_start_rps=len(dispatched)*1000/duration_ms,
                    misses=sum(c['metrics']['generator_dropped'] for c in checked),
                    issues=[s for c in checked for s in c['issues']],clients=checked,
                    synthetic_latency_ms=latency_ms,peak_inflight=sum(c['native']['peak_inflight'] for c in checked))
    finally:
        for p in processes:
            if p.poll() is None:p.terminate()
        for p in processes:
            try:p.wait(timeout=3)
            except subprocess.TimeoutExpired:p.kill();p.wait()
        for f in logs:f.close()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--binary',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
    a=p.parse_args();binary=a.binary.resolve();out=a.out.resolve();out.mkdir(parents=True,exist_ok=True)
    results=[]
    for rate in [1000,2000,5000,10000,20000]:
        value=exercise(binary,out/f'{rate}rps',rate)
        save(out/f'{rate}rps/verification.json',value)
        if value['issues'] or value['dispatched_in_window']<.99*value['planned']:
            raise RuntimeError(f'Generator failed independent pacing/accounting at {rate} RPC/s: '+str({k:value[k] for k in ['issues','misses','actual_rpc_start_rps']}))
        if rate==20000 and value['peak_inflight']<10000:raise RuntimeError('Slow replies did not create substantial independent concurrency')
        results.append(value)
        print(json.dumps({k:value[k] for k in ['rate_rps','actual_rpc_start_rps','planned','dispatched_in_window','misses','peak_inflight']}),flush=True)
    limited=exercise(binary,out/'inflight-limit',1000,clients=1,duration_ms=1000,latency_ms=2000,max_inflight=5)
    if limited['issues'] or limited['dispatched_in_window']!=5 or limited['misses']!=995:
        raise RuntimeError('Generator cap silently throttled or lost arrivals: '+str(limited))
    # Stop before any synthetic response: starts must already be on disk,
    # while missing outcomes remain incomplete rather than invented failures.
    interrupted=out/'interrupted';interrupted.mkdir()
    with (interrupted/'native.log').open('w') as log:
        proc=subprocess.Popen([str(binary),'--calibrate','--synthetic-latency-ms','10000','--target-rps','1000',
            '--clients','1','--client-index','0','--baseline-ms','0','--load-ms','5000','--recovery-ms','0',
            '--drain-ms','11000','--out',str(interrupted/'client1')],stdout=log,stderr=subprocess.STDOUT)
        try:
            until=time.monotonic()+5;journal=interrupted/'client1/dispatches.csv'
            while not journal.exists() or len(journal.read_text().splitlines())<100:
                if time.monotonic()>until or proc.poll() is not None:raise RuntimeError('Live dispatch journal did not flush before replies')
                time.sleep(.05)
        finally:
            proc.terminate();proc.wait(timeout=3)
    partial,_=client(interrupted/'client1',partial=True)
    if partial['metrics']['rows'] or partial['dispatch_journal']['rows']<50 or not partial['issues']:
        raise RuntimeError('Interrupted traffic was lost or silently labeled complete')
    save(out/'verification.json',dict(status='passed',binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
        rates=[{k:v for k,v in r.items() if k!='clients'} for r in results],
        explicit_inflight_limit={k:v for k,v in limited.items() if k!='clients'},
        interrupted_dispatch_journal=dict(recorded_starts=partial['dispatch_journal']['rows'],recorded_outcomes=partial['metrics']['rows'],full_accounting=False),
        scope='Synthetic responses exercise actual native pacing, slow-reply independence, CSV accounting and explicit generator caps. Not a physical server-capacity measurement.'))

if __name__=='__main__':main()
