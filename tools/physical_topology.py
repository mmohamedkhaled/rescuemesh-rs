#!/usr/bin/env python3
"""Vary physical membership while holding one load generator and load fixed.

Run after physical_performance completes, never concurrently on the same PCs.
No package, firewall, existing campaign, or unrelated process modifications.
"""
import argparse
import concurrent.futures
import fcntl
import json
from pathlib import Path
import random
import re
import shlex
import subprocess
import time

from physical_campaign import Campaign, CLOUD, CLIENTS

SERVERS = CLOUD + CLIENTS[:2]
CLIENT = CLIENTS[2]


def matrix(repeats=3):
    plan = []
    for rep in range(1, repeats+1):
        block = [dict(engine=e, server_count=n) for e in ['raft','paxos','direct'] for n in [3,4,5]]
        random.Random(38111+rep).shuffle(block)
        plan.extend(dict(t, repetition=rep, seed=21000+rep) for t in block)
    for i,t in enumerate(plan,1):
        t.update(id=f"{i:04d}-{t['engine']}-membership-n{t['server_count']}-r{t['repetition']}",
                 scenario='membership-scale',client_count=1,policy='metric',users=1024,total_users=1024,
                 duration=25,warmup=5,effort=300,workers=2,resources=3000,lease_ms=500,retain_ms=1800000)
    return plan


def converged(states, count):
    expected=set(range(1,count+1))
    return (len(states)==count and all(s and s['ready'] and not s['silent'] and set(s['eligible'])==expected for s in states)
            and {s['id'] for s in states}==expected
            and len({(s['applied'],s['state_hash']) for s in states})==1)


def full_inventory(text, count):
    line = next((l for l in text.splitlines() if l.startswith('outcomes known:')), '')
    rows = re.findall(r'node (\d+) (\d+)', line)
    tail = re.search(r'on every node (\d+); recorded differently (\d+)', line)
    return bool(len(rows)==count and {int(n) for n,_ in rows}==set(range(1,count+1)) and tail
                and len({int(v) for _,v in rows}|{int(tail[1])})==1 and int(tail[2])==0 and 'OUTCOMES AGREE' in text)


class Topology(Campaign):
    def trial(self,t):
        self.current=t
        hosts=SERVERS[:t['server_count']]
        self.nodes=','.join(f'{h}:{self.args.port}' for h in hosts)
        self.cluster=','.join(f'{i}={h}:{self.args.port}' for i,h in enumerate(hosts,1))
        d=self.out/t['id'];d.mkdir(exist_ok=True)
        self.save(d/'trial.json',t)
        r=dict(t,status='running',started=time.time())
        self.save(self.out/'progress.json',dict(total=self.args.total,completed=len(self.results),current=r))
        process=None
        commands={}
        try:
            def launch(item):
                n,h=item;data=self.root/'node-data'/t['id']/f'node{n}'
                cmd=[self.binary(t['engine'],'rm-node'),'--id',str(n),'--cluster',self.cluster,'--data',str(data),'--workers','2','--system-cpu','--snapshot-every','2000']
                if t['engine']=='direct':cmd+=['--resources','directory']
                commands[str(n)]=cmd
                pid=int(self.remote(h,f'mkdir -p {shlex.quote(str(data))} && (setsid {shlex.join(cmd)} >{shlex.quote(str(data/"stderr.log"))} 2>&1 </dev/null & echo $!)').stdout)
                return h,pid,data
            with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
                futures=[pool.submit(launch,x) for x in enumerate(hosts,1)]
                errors=[]
                for f in concurrent.futures.as_completed(futures):
                    try:self.owned.append(f.result())
                    except Exception as error:errors.append(str(error))
                if errors:raise RuntimeError('Partial startup: '+str(errors))
            self.save(d/'node-commands.json',commands)
            deadline=time.monotonic()+35
            while True:
                states=json.loads(self.ctl('json'))
                if len(states)==len(hosts) and all(s and s['ready'] and len(s['eligible'])==len(hosts) for s in states):break
                if time.monotonic()>deadline:raise RuntimeError('Membership did not become ready')
                time.sleep(.25)
            self.save(d/'nodes-before.json',states)
            (d/'config.txt').write_text(self.ctl('config','--policy','metric','--effort','300','--lease-ms','500','--retain-ms','1800000'))
            if t['engine']!='direct':
                subprocess.run([self.binary(t['engine'],'rm-load'),'--nodes',self.nodes,'seed','--resources','3000','--seed',str(t['seed'])],stdout=(d/'seed.txt').open('w'),stderr=subprocess.STDOUT,check=True,timeout=90)
            out=self.root/'client-data'/t['id']/'client1'
            cmd=[self.binary(t['engine'],'rm-load'),'--nodes',self.nodes,'run','--users','1024','--duration','25','--warmup','5','--resources','0','--offer-ratio','0','--effort','300','--seed',str(t['seed']*10+1),'--run',str(t['repetition']),'--label',t['id'],'--out',str(out),'--sample-ms','500']
            if t['engine']=='direct':cmd+=['--resource-clients','3000','--claims-listen',f'0.0.0.0:{self.args.port+1}','--claims-advertise',f'{CLIENT}:{self.args.port+1}']
            self.save(d/'commands.json',[dict(host=CLIENT,argv=cmd)])
            with (d/'client1.txt').open('w') as log:
                process=subprocess.Popen(self.ssh+[CLIENT,shlex.join(cmd)],stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
                while process.poll() is None:
                    # Sample memory on every physical host. Abort before host OOM.
                    memory=self.parallel(lambda h:dict(host=h,available_kb=int(self.remote(h,"awk '/^MemAvailable:/ {print $2}' /proc/meminfo").stdout)),SERVERS+[CLIENT])
                    with (d/'host-memory.jsonl').open('a') as f:f.write(json.dumps(dict(time=time.time(),hosts=memory))+'\n')
                    if any(s['available_kb']<1024*1024 for s in memory):raise RuntimeError('Less than 1 GiB available on a host')
                    time.sleep(3)
                if process.returncode:raise RuntimeError('Native load generator failed')
            deadline=time.monotonic()+45
            while True:
                text=self.ctl('check',check=False)
                states=json.loads(self.ctl('json'))
                good=converged(states,len(hosts)) and (t['engine']!='direct' or full_inventory(text,len(hosts)))
                if good or time.monotonic()>deadline:break
                time.sleep(.5)
            (d/'check.txt').write_text(text)
            self.save(d/'nodes-after.json',states)
            if not good:raise RuntimeError('Complete membership failed convergence/inventory checks')
            r['status']='passed'
        except Exception as error:r.update(status='failed',error=str(error))
        finally:
            if process and process.poll() is None:
                # Scope termination to this owned binary and exact output path.
                script="import pathlib,os,signal; needle="+repr(str(self.root/'client-data'/t['id']))+"\nfor p in pathlib.Path('/proc').iterdir():\n if p.name.isdigit():\n  try:\n   c=(p/'cmdline').read_bytes().replace(b'\\0',b' ').decode()\n   if needle in c and c.startswith("+repr(self.binary(t['engine'],'rm-load'))+"): os.kill(int(p.name),signal.SIGTERM)\n  except (FileNotFoundError,PermissionError,ProcessLookupError):pass"
                self.remote(CLIENT,'python3 -c '+shlex.quote(script),check=False)
                process.wait(timeout=15)
            self.stop()
            try:
                local=d/'client1';local.mkdir(exist_ok=True)
                subprocess.run(['rsync','-az','-e',shlex.join(self.ssh),f'{CLIENT}:{self.root}/client-data/{t["id"]}/client1/',str(local)+'/'],check=True,timeout=90)
                v=subprocess.run(['python3',str(self.root/'direct/tools/verify_run.py'),str(local)],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=45)
                (d/'verification.txt').write_text(v.stdout)
                s=json.loads((local/'summary.json').read_text())
                self.save(d/'load-starts.json',{'1':json.loads((local/'run-start.json').read_text())})
                r.update(completed=s['completed'],failed_requests=s['failed'],throughput=s['throughput'],answered_late=s.get('answered_late',0),unmet_plans=s.get('unmet_plans',0))
                if v.returncode or s['failed'] or s.get('accept_conflicts',0) or s.get('take_unacked',0):r.update(status='failed',verification_error='Raw arithmetic or request/acceptance failure')
                for n,h in enumerate(hosts,1):
                    local=d/f'node{n}';local.mkdir(exist_ok=True)
                    subprocess.run(['rsync','-az','-e',shlex.join(self.ssh),f'{h}:{self.root}/node-data/{t["id"]}/node{n}/',str(local)+'/'],check=True,timeout=90)
            except Exception as error:r.update(status='failed',collection_error=str(error))
            r['ended']=time.time();self.save(d/'result.json',r)
        return r

    def run(self):
        lock=(self.root/'topology.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        plan=matrix(self.args.repeats);self.args.total=len(plan)
        manifest=dict(kind='physical-membership-scaling',servers=SERVERS,clients=[CLIENT],port=self.args.port,plan=plan)
        path=self.out/'manifest.json'
        if path.exists() and json.loads(path.read_text())!=manifest:raise RuntimeError('Existing plan differs')
        self.save(path,manifest);self.preflight()
        for t in plan:
            p=self.out/t['id']/'result.json'
            r=json.loads(p.read_text()) if p.exists() else self.trial(t)
            self.results.append(r);self.save(self.out/'results.json',self.results)
            print(f'{len(self.results)}/{len(plan)} {t["id"]}: {r["status"]} {r.get("error","")}',flush=True)
            if r['status']!='passed':break
        failed=sum(r['status']!='passed' for r in self.results)
        self.save(self.out/'progress.json',dict(status='completed' if len(self.results)==len(plan) and not failed else 'failed',total=len(plan),completed=len(self.results),failures=failed))
        return int(bool(failed) or len(self.results)!=len(plan))


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True);p.add_argument('--port',type=int,default=17701);p.add_argument('--repeats',type=int,default=3)
    args=p.parse_args()
    if not 1024<=args.port<=65530 or not 1<=args.repeats<=10:p.error('invalid port/repeats')
    c=Topology(args)
    try:raise SystemExit(c.run())
    finally:c.stop()


if __name__=='__main__':main()
