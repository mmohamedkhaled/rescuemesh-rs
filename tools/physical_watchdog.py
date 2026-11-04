#!/usr/bin/env python3
"""Watch capacity and clean up only campaign-owned processes on abnormal exit."""
import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import time

from physical_campaign import CLOUD, CLIENTS

PROBE='''import json,pathlib,sys,os,signal
root=sys.argv[1];stop=sys.argv[2]=='stop';processes=[]
for p in pathlib.Path('/proc').iterdir():
 if not p.name.isdigit():continue
 try:
  a=(p/'cmdline').read_bytes().split(b'\\0');a=[x.decode(errors='replace') for x in a if x]
  native=a and a[0].startswith(root+'/') and pathlib.Path(a[0]).name in ['rm-node','rm-load','rm-openloop','rm-owner-check','rm-history']
  proxy=len(a)>1 and a[1]==root+'/tools/frame_proxy.py'
  if native or proxy:
   st={k:v.strip() for k,v in (x.split(':',1) for x in (p/'status').read_text().splitlines() if ':' in x)}
   stat=(p/'stat').read_text();fields=stat[stat.rfind(')')+1:].split()
   processes.append(dict(pid=int(p.name),argv=a,rss_kb=int(st.get('VmRSS','0 kB').split()[0]),cpu_centis=int(fields[11])+int(fields[12]),threads=int(st.get('Threads','0'))))
   if stop:os.kill(int(p.name),signal.SIGTERM)
 except (FileNotFoundError,PermissionError,ProcessLookupError):pass
memory={k:int(v.split()[0]) for k,v in (x.split(':',1) for x in pathlib.Path('/proc/meminfo').read_text().splitlines())}
cpu=list(map(int,pathlib.Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
print(json.dumps(dict(available_kb=memory['MemAvailable'],processes=processes,cpu_busy_ticks=sum(cpu)-cpu[3]-cpu[4],cpu_total_ticks=sum(cpu),loadavg=pathlib.Path('/proc/loadavg').read_text().split()[:3])))
'''


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True,type=Path);p.add_argument('--controller-pid',required=True,type=int)
    a=p.parse_args();r=a.root.resolve()
    if not r.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated root required')
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def probe(host,stop=False):
        v=subprocess.run(ssh+[host,shlex.join(['python3','-c',PROBE,str(r),'stop' if stop else 'probe'])],text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,check=True,timeout=20)
        return dict(host=host,**json.loads(v.stdout))
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        while True:
            path=r/'evidence/progress.json';state=json.loads(path.read_text()) if path.exists() else {}
            samples=list(pool.map(probe,CLOUD+CLIENTS))
            record=dict(time=time.time(),hosts=samples)
            with (r/'watchdog-samples.jsonl').open('a') as f:f.write(json.dumps(record)+'\n')
            low=any(h['available_kb']<1024*1024 for h in samples)
            proc=Path(f'/proc/{a.controller_pid}/cmdline')
            alive=proc.exists() and str(r).encode() in proc.read_bytes()
            finished=state.get('status') in ['completed','failed']
            if low or finished or not alive:
                reason='capacity-guard' if low else 'normal-completion' if state.get('status')=='completed' else 'abnormal-controller-exit'
                if low and alive:os.kill(a.controller_pid,signal.SIGTERM)
                remaining=list(pool.map(lambda h:probe(h,True),CLOUD+CLIENTS))
                time.sleep(.3)
                stopped=list(pool.map(probe,CLOUD+CLIENTS))
                result=dict(reason=reason,time=time.time(),previous_progress=state,terminated=remaining,after=stopped,clean=not any(h['processes'] for h in stopped))
                (r/'watchdog-result.json').write_text(json.dumps(result,indent=2)+'\n')
                if low:
                    state.update(status='failed',capacity_guard=True)
                    tmp=path.with_suffix('.guard-tmp');tmp.write_text(json.dumps(state,indent=2));tmp.replace(path)
                return int(low or not result['clean'])
            time.sleep(5)


if __name__=='__main__':raise SystemExit(main())
