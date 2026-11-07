#!/usr/bin/env python3
"""Read-only final binary, source, process and listener evidence from all six PCs."""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess
import time

from physical_campaign import CLOUD, CLIENTS


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',required=True,type=Path);p.add_argument('--topology',required=True,type=Path);p.add_argument('--out',required=True,type=Path)
    p.add_argument('--diagnostic',type=Path)
    a=p.parse_args();roots=[a.root.resolve(),a.topology.resolve()]
    if a.diagnostic:roots.append(a.diagnostic.resolve())
    if any(not r.name.startswith('rescuemesh-rs-campaign-') for r in roots):p.error('dedicated campaign roots required')
    script='''import pathlib,json,hashlib,subprocess,time
roots=ROOTS
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
identities={}
for root in roots:
 r=pathlib.Path(root);expected=json.loads((r/'binary-identities.json').read_text());measured={}
 for engine in ['raft','direct']:
  old=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-01')/engine
  origin=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-01/raft' if engine=='raft' else '/home/cse1/rescuemesh-rs-campaign-20261103-inventory03/direct')
  values={name:sha(r/engine/'target/release'/name) for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']}
  source=pathlib.Path('/home/cse1/rescuemesh-rs-campaign-20261103-performance01')/engine/'src/bin/rm-load.rs'
  values.update(load_source_sha256=sha(source),protocol_origin_node_sha256=sha(origin/'target/release/rm-node'),node_source_revision=expected[engine]['node_source_revision'])
  if expected[engine].get('diagnostic_variant'):
   values['diagnostic_variant']=expected[engine]['diagnostic_variant']
   node_source=r/'raft/src/node.rs';new=node_source.read_text();original=(old/'src/node.rs').read_text()
   start=new.index('// Injected only into an isolated copy');end=new.rfind('\\n}')
   without_test=new[:start-1]+new[end:]
   values['diagnostic_node_source_sha256']=sha(node_source)
   values['allowed_diagnostic_variant']=without_test==original.replace('            applied: self.raft.applied_index(),','            applied: self.sm.applied,')
   corrected=(r/'diagnostic-logs/corrected-regression.txt').read_text()
   values['corrected_regression_passed']='1 passed; 0 failed' in corrected
   values['corrected_regression_sha256']=sha(r/'diagnostic-logs/corrected-regression.txt')
   original_log=r/'diagnostic-logs/original-regression.txt'
   if original_log.exists():
    text=original_log.read_text();values['original_regression_reproduced']='status index must identify its hashed state' in text and '0 passed; 1 failed' in text
    values['original_regression_sha256']=sha(original_log)
  values['matches_recorded_identity']=all(values[k]==v for k,v in expected[engine].items())
  values['matches_protocol_origin']=values['rm-node']==values['protocol_origin_node_sha256']
  measured[engine]=values
 identities[root]=measured
owned=[]
controllers={'physical_performance.py','physical_topology.py','physical_topology_after.py','physical_watchdog.py'}
for proc in pathlib.Path('/proc').iterdir():
 if not proc.name.isdigit():continue
 try:
  argv=[x.decode(errors='replace') for x in (proc/'cmdline').read_bytes().split(b'\\0') if x]
  native=argv and argv[0].startswith('/home/cse1/rescuemesh-rs-campaign-20261103') and pathlib.Path(argv[0]).name in {'rm-node','rm-load'}
  helper=len(argv)>1 and (pathlib.Path(argv[1]).name=='frame_proxy.py' or pathlib.Path(argv[1]).name in controllers) and any(any(r in x for r in roots) for x in argv)
  if native or helper:owned.append(dict(pid=int(proc.name),argv=argv))
 except (FileNotFoundError,PermissionError,ProcessLookupError):pass
listeners=[]
for line in subprocess.check_output(['ss','-H','-ltn'],text=True).splitlines():
 try:port=int(line.split()[3].rsplit(':',1)[1])
 except (ValueError,IndexError):continue
 if 17601<=port<=17614 or 17701<=port<=17702 or 17801<=port<=17814:listeners.append(line)
print(json.dumps(dict(collected_unix_ms=time.time()*1000,identities=identities,owned_processes=owned,campaign_listeners=listeners,
  ntp=subprocess.check_output(['timedatectl','show','-p','NTPSynchronized'],text=True).strip(),
  clock_ticks_per_second=int(subprocess.check_output(['getconf','CLK_TCK'],text=True)),
  page_size=int(subprocess.check_output(['getconf','PAGESIZE'],text=True)))))
'''.replace('ROOTS',repr(list(map(str,roots))))
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def collect(host):
        value=subprocess.run(ssh+[host,'python3 -c '+shlex.quote(script)],check=True,text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=90)
        return host,json.loads(value.stdout)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:hosts=dict(pool.map(collect,CLOUD+CLIENTS))
    problems=[]
    for host,v in hosts.items():
        if v['owned_processes'] or v['campaign_listeners']:problems.append(host+': owned campaign processes/listeners remain')
        if v['clock_ticks_per_second']!=100 or v['page_size']!=4096:problems.append(host+': native CPU/RSS conversion assumptions differ')
        for root in map(str,roots):
            for engine in ['raft','direct']:
                i=v['identities'][root][engine]
                diagnostic=i.get('allowed_diagnostic_variant',False)
                if not i['matches_recorded_identity'] or not (i['matches_protocol_origin'] or diagnostic):problems.append(host+'/'+root+'/'+engine+': binary/source identity mismatch')
                if diagnostic and not i.get('corrected_regression_passed'):problems.append(host+': corrected historical regression failed')
                compare=['rm-load','rm-ctl','rm-audit-log','load_source_sha256']+([] if diagnostic else ['rm-node'])
                if any(i[k]!=v['identities'][str(roots[0])][engine][k] for k in compare):problems.append(host+'/'+engine+': non-diagnostic binaries differ from primary')
    if a.diagnostic and not hosts[CLIENTS[0]]['identities'][str(a.diagnostic.resolve())]['raft'].get('original_regression_reproduced'):
        problems.append('Historical diagnostic defect not reproduced on the original field')
    origin=json.loads((roots[0]/'input-origin.json').read_text())
    harness={name:__import__('hashlib').sha256((roots[0]/'tools'/name).read_bytes()).hexdigest() for name in origin['tools_sha256']}
    if harness!=origin['tools_sha256']:problems.append('Primary measured harness files differ from their initial immutable hashes')
    result=dict(status='verified' if not problems else 'findings',collected_unix_ms=time.time()*1000,
                roots=list(map(str,roots)),hosts=hosts,measured_harness_sha256=harness,problems=problems)
    a.out.parent.mkdir(parents=True,exist_ok=True);a.out.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(dict(status=result['status'],hosts=len(hosts),problems=problems)))
    return int(bool(problems))


if __name__=='__main__':raise SystemExit(main())
