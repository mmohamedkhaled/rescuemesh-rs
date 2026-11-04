#!/usr/bin/env python3
"""Run actual owner crash/recovery and scoped storage-error cases on all six PCs.

Only run after the sustained supervisor has established exclusive lab ownership.
The campaign's independent capacity/deadline guard remains active.
"""
import argparse
import concurrent.futures
import json
from pathlib import Path
import shlex
import subprocess

from physical_24h import save,ssh
from physical_campaign import CLOUD,CLIENTS


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',type=Path,required=True)
    a=p.parse_args();root=a.root.resolve();out=root/'owner-preflight';out.mkdir(exist_ok=False)
    code=r'''
import hashlib,json,pathlib,platform,subprocess,sys
root=pathlib.Path(ROOT);host=HOST
binary=root/'durable/rm-owner-check'
expected=json.loads((root/'harness-identities.json').read_text())['owner_check_sha256']
assert hashlib.sha256(binary.read_bytes()).hexdigest()==expected
out=root/'owner-preflight-local';out.mkdir(exist_ok=False)
with (out/'process.log').open('w') as log:
 subprocess.run([str(binary),'--out',str(out/'process-crash')],check=True,timeout=40,stdout=log,stderr=subprocess.STDOUT)
with (out/'storage.log').open('w') as log:
 subprocess.run([sys.executable,str(root/'tools/verify_storage_faults.py'),'--binary',str(binary),'--out',str(out/'storage-errors')],check=True,timeout=180,stdout=log,stderr=subprocess.STDOUT)
process=json.loads((out/'process-crash/verification.json').read_text())
storage=json.loads((out/'storage-errors/verification.json').read_text())
assert process['status']==storage['status']=='passed'
assert len(storage['results'])==4
print(json.dumps(dict(host=host,hostname=platform.node(),machine_id_sha256=hashlib.sha256(pathlib.Path('/etc/machine-id').read_bytes()).hexdigest(),
 status='passed',binary_sha256=expected,process_crash=process,storage_errors=storage)))
'''
    def one(host):
        script='ROOT='+repr(str(root))+'\nHOST='+repr(host)+'\n'+code
        proc=subprocess.run(ssh()+[host,'python3 -c '+shlex.quote(script)],capture_output=True,text=True,timeout=240)
        (out/(host+'.log')).write_text(proc.stdout+proc.stderr)
        if proc.returncode:raise RuntimeError(host+' owner preflight failed; inspect retained host log')
        selected=out/host;selected.mkdir()
        subprocess.run(['rsync','-az','-e',shlex.join(ssh()),'--include=*/','--include=*.json','--include=*.jsonl','--include=*.log','--exclude=*',
            f'{host}:{root}/owner-preflight-local/',str(selected)+'/'],check=True,capture_output=True,timeout=60)
        result=json.loads(proc.stdout);save(out/(host+'.json'),result);return result
    results=[];errors=[]
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        futures={pool.submit(one,h):h for h in CLOUD+CLIENTS}
        for future in concurrent.futures.as_completed(futures):
            try:results.append(future.result())
            except Exception as error:errors.append(dict(host=futures[future],error=repr(error)))
    distinct=len({r['machine_id_sha256'] for r in results})
    report=dict(status='passed' if len(results)==6 and distinct==6 and not errors else 'failed',distinct_physical_hosts=distinct,hosts=results,errors=errors,
        scope='All six physical PCs: actual owner process kill/reopen, preserved valid lease, recovery after expiry and injected write/sync EIO/ENOSPC. Not physical power loss or external actuator fencing.')
    save(root/'owner-preflight.json',report)
    if report['status']!='passed':raise SystemExit(1)
    print('six-PC persistent owner preflight passed',flush=True)


if __name__=='__main__':main()
