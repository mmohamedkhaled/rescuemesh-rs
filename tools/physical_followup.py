#!/usr/bin/env python3
"""After the pinned campaign stops, test the corrected source on all six PCs
and repeat the complete direct-mode matrix. Run on the control PC only.
ROOT/direct must already contain an exported source commit on all PCs, with
source-revision.txt. ROOT/raft contains the original pinned binaries.
"""
import argparse
import concurrent.futures
import json
from pathlib import Path
import re
import shlex
import subprocess
import time

from physical_campaign import CLOUD, CLIENTS
from physical_inventory_retest import InventoryRetest


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',required=True)
    parser.add_argument('--after',required=True,type=Path)
    parser.add_argument('--port',type=int,default=17501)
    parser.add_argument('--repeats',type=int,default=3)
    args=parser.parse_args()
    root=Path(args.root).expanduser().resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'):
        parser.error('dedicated root required')
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def save(name,data):
        path=root/name;tmp=path.with_suffix('.tmp');tmp.write_text(json.dumps(data,indent=2)+'\n');tmp.replace(path)
    while True:
        path=args.after/'evidence/progress.json'
        state=json.loads(path.read_text()) if path.exists() else {}
        save('followup-progress.json',dict(status='waiting-for-pinned-campaign',previous=state))
        if state.get('status')=='completed':break
        if state.get('status')=='failed':raise RuntimeError('Pinned runner stopped with a failure; preserve and diagnose first')
        time.sleep(5)
    save('followup-progress.json',dict(status='building-and-testing',hosts=CLOUD+CLIENTS))
    logs=root/'deploy-logs';logs.mkdir(exist_ok=True)
    def build(host):
        command=f'. "$HOME/.cargo/env" && cd {shlex.quote(str(root/"direct"))} && cargo build --locked --release --bins && cargo test --locked --release && rustc --version && sha256sum target/release/rm-node target/release/rm-load target/release/rm-ctl target/release/rm-audit-log'
        with (logs/f'{host}.txt').open('x') as file:
            result=subprocess.run(ssh+[host,command],stdout=file,stderr=subprocess.STDOUT,timeout=900)
        text=(logs/f'{host}.txt').read_text()
        passed=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',text)))
        if result.returncode or 'test result: FAILED' in text or not passed:
            raise RuntimeError(f'{host}: build / full suite failed; inspect saved log')
        identities={name:digest for digest,name in re.findall(r'^([0-9a-f]{64})  (target/release/\S+)$',text,re.M)}
        if len(identities)!=4:raise RuntimeError('Missing measured binary identities')
        revision=subprocess.check_output(ssh+[host,'cat '+shlex.quote(str(root/'direct/source-revision.txt'))],text=True).strip()
        return host,dict(passed=passed,binaries=identities,source_commit=revision)
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        identities=dict(pool.map(build,CLOUD+CLIENTS))
    save('source-identities.json',dict(hosts=identities,test_executions=sum(i['passed'] for i in identities.values())))
    save('followup-progress.json',dict(status='running-inventory-retest',physical_tests=sum(i['passed'] for i in identities.values())))
    campaign=InventoryRetest(args)
    try:
        code=campaign.run()
    finally:
        campaign.stop()
    save('followup-progress.json',dict(status='completed' if code==0 else 'failed',returncode=code))
    return code


if __name__=='__main__':raise SystemExit(main())
