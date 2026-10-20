"""Finish an audit after its queued campaigns, preserving all checks and failing on disagreement."""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import time

from audit_campaigns import api, write

ROOT=Path(__file__).resolve().parent.parent


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence',type=Path,required=True)
    parser.add_argument('--wait-for',type=Path,required=True)
    parser.add_argument('--base',default='http://127.0.0.1:8765')
    parser.add_argument('--post-fix-plan',type=Path,help='Focused affected-condition repetitions after rebuilding binaries')
    args=parser.parse_args()
    while True:
        try:
            audit=json.loads(args.wait_for.read_text(encoding='utf-8'))
            if audit.get('finished'):break
        except FileNotFoundError:pass
        time.sleep(15)
    api(args.base,'/api/cluster/stop',{})
    status=dict(started=time.time(),stage='pre-vote-deadline-regression')
    write(args.evidence/'finalization.json',status)
    with (args.evidence/'pre-vote-deadline-regression.log').open('w',encoding='utf-8') as output:
        subprocess.run(['cargo','test','--release','--lib','a_real_election_gets_a_fresh_timeout_after_delayed_pre_votes',
                        '--','--nocapture'],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,check=True)
    status.update(stage='build-auditor')
    write(args.evidence/'finalization.json',status)
    # Copied sources may retain old mtimes. Force Cargo to observe the changed engine sources.
    native_names=['rm-node.exe','rm-load.exe','rm-dashboard-bridge.exe']
    revisions=dict(before_build={name:hashlib.sha256((ROOT/'target/release'/name).read_bytes()).hexdigest()
                                for name in native_names})
    for source in ['src/node.rs','src/raft/mod.rs']:(ROOT/source).touch()
    subprocess.run(['cargo','build','--release','--bins'],cwd=ROOT,check=True)
    revisions.update(rebuilt_at=time.time(),
        after_build={name:hashlib.sha256((ROOT/'target/release'/name).read_bytes()).hexdigest() for name in native_names},
        source_sha256={name:hashlib.sha256((ROOT/name).read_bytes()).hexdigest()
                       for name in ['src/node.rs','src/raft/mod.rs','src/bin/rm-load.rs']})
    write(args.evidence/'native-revisions.json',revisions)

    if args.post_fix_plan:
        status.update(stage='focused-post-fix-campaigns')
        write(args.evidence/'finalization.json',status)
        subprocess.run([sys.executable,'-B','dashboard/audit_campaigns.py','--plan',str(args.post_fix_plan),
                        '--out',str(args.evidence/'post-fix'),'--base',args.base],cwd=ROOT,check=True)
        proof_path=args.evidence/'election-fix-verification.json'
        if proof_path.exists():
            proof=json.loads(proof_path.read_text())
            proof.update(focused_performance_retest='completed',focused_audit='post-fix/audit.json')
            write(proof_path,proof)
        api(args.base,'/api/cluster/stop',{})
    # Index sessions by the copied first node event; do not guess a cluster from directory timestamps.
    sessions={}
    for session in (ROOT/'dashboard/runtime/clusters').iterdir():
        path=session/'node1/events.jsonl'
        if path.exists():
            with path.open(encoding='utf-8') as stream:signature=stream.readline().strip()
            if signature:sessions[signature]=session
    audits=[json.loads(p.read_text()) for p in args.evidence.glob('*/audit.json')]
    campaign_ids={c['id'] for a in audits for c in a['campaigns'] if c.get('verified')}
    run_ids={c['run'] for a in audits for c in a['checks'] if c['campaign'] in campaign_ids}
    for audit in audits:
        for check in audit['checks']:
            if check['run'] not in run_ids:continue
            manifest=json.loads((ROOT/'dashboard/runtime/runs'/check['run']/'manifest.json').read_text())
            summary=manifest['summary']
            assert check['late']==summary['answered_late'], f'Late-answer counter disagrees: {check["run"]}'
            assert check['unmet']==summary['unmet_plans'], f'Unmet-plan counter disagrees: {check["run"]}'
    binary=ROOT/'target/release/rm-audit-log.exe'
    status.update(stage='retained-log-audits',total_runs=len(run_ids),done=0)
    write(args.evidence/'finalization.json',status)
    with (args.evidence/'retained-log-audit.jsonl').open('w',encoding='utf-8') as output:
        for run_id in sorted(run_ids):
            with (ROOT/'dashboard/runtime/runs'/run_id/'node1-events.jsonl').open(encoding='utf-8') as stream:
                signature=stream.readline().strip()
            session=sessions[signature]
            result=subprocess.run([str(binary),*[str(session/f'node{n}/raft') for n in range(1,4)]],
                capture_output=True,text=True,cwd=ROOT)
            for line in result.stdout.splitlines():
                value=json.loads(line);value['run']=run_id
                output.write(json.dumps(value)+'\n')
            output.flush()
            if result.returncode:raise RuntimeError(f'Log audit failed for {run_id}: {result.stdout} {result.stderr}')
            status['done']+=1
            if status['done']%30==0:
                write(args.evidence/'finalization.json',status)
                print(f'LOG AUDIT {status["done"]}/{len(run_ids)}',flush=True)
    status.update(stage='protocol-scenarios')
    write(args.evidence/'finalization.json',status)
    with (args.evidence/'protocol-console.log').open('w',encoding='utf-8') as output:
        subprocess.run([sys.executable,'-B','dashboard/audit_protocol.py','--out',str(args.evidence/'protocol'),
                        '--base',args.base],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,check=True)
    status.update(stage='regression-tests')
    write(args.evidence/'finalization.json',status)
    with (args.evidence/'regression-tests.log').open('w',encoding='utf-8') as output:
        for command in [['cargo','test','--release','--','--test-threads=1'],['cargo','fmt','--check'],
                        [sys.executable,'-B','-m','unittest','discover','-s','dashboard','-p','test_server.py','-v'],
                        ['node','--check','dashboard/static/app.js']]:
            output.write('COMMAND '+repr(command)+'\n');output.flush()
            subprocess.run(command,cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,check=True)
    status.update(stage='report')
    write(args.evidence/'finalization.json',status)
    subprocess.run([sys.executable,'-B','dashboard/audit_report.py','--evidence',str(args.evidence),
                    '--out','docs/dashboard-audit-2026-10-20'],cwd=ROOT,check=True)
    status.update(stage='complete',finished=time.time())
    write(args.evidence/'finalization.json',status)
    print('AUDIT FINALIZATION COMPLETE',flush=True)


if __name__=='__main__':main()
