#!/usr/bin/env python3
"""Autonomous, deadline-bounded physical campaign. Run on PC-04, never locally.

One subprocess owns each trial. A separate guard enforces the deadline and host
capacity even if the supervisor hangs. All process matching uses this exact root.
"""
import argparse
import concurrent.futures
import csv
import fcntl
import hashlib
import json
import os
from pathlib import Path
import random
import shlex
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

from physical_campaign import Campaign, CLOUD, CLIENTS, complete_check
from physical_performance import Performance
from physical_resilience import Resilience
from physical_topology import Topology, matrix as topology_matrix
from physical_watchdog import PROBE

HOSTS = CLOUD + CLIENTS


def save(path, value):
    path = Path(path)
    # The independent guard and supervisor may publish the same cleanup record.
    # A shared .tmp name can disappear under the other writer's rename.
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w',dir=path.parent,prefix=path.name+'.',suffix='.tmp',delete=False) as stream:
            temporary=Path(stream.name)
            stream.write(json.dumps(value,indent=2)+'\n')
        temporary.replace(path)
    finally:
        if temporary is not None:temporary.unlink(missing_ok=True)


def heartbeat(root, phase, **extra):
    save(root/'heartbeat.json',dict(time=time.time(),phase=phase,**extra))


def block(repetition):
    """A balanced round; startup/collection count toward the configured window."""
    cases = []
    for engine in ['raft', 'paxos', 'direct']:
        common = dict(engine=engine, workers=2, seed_resources=3000,
                      resource_clients=1000, node_flags=['--snapshot-every', '2000'],
                      config_flags=['--lease-ms', '500', '--retain-ms', '5400000'],
                      policy='metric', effort=300, warmup=10, sample_ms=1000,
                      repetition=repetition, seed=31000 + repetition, victim=(repetition-1)%3+1)
        for policy in ['metric', 'random', 'static']:
            for users in [4, 128, 512]:
                cases.append(dict(common, policy=policy, users=users, duration=60, scenario='scale'))
        cases.append(dict(common, users=1024, duration=180, scenario='stress'))
        for scenario in ['crash-recovery', 'quorum-recovery']:
            cases.append(dict(common, users=128, duration=90, scenario=scenario, fault_at=20, fault_duration=8))
        for scenario in ['partition', 'asymmetric', 'one-way', 'delay-loss-duplicate', 'rolling-restart', 'full-restart']:
            cases.append(dict(common, users=16, duration=90, scenario=scenario, warmup=5, runner='resilience'))
        for scenario in ['imbalance', 'cpu', 'chaos', 'forced-snapshot']:
            cases.append(dict(common, users=16, duration=60, scenario=scenario, runner='native'))
        # One hour of uninterrupted load per engine per round, with bounded rate
        # and 90-minute retention so the final inventory still covers the run.
        cases.append(dict(common, users=8, duration=3600, scenario='soak', effort=3000,
                          all_client_flags=['--think-ms', '100']))
    for t in topology_matrix(1):
        t.pop('id')
        t.update(repetition=repetition, seed=32000+repetition, runner='topology')
        cases.append(t)
    random.Random(20261103 + repetition).shuffle(cases)
    # Exercise the protocol-specific snapshot contract before the longer matrix.
    snapshots = [next(t for t in cases if t['scenario']=='forced-snapshot' and t['engine']==engine)
                 for engine in ['raft','paxos','direct']]
    other = [t for t in cases if t['scenario'] not in ['forced-snapshot','soak']]
    soaks = [next(t for t in cases if t['scenario']=='soak' and t['engine']==engine)
             for engine in ['raft','paxos','direct']]
    # Spread sustained load across the round instead of postponing every soak
    # until after all stress/fault cases. Preserve every condition exactly once.
    ordered = list(snapshots)
    for i, soak in enumerate(soaks):
        ordered.extend(other[i*len(other)//3:(i+1)*len(other)//3])
        ordered.append(soak)
    return ordered


def performance_finding(path, result):
    """Fail closed: only independently verified load-request failures can continue.

    This does not infer the client error type from latency. The request remains
    failed, and its deadline is unchanged. Safety, evidence and runner errors stop.
    """
    decision = dict(trial=result.get('id'), continue_campaign=False, time=time.time(),
                    original_status=result.get('status'), reasons=[], raw_checks=[])
    try:
        assert result['status']=='failed', 'not a failed trial'
        assert result['scenario'] in ['stress','scale','soak'], 'not a load-only condition'
        assert result.get('runner') is None, 'specialized runner requires investigation'
        assert not result.get('error') and not result.get('collection_error'), 'runner or collection error'
        assert result.get('failed_requests',0)>0, 'no request-failure finding'
        assert result.get('verification_error') == 'Raw arithmetic, request failure, or direct-outcome acknowledgement check failed', 'unrecognized verification failure'
        nodes = json.loads((path/'nodes-after.json').read_text())
        assert len(nodes)==3 and all(n and n['ready'] and not n['silent'] for n in nodes), 'peers not ready/unfenced'
        assert all(set(n['eligible'])=={1,2,3} for n in nodes), 'complete eligibility missing'
        assert complete_check((path/'check.txt').read_text(),result['engine']=='direct'), 'convergence/outcome check failed'
        # Recompute from CSV rather than trusting the generic failed-result label.
        import contextlib
        import io
        from verify_run import check
        for client in range(1,4):
            directory = path/f'client{client}'
            summary = json.loads((directory/'summary.json').read_text())
            assert summary.get('accept_conflicts')==0 and summary.get('take_unacked')==0, 'outcome conflict or missing acknowledgement'
            with contextlib.redirect_stdout(io.StringIO()) as output:
                valid, failed, late, unmet, incidents = check(str(directory))
            decision['raw_checks'].append(dict(client=client, arithmetic_ok=valid, failed=failed,
                                              late=late, unmet=unmet, incidents=incidents, detail=output.getvalue().strip(),
                                              requests_sha256=hashlib.sha256((directory/'requests.csv').read_bytes()).hexdigest()))
            assert valid, 'raw arithmetic disagrees'
        assert sum(c['failed'] for c in decision['raw_checks'])==result['failed_requests'], 'failed-count mismatch'
        decision.update(continue_campaign=True, classification='verified-load-request-failures',
                        reasons=['Raw arithmetic, three-peer convergence and acknowledgement checks pass; failed requests remain findings.'])
    except Exception as error:
        decision['reasons'].append(str(error))
    return decision


def focused_block():
    """One finite critical-path campaign; snapshot compatibility is tested first."""
    cases = []
    dimensions = [
        dict(scenario='forced-snapshot', runner='native', users=16, duration=30),
        dict(scenario='scale', users=4, duration=20),
        dict(scenario='scale', users=512, duration=20),
        dict(scenario='stress', users=1024, duration=40),
        dict(scenario='crash-recovery', users=128, duration=40, fault_at=10, fault_duration=5),
        dict(scenario='quorum-recovery', users=128, duration=40, fault_at=10, fault_duration=5),
        dict(scenario='partition', runner='resilience', users=16, duration=25),
        dict(scenario='delay-loss-duplicate', runner='resilience', users=16, duration=25),
        dict(scenario='full-restart', runner='resilience', users=16, duration=25),
        dict(scenario='soak', users=8, duration=90, effort=3000,
             all_client_flags=['--think-ms','100']),
    ]
    for dimension in dimensions:
        for engine in ['raft','paxos','direct']:
            common = dict(engine=engine, policy='metric', workers=2, seed_resources=3000,
                          resource_clients=1000, node_flags=['--snapshot-every','2000'],
                          config_flags=['--lease-ms','500','--retain-ms','1800000'],
                          effort=300, warmup=3, sample_ms=500, repetition=1,
                          seed=41001, victim=3)
            cases.append(dict(common, **dimension))
    return cases


def ssh():
    return ['ssh', '-i', str(Path.home()/'.ssh/rescuemesh_rs'), '-o', 'BatchMode=yes',
            '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=5',
            '-o', 'ServerAliveInterval=5', '-o', 'ServerAliveCountMax=2']


def hosts_probe(root, stop=False):
    code = PROBE.replace("cpu=list(map", "disk=__import__('shutil').disk_usage(root);\ncpu=list(map")
    code = code.replace("dict(available_kb=", "dict(disk_free_bytes=disk.free,available_kb=")
    def run(host):
        try:
            p = subprocess.run(ssh()+[host, shlex.join(['python3', '-c', code, str(root), 'stop' if stop else 'probe'])],
                               text=True, capture_output=True, timeout=20, check=True)
            return dict(host=host, reachable=True, **json.loads(p.stdout))
        except Exception as error:
            return dict(host=host, reachable=False, error=str(error))
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        return list(pool.map(run, HOSTS))


def cleanup(root):
    first = hosts_probe(root, True)
    time.sleep(1)
    after = hosts_probe(root)
    # SIGKILL only processes proven to belong to the exact root, after grace.
    for h in after:
        if h.get('processes'):
            code = "import os,signal,pathlib; root="+repr(str(root))+"\n"
            for p in h['processes']:
                code += "try:\n a=pathlib.Path('/proc/"+str(p['pid'])+"/cmdline').read_bytes().split(b'\\0'); assert (a[0].decode().startswith(root+'/') or (len(a)>1 and a[1].decode()==root+'/tools/frame_proxy.py')); os.kill("+str(p['pid'])+",signal.SIGKILL)\nexcept (FileNotFoundError,AssertionError,ProcessLookupError):pass\n"
            subprocess.run(ssh()+[h['host'], 'python3 -c '+shlex.quote(code)], timeout=20, capture_output=True)
    after = hosts_probe(root)
    result = dict(time=time.time(), terminated=first, after=after,
                  clean=all(h['reachable'] and not h['processes'] for h in after))
    save(root/'cleanup-latest.json', result)
    return result


def worker(args):
    t = json.loads(Path(args.trial).read_text())
    a = SimpleNamespace(root=str(args.root), port=args.port, total=1, repeats=1)
    kind = t.get('runner')
    c = Topology(a) if kind == 'topology' else Resilience(a) if kind == 'resilience' else Campaign(a) if kind == 'native' else Performance(a)
    try:
        r = c.trial(t) if kind == 'topology' else c.run_trial(t)
        return int(r['status'] != 'passed')
    finally:
        c.stop()


def report(root, status):
    rows = []
    for p in sorted((root/'evidence').glob('*/result.json')):
        r = json.loads(p.read_text())
        # Native verify_run independently validates CSV arithmetic for each
        # trial. Do not average client percentiles or count clients as repeats.
        summaries = [json.loads(s.read_text()) for s in p.parent.glob('client*/summary.json')]
        r['client_summaries'] = summaries
        rows.append(r)
    totals = {k:sum(r.get(k, 0) for r in rows) for k in ['completed', 'failed_requests', 'answered_late', 'unmet_plans']}
    groups = {}
    for r in rows:
        key = f"{r['engine']}/{r['scenario']}/{r.get('policy')}/u{r.get('users')}/n{r.get('server_count',3)}"
        groups.setdefault(key, []).append(r)
    summary = dict(status=status, generated_unix_s=time.time(), totals=totals, executions=len(rows),
                   passed=sum(r['status']=='passed' for r in rows), failed=sum(r['status']!='passed' for r in rows),
                   schedule=json.loads((root/'schedule.json').read_text()),
                   conditions={k:dict(executions=len(v), passed=sum(r['status']=='passed' for r in v),
                                      throughput_each=[r.get('throughput') for r in v]) for k,v in groups.items()},
                   scope='Physical SIGKILL/restart, scoped user-space peer proxies, static membership. No power-loss, disk-full, Byzantine, or dynamic-membership proof. Direct owner restart fencing remains open. Runtime includes startup, collection, audits and cooling intervals.')
    save(root/'report/summary.json', summary)
    hours = summary['schedule']['hours']
    text = '# ' + ('Focused physical campaign' if summary['schedule'].get('profile')=='focused' else f'Autonomous {hours:g}-hour physical campaign') + '\n\n'
    text += f"Status: **{status}**. {len(rows)} executions, {summary['passed']} passed, {summary['failed']} findings.\n\n"
    text += f"Native measured completions: {totals['completed']:,}; failed requests: {totals['failed_requests']:,}; late replies: {totals['answered_late']:,}; unmet plans: {totals['unmet_plans']:,}.\n\n"
    text += 'Late and unmet replies are separate outcomes and remain visible even when a trial passes convergence checks. Missing/aborted trials are not passing trials.\n\n'
    text += '| Condition | Executions | Passed | Throughput per execution (req/s) |\n|---|---:|---:|---|\n'
    for k,v in summary['conditions'].items():
        text += f"| {k} | {v['executions']} | {v['passed']} | "+', '.join('n/a' if x is None else f'{x:.1f}' for x in v['throughput_each'])+' |\n'
    text += '\n'+summary['scope']+'\n\nRaw requests, native per-client percentile summaries, sampled resource counters, convergence checks, exact commands, fault events and stopped WALs remain under `evidence/`. Native storage replay runs after the workload window and is reported separately in `storage-audit.json`.\n'
    (root/'report/report.md').write_text(text)
    return summary


def guard(args):
    root = args.root
    misses = 0
    while True:
        schedule = json.loads((root/'schedule.json').read_text())
        state_path = root/'status.json'
        state = json.loads(state_path.read_text()) if state_path.exists() else {}
        samples = hosts_probe(root)
        with (root/'guard-samples.jsonl').open('a') as f:
            f.write(json.dumps(dict(time=time.time(), hosts=samples))+'\n')
        reachable = all(s['reachable'] for s in samples)
        misses = 0 if reachable else misses+1
        reason = None
        if any(s['reachable'] and (s['available_kb'] < 1536*1024 or s['disk_free_bytes'] < 30*1024**3) for s in samples):
            reason = 'capacity-guard'
        if misses >= 3:
            reason = 'three-consecutive-host-probe-failures'
        if (root/'STOP').exists():
            reason = 'operator-stop'
        if (root/'guard-stop.json').exists():
            reason = reason or json.loads((root/'guard-stop.json').read_text()).get('reason')
        if time.time() >= schedule['deadline_unix_s'] and reason is None:
            reason = 'deadline'
        parent = Path(f'/proc/{args.controller_pid}/cmdline')
        alive = parent.exists() and str(root).encode() in parent.read_bytes()
        if not alive and state.get('status') not in ['completed', 'completed-with-findings', 'cancelled', 'aborted']:
            reason = reason or 'supervisor-exit'
        if state.get('status') in ['finalizing', 'completed', 'completed-with-findings', 'cancelled', 'aborted']:
            save(root/'guard-result.json', dict(reason='supervisor-finished-workload', time=time.time(), cleanup=cleanup(root)))
            return 0
        if reason:
            save(root/'guard-stop.json', dict(reason=reason, time=time.time()))
            clean = cleanup(root)
            # Supervisor gets a short chance to retain the interrupted case and
            # enter finalization. If hung, guard itself produces the report.
            for _ in range(6):
                if (root/'status.json').exists() and json.loads((root/'status.json').read_text()).get('status')=='finalizing':
                    break
                time.sleep(5)
            else:
                if alive:
                    os.kill(args.controller_pid, signal.SIGTERM)
                save(root/'status.json', dict(status='cancelled' if reason=='operator-stop' else 'aborted', reason=reason, cleanup=clean))
                report(root, 'aborted: '+reason)
            save(root/'guard-result.json', dict(reason=reason, time=time.time(), cleanup=clean))
            return 0
        time.sleep(10)


def wait_for_deadline(root, deadline):
    """An interrupted cooling interval must not certify a complete duration."""
    while True:
        if (root/'STOP').exists():
            return 'cancelled'
        if (root/'guard-stop.json').exists():
            try:
                reason=json.loads((root/'guard-stop.json').read_text()).get('reason')
                if reason=='deadline' and time.time()>=deadline:
                    return 'completed'
            except (OSError,ValueError):
                pass
            return 'aborted'
        if time.time() >= deadline:
            return 'completed'
        time.sleep(1)


def supervise(args):
    root = args.root
    lock = (root/'24h.lock').open('w')
    fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
    if (root/'schedule.json').exists():
        raise RuntimeError('Immutable schedule already exists: do not silently restart/relabel a run')
    (root/'report').mkdir(exist_ok=True)
    start = time.time()
    focused = args.profile == 'focused'
    planned = focused_block() if focused else None
    schedule = dict(started_unix_s=start, deadline_unix_s=start+args.hours*3600, hours=args.hours,
                    profile=args.profile, intended_trials=len(planned) if focused else None,
                    completion='finite planned matrix' if focused else 'repeat rounds until deadline',
                    storage_audit_timeout_s=300 if focused else 3600,
                    controller_pid=os.getpid(), boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
                    port=args.port, source_identities='source-identities.json',
                    stop_command='touch '+str(root/'STOP'), mechanism='detached setsid supervisor + independent deadline/capacity guard',
                    stop_on='safety/convergence finding, capacity floor, three probe failures, operator STOP, hard deadline',
                    continuation='fresh case IDs and clusters; no failed case is retried or hidden')
    schedule['continue_performance_findings'] = getattr(args,'continue_performance_findings',False)
    save(root/'schedule.json', schedule)
    env = SimpleNamespace(root=str(root), port=args.port, repeats=1)
    save(root/'status.json',dict(status='running',phase='preflight',completed=0,schedule=schedule))
    guard_log = (root/'guard.log').open('a')
    subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--root', str(root), '--guard', '--controller-pid', str(os.getpid())],
                     stdout=guard_log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
    manifest = dict(kind='focused-critical' if focused else 'autonomous', schedule=schedule,
                    cloud=CLOUD, clients=CLIENTS, port=args.port, plan=[])
    if focused:
        manifest['intended_plan'] = planned
    save(root/'evidence/manifest.json', manifest)
    results = []
    sequence = 0
    final = 'completed'
    try:
        heartbeat(root,'preflight')
        Performance(env).preflight()
        round_no = 0
        while time.time() < schedule['deadline_unix_s']-180:
            round_no += 1
            admitted = 0
            for t in (planned if focused else block(round_no)):
                if (root/'guard-stop.json').exists() or (root/'STOP').exists():
                    final = 'cancelled' if (root/'STOP').exists() else 'aborted'
                    break
                remaining = schedule['deadline_unix_s']-time.time()
                if remaining < t['duration']+t.get('warmup',0)+180:
                    continue
                sequence += 1
                admitted += 1
                t['id'] = f"{sequence:04d}-{t['engine']}-{t['scenario']}-{t.get('policy','metric')}-r{round_no}"
                manifest['plan'].append(t)
                save(root/'evidence/manifest.json', manifest)
                path = root/'evidence'/t['id']; path.mkdir()
                save(path/'scheduled-trial.json', t)
                save(root/'status.json', dict(status='running', schedule=schedule, completed=len(results), current=t))
                print(f"Starting {t['id']} ({remaining/3600:.2f} h remaining)", flush=True)
                with (path/'worker.log').open('w') as log:
                    p = subprocess.Popen([sys.executable, str(Path(__file__).resolve()), '--root', str(root), '--port', str(args.port), '--trial', str(path/'scheduled-trial.json')], stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
                    timeout = min(schedule['deadline_unix_s'], time.time()+t['duration']+t.get('warmup',0)+300)
                    heartbeat(root,'trial',trial=t['id'],worker_pid=p.pid,worker_deadline_unix_s=timeout)
                    last_pulse=time.time()
                    while p.poll() is None and time.time()<timeout and not (root/'guard-stop.json').exists() and not (root/'STOP').exists():
                        if time.time()-last_pulse>=10:
                            heartbeat(root,'trial',trial=t['id'],worker_pid=p.pid,worker_deadline_unix_s=timeout)
                            last_pulse=time.time()
                        time.sleep(1)
                    if p.poll() is None:
                        os.killpg(p.pid, signal.SIGTERM)
                        try:p.wait(timeout=10)
                        except subprocess.TimeoutExpired:os.killpg(p.pid, signal.SIGKILL)
                        cleanup(root)
                rp = path/'result.json'
                r = json.loads(rp.read_text()) if rp.exists() else dict(t, status='aborted', error='Worker ended without result', ended=time.time())
                if not rp.exists():save(rp,r)
                results.append(r)
                save(root/'evidence/results.json', results)
                report(root, 'running')
                heartbeat(root,'collection',trial=t['id'])
                clean = cleanup(root)
                if r['status']!='passed' or not clean['clean']:
                    if clean['clean'] and schedule['continue_performance_findings']:
                        decision = performance_finding(path,r)
                        save(path/'continuation-decision.json',decision)
                        if decision['continue_campaign']:
                            print(f"Retaining failed trial {t['id']}; continuing after independent evidence checks",flush=True)
                            continue
                    final = 'aborted'
                    break
            else:
                if focused or not admitted:
                    break
                continue
            break
        # Do not call a safety-stopped short run a completed configured window.
        if time.time()<schedule['deadline_unix_s']-180 and final=='completed-with-findings':
            final='aborted'
        if focused and final=='completed' and len(results)!=len(planned):
            final='aborted'
            save(root/'budget-exhausted.json',dict(executed=len(results),planned=len(planned),
                                                 reason='Not all focused cases fit before the workload deadline'))
        if final=='completed' and not focused:
            save(root/'status.json',dict(status='running',phase='deadline-cooling',completed=len(results),schedule=schedule))
            final=wait_for_deadline(root,schedule['deadline_unix_s'])
        if final=='completed' and any(r['status']!='passed' for r in results):
            final='completed-with-findings'
    except Exception as error:
        final='aborted'
        save(root/'supervisor-error.json',dict(error=repr(error),time=time.time()))
    finally:
        save(root/'status.json',dict(status='finalizing',outcome=final,completed=len(results),schedule=schedule))
        heartbeat(root,'finalizing')
        cleanup(root)
        # Heavy read-only replay runs after all physical load stops.
        audit_code = 1
        try:
            with (root/'storage-audit.log').open('w') as log:
                audit = subprocess.run([sys.executable,str(root/'tools/physical_storage_audit.py'),'--evidence',str(root/'evidence'),
                                    '--direct-binary',str(root/'direct/target/release/rm-audit-log'),
                                    '--raft-binary',str(root/'raft/target/release/rm-audit-log'),
                                    '--out',str(root/'report/storage-audit.json'),'--applied-prefix-on-gap'],stdout=log,stderr=subprocess.STDOUT,timeout=schedule['storage_audit_timeout_s'])
            audit_code = audit.returncode
        except Exception as error:
            save(root/'report/storage-audit-error.json',dict(error=repr(error)))
        if audit_code and final=='completed':final='completed-with-findings'
        report(root,final)
        save(root/'status.json',dict(status=final,completed=len(results),schedule=schedule,finished_unix_s=time.time(),storage_audit_returncode=audit_code))
    return int(final not in ['completed'])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',type=Path,required=True);p.add_argument('--port',type=int,default=17901)
    p.add_argument('--profile',choices=['autonomous','focused'],default='autonomous')
    p.add_argument('--hours',type=float);p.add_argument('--trial');p.add_argument('--guard',action='store_true');p.add_argument('--controller-pid',type=int)
    p.add_argument('--continue-performance-findings',action='store_true',help='Retain failed load cases and continue only after independent CSV, convergence and acknowledgement checks')
    a=p.parse_args();a.root=a.root.resolve()
    if a.hours is None:a.hours=.5 if a.profile=='focused' else 24
    if not a.root.name.startswith('rescuemesh-rs-campaign-') or not 0<a.hours<=24 or not 1024<=a.port<=65520:p.error('dedicated root, hours in (0,24], valid port required')
    return worker(a) if a.trial else guard(a) if a.guard else supervise(a)


if __name__=='__main__':raise SystemExit(main())
