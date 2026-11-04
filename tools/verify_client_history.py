#!/usr/bin/env python3
"""Collect TCP client histories and independently check the completion contract.

Local semantic regression, not a physical performance measurement. Never uses
campaign ports or processes. Raft needs its historical native binaries supplied
explicitly; the current native build supports Paxos and Direct.
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path
import signal
import subprocess
import time

from check_client_history import check


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(engine, binaries, history_binary, out, base, keys, seed, scenario):
    out.mkdir(parents=True, exist_ok=False)
    nodes = ','.join(f'127.0.0.1:{base+i}' for i in range(1, 4))
    cluster = ','.join(f'{i}=127.0.0.1:{base+i}' for i in range(1, 4))
    procs = []
    logs = []
    driver = None

    def ctl(*args):
        return subprocess.check_output([str(binaries/'rm-ctl'), '--nodes', nodes, *args], text=True, timeout=10)

    def start_nodes():
        for i in range(1, 4):
            data = out/f'node{i}'
            data.mkdir(exist_ok=True)
            log = (data/'stderr.log').open('a')
            logs.append(log)
            argv = [str(binaries/'rm-node'), '--id', str(i), '--cluster', cluster,
                    '--data', str(data), '--workers', '2', '--snapshot-every', '20', '--keep-tail', '10']
            if engine == 'direct':
                argv += ['--resources', 'directory']
            procs.append(subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT))

    def ready():
        until = time.monotonic() + 30
        while time.monotonic() < until:
            try:
                states = json.loads(ctl('json'))
                if len(states) == 3 and all(s and s['ready'] and len(s['eligible']) == 3 for s in states):
                    return states
            except (ValueError, subprocess.SubprocessError):
                pass
            if any(p.poll() is not None for p in procs):
                raise RuntimeError('native node exited before readiness')
            time.sleep(.1)
        raise RuntimeError('cluster did not become ready')

    def stop_nodes(sig):
        for p in procs:
            if p.poll() is None:
                p.send_signal(sig)
        for p in procs:
            p.wait(timeout=10)
        procs.clear()

    try:
        start_nodes()
        save(out/'nodes-before.json', ready())
        ctl('config', '--policy', 'metric', '--effort', '10', '--retain-ms', '900000')
        if engine != 'direct':
            subprocess.run([str(binaries/'rm-load'), '--nodes', nodes, 'seed', '--resources', '100'],
                           stdout=subprocess.DEVNULL, check=True, timeout=30)
        argv = [str(history_binary), '--nodes', nodes, '--out', str(out/'client'),
                '--keys', str(keys), '--seed', str(seed), '--fault', scenario if scenario in ('silence', 'chaos') else 'none']
        if scenario == 'wal-restart':
            argv.append('--pause-for-restart')
        if engine == 'raft':
            # The historical Raft API serves authoritative reads at its leader;
            # its middleware multicasts to all peers rather than redirecting a
            # connection made only to a follower.
            argv.append('--multicast-reads')
        log = (out/'client.log').open('w')
        logs.append(log)
        driver = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT)
        if scenario == 'wal-restart':
            until = time.monotonic() + 120
            while not (out/'client/ready-for-restart.json').exists():
                if driver.poll() is not None or time.monotonic() > until:
                    raise RuntimeError('driver failed before restart gate')
                time.sleep(.05)
            # Direct acknowledges ahead of background recording. Its contract is
            # checked across restart only after every outcome was recorded.
            if engine == 'direct':
                until = time.monotonic() + 30
                while True:
                    states = json.loads(ctl('json'))
                    if len(states) == 3 and all(s and s['log_backlog'] == 0 and s['requests_open'] == 0
                            and s['confirmed'] == keys and sum(n for _, n in s['completed_by_node']) == keys for s in states):
                        break
                    if time.monotonic() > until:
                        raise RuntimeError('Direct background recording did not drain')
                    time.sleep(.1)
            save(out/'restart-before.json', json.loads(ctl('json')))
            stop_nodes(signal.SIGKILL)
            start_nodes()
            save(out/'restart-after.json', ready())
            (out/'client/resume-after-restart').touch()
        if driver.wait(timeout=180):
            raise RuntimeError('history recorder exited unsuccessfully')
        history = out/'client/history.jsonl'
        events = [json.loads(line) for line in history.read_text().splitlines()]
        result = check(events)
        result['input_sha256'] = digest(history)
        save(out/'history-check.json', result)
        if result['status'] != 'passed' or result['pending_operations'] or not result['raw_inputs_verified']:
            raise RuntimeError('semantic history failed: ' + result['status'])
        summary = json.loads((out/'client/summary.json').read_text())
        if summary['request_errors'] or result['successful_submits'] < 2*keys or result['successful_reads'] < 4*keys:
            raise RuntimeError('history had availability findings or insufficient coverage')
        # Deliberately corrupt a real read after its successful submit. The
        # independent checker must reject the resulting client-visible history.
        mutant = copy.deepcopy(events)
        acknowledged = {}
        calls = {}
        corrupted = False
        for e in mutant:
            if e['type'] == 'invoke':
                calls[e['op_id']] = e
            elif e['type'] == 'ok':
                invocation = calls[e['op_id']]
                key = invocation['key']
                if invocation['kind'] == 'submit':
                    acknowledged[key] = e['time_ns']
                elif key in acknowledged and invocation['time_ns'] > acknowledged[key] and e['value']['completed']:
                    e['value'] = dict(completed=False, result=dict(Status='Unknown'))
                    corrupted = True
                    break
        negative = check(mutant)
        if not corrupted or negative['status'] != 'violation':
            raise RuntimeError('checker did not catch a stale-read mutation of the native history')
        save(out/'negative-control.json', dict(mutation='completed read after acknowledgement replaced with not-completed',
                                               status=negative['status'], caught=True))
        save(out/'nodes-after.json', json.loads(ctl('json')))
        result = dict(status='passed', engine=engine, scenario=scenario, seed=seed, keys=keys,
                      read_routing='multicast' if engine == 'raft' else 'single-peer',
                      operations=result['operations'], uncertain_submits=result['uncertain_submits'],
                      stale_read_negative_control_caught=True,
                      restart_contract='Direct after background recording drains; consensus methods after successful replies',
                      binaries={p.name:digest(p) for p in [binaries/'rm-node', binaries/'rm-ctl', history_binary]},
                      scope='Local TCP semantic regression; not six-PC performance or general service linearizability')
        save(out/'verification.json', result)
        return result
    finally:
        if driver and driver.poll() is None:
            driver.kill()
            driver.wait(timeout=10)
        stop_nodes(signal.SIGKILL)
        for log in logs:
            log.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binaries', type=Path, default=Path('target/release'))
    p.add_argument('--raft-binaries', type=Path, help='historical native Raft binaries, including its matching rm-history')
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--keys', type=int, default=6)
    p.add_argument('--seeds', type=int, default=2)
    p.add_argument('--engines', nargs='+', choices=['raft', 'paxos', 'direct'], default=['paxos', 'direct'])
    p.add_argument('--scenarios', nargs='+', choices=['baseline', 'silence', 'chaos', 'wal-restart'],
                   default=['baseline', 'silence', 'chaos', 'wal-restart'])
    a = p.parse_args()
    if not 1 <= a.keys <= 128 or not 1 <= a.seeds <= 100:
        p.error('keys/seeds out of range')
    if 'raft' in a.engines and not a.raft_binaries:
        p.error('--raft-binaries is required for the historical Raft engine')
    out = a.out.resolve()
    out.mkdir(exist_ok=False, parents=True)
    binaries = a.binaries.resolve()
    results = []
    for engine in a.engines:
        for scenario in a.scenarios:
            for seed in range(1, a.seeds+1):
                ident = f'{engine}-{scenario}-s{seed}'
                native = a.raft_binaries.resolve() if engine == 'raft' else binaries
                result = run(engine, native, native/'rm-history', out/ident, 29200, a.keys, seed, scenario)
                results.append(result)
                save(out/'verification.json', dict(status='running', results=results))
                print(ident, 'passed', flush=True)
    save(out/'verification.json', dict(status='passed', results=results))


if __name__ == '__main__':
    main()
