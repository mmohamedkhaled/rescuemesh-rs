#!/usr/bin/env python3
"""Check quorum completions against delivered WAL write/sync failures.

Keep a successful client's recorder alive while storage fails, then restart from
the same WAL and check its acknowledged results. Separate new writes during the
all-node fault must not receive quorum-backed completion replies.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import time

from check_client_history import check


def save(path, value):
    path.write_text(json.dumps(value, indent=2)+'\n')


def run(binary, library, out, operation, error, engine='paxos'):
    out.mkdir(exist_ok=False)
    base = 29400
    addresses = ','.join(f'127.0.0.1:{base+i}' for i in range(1, 4))
    cluster = ','.join(f'{i}=127.0.0.1:{base+i}' for i in range(1, 4))
    gate = out/'fault-enabled'
    delivered = out/'io-events.jsonl'
    logs = []
    nodes = []
    drivers = []

    def ctl(*args):
        return subprocess.check_output([str(binary/'rm-ctl'), '--nodes', addresses, *args], text=True, timeout=10)

    def start_nodes():
        for i in range(1, 4):
            data = out/f'node{i}'
            data.mkdir(exist_ok=True)
            log = (data/'stderr.log').open('a')
            logs.append(log)
            env = dict(os.environ, LD_PRELOAD=str(library), RM_IO_FAULT_ROOT=str(out), RM_IO_FAULT_FILE='log.bin',
                RM_IO_FAULT_GATE=str(gate), RM_IO_FAULT_LOG=str(delivered), RM_IO_FAULT_OP=operation, RM_IO_FAULT_ERRNO=error)
            p = subprocess.Popen([str(binary/'rm-node'), '--id', str(i), '--cluster', cluster, '--data', str(data),
                '--workers', '2', '--snapshot-every', '2000'], env=env, stdout=log, stderr=subprocess.STDOUT)
            nodes.append(p)
        until = time.monotonic()+30
        while time.monotonic() < until:
            try:
                states = json.loads(ctl('json'))
                if len(states) == 3 and all(s and s['ready'] and len(s['eligible']) == 3 for s in states):
                    return states
            except (subprocess.SubprocessError, ValueError):
                pass
            time.sleep(.1)
        raise RuntimeError('cluster failed to become ready')

    def driver(name, seed, pause=False):
        log = (out/f'{name}.log').open('w')
        logs.append(log)
        argv = [str(binary/'rm-history'), '--nodes', addresses, '--out', str(out/name), '--keys', '1', '--seed', str(seed)]
        if pause:
            argv.append('--pause-for-restart')
        else:
            argv += ['--deadline-ms', '1000']
        if engine == 'raft':
            argv.append('--multicast-reads')
        p = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT)
        drivers.append(p)
        return p

    def stop_nodes():
        for p in nodes:
            if p.poll() is None:
                p.kill()
        for p in nodes:
            p.wait(timeout=10)
        nodes.clear()

    try:
        save(out/'nodes-before.json', start_nodes())
        ctl('config', '--effort', '10', '--retain-ms', '900000')
        subprocess.run([str(binary/'rm-load'), '--nodes', addresses, 'seed', '--resources', '30'], check=True, stdout=subprocess.DEVNULL, timeout=30)
        acknowledged = driver('acknowledged', 11, pause=True)
        until = time.monotonic()+45
        while not (out/'acknowledged/ready-for-restart.json').exists():
            if acknowledged.poll() is not None or time.monotonic() > until:
                raise RuntimeError('baseline did not obtain and retain an acknowledged completion')
            time.sleep(.05)
        original_pids = {p.pid for p in nodes}
        gate.touch()
        faulted = driver('during-fault', 12)
        if faulted.wait(timeout=30):
            raise RuntimeError('fault recorder failed')
        events = [json.loads(line) for line in (out/'during-fault/history.jsonl').read_text().splitlines()]
        fault_history = check(events)
        save(out/'during-fault-check.json', fault_history)
        if fault_history['status'] != 'passed' or fault_history['successful_submits']:
            raise RuntimeError('new incident received a completion while every WAL was failing')
        actual = [json.loads(line) for line in delivered.read_text().splitlines()]
        if {e['pid'] for e in actual} != original_pids:
            raise RuntimeError('storage fault did not reach all three native nodes')
        expected_errno = 5 if error == 'EIO' else 28
        if not all(e['errno'] == expected_errno and e['operation'] == operation for e in actual):
            raise RuntimeError('fault delivery differs from declared condition')
        stop_nodes()
        gate.unlink()
        save(out/'nodes-recovered.json', start_nodes())
        (out/'acknowledged/resume-after-restart').touch()
        if acknowledged.wait(timeout=45):
            raise RuntimeError('baseline recorder failed after recovery')
        events = [json.loads(line) for line in (out/'acknowledged/history.jsonl').read_text().splitlines()]
        recovered = check(events)
        save(out/'acknowledged-check.json', recovered)
        summary = json.loads((out/'acknowledged/summary.json').read_text())
        if recovered['status'] != 'passed' or recovered['pending_operations'] or summary['request_errors']:
            raise RuntimeError('acknowledged result did not survive later storage faults and restart')
        result = dict(status='passed', engine=engine, operation=operation, errno=error, fault_events=len(actual), faulted_nodes=len(original_pids),
            successful_new_submits_during_all_node_storage_failure=0, acknowledged_result_survived=True,
            scope='Local native consensus nodes, scoped injected storage syscall errors and actual original-WAL process restart. Not power loss.')
        save(out/'verification.json', result)
        return result
    finally:
        for p in drivers:
            if p.poll() is None:
                p.kill()
            p.wait(timeout=10)
        stop_nodes()
        for log in logs:
            log.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binaries', type=Path, default=Path('target/release'))
    p.add_argument('--out', type=Path, required=True)
    p.add_argument('--engine', choices=['paxos','raft'], default='paxos')
    a = p.parse_args()
    out = a.out.resolve()
    out.mkdir(exist_ok=False, parents=True)
    source = Path(__file__).with_name('io_fault.c').resolve()
    library = out/'io_fault.so'
    subprocess.run(['cc', '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', str(source), '-o', str(library), '-ldl'], check=True)
    results = []
    for operation in ['write', 'sync']:
        for error in ['EIO', 'ENOSPC']:
            result = run(a.binaries.resolve(), library, out/f'{operation}-{error}', operation, error, a.engine)
            results.append(result)
            save(out/'verification.json', dict(status='running', results=results))
            print(operation, error, 'passed', flush=True)
    save(out/'verification.json', dict(status='passed', results=results,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        binary_sha256={name:hashlib.sha256((a.binaries/name).read_bytes()).hexdigest() for name in ['rm-node','rm-history','rm-ctl']}))


if __name__ == '__main__':
    main()
