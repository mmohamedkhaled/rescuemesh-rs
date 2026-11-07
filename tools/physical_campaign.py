#!/usr/bin/env python3
"""Run isolated three-server/three-client trials from the lab control PC.

Sources/binaries must already exist at ROOT/{raft,direct} on all six PCs.
No package installation, global process killing, or existing data deletion.
Each trial retains node data, event logs, raw client CSVs, and its exact commands.
"""
import argparse
import concurrent.futures
import fcntl
import json
import os
from pathlib import Path
import random
import re
import shlex
import signal
import subprocess
import time

CLOUD = ['10.7.57.146', '10.7.57.18', '10.7.57.72']
CLIENTS = ['10.7.57.215', '10.7.57.225', '10.7.57.21']


def trace_command(trial, directory, node):
    """Opt-in v1 observers on current native binaries; historical Raft stays unchanged."""
    sample = trial.get('trace_sample_permille', 0)
    if type(sample) is not int or not 0 <= sample <= 1000:
        raise ValueError('trace_sample_permille must be an integer from 0 to 1000')
    if not sample: return []
    if trial['engine'] == 'raft':
        raise ValueError('Historical Raft binaries do not implement request tracing')
    return ['env', 'RM_TRACE_DIR='+str(directory), 'RM_TRACE_SAMPLE_PERMILLE='+str(sample), 'RM_TRACE_NODE='+str(node)]


def matrix(repeats):
    trials = []
    for rep in range(1, repeats + 1):
        block = []
        for engine in ['raft', 'paxos', 'direct']:
            for policy in ['metric', 'random', 'static']:
                for users in [4, 32, 128]:
                    block.append(dict(engine=engine, policy=policy, users=users, scenario='scale', duration=6))
                block.append(dict(engine=engine, policy=policy, users=16, scenario='imbalance', duration=10))
            for victim in [1, 2, 3]:
                block.append(dict(engine=engine, policy='metric', users=16, scenario='failure', victim=victim, duration=12))
            for scenario in ['chaos', 'cpu', 'snapshot', 'quorum']:
                block.append(dict(engine=engine, policy='metric', users=16, scenario=scenario, duration=12))
        random.Random(4411 + rep).shuffle(block)
        trials.extend(dict(t, repetition=rep, seed=1000 + rep) for t in block)
    for i, trial in enumerate(trials):
        trial['id'] = f"{i+1:04d}-{trial['engine']}-{trial['scenario']}-{trial['policy']}-u{trial['users']}-r{trial['repetition']}"
    return trials


def complete_check(check, direct=False):
    hashes = re.findall(r'node (\d+) applied (\d+) hash (\w+)', check)
    if len(hashes) != 3 or {n for n, _, _ in hashes} != {'1', '2', '3'} or len({(i,h) for _,i,h in hashes}) != 1 or 'DIVERGED' in check:
        return False
    if direct:
        counts = re.search(r'outcomes known: node 1 (\d+), node 2 (\d+), node 3 (\d+); on every node (\d+); recorded differently (\d+)', check)
        return bool(counts and len(set(map(int, counts.groups()[:4]))) == 1 and int(counts[5]) == 0 and 'OUTCOMES AGREE' in check)
    return 'CONSISTENT' in check


def snapshot_frontier(engine, status, require_fence=False):
    """Highest retained/accepted position, including work not yet applied.

    Raft's last log index and Paxos's highest seen slot are different API fields.
    Never substitute the applied index: that can falsely prove snapshot recovery.
    """
    fields = {'raft': 'last_index', 'paxos': 'max_slot_seen', 'direct': 'max_slot_seen'}
    if engine not in fields:
        raise ValueError(f'Unsupported snapshot engine: {engine}')
    field = fields[engine]
    if not isinstance(status, dict):
        raise ValueError(f'{engine} snapshot status is missing')
    values = {key: status.get(key) for key in [field, 'applied', 'base_index']}
    if any(type(value) is not int or value < 0 for value in values.values()):
        raise ValueError(f'{engine} snapshot status requires nonnegative integer {field}, applied and base_index')
    if not values['base_index'] <= values['applied'] <= values[field]:
        raise ValueError(f'{engine} snapshot status has inconsistent base/applied/{field} frontiers')
    if require_fence and status.get('silent') is not True:
        raise ValueError('Snapshot target must be fenced before its frontier is captured')
    return field, values[field]


class Campaign:
    def __init__(self, args):
        self.args = args
        self.root = Path(args.root).expanduser().resolve()
        if not self.root.name.startswith('rescuemesh-rs-campaign-'):
            raise ValueError('Use a dedicated rescuemesh-rs-campaign-* directory')
        self.out = self.root / 'evidence'
        self.out.mkdir(exist_ok=True)
        self.ssh = ['ssh', '-i', str(Path('~/.ssh/rescuemesh_rs').expanduser()), '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5', '-o', 'StrictHostKeyChecking=yes']
        self.owned = []
        self.active_clients = []
        self.results = []
        self.nodes = ','.join(f'{h}:{args.port}' for h in CLOUD)
        self.cluster = ','.join(f'{i}={h}:{args.port}' for i, h in enumerate(CLOUD, 1))
        self.current = None

    def remote(self, host, command, timeout=60, check=True):
        result = subprocess.run(self.ssh + [host, command], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
        if check and result.returncode:
            raise RuntimeError(f'{host}: {command}\n{result.stdout}')
        return result

    def parallel(self, fn, items):
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            return list(pool.map(fn, items))

    def binary(self, engine, name):
        return str(self.root / ('raft' if engine == 'raft' else 'direct') / 'target/release' / name)

    def ctl(self, *args, check=True):
        command = [self.binary(self.current['engine'], 'rm-ctl'), '--nodes', self.nodes, *map(str, args)]
        return subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=25, check=check).stdout

    def save(self, path, data):
        tmp = path.with_suffix('.tmp')
        tmp.write_text(json.dumps(data, indent=2) + '\n')
        tmp.replace(path)

    def stop(self):
        # Kill only the PID whose command line contains this campaign's exact data directory.
        for host, pid, data in self.owned:
            cmd = f"if test -r /proc/{pid}/cmdline && tr '\\0' ' ' </proc/{pid}/cmdline | grep -F -- {shlex.quote(str(data))} >/dev/null; then kill {pid}; fi"
            try:
                self.remote(host, cmd, check=False)
            except (OSError, subprocess.SubprocessError):
                pass
        self.owned.clear()

    def preflight(self):
        snapshots = {}
        for host in CLOUD + CLIENTS:
            snapshots[host] = self.remote(host, "hostname; uname -sr; lscpu; free -m; lsblk -d -o NAME,ROTA,SIZE,MODEL; date -u +%s.%N; timedatectl show -p NTPSynchronized; ss -ltn").stdout
            if self.remote(host, f"ss -H -ltn 'sport = :{self.args.port}'").stdout.strip():
                raise RuntimeError(f'Campaign port {self.args.port} is occupied on {host}')
            for engine in ['raft', 'direct']:
                self.remote(host, 'test -x ' + shlex.quote(self.binary(engine, 'rm-node')))
        self.save(self.out / 'environment.json', snapshots)

    def start(self, trial):
        self.current = trial
        trialdir = self.root / 'node-data' / trial['id']
        def launch(item):
            node, host = item
            data = trialdir / f'node{node}'
            flags = ['--system-cpu', '--workers', str(trial.get('workers', 2)), *trial.get('node_flags', [])]
            if trial['engine'] == 'direct':
                flags += ['--resources', 'directory']
            if trial['scenario'] in ['snapshot', 'forced-snapshot']:
                flags += ['--snapshot-every', '200']
            command = self.node_command(trial, node, data, flags)
            script = f'mkdir -p {shlex.quote(str(data))} && (setsid {shlex.join(command)} >{shlex.quote(str(data / "stderr.log"))} 2>&1 </dev/null & echo $!)'
            pid = int(self.remote(host, script).stdout.strip())
            return host, pid, data
        # Record each launch as it completes, so partial startup is also cleaned up.
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(launch, item) for item in enumerate(CLOUD, 1)]
            errors = []
            for future in concurrent.futures.as_completed(futures):
                try:
                    self.owned.append(future.result())
                except Exception as error:
                    errors.append(error)
            if errors:
                raise RuntimeError('Partial cluster startup: ' + '; '.join(map(str, errors)))
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            nodes = json.loads(self.ctl('json'))
            if len(nodes) == 3 and all(n and n['ready'] and len(n['eligible']) == 3 for n in nodes):
                return nodes
            time.sleep(.25)
        raise RuntimeError('Cluster did not become ready')

    def node_command(self, trial, node, data, flags):
        return trace_command(trial, Path(data)/"trace", str(node)) + [self.binary(trial['engine'], 'rm-node'), '--id', str(node), '--cluster', self.cluster, '--data', str(data), *flags]

    def during_load(self, trial, dest):
        """Optional isolated campaign extension, after all native clients launch."""

    def run_trial(self, trial):
        dest = self.out / trial['id']
        dest.mkdir(exist_ok=True)
        self.save(dest / 'trial.json', trial)
        record = dict(trial, status='running', started=time.time())
        self.save(self.out / 'progress.json', dict(total=self.args.total, completed=len(self.results), current=record))
        try:
            initial = self.start(trial)
            self.save(dest / 'nodes-before.json', initial)
            if trial['scenario'] == 'forced-snapshot':
                # Catch incompatible status APIs before launching load or killing a peer.
                self.save(dest / 'snapshot-status-preflight.json', [
                    dict(node=n['id'], field=snapshot_frontier(trial['engine'], n)[0],
                         frontier=snapshot_frontier(trial['engine'], n)[1]) for n in initial])
            effort = trial.get('effort', 100)
            (dest / 'config.txt').write_text(self.ctl('config', '--policy', trial['policy'], '--effort', effort, *trial.get('config_flags', [])))
            if trial['engine'] != 'direct':
                subprocess.run([self.binary(trial['engine'], 'rm-load'), '--nodes', self.nodes, 'seed', '--resources', str(trial.get('seed_resources', 1200)), '--seed', str(trial['seed'])], stdout=(dest / 'seed.txt').open('w'), stderr=subprocess.STDOUT, check=True, timeout=90)
            files = []
            processes = []
            commands = []
            for client, host in enumerate(CLIENTS, 1):
                remote_out = self.root / 'client-data' / trial['id'] / f'client{client}'
                command = [self.binary(trial['engine'], 'rm-load'), '--nodes', self.nodes, 'run', '--users', str(trial['users']), '--duration', str(trial['duration']), '--warmup', str(trial.get('warmup', 1)), '--resources', '0', '--offer-ratio', str(trial.get('offer_ratio', 0)), '--effort', str(effort), '--seed', str(trial['seed'] * 10 + client), '--run', str(trial['repetition']), '--label', trial['id'] + f'-c{client}', '--out', str(remote_out), '--sample-ms', str(trial.get('sample_ms', 500))]
                if trial['engine'] == 'direct':
                    command += ['--resource-clients', str(trial.get('resource_clients', 400)), '--claims-listen', f'0.0.0.0:{self.args.port+client}', '--claims-advertise', f'{host}:{self.args.port+client}']
                command = trace_command(trial, remote_out/"trace", f"client{client}") + command
                command += trial.get('all_client_flags', [])
                # One injector only; all three client streams observe the same physical fault.
                if client == 1:
                    command += trial.get('load_flags', [])
                    scenario = trial['scenario']
                    if scenario in ['failure', 'snapshot']:
                        command += ['--silence-at', '2', '--silence-node', str(trial.get('victim', 3)), '--silence-ms', '4000']
                    elif scenario == 'imbalance':
                        command += ['--slow-at', '2', '--slow-node', '3', '--slow-delay-ms', '60', '--slow-ms', '5000']
                    elif scenario == 'cpu':
                        command += ['--burn-at', '2', '--burn-node', '3', '--burn-threads', '4', '--burn-ms', '5000']
                    elif scenario == 'chaos':
                        command += ['--chaos-drop', '10', '--chaos-dup', '10']
                commands.append(dict(host=host, argv=command))
                file = (dest / f'client{client}.txt').open('w')
                files.append(file)
                process = subprocess.Popen(self.ssh + [host, shlex.join(command)], stdout=file, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(process)
            self.active_clients = processes
            self.save(dest / 'commands.json', commands)
            self.during_load(trial, dest)
            if trial['scenario'] in ['crash', 'forced-snapshot']:
                forced = trial['scenario'] == 'forced-snapshot'
                time.sleep(.5 if forced else 3)
                if forced:
                    # SSH startup can take hundreds of milliseconds. Fence peer processing first,
                    # then capture the highest slot it has seen, including unapplied/accepted work.
                    (dest / 'fence.txt').write_text(self.ctl('silence', '--node', 3, '--ms', 120000))
                    time.sleep(.25)
                before_crash = json.loads(self.ctl('json'))[2]
                if forced:
                    field, frontier = snapshot_frontier(trial['engine'], before_crash, require_fence=True)
                    proof = dict(engine=trial['engine'], frontier_field=field, offline_frontier=frontier,
                                 old_applied=before_crash['applied'], fenced_status=before_crash,
                                 **{'old_' + field: frontier})
                host, pid, data = next(item for item in self.owned if item[0] == CLOUD[2])
                guard = f"test -r /proc/{pid}/cmdline && tr '\\0' ' ' </proc/{pid}/cmdline | grep -F -- {shlex.quote(str(data))} >/dev/null && kill -KILL {pid}"
                self.remote(host, guard)
                self.save(dest / 'crash.json', dict(host=host, pid=pid, data=str(data), signal='SIGKILL', time=time.time()))
                if forced:
                    observations = []
                    deadline = time.monotonic() + 25
                    while True:
                        healthy = json.loads(self.ctl('json'))[:2]
                        observations.append(dict(time=time.time(), healthy=[dict(id=n['id'],applied=n['applied'],base_index=n['base_index']) for n in healthy]))
                        if len(healthy) == 2 and all(n['base_index'] > frontier for n in healthy):
                            break
                        if time.monotonic() >= deadline:
                            self.save(dest / 'forced-snapshot.json', dict(proof, observations=observations, crossed=False))
                            raise RuntimeError('Healthy peers did not compact beyond the offline peer within 25 s')
                        time.sleep(.5)
                    self.save(dest / 'forced-snapshot.json', dict(proof, observations=observations, crossed=True))
                else:
                    time.sleep(2)
                flags = ['--system-cpu', '--workers', str(trial.get('workers', 2)), *trial.get('node_flags', [])]
                if trial['engine'] == 'direct':
                    flags += ['--resources', 'directory']
                if forced:
                    flags += ['--snapshot-every', '200']
                command = [self.binary(trial['engine'], 'rm-node'), '--id', '3', '--cluster', self.cluster, '--data', str(data), *flags]
                newpid = int(self.remote(host, f'(setsid {shlex.join(command)} >>{shlex.quote(str(data / "stderr.log"))} 2>&1 </dev/null & echo $!)').stdout.strip())
                self.owned.remove((host, pid, data))
                self.owned.append((host, newpid, data))
                (dest / 'restart.json').write_text(json.dumps(dict(host=host, pid=newpid, argv=command, time=time.time()), indent=2))
            if trial['scenario'] == 'quorum':
                time.sleep(3)
                before = json.loads(self.ctl('json'))
                (dest / 'quorum-silence1.txt').write_text(self.ctl('silence', '--node', 1, '--ms', 4000))
                (dest / 'quorum-silence2.txt').write_text(self.ctl('silence', '--node', 2, '--ms', 4000))
                time.sleep(1)
                during1 = json.loads(self.ctl('json'))
                time.sleep(1)
                during2 = json.loads(self.ctl('json'))
                self.save(dest / 'quorum-observations.json', dict(before=before, during1=during1, during2=during2))
                # Direct plans may progress without quorum; chosen-log progress must stop for every engine.
                index = 'commit' if trial['engine'] == 'raft' else 'chosen_upto'
                a, b = during1[2][index], during2[2][index]
                record['minority_log_stopped'] = a == b
                if a != b:
                    raise RuntimeError(f'Minority log advanced: {a} -> {b}')
            for process in processes:
                if process.wait(timeout=trial['duration'] + 110):
                    raise RuntimeError('Native workload exited unsuccessfully; see client logs')
            self.active_clients = []
            for file in files:
                file.close()
            deadline = time.monotonic() + 45
            while True:
                check = self.ctl('check', check=False)
                nodes = json.loads(self.ctl('json'))
                good = len(nodes) == 3 and all(n and n['ready'] and not n['silent'] for n in nodes) and complete_check(check, trial['engine'] == 'direct')
                if trial['engine'] == 'direct':
                    good = good and 'OUTCOMES AGREE' in check
                if good or time.monotonic() >= deadline:
                    break
                time.sleep(.5)
            (dest / 'check.txt').write_text(check)
            self.save(dest / 'nodes-after.json', nodes)
            if not good:
                raise RuntimeError('Three-peer convergence/outcome check did not pass')
            if trial['engine'] == 'direct':
                (dest / 'direct.txt').write_text(self.ctl('direct'))
                (dest / 'directory.txt').write_text(self.ctl('dir', 'status'))
                (dest / 'query.txt').write_text(self.ctl('dir', 'query', '--kind', 'medic', '--zone', '7', '--limit', '5'))
            record['status'] = 'passed'
        except Exception as error:
            record.update(status='failed', error=str(error))
        finally:
            for process in self.active_clients:
                try:
                    process.wait(timeout=90)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGTERM)
            self.active_clients = []
            self.stop()
            # Collect before the next trial; no raw evidence is deleted or overwritten.
            try:
                def fetch_client(item):
                    client, host = item
                    local = dest / f'client{client}'
                    local.mkdir(exist_ok=True)
                    source = f'{host}:{self.root}/client-data/{trial["id"]}/client{client}/'
                    subprocess.run(['rsync', '-az', '-e', shlex.join(self.ssh), source, str(local) + '/'], check=True, timeout=90)
                    return local
                clientdirs = self.parallel(fetch_client, enumerate(CLIENTS, 1))
                verifier = self.root / 'direct/tools/verify_run.py'
                v = subprocess.run(['python3', str(verifier), *map(str, clientdirs)], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=45)
                (dest / 'verification.txt').write_text(v.stdout)
                summaries = [json.loads((d / 'summary.json').read_text()) for d in clientdirs]
                record.update(completed=sum(s['completed'] for s in summaries), failed_requests=sum(s['failed'] for s in summaries), throughput=sum(s['throughput'] for s in summaries), answered_late=sum(s.get('answered_late', 0) for s in summaries), unmet_plans=sum(s.get('unmet_plans', 0) for s in summaries))
                if v.returncode or record['failed_requests'] or any(s.get('accept_conflicts', 0) or s.get('take_unacked', 0) for s in summaries):
                    record.update(status='failed', verification_error='Raw arithmetic, request failure, or direct-outcome acknowledgement check failed')
                for node, host in enumerate(CLOUD, 1):
                    local = dest / f'node{node}'
                    local.mkdir(exist_ok=True)
                    subprocess.run(['rsync', '-az', '-e', shlex.join(self.ssh), f'{host}:{self.root}/node-data/{trial["id"]}/node{node}/', str(local) + '/'], check=True, timeout=90)
            except Exception as error:
                record.update(status='failed', collection_error=str(error))
            record['ended'] = time.time()
            self.save(dest / 'result.json', record)
        return record

    def run(self):
        lock = (self.root / 'campaign.lock').open('w')
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan = matrix(self.args.repeats)
        self.args.total = len(plan)
        manifest = dict(repeats=self.args.repeats, port=self.args.port, cloud=CLOUD, clients=CLIENTS, plan=plan)
        manifest_path = self.out / 'manifest.json'
        if manifest_path.exists() and json.loads(manifest_path.read_text()) != manifest:
            raise RuntimeError('Existing evidence has a different plan; use a new campaign directory')
        self.save(manifest_path, manifest)
        self.preflight()
        for trial in plan:
            result_path = self.out / trial['id'] / 'result.json'
            if result_path.exists():
                self.results.append(json.loads(result_path.read_text()))
                continue
            result = self.run_trial(trial)
            self.results.append(result)
            self.save(self.out / 'results.json', self.results)
            print(f'{len(self.results)}/{len(plan)} {trial["id"]}: {result["status"]} {result.get("error", "")} {result.get("verification_error", "")}', flush=True)
            # Preserve the first failure for diagnosis instead of continuing to stress a broken setup.
            if result['status'] != 'passed':
                break
        failures = sum(r['status'] != 'passed' for r in self.results)
        self.save(self.out / 'progress.json', dict(status='completed' if len(self.results) == len(plan) and not failures else 'failed', total=len(plan), completed=len(self.results), failures=failures))
        return int(bool(failures) or len(self.results) != len(plan))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--port', type=int, default=17401)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 100 or not 1024 <= args.port <= 65531:
        parser.error('repeats must be 1..100; port must leave space for three claim listeners')
    campaign = Campaign(args)
    def interrupted(signum, frame):
        raise KeyboardInterrupt(f'Signal {signum}')
    signal.signal(signal.SIGTERM, interrupted)
    try:
        raise SystemExit(campaign.run())
    finally:
        campaign.stop()


if __name__ == '__main__':
    main()
