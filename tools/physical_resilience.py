#!/usr/bin/env python3
"""Directional peer partitions, restarts, and mixed-workload physical campaigns.

Run on the lab control PC. Uses campaign-owned frame proxies and existing
pinned binaries. Does not touch the host network, packages, or old evidence.
"""
import argparse
import concurrent.futures
import fcntl
import json
from pathlib import Path
import random
import shlex
import subprocess
import time

from physical_campaign import Campaign, CLOUD, CLIENTS


def matrix(repeats):
    plan = []
    for rep in range(1, repeats + 1):
        block = []
        for engine in ['raft', 'paxos', 'direct']:
            for victim in [1, 2, 3]:
                block.append(dict(engine=engine, scenario='partition', victim=victim, duration=22))
            for scenario in ['asymmetric', 'one-way', 'delay-loss-duplicate', 'rolling-restart', 'full-restart', 'mixed-soak']:
                block.append(dict(engine=engine, scenario=scenario, victim=rep % 3 + 1, duration=60 if scenario == 'mixed-soak' else 26))
        random.Random(9411 + rep).shuffle(block)
        plan.extend(dict(t, policy='metric', users=4, effort=400, repetition=rep, seed=9000+rep,
                         offer_ratio=.15 if t['scenario'] == 'mixed-soak' else 0,
                         config_flags=['--lease-ms', '5000'], node_flags=['--snapshot-every', '1000']) for t in block)
    for i, trial in enumerate(plan, 1):
        trial['id'] = f"{i:04d}-{trial['engine']}-{trial['scenario']}-v{trial['victim']}-r{trial['repetition']}"
    return plan


class Resilience(Campaign):
    def __init__(self, args):
        super().__init__(args)
        self.proxies = []
        self.commands = {}
        self.dest = None

    def node_command(self, trial, node, data, flags):
        cluster = ','.join(f'{i}={h}:{self.args.port}' if i == node else f'{i}=127.0.0.1:{self.args.port+10+i}' for i, h in enumerate(CLOUD, 1))
        command = [self.binary(trial['engine'], 'rm-node'), '--id', str(node), '--cluster', cluster, '--data', str(data), *flags]
        self.commands[node] = command
        return command

    def proxy_control(self, node, rules=None):
        socket = self.root / 'p' / f"{self.current['id'][:4]}-n{node}.sock"
        command = {} if rules is None else dict(rules=rules)
        argv = ['python3', str(self.root / 'tools/frame_proxy.py'), '--socket', str(socket), '--command', json.dumps(command)]
        return json.loads(self.remote(CLOUD[node-1], shlex.join(argv)).stdout)

    def start(self, trial):
        self.current = trial
        self.dest = self.out / trial['id']
        def launch(item):
            node, host = item
            data = self.root / 'proxy-data' / trial['id'] / f'node{node}'
            socket = self.root / 'p' / f"{trial['id'][:4]}-n{node}.sock"
            argv = ['python3', str(self.root / 'tools/frame_proxy.py'), '--socket', str(socket), '--seed', str(trial['seed']*10+node)]
            for target, ip in enumerate(CLOUD, 1):
                if target != node:
                    argv += ['--route', f'{target}:{self.args.port+10+target}:{ip}:{self.args.port}']
            script = f'mkdir -p {shlex.quote(str(data))} && (setsid {shlex.join(argv)} >{shlex.quote(str(data / "stderr.log"))} 2>&1 </dev/null & echo $!)'
            return host, int(self.remote(host, script).stdout.strip()), socket
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(launch, item) for item in enumerate(CLOUD, 1)]
            errors = []
            for future in concurrent.futures.as_completed(futures):
                try:
                    self.proxies.append(future.result())
                except Exception as error:
                    errors.append(error)
            if errors:
                raise RuntimeError('Partial proxy launch: '+str(errors))
        for _ in range(30):
            try:
                [self.proxy_control(n) for n in [1,2,3]]
                break
            except (RuntimeError, ValueError):
                time.sleep(.1)
        else:
            raise RuntimeError('Proxy control sockets did not become ready')
        result = super().start(trial)
        self.save(self.dest / 'node-commands.json', self.commands)
        return result

    def stop(self):
        if self.proxies and self.dest:
            try:
                self.save(self.dest / 'proxy-final.json', {str(n): self.proxy_control(n) for n in [1,2,3]})
            except Exception as error:
                self.save(self.dest / 'proxy-collection-error.json', dict(error=str(error)))
        super().stop()
        for host, pid, data in self.proxies:
            self.remote(host, f"if test -r /proc/{pid}/cmdline && tr '\\0' ' ' </proc/{pid}/cmdline | grep -F -- {shlex.quote(str(data))} >/dev/null; then kill {pid}; fi", check=False)
        self.proxies.clear()

    def set_links(self, rules):
        return {str(n): self.proxy_control(n, rules.get(n, {})) for n in [1,2,3]}

    def kill_node(self, node):
        host, pid, data = next(item for item in self.owned if item[0] == CLOUD[node-1])
        self.remote(host, f"test -r /proc/{pid}/cmdline && tr '\\0' ' ' </proc/{pid}/cmdline | grep -F -- {shlex.quote(str(data))} >/dev/null && kill -KILL {pid}")
        self.owned.remove((host, pid, data))
        return dict(node=node, host=host, pid=pid, data=str(data), signal='SIGKILL', time=time.time())

    def restart_node(self, node):
        data = self.root / 'node-data' / self.current['id'] / f'node{node}'
        command = self.commands[node]
        host = CLOUD[node-1]
        pid = int(self.remote(host, f'(setsid {shlex.join(command)} >>{shlex.quote(str(data / "stderr.log"))} 2>&1 </dev/null & echo $!)').stdout.strip())
        self.owned.append((host, pid, data))
        return dict(node=node, host=host, pid=pid, argv=command, time=time.time())

    def during_load(self, trial, dest):
        observations = []
        def observe(label):
            data = dict(label=label, time=time.time(), nodes=json.loads(self.ctl('json')))
            observations.append(data)
            self.save(dest / 'observations.json', observations)
            return data['nodes']
        time.sleep(4)
        observe('before-fault')
        scenario, victim = trial['scenario'], trial['victim']
        if scenario in ['partition', 'asymmetric', 'one-way', 'delay-loss-duplicate']:
            rules = {n: {} for n in [1,2,3]}
            for source in [1,2,3]:
                for target in [1,2,3]:
                    if source == target:
                        continue
                    blocked = (scenario == 'partition' and ((source == victim) != (target == victim))) or (scenario == 'one-way' and source == victim) or (scenario == 'asymmetric' and (source, target) in [(1,2),(2,3),(3,1)])
                    if blocked:
                        rules[source][str(target)] = dict(blocked=True)
                    if scenario == 'delay-loss-duplicate':
                        rules[source][str(target)] = dict(delay_ms=40, drop_permille=50, dup_permille=100)
            self.save(dest / 'fault-start.json', self.set_links(rules))
            time.sleep(2)
            first = observe('fault-settled')
            time.sleep(3)
            last = observe('fault-still-active')
            self.save(dest / 'fault-end.json', self.set_links({}))
            if scenario == 'partition':
                key = 'commit' if trial['engine'] == 'raft' else 'chosen_upto'
                assert first[victim-1][key] == last[victim-1][key], 'isolated minority advanced its log'
                majority = [i for i in range(3) if i != victim-1]
                assert max(last[i][key] for i in majority) > max(first[i][key] for i in majority), 'majority did not advance during the partition'
        elif scenario in ['rolling-restart', 'full-restart']:
            events = []
            if scenario == 'full-restart':
                for node in [1,2,3]:
                    events.append(self.kill_node(node))
                self.save(dest / 'restart-events.json', events)
                time.sleep(3)
                for node in [1,2,3]:
                    events.append(self.restart_node(node))
                    self.save(dest / 'restart-events.json', events)
            else:
                for node in [1,2,3]:
                    events.append(self.kill_node(node))
                    self.save(dest / 'restart-events.json', events)
                    time.sleep(1)
                    events.append(self.restart_node(node))
                    self.save(dest / 'restart-events.json', events)
                    deadline = time.monotonic()+25
                    while True:
                        states = observe(f'node-{node}-restarted')
                        if len(states) == 3 and all(s and s['ready'] and len(s['eligible']) == 3 for s in states):
                            break
                        if time.monotonic() > deadline:
                            raise RuntimeError('rolling recovery did not finish before next crash')
                        time.sleep(.5)
        elif scenario == 'mixed-soak':
            for policy in ['random', 'static', 'metric']:
                time.sleep(12)
                (dest / f'policy-{policy}.txt').write_text(self.ctl('config', '--policy', policy, '--effort', trial['effort']))
                observe(f'policy-{policy}')
        observe('after-fault')

    def plan(self):
        return matrix(self.args.repeats)

    def run(self):
        lock = (self.root / 'resilience.lock').open('w')
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan = self.plan()
        self.args.total = len(plan)
        manifest = dict(kind=getattr(self, 'kind', 'directional-physical-resilience'), repeats=self.args.repeats, cloud=CLOUD, clients=CLIENTS, port=self.args.port, plan=plan)
        path = self.out / 'manifest.json'
        if path.exists() and json.loads(path.read_text()) != manifest:
            raise RuntimeError('Existing plan differs; use a fresh root')
        self.save(path, manifest)
        self.preflight()
        for trial in plan:
            result_path = self.out / trial['id'] / 'result.json'
            result = json.loads(result_path.read_text()) if result_path.exists() else self.run_trial(trial)
            self.results.append(result)
            self.save(self.out / 'results.json', self.results)
            print(f'{len(self.results)}/{len(plan)} {trial["id"]}: {result["status"]} {result.get("error", "")} {result.get("verification_error", "")}', flush=True)
            if result['status'] != 'passed':
                break
        failures = sum(r['status'] != 'passed' for r in self.results)
        self.save(self.out / 'progress.json', dict(status='completed' if len(self.results) == len(plan) and not failures else 'failed', total=len(plan), completed=len(self.results), failures=failures))
        return int(bool(failures) or len(self.results) != len(plan))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, default=17501)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 100 or not 1024 <= args.port <= 65521:
        parser.error('invalid repeats/port')
    campaign = Resilience(args)
    try:
        raise SystemExit(campaign.run())
    finally:
        campaign.stop()


if __name__ == '__main__':
    main()
