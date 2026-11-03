#!/usr/bin/env python3
"""Quantitative physical performance campaign; run only from the lab controller.

Three server PCs, three client PCs. Scale means concurrent clients (membership
remains three). Fault trials alone route peer traffic through owned proxies.
All trials retain native requests and stopped storage; no result is discarded.
"""
import argparse
import json
import random
import shlex
import threading
import time

from physical_campaign import Campaign, CLOUD, CLIENTS
from physical_resilience import Resilience


def matrix(repeats=3):
    plan = []
    for rep in range(1, repeats + 1):
        block = []
        for engine in ['raft', 'paxos', 'direct']:
            for policy in ['metric', 'random', 'static']:
                for users in [4, 32, 128, 512]:
                    block.append(dict(engine=engine, policy=policy, users=users,
                                      scenario='scale', duration=20, warmup=5, effort=300))
            block.append(dict(engine=engine, policy='metric', users=1024,
                              scenario='stress', duration=90, warmup=10, effort=300))
            for fault in ['crash-recovery', 'quorum-recovery']:
                block.append(dict(engine=engine, policy='metric', users=128,
                                  scenario=fault, duration=50, warmup=5, effort=300,
                                  victim=(rep - 1) % 3 + 1, fault_at=12, fault_duration=6))
        random.Random(20261103 + rep).shuffle(block)
        plan.extend(dict(t, repetition=rep, seed=18000+rep) for t in block)
    for engine in ['raft', 'paxos', 'direct']:
        plan.append(dict(engine=engine, policy='metric', users=16, scenario='soak',
                         duration=600, warmup=10, effort=3000, repetition=1, seed=19001))
    for i, trial in enumerate(plan, 1):
        trial.update(workers=2, seed_resources=3000, resource_clients=1000,
                     config_flags=['--lease-ms', '500', '--retain-ms', '1800000'],
                     node_flags=['--snapshot-every', '2000'], sample_ms=500)
        trial['id'] = f"{i:04d}-{trial['engine']}-{trial['scenario']}-{trial['policy']}-u{trial['users']}-r{trial['repetition']}"
    return plan


class Performance(Resilience):
    kind = 'physical-performance-scale-stress-recovery-soak'

    def plan(self):
        return matrix(self.args.repeats)

    def preflight(self):
        super().preflight()
        for host in CLOUD:
            self.remote(host, 'test -r ' + shlex.quote(str(self.root / 'tools/frame_proxy.py')))

    def node_command(self, trial, node, data, flags):
        if trial['scenario'].endswith('-recovery'):
            return super().node_command(trial, node, data, flags)
        command = Campaign.node_command(self, trial, node, data, flags)
        self.commands[node] = command
        return command

    def start(self, trial):
        if trial['scenario'].endswith('-recovery'):
            return super().start(trial)
        self.dest = self.out / trial['id']
        result = Campaign.start(self, trial)
        self.save(self.dest / 'node-commands.json', self.commands)
        return result

    def during_load(self, trial, dest):
        # Marker is written by the native client after bootstrap, just before
        # spawning users. Newer markers correct elapsed setup time; older
        # retained markers have additional unmeasured setup uncertainty.
        # Clock offset, capture order and sampling uncertainty remain explicit.
        markers = {}
        deadline = time.monotonic() + 75
        while len(markers) != 3:
            for client, host in enumerate(CLIENTS, 1):
                if str(client) in markers:
                    continue
                path = self.root / 'client-data' / trial['id'] / f'client{client}/run-start.json'
                response = self.remote(host, 'cat ' + shlex.quote(str(path)), check=False)
                if not response.returncode:
                    markers[str(client)] = json.loads(response.stdout)
            if time.monotonic() > deadline:
                raise RuntimeError('Native load start marker missing after bootstrap')
            time.sleep(.1)
        self.save(dest / 'load-starts.json', markers)
        measured_start = max(m['load_started_unix_ms'] - m.get('load_elapsed_at_marker_ms', 0) + m['warmup_ms'] for m in markers.values()) / 1000
        events, health = [], []
        fault_started = fault_healed = False
        next_health = 0
        next_observation = 0
        victim = trial.get('victim')
        fault_time = healed_time = None
        while any(p.poll() is None for p in self.active_clients):
            now = time.time()
            if now >= next_health:
                def memory(host):
                    response = self.remote(host, "python3 -c " + shlex.quote(
                        "import json,pathlib; m={k:int(v.split()[0]) for k,v in (x.split(':',1) for x in pathlib.Path('/proc/meminfo').read_text().splitlines())}; "
                        "print(json.dumps({'available_kb':m['MemAvailable'],'total_kb':m['MemTotal']}))"))
                    return dict(host=host, **json.loads(response.stdout))
                samples = self.parallel(memory, CLOUD + CLIENTS)
                health.append(dict(time=time.time(), hosts=samples))
                self.save(dest / 'host-memory.json', health)
                if any(s['available_kb'] < 1024*1024 for s in samples):
                    raise RuntimeError('Capacity guard: less than 1 GiB available on a lab host')
                next_health = now + 5
            if trial['scenario'].endswith('-recovery'):
                if not fault_started and now >= measured_start + trial['fault_at']:
                    if trial['scenario'] == 'crash-recovery':
                        states = json.loads(self.ctl('json'))
                        if trial['engine'] == 'raft':
                            leaders = [s['id'] for s in states if s and str(s.get('role','')).lower() == 'leader']
                            if len(leaders) != 1:
                                raise RuntimeError('Expected exactly one Raft leader before crash')
                            victim = leaders[0]
                        events.append(dict(kind='before-fault', time=time.time(), nodes=states))
                        events.append(dict(kind='kill', **self.kill_node(victim)))
                    else:
                        rules = {n: {str(t):dict(blocked=True) for t in [1,2,3] if t != n} for n in [1,2,3]}
                        events.append(dict(kind='isolate-all-peers', time=time.time(), controls=self.set_links(rules)))
                    fault_time = time.time()
                    fault_started = True
                    self.save(dest / 'recovery-events.json', events)
                if fault_started and not fault_healed and now >= fault_time + trial['fault_duration']:
                    if trial['scenario'] == 'crash-recovery':
                        events.append(dict(kind='restart', **self.restart_node(victim)))
                    else:
                        events.append(dict(kind='restore-all-peers', time=time.time(), controls=self.set_links({})))
                    healed_time = time.time()
                    fault_healed = True
                    self.save(dest / 'recovery-events.json', events)
                if fault_started and now >= next_observation:
                    before = time.time()
                    nodes = json.loads(self.ctl('json'))
                    events.append(dict(kind='sample', requested_at=before, time=time.time(), completed_at=time.time(), nodes=nodes))
                    self.save(dest / 'recovery-events.json', events)
                    next_observation = time.time()+.25
            time.sleep(.05)
        if trial['scenario'].endswith('-recovery') and not fault_healed:
            raise RuntimeError('Load ended before the scheduled physical fault recovered')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, default=17601)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 10 or not 1024 <= args.port <= 65521:
        parser.error('invalid repeats/port')
    campaign = Performance(args)
    try:
        raise SystemExit(campaign.run())
    finally:
        campaign.stop()


if __name__ == '__main__':
    main()
