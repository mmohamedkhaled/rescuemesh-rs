#!/usr/bin/env python3
"""Focused physical crash/restart, Raft variants, stress and directory trials.

Waits for the primary campaign lock, then uses the same owned binaries and ports.
No workloads overlap the performance campaign.
"""
import argparse
import fcntl
import json
from pathlib import Path
import subprocess
import time

from physical_campaign import Campaign


def plan():
    cases = []
    for repetition in range(1, 4):
        for engine in ['raft', 'paxos', 'direct']:
            cases.append(dict(engine=engine, scenario='crash', duration=14, repetition=repetition))
        cases.append(dict(engine='raft', scenario='transfer', duration=10, load_flags=['--transfer-at', '2'], repetition=repetition))
        for flag in ['--no-pre-vote', '--no-check-quorum']:
            cases.append(dict(engine='raft', scenario='failure', duration=12, victim=1, node_flags=[flag], repetition=repetition))
    for engine in ['raft', 'paxos', 'direct']:
        cases.append(dict(engine=engine, scenario='periodic', duration=18, config_flags=['--fault-period', '3000', '--fault-max', '1500'], repetition=1))
        cases.append(dict(engine=engine, scenario='stress', users=1000, duration=10, repetition=1))
        cases.append(dict(engine=engine, scenario='fast', users=66, duration=10, workers=8, effort=30, repetition=1))
    for index, case in enumerate(cases, 1):
        case.setdefault('users', 16)
        case.update(policy='metric', seed=2000+case['repetition'])
        case['id'] = f's{index:03d}-{case["engine"]}-{case["scenario"]}-r{case["repetition"]}'
    return cases


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, default=17401)
    args = parser.parse_args()
    root = Path(args.root).expanduser().resolve()
    with (root / 'campaign.lock').open('a') as lock:
        print('Waiting for the primary campaign to finish.', flush=True)
        fcntl.flock(lock, fcntl.LOCK_EX)
        progress = json.loads((root / 'evidence/progress.json').read_text())
        if progress.get('status') != 'completed':
            raise SystemExit('Primary campaign did not complete; preserve it for diagnosis.')
        campaign = Campaign(args)
        campaign.out = root / 'supplement-evidence'
        campaign.out.mkdir(exist_ok=True)
        cases = plan()
        args.total = len(cases)
        campaign.save(campaign.out / 'manifest.json', dict(plan=cases, port=args.port))
        campaign.preflight()
        results = []
        try:
            for case in cases:
                result_path = campaign.out / case['id'] / 'result.json'
                result = json.loads(result_path.read_text()) if result_path.exists() else campaign.run_trial(case)
                results.append(result)
                campaign.save(campaign.out / 'results.json', results)
                print(f'{len(results)}/{len(cases)} {case["id"]}: {result["status"]}', flush=True)
                if result['status'] != 'passed':
                    raise RuntimeError(str(result))
            # Directory queries/updates/recovery cross the physical client-to-server network.
            # Claim-listener tests already cross all six PCs in direct-mode workload trials.
            directory_cases = [
                ('query', ['--clients', '100,1000,5000', '--queries', '50']),
                ('converge', ['--clients', '1000', '--updates', '5', '--loss', '0,20']),
                ('recover', ['--clients', '1000', '--node', '2', '--silence-ms', '4000']),
            ]
            directory_results = []
            for name, options in directory_cases:
                case = dict(id='directory-' + name, engine='direct', scenario='directory')
                campaign.start(case)
                destination = campaign.out / case['id']
                destination.mkdir(exist_ok=True)
                command = [campaign.binary('direct', 'rm-dirbench'), '--nodes', campaign.nodes, name, *options, '--runs', '3', '--out', str(destination), '--seed', '4411']
                campaign.save(destination / 'command.json', command)
                with (destination / 'output.txt').open('w') as output:
                    result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, timeout=600)
                (destination / 'check.txt').write_text(campaign.ctl('dir', 'check', check=False))
                campaign.stop()
                directory_results.append(dict(name=name, returncode=result.returncode))
                campaign.save(campaign.out / 'directory-results.json', directory_results)
                print(f'Directory {name}: exit {result.returncode}', flush=True)
                if result.returncode:
                    raise RuntimeError('Directory benchmark did not pass')
            campaign.save(campaign.out / 'progress.json', dict(status='completed', completed=len(results), total=len(cases), directory_benchmarks=len(directory_results)))
        finally:
            campaign.stop()


if __name__ == '__main__':
    main()
