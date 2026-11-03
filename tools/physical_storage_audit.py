#!/usr/bin/env python3
"""Read-only native replay audits of collected, stopped physical node storage."""
import argparse
import concurrent.futures
import hashlib
import json
import re
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--direct-binary', type=Path, default=Path('target/release/rm-audit-log'))
    parser.add_argument('--raft-binary', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--applied-prefix-on-gap', action='store_true', help='Additionally check the observed applied prefix when full Paxos replay refuses a later tail gap')
    args = parser.parse_args()
    manifest = json.loads((args.evidence / 'manifest.json').read_text())
    cases = []
    for trial in manifest['plan']:
        if not (args.evidence / trial['id'] / 'result.json').exists():
            continue
        for node in range(1, trial.get('server_count', 3) + 1):
            cases.append((trial, node))
    def audit(item):
        trial, node = item
        raft = trial['engine'] == 'raft'
        directory = args.evidence / trial['id'] / f'node{node}' / ('raft' if raft else 'paxos')
        binary = (args.raft_binary if raft else args.direct_binary).resolve()
        result = subprocess.run([str(binary), str(directory)], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=120)
        values = []
        try:
            values = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
            for value in values:
                value['directory'] = str(directory.relative_to(args.evidence))
        except json.JSONDecodeError:
            pass
        # Native audit checks retained history only; file hashes retain evidence identity.
        hashes = {}
        for file in sorted(directory.rglob('*')):
            if file.is_file():
                digest = hashlib.sha256()
                with file.open('rb') as stream:
                    for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                        digest.update(chunk)
                hashes[str(file.relative_to(directory))] = dict(size=file.stat().st_size, sha256=digest.hexdigest())
        prefix = None
        if args.applied_prefix_on_gap and not raft and result.returncode and values and 'noncontiguous log' in values[0].get('error', ''):
            checks = (args.evidence / trial['id'] / 'check.txt').read_text()
            observed = re.search(rf'node {node} applied (\d+) hash (\w+)', checks)
            gap = re.search(r'noncontiguous log at (\d+) after (\d+)', values[0]['error'])
            if observed and gap and int(gap[2]) >= int(observed[1]):
                applied, expected_hash = int(observed[1]), int(observed[2], 16)
                limited = subprocess.run([str(binary), '--through', str(applied), str(directory)], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=120)
                try:
                    value = json.loads(limited.stdout)
                    value['directory'] = str(directory.relative_to(args.evidence))
                    matches = not limited.returncode and value.get('safe') is True and value.get('last_index') == applied and value.get('state_hash') == expected_hash
                    prefix = dict(observed_applied=applied, observed_hash=observed[2], matches_observed_state=matches, audit=value)
                except json.JSONDecodeError:
                    prefix = dict(matches_observed_state=False, error=limited.stdout)
        return dict(trial=trial['id'], engine=trial['engine'], node=node, returncode=result.returncode,
                    audit=values, files=hashes, applied_prefix=prefix, error=result.stdout if result.returncode else None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(audit, cases))
    failures = [r for r in results if r['returncode'] or not r['audit'] or not r['files'] or any(v.get('safe') is not True for v in r['audit'])]
    prefixes = [r for r in failures if (r.get('applied_prefix') or {}).get('matches_observed_state')]
    unresolved = len(failures) - len(prefixes)
    output = dict(stopped_nodes=len(results), full_replay_refusals=len(failures), verified_applied_prefixes=len(prefixes), unresolved_failures=unresolved,
                  scope='Native retained-history replay; compacted history is outside the audit. Full replay refusals remain explicit even if a separately observed applied prefix is verified.', results=results)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps({k:output[k] for k in ['stopped_nodes','full_replay_refusals','verified_applied_prefixes','unresolved_failures']}))
    return int(bool(unresolved))


if __name__ == '__main__':
    raise SystemExit(main())
