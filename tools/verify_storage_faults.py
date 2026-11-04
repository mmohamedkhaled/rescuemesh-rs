#!/usr/bin/env python3
"""Inject real EIO/ENOSPC returns in scoped owner processes, without filling disks.

These are Linux process/filesystem-boundary injections, not physical power cuts.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--binary', type=Path, default=Path('target/release/rm-owner-check'))
    p.add_argument('--out', type=Path, required=True)
    a = p.parse_args()
    out = a.out.resolve()
    out.mkdir(exist_ok=False, parents=True)
    source = Path(__file__).with_name('io_fault.c').resolve()
    library = out/'io_fault.so'
    subprocess.run(['cc', '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', str(source), '-o', str(library), '-ldl'], check=True)
    results = []
    for operation in ['write', 'sync']:
        for error in ['EIO', 'ENOSPC']:
            case = out/f'{operation}-{error}'
            env = dict(os.environ, LD_PRELOAD=str(library), RM_IO_FAULT_ROOT=str(case/'state'),
                RM_IO_FAULT_FILE='owners.next', RM_IO_FAULT_GATE=str(out/'fault-enabled'),
                RM_IO_FAULT_LOG=str(case/'fault-events.jsonl'), RM_IO_FAULT_OP=operation, RM_IO_FAULT_ERRNO=error)
            with (out/f'{operation}-{error}.log').open('w') as log:
                subprocess.run([str(a.binary.resolve()), '--out', str(case), '--inject-io-failure'],
                               env=env, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=40)
            result = json.loads((case/'io-fault-verification.json').read_text())
            events = [json.loads(line) for line in (case/'fault-events.jsonl').read_text().splitlines()]
            expected_errno = 5 if error == 'EIO' else 28
            assert events and all(e['operation'] == operation and e['errno'] == expected_errno for e in events)
            results.append(result)
            print(operation, error, 'passed', flush=True)
    report = dict(status='passed', results=results,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        binary_sha256=hashlib.sha256(a.binary.read_bytes()).hexdigest(),
        scope='Scoped Linux write/sync EIO and ENOSPC returns with delivered-event proof and no successful grant. No real disk filled or physical power cut.')
    (out/'verification.json').write_text(json.dumps(report, indent=2)+'\n')


if __name__ == '__main__':
    main()
