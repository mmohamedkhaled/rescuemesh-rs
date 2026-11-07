#!/usr/bin/env python3
"""Repeat every direct condition after correcting snapshot outcome diagnostics.

Uses newly built source, full inventory completion gates, and five-minute
retention. Preserves the original diagnostic findings and their raw evidence.
"""
import argparse
import json
from pathlib import Path
import time

from physical_resilience import Resilience, matrix


class InventoryRetest(Resilience):
    kind = 'direct-inventory-retest'

    def plan(self):
        trials = [t for t in matrix(self.args.repeats) if t['engine'] == 'direct']
        for trial in trials:
            trial['config_flags'] += ['--retain-ms', '300000']
            trial['source_trial'] = trial['id']
            trial['diagnostic_variant'] = 'snapshot-restored outcomes included; complete inventory required; retain 300000 ms'
        return trials


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', required=True)
    parser.add_argument('--port', type=int, default=17501)
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.repeats <= 100 or not 1024 <= args.port <= 65521:
        parser.error('invalid repeats or port')
    campaign = InventoryRetest(args)
    try:
        raise SystemExit(campaign.run())
    finally:
        campaign.stop()


if __name__ == '__main__':
    main()
