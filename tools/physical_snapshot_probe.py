#!/usr/bin/env python3
"""Force physical Paxos snapshot recovery by observing actual compaction progress."""
import argparse
import fcntl
import json
from pathlib import Path

from physical_campaign import Campaign


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',required=True)
    parser.add_argument('--port',type=int,default=17401)
    args=parser.parse_args()
    root=Path(args.root).expanduser().resolve()
    with (root/'campaign.lock').open('a') as lock:
        print('Waiting for primary and focused campaigns.',flush=True)
        fcntl.flock(lock,fcntl.LOCK_EX)
        for name in ['evidence','supplement-evidence']:
            if json.loads((root/name/'progress.json').read_text()).get('status')!='completed':
                raise SystemExit(f'{name} did not complete; preserve it for diagnosis')
        campaign=Campaign(args)
        campaign.out=root/'snapshot-fenced-evidence'
        campaign.out.mkdir(exist_ok=True)
        cases=[dict(id=f'snapshot-fenced-{engine}-r{rep}',engine=engine,scenario='forced-snapshot',
                    duration=30,repetition=rep,users=16,policy='metric',seed=3000+rep)
               for rep in range(1,4) for engine in ['paxos','direct']]
        args.total=len(cases)
        campaign.save(campaign.out/'manifest.json',dict(kind='forced-snapshot',fenced=True,plan=cases,port=args.port))
        campaign.preflight()
        try:
            for case in cases:
                path=campaign.out/case['id']/'result.json'
                result=json.loads(path.read_text()) if path.exists() else campaign.run_trial(case)
                campaign.results.append(result)
                campaign.save(campaign.out/'results.json',campaign.results)
                print(f'{len(campaign.results)}/{len(cases)} {case["id"]}: {result["status"]}',flush=True)
                if result['status']!='passed':
                    raise RuntimeError(str(result))
            campaign.save(campaign.out/'progress.json',dict(status='completed',completed=len(cases),total=len(cases)))
        finally:
            campaign.stop()


if __name__=='__main__':
    main()
