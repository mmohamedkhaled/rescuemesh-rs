#!/usr/bin/env python3
"""Repeat every Raft recovery condition after correcting only its status index."""
import argparse
from physical_performance import Performance, matrix


class StatusRetest(Performance):
    kind='physical-raft-status-diagnostic-retest'

    def plan(self):
        trials=[t for t in matrix(self.args.repeats) if t['engine']=='raft' and t['scenario'].endswith('-recovery')]
        for i,t in enumerate(trials,1):
            t['source_trial']=t['id']
            t['diagnostic_variant']='state-machine-applied-index'
            t['id']=f'{i:04d}-'+t['id'].split('-',1)[1]
        return trials


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--root',required=True);p.add_argument('--port',type=int,default=17801);p.add_argument('--repeats',type=int,default=3)
    a=p.parse_args();c=StatusRetest(a)
    try:raise SystemExit(c.run())
    finally:c.stop()


if __name__=='__main__':main()
