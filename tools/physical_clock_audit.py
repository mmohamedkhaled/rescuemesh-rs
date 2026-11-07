#!/usr/bin/env python3
"""Bound relative host-clock offsets at sampled instants using SSH round trips.

This does not establish a continuous drift bound between samples. It writes
unmodified timestamp intervals so alignment precision can be assessed honestly.
"""
import argparse
import concurrent.futures
import json
from pathlib import Path
import select
import shlex
import subprocess
import time

from physical_campaign import CLOUD, CLIENTS


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--out',required=True,type=Path);p.add_argument('--repetitions',default=5,type=int)
    a=p.parse_args()
    if not 1<=a.repetitions<=20:p.error('invalid repetitions')
    ssh=['ssh','-i',str(Path.home()/'.ssh/rescuemesh_rs'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=5']
    def measure(host):
        values=[]
        code="import sys,time\nprint('ready',flush=True)\nfor line in sys.stdin:\n print(time.time_ns(),flush=True)"
        proc=subprocess.Popen(ssh+[host,shlex.join(['python3','-u','-c',code])],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,bufsize=1)
        def read():
            if not select.select([proc.stdout],[],[],15)[0]:raise RuntimeError('Clock probe response timed out')
            return proc.stdout.readline().strip()
        try:
            if read()!='ready':raise RuntimeError('Clock probe handshake failed')
            for _ in range(a.repetitions):
                mono=time.monotonic_ns();before=time.time_ns()
                proc.stdin.write('tick\n');proc.stdin.flush();remote=int(read())
                after=time.time_ns();elapsed=time.monotonic_ns()-mono
                values.append(dict(reference_started_ns=before,reference_finished_ns=after,remote_unix_ns=remote,
                                   round_trip_ms=(after-before)/1e6,offset_low_ms=(remote-after)/1e6,offset_high_ms=(remote-before)/1e6,
                                   reference_clock_step_ms=((after-before)-elapsed)/1e6))
        finally:
            proc.stdin.close()
            try:proc.wait(timeout=5)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
        low=max(v['offset_low_ms'] for v in values);high=min(v['offset_high_ms'] for v in values)
        return host,dict(samples=values,intersected_offset_interval_ms=[low,high],consistent_intersection=low<=high,
                         maximum_reference_clock_step_ms=max(abs(v['reference_clock_step_ms']) for v in values))
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:hosts=dict(pool.map(measure,CLOUD+CLIENTS))
    bounds=[v['intersected_offset_interval_ms'] for v in hosts.values()]
    result=dict(reference='PC-04 controller wall clock; established SSH stream excludes connection setup',collected_unix_ms=time.time_ns()/1e6,hosts=hosts,
                conservative_pairwise_interval_width_ms=max(v[1] for v in bounds)-min(v[0] for v in bounds),
                scope='Clock offset intervals at sampled instants; assumes no step within each round trip. No continuous drift bound or exact fault instant is claimed.')
    a.out.parent.mkdir(parents=True,exist_ok=True);a.out.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(dict(pairwise_width_ms=result['conservative_pairwise_interval_width_ms'],consistent=all(v['consistent_intersection'] for v in hosts.values()))))


if __name__=='__main__':main()
