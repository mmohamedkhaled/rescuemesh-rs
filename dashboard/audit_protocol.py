"""Exercise quorum loss, delayed old workers and cold starts through the local dashboard.

Run after performance campaigns, never alongside them. Evidence stays in dashboard/runtime.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import time

from audit_campaigns import api, write

HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--base', default='http://127.0.0.1:8765')
    parser.add_argument('--cold-starts', type=int, default=30)
    parser.add_argument('--quorum-repeats', type=int, default=30)
    parser.add_argument('--stale-repeats', type=int, default=30)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    call = lambda path, data=None: api(args.base, path, data)
    state = call('/api/state')
    assert not any(r['status']=='running' for r in state['runs']), 'A workload is active'
    assert (state.get('campaign') or {}).get('status')!='running', 'A campaign is active'
    results = dict(started=time.time(), cold_start=[], quorum=[], stale_worker=[])

    def events():
        session = max((HERE/'runtime/clusters').iterdir(), key=lambda p:p.stat().st_mtime_ns)
        return {str(i):[json.loads(line) for line in (session/f'node{i}/events.jsonl').read_text(encoding='utf-8').splitlines() if line.strip()]
                for i in range(1,4)}

    def check():
        for _ in range(30):
            value=call('/api/check',{})
            if value.get('consistent') and value.get('compared')==3:
                return value
            time.sleep(.2)
        raise AssertionError(f'Three replicas did not converge: {value}')

    for repeat in range(args.cold_starts):
        started=time.monotonic()
        call('/api/cluster/start',{})
        state=call('/api/state')
        nodes=state['nodes']
        assert len(nodes)==3 and all(n['ready'] and n['leader'] for n in nodes)
        assert len({n['leader'] for n in nodes})==1
        ready_ms=(time.monotonic()-started)*1000
        call('/api/cluster/stop',{})
        record=dict(repetition=repeat+1, ready_ms=ready_ms,
                    leader=nodes[0]['leader'], terms=[n['term'] for n in nodes], events=events())
        results['cold_start'].append(record)
        write(args.out/'protocol.json',results)
        print(f"COLD START {repeat+1}/{args.cold_starts}: leader {record['leader']} terms {record['terms']}",flush=True)

    for repeat in range(args.quorum_repeats):
        call('/api/cluster/start',{})
        state=call('/api/state')
        leader=next(n['id'] for n in state['nodes'] if n['role']=='leader')
        for node in range(1,4):
            if node!=leader:call('/api/control',dict(action='silence',node=node,ms=8000))
        time.sleep(1.3)
        baseline=next(n for n in call('/api/state')['nodes'] if n['id']==leader)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(call,'/api/request',dict(kind='offer',client=repeat+1,resource='Pump',quantity=1,zone=100))
            time.sleep(2)
            assert not future.done(), 'A request completed without a majority'
            stalled=next(n for n in call('/api/state')['nodes'] if n['id']==leader)
            assert stalled['applied']==baseline['applied'], (baseline,stalled)
            assert stalled['resources']==baseline['resources'], (baseline,stalled)
            reply=future.result(timeout=18)
        retry=call('/api/request',dict(kind='retry',id=reply['id']))
        assert retry['result']==reply['result'], 'A stable-ID retry changed its result'
        consistent=check()
        time.sleep(1.1)
        nodes=call('/api/state')['nodes']
        assert all(n['resources']==baseline['resources']+1 for n in nodes), nodes
        call('/api/cluster/stop',{})
        results['quorum'].append(dict(repetition=repeat+1,leader=leader,baseline=baseline,stalled=stalled,
            reply=reply,retry=retry,consistent=consistent,events=events()))
        write(args.out/'protocol.json',results)
        print(f'QUORUM {repeat+1}/{args.quorum_repeats}: no commit during loss; retry returned the same resource',flush=True)

    for repeat in range(args.stale_repeats):
        call('/api/cluster/start',{})
        call('/api/cluster/config',dict(policy='static',plan_effort=20))
        call('/api/control',dict(action='slow',node=3,ms=12000,delay_ms=1000))
        group=call('/api/cohort',dict(name=f'Delayed old worker {repeat+1}',users=16,duration=10,warmup=0,resources=10,seed=9001+repeat))
        # Wait for actual queued work: a fixed delay can otherwise silence during resource seeding.
        for _ in range(30):
            nodes=call('/api/state')['nodes']
            if any(n and n['id']==3 and n['queue_len']>0 for n in nodes):break
            time.sleep(.2)
        else:raise AssertionError('No work reached the delayed worker')
        call('/api/control',dict(action='silence',node=3,ms=1200))
        for _ in range(75):
            state=call('/api/state')
            run=next(r for r in state['runs'] if r['id']==group['run_id'])
            if run['status']!='running':break
            time.sleep(.3)
        assert run['status']=='completed',run
        summary=run['summary']
        assert not summary['failed'] and summary['reassigned']>0, summary
        consistent=check()
        time.sleep(1.1)
        nodes=call('/api/state')['nodes']
        assert sum(n['jobs_stale'] for n in nodes)>0, 'The workload did not exercise stale worker results'
        call('/api/cluster/stop',{})
        results['stale_worker'].append(dict(repetition=repeat+1,run=run,nodes=nodes,consistent=consistent,events=events()))
        write(args.out/'protocol.json',results)
        print(f'STALE WORKER {repeat+1}/{args.stale_repeats}: reassigned {summary["reassigned"]}, stale work discarded',flush=True)
    results['finished']=time.time()
    write(args.out/'protocol.json',results)
    print('PROTOCOL CHECKS COMPLETE',flush=True)


if __name__=='__main__':main()
