import csv
import json
from pathlib import Path
import tempfile
import unittest

from physical_24h import save
from physical_openloop import matrix,same_index_conflict,generator_bound,trial_bound,service_target_check
from physical_openloop_report import client,recovery,stage_metrics


class TraceCommandTests(unittest.TestCase):
    def test_trace_environment_is_opt_in_and_rejects_uninstrumented_raft(self):
        from physical_campaign import trace_command
        self.assertEqual(trace_command({'engine':'paxos'},Path('/isolated/trace'),'1'),[])
        argv=trace_command({'engine':'direct','trace_sample_permille':1},Path('/isolated/trace'),'1')
        self.assertEqual(argv,['env','RM_TRACE_DIR=/isolated/trace','RM_TRACE_SAMPLE_PERMILLE=1','RM_TRACE_NODE=1'])
        for sample in [-1,1001,True,'1000']:
            with self.assertRaises(ValueError):trace_command({'engine':'paxos','trace_sample_permille':sample},Path('/trace'),'1')
        with self.assertRaises(ValueError):trace_command({'engine':'raft','trace_sample_permille':1},Path('/trace'),'1')


class OpenLoopTests(unittest.TestCase):
    def fixture(self,path):
        params=dict(stages=[dict(name='baseline',rate_rps=3,duration_ms=1000),dict(name='target',rate_rps=6,duration_ms=1000),dict(name='recovery',rate_rps=3,duration_ms=1000)],
                    clients=3,client_index=0,calibrate=True,max_lag_us=20000,max_inflight=100,journal_version=1)
        rows=[];seq_base=0;base_us=0
        for i,s in enumerate(params['stages']):
            count=s['rate_rps']*s['duration_ms']//1000
            for slot in range(0,count,3):
                scheduled=base_us+slot*1_000_000//s['rate_rps']
                rows.append(dict(seq=seq_base+slot,stage=i,scheduled_us=scheduled,dispatch_us=scheduled+100,finished_us=scheduled+1000000,
                                 outcome='calibration_ok',retries=0,worker=0,attempt=0,replied_by=0,unmet=0))
            seq_base+=count;base_us+=s['duration_ms']*1000
        self.write_rows(path,rows);save(path/'params.json',params)
        with (path/'dispatches.csv').open('w') as f:
            writer=csv.DictWriter(f,fieldnames=['seq','stage','scheduled_us','dispatch_us']);writer.writeheader()
            writer.writerows({k:r[k] for k in writer.fieldnames} for r in rows if r['dispatch_us']>=0)
        save(path/'summary.json',dict(rows=len(rows),dispatched=len(rows),outcomes=dict(calibration_ok=len(rows)),generator_dropped=0,timed_out=0,peak_inflight=3))
        return params,rows

    def write_rows(self,path,rows):
        with (path/'requests.csv').open('w') as f:
            w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

    def test_guard_and_supervisor_can_publish_the_same_record_concurrently(self):
        import concurrent.futures
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'cleanup.json'
            def publish(i):
                save(path,dict(writer=i,payload='x'*2000))
                self.assertIn(json.loads(path.read_text())['writer'],range(128))
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                list(pool.map(publish,range(128)))
            self.assertEqual(list(Path(temp).glob('*.tmp')),[])

    def test_plan_covers_all_rates_methods_and_independent_repetitions(self):
        plan=matrix(3);self.assertEqual(len(plan),45);self.assertEqual(len({t['id'] for t in plan}),45)
        for engine in ['raft','paxos','direct']:
            self.assertEqual({(t['target_rps'],t['repetition']) for t in plan if t['engine']==engine},
                             {(r,n) for r in [1000,2000,5000,10000,20000] for n in [1,2,3]})
        self.assertTrue(all(t['baseline_ms']==15000 and t['load_ms']==20000 and t['recovery_ms']==120000 and t['drain_ms']>=70000 for t in plan))

    def test_sustained_conditions_have_matching_generator_and_controller_bounds(self):
        plan=matrix(3,'sustained');self.assertEqual(len(plan),18)
        self.assertEqual(len({t['id'] for t in plan}),18)
        for engine in ['raft','paxos','direct']:
            self.assertEqual({(t['target_rps'],t['repetition']) for t in plan if t['engine']==engine},
                             {(r,n) for r in [1000,10000] for n in [1,2,3]})
        for t in plan:
            self.assertEqual(t['load_ms'],1800000 if t['target_rps']==1000 else 300000)
            total=sum(t[k] for k in ['baseline_ms','load_ms','recovery_ms','drain_ms'])/1000
            self.assertGreater(generator_bound(t),total)
            self.assertGreater(trial_bound(t),generator_bound(t))
            self.assertEqual(t['max_inflight'],250000)

    def test_sustained_service_targets_require_real_input_success_and_recovery(self):
        import copy
        trial=matrix(1,'sustained')[0]
        a=dict(stages=[{},dict(planned=10000,pacing_qualified=True,timeouts=0,successful_eventually=10000,
            response_latency_ms=dict(p99=100))],recovery=dict(recovery=dict(confirmed_after_s=30)))
        self.assertTrue(service_target_check(trial,a)['passed'])
        for field,value in [('timeouts',100),('pacing_qualified',False),('successful_eventually',9800),('response_latency_ms',dict(p99=None))]:
            bad=copy.deepcopy(a);bad['stages'][1][field]=value
            self.assertFalse(service_target_check(trial,bad)['passed'],field)
        bad=copy.deepcopy(a);bad['recovery']['recovery']=None
        self.assertFalse(service_target_check(trial,bad)['passed'])

    def test_csv_accounting_rejects_missing_duplicates_tampering_and_native_disagreement(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp);params,rows=self.fixture(path)
            checked,_=client(path);self.assertFalse(checked['issues'])
            for bad in [rows[:-1],rows+[rows[0]],[dict(rows[0],scheduled_us=999)]+rows[1:],
                        [dict(rows[0],dispatch_us=30000)]+rows[1:],[dict(rows[0],stage=-1)]+rows[1:]]:
                self.write_rows(path,bad);self.assertTrue(client(path)[0]['issues'])
            self.write_rows(path,rows)
            summary=json.loads((path/'summary.json').read_text());save(path/'summary.json',dict(summary,dispatched=99))
            self.assertIn('native summary differs from raw CSV: dispatched',client(path)[0]['issues'])

    def test_generator_misses_are_not_server_rejections_or_successful_arrivals(self):
        s=dict(name='target',rate_rps=2,duration_ms=1000)
        rows=[dict(stage=1,scheduled_us=0,dispatch_us=100,finished_us=1000,outcome='ok',unmet=0,retries=0),
              dict(stage=1,scheduled_us=500000,dispatch_us=-1,finished_us=500500,outcome='generator_inflight_limit',unmet=0,retries=0)]
        value=stage_metrics(rows,1,s,0)
        self.assertEqual((value['planned'],value['dispatched'],value['generator_misses']),(2,1,1))
        self.assertFalse(value['pacing_qualified']);self.assertIsNone(value['explicit_server_rejections'])

    def test_late_replies_and_timeouts_remain_outcomes_outside_pulse(self):
        s=dict(name='target',rate_rps=2,duration_ms=1000)
        rows=[dict(stage=1,scheduled_us=0,dispatch_us=100,finished_us=2000000,outcome='ok',unmet=0,retries=0),
              dict(stage=1,scheduled_us=500000,dispatch_us=500100,finished_us=62000000,outcome='request_timeout',unmet=0,retries=6)]
        value=stage_metrics(rows,1,s,0)
        self.assertEqual((value['successful_eventually'],value['successful_within_stage'],value['timeouts']),(1,0,1))
        self.assertTrue(value['pacing_qualified']);self.assertEqual(value['completion_rps'],0)

    def test_time_bins_match_independent_scan_at_boundaries_and_partial_seconds(self):
        import random
        rng=random.Random(41864157238)
        start=15_000_000;duration=3_250_000;end=start+duration
        rows=[]
        # Include late baseline replies, replies after the target window,
        # unsent arrivals and every exact boundary of the last partial bin.
        for timestamp in [start-1,start,start+999999,start+1000000,end-1,end,end+1]+[rng.randrange(start-2_000_000,end+2_000_000) for _ in range(1000)]:
            stage=rng.choice([0,1,2]);outcome=rng.choice(['ok','request_timeout','generator_late'])
            rows.append(dict(stage=stage,scheduled_us=timestamp,dispatch_us=-1 if outcome=='generator_late' else timestamp,
                finished_us=timestamp+rng.randrange(0,2_000_001),outcome=outcome,unmet=0,retries=0))
        actual=stage_metrics(rows,1,dict(name='target',rate_rps=100,duration_ms=3250),start)['per_second']
        expected=[]
        for second in range(4):
            low=start+second*1_000_000;high=min(end,low+1_000_000)
            expected.append(dict(second=second,
                dispatched=sum(r['stage']==1 and r['dispatch_us']>=0 and low<=r['dispatch_us']<high for r in rows),
                completed=sum(r['outcome']=='ok' and low<=r['finished_us']<high for r in rows)))
        self.assertEqual(actual,expected)

    def test_overloaded_admin_timeouts_are_recorded_without_discarding_request_data(self):
        from unittest.mock import Mock,patch
        import subprocess
        from physical_openloop import final_convergence
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)
            check=''.join(f'node {n} applied 10 hash aa\n' for n in [1,2,3])+'CONSISTENT\n'
            states=[dict(ready=True,silent=False,eligible=[1,2,3])]*3
            c=Mock();c.ctl.side_effect=[subprocess.TimeoutExpired('rm-ctl',25),check,'not-json',check,json.dumps(states)]
            with patch('physical_openloop.time.sleep'):
                self.assertEqual(final_convergence(c,path,'paxos'),(True,False))
            observations=[json.loads(line) for line in (path/'convergence-observations.jsonl').read_text().splitlines()]
            self.assertEqual(sum('availability_error' in o for o in observations),2)

    def test_admin_unavailability_does_not_prove_convergence_or_conflicting_state(self):
        from unittest.mock import Mock,patch
        import subprocess
        from physical_openloop import final_convergence
        with tempfile.TemporaryDirectory() as temp:
            c=Mock();c.ctl.side_effect=subprocess.TimeoutExpired('rm-ctl',25)
            with patch('physical_openloop.time.monotonic',side_effect=[0,0,100]),patch('physical_openloop.time.sleep'):
                self.assertEqual(final_convergence(c,Path(temp),'paxos'),(False,False))

    def test_equal_index_conflicting_hash_is_distinct_from_catchup_lag(self):
        self.assertFalse(same_index_conflict('node 1 applied 10 hash aa\nnode 2 applied 11 hash bb'))
        self.assertTrue(same_index_conflict('node 1 applied 10 hash aa\nnode 2 applied 10 hash bb'))
        self.assertTrue(same_index_conflict('outcomes known: recorded differently 1'))

    def test_expired_clients_do_not_prove_server_recovery(self):
        stages=[dict(duration_ms=10000,rate_rps=100),dict(duration_ms=1000,rate_rps=1000),dict(duration_ms=20000,rate_rps=1)]
        rows=[dict(stage=0,dispatch_us=5000000,scheduled_us=5000000,finished_us=5001000,outcome='ok')]
        for second in range(20):
            at=11000000+second*1000000
            rows.append(dict(stage=2,dispatch_us=at,scheduled_us=at,finished_us=at+1000,outcome='ok'))
        baseline=[dict(complete=True,elapsed_us=6000000,queue=0,max_log_gap=0)]
        overloaded=baseline+[dict(complete=True,elapsed_us=(12+s)*1000000,queue=1000,max_log_gap=100000) for s in range(20)]
        value=recovery(rows,stages,overloaded);self.assertFalse(value['recovered'])
        healthy=baseline+[dict(complete=True,elapsed_us=(12+s)*1000000,queue=0,max_log_gap=0) for s in range(20)]
        value=recovery(rows,stages,healthy);self.assertTrue(value['recovered']);self.assertEqual(value['recovery']['confirmed_after_s'],15)


class OpenLoopLifecycleTests(unittest.TestCase):
    def campaign(self,terminal_status='performance-findings',audit=0):
        from types import SimpleNamespace
        from unittest.mock import Mock,patch
        from physical_openloop import supervise
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-openloop-test-') as temp:
            root=Path(temp);(root/'evidence').mkdir();(root/'report').mkdir();prior=root/'prior';prior.mkdir()
            import time
            save(prior/'schedule.json',dict(deadline_unix_s=time.time()))
            save(prior/'status.json',dict(status='completed',storage_audit_returncode=audit))
            plan=[dict(matrix(1)[0]),dict(matrix(1)[1])]
            def launch(argv,**kwargs):
                if '--trial' in argv:
                    path=Path(argv[argv.index('--trial')+1]);trial=json.loads(path.read_text())
                    save(path.parent/'result.json',dict(trial,status=terminal_status))
                    return Mock(pid=1234,poll=Mock(return_value=0))
                return Mock(pid=5678,poll=Mock(return_value=None))
            args=SimpleNamespace(root=root,after_root=prior,repeats=1,port=18201)
            with patch('physical_openloop.matrix',return_value=plan),patch('physical_openloop.prior_ready',return_value=True),\
                 patch('physical_openloop.verify_capacity',return_value=[]),patch('physical_openloop.calibrate'),\
                 patch('physical_openloop.Campaign.preflight'),patch('physical_openloop.cleanup',return_value=dict(clean=True)),\
                 patch('physical_openloop.subprocess.Popen',side_effect=launch),patch('physical_openloop.subprocess.run',return_value=Mock(returncode=0)):
                code=supervise(args)
            state=json.loads((root/'status.json').read_text());summary=json.loads((root/'report/summary.json').read_text())
            return code,state,summary

    def test_performance_findings_do_not_abort_the_remaining_rate_conditions(self):
        code,state,summary=self.campaign()
        self.assertEqual((code,state['status'],state['completed']),(1,'completed-with-findings',2))
        self.assertEqual(len(summary['results']),2)
        self.assertTrue(all(r['status']=='performance-findings' for r in summary['results']))

    def test_invalid_evidence_or_safety_finding_stops_new_rate_trials(self):
        for status in ['invalid','safety-finding']:
            with self.subTest(status=status):
                _,state,summary=self.campaign(status)
                self.assertEqual((state['status'],state['completed']),('aborted',1))
                self.assertEqual(summary['results'][0]['status'],status)

    def test_predecessor_storage_failure_prevents_any_new_load(self):
        _,state,summary=self.campaign(audit=1)
        self.assertEqual((state['status'],state['completed']),('aborted',0))
        self.assertEqual(summary['results'],[])


if __name__=='__main__':unittest.main()
