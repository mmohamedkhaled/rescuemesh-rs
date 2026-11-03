import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch, Mock

from physical_24h import block, focused_block, hosts_probe, report, save, supervise


class AutonomousCampaignTests(unittest.TestCase):
    def test_focused_budget_exhaustion_is_not_a_passing_empty_campaign(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-focused-test-') as temp:
            root=Path(temp);(root/'evidence').mkdir()
            args=SimpleNamespace(root=root,profile='focused',hours=.01,port=17941)
            with patch('physical_24h.Performance.preflight'), \
                 patch('physical_24h.cleanup',return_value={'clean':True}), \
                 patch('physical_24h.subprocess.Popen'), \
                 patch('physical_24h.subprocess.run',return_value=Mock(returncode=0)):
                self.assertEqual(supervise(args),1)
            self.assertEqual(json.loads((root/'status.json').read_text())['status'],'aborted')
            self.assertEqual(json.loads((root/'budget-exhausted.json').read_text())['executed'],0)

    def test_preflight_failure_is_finalized_with_diagnostic_and_cleanup(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-focused-test-') as temp:
            root=Path(temp);(root/'evidence').mkdir()
            args=SimpleNamespace(root=root,profile='focused',hours=.5,port=17941)
            with patch('physical_24h.Performance.preflight',side_effect=RuntimeError('port occupied')), \
                 patch('physical_24h.cleanup',return_value={'clean':True}) as clean, \
                 patch('physical_24h.subprocess.Popen'), \
                 patch('physical_24h.subprocess.run',return_value=Mock(returncode=0)):
                self.assertEqual(supervise(args),1)
            self.assertTrue(clean.called)
            self.assertEqual(json.loads((root/'status.json').read_text())['status'],'aborted')
            self.assertIn('port occupied',json.loads((root/'supervisor-error.json').read_text())['error'])

    def test_focused_completion_exits_without_waiting_out_deadline(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-focused-test-') as temp:
            root=Path(temp);(root/'evidence').mkdir()
            trial=focused_block()[0]
            def launch(argv,**kwargs):
                if '--trial' in argv:
                    scheduled=Path(argv[argv.index('--trial')+1])
                    value=json.loads(scheduled.read_text())
                    save(scheduled.parent/'result.json',dict(value,status='passed'))
                return Mock(poll=Mock(return_value=0))
            args=SimpleNamespace(root=root,profile='focused',hours=.5,port=17941)
            with patch('physical_24h.focused_block',return_value=[trial]), \
                 patch('physical_24h.Performance.preflight'), \
                 patch('physical_24h.cleanup',return_value={'clean':True}), \
                 patch('physical_24h.subprocess.Popen',side_effect=launch), \
                 patch('physical_24h.subprocess.run',return_value=Mock(returncode=0)), \
                 patch('physical_24h.time.sleep',side_effect=AssertionError('Unexpected deadline cooling')):
                self.assertEqual(supervise(args),0)
            state=json.loads((root/'status.json').read_text())
            self.assertEqual((state['status'],state['completed']),('completed',1))
            self.assertEqual(state['schedule']['storage_audit_timeout_s'],300)

    def test_focused_profile_frontloads_snapshot_regression_and_fits_short_budget(self):
        cases=focused_block()
        self.assertEqual(len(cases),30)
        self.assertEqual([t['engine'] for t in cases[:3]],['raft','paxos','direct'])
        self.assertTrue(all(t['scenario']=='forced-snapshot' for t in cases[:3]))
        self.assertLess(sum(t['duration']+t['warmup'] for t in cases),20*60)
        for engine in ['raft','paxos','direct']:
            subset=[t for t in cases if t['engine']==engine]
            self.assertEqual({t['users'] for t in subset if t['scenario']=='scale'},{4,512})
            self.assertTrue({'stress','crash-recovery','quorum-recovery','partition',
                             'delay-loss-duplicate','full-restart','soak'} <= {t['scenario'] for t in subset})
            for t in subset:
                if t['scenario'].endswith('-recovery'):
                    self.assertGreaterEqual(t['duration']-t['fault_at']-t['fault_duration'],20)

    def test_balanced_round_covers_methods_load_scale_and_real_faults(self):
        cases=block(1)
        self.assertEqual(cases,block(1))
        for engine in ['raft','paxos','direct']:
            c=[t for t in cases if t['engine']==engine]
            scale=[t for t in c if t['scenario']=='scale']
            self.assertEqual({(t['policy'],t['users']) for t in scale},
                             {(p,u) for p in ['metric','random','static'] for u in [4,128,512]})
            self.assertEqual({t['server_count'] for t in c if t['scenario']=='membership-scale'},{3,4,5})
            self.assertTrue({'stress','soak','crash-recovery','quorum-recovery','partition','one-way','asymmetric',
                             'delay-loss-duplicate','rolling-restart','full-restart','forced-snapshot','cpu','chaos','imbalance'} <= {t['scenario'] for t in c})
            soak=next(t for t in c if t['scenario']=='soak')
            self.assertEqual(soak['duration'],3600)
            self.assertEqual(soak['all_client_flags'],['--think-ms','100'])
            self.assertGreater(int(soak['config_flags'][-1]),(soak['duration']+soak['warmup'])*1000)

    def test_unreachable_probe_is_a_recorded_failure_not_zero_resources(self):
        with patch('physical_24h.subprocess.run',side_effect=TimeoutError('SSH timed out')):
            samples=hosts_probe(Path('/tmp/rescuemesh-rs-campaign-test'))
        self.assertEqual(len(samples),6)
        self.assertTrue(all(not s['reachable'] and 'error' in s for s in samples))

    def test_report_retains_failures_late_and_unmet_separately(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'report').mkdir();(root/'evidence/case').mkdir(parents=True)
            save(root/'schedule.json',{'hours':24})
            save(root/'evidence/case/result.json',dict(engine='raft',scenario='stress',users=1024,status='failed',completed=100,failed_requests=2,answered_late=3,unmet_plans=4,throughput=10))
            r=report(root,'aborted')
            self.assertEqual(r['failed'],1)
            self.assertEqual(r['totals'],dict(completed=100,failed_requests=2,answered_late=3,unmet_plans=4))


if __name__=='__main__':unittest.main()
