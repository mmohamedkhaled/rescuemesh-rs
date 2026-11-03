import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from physical_24h import block, hosts_probe, report, save


class AutonomousCampaignTests(unittest.TestCase):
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
