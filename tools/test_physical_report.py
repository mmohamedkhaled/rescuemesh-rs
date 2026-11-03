import unittest

from physical_report import aggregate, snapshot_proof_errors


def sample(rate, flag='--no-pre-vote'):
    return dict(engine='raft',scenario='failure',policy='metric',users=16,victim=1,
                node_flags=[flag],throughput=rate,pooled_p99_ms=20,completed=100,
                failed_requests=0,answered_late=2,unmet_plans=10,client_max_gap_ms=100,
                snapshots_installed=0)


class PhysicalReportTests(unittest.TestCase):
    def test_raft_snapshot_proof_checks_log_tail_not_applied_or_paxos_slot(self):
        proof=dict(engine='raft',frontier_field='last_index',offline_frontier=100,
                   old_applied=10,old_last_index=100,crossed=True,
                   fenced_status=dict(applied=10,last_index=100,silent=True),
                   observations=[dict(healthy=[dict(base_index=101),dict(base_index=102)])])
        self.assertEqual(snapshot_proof_errors(proof,[dict(index=200)],True,'raft'),[])
        proof['observations'][-1]['healthy'][0]['base_index']=50
        self.assertTrue(snapshot_proof_errors(proof,[dict(index=200)],True,'raft'))
        proof['observations'][-1]['healthy'][0]['base_index']=101
        proof['fenced_status']['last_index']=101
        self.assertTrue(snapshot_proof_errors(proof,[dict(index=200)],True,'raft'))
        proof['fenced_status']['last_index']=100
        proof['frontier_field']='max_slot_seen'
        self.assertTrue(snapshot_proof_errors(proof,[dict(index=200)],True,'raft'))

    def test_snapshot_proof_uses_fenced_highest_slot_including_unapplied_work(self):
        proof=dict(old_applied=10,old_max_slot_seen=100,crossed=True,
                   fenced_status=dict(applied=10,max_slot_seen=100,silent=True),
                   observations=[dict(healthy=[dict(base_index=50),dict(base_index=60)])])
        self.assertTrue(snapshot_proof_errors(proof,[dict(index=200)],require_fence=True))
        proof['observations'][-1]['healthy']=[dict(base_index=101),dict(base_index=102)]
        self.assertEqual(snapshot_proof_errors(proof,[dict(index=200)],require_fence=True),[])
        proof['fenced_status']['silent']=False
        self.assertTrue(snapshot_proof_errors(proof,[dict(index=200)],require_fence=True))
        proof['fenced_status']['silent']=True
        self.assertTrue(snapshot_proof_errors(proof,[],require_fence=True))

    def test_election_variants_are_not_pooled_into_one_apparent_six_repeat_condition(self):
        rows = aggregate([sample(rate, flag) for flag in ['--no-pre-vote','--no-check-quorum'] for rate in [10,20,30]])
        self.assertEqual(len(rows), 2)
        self.assertEqual({r['variant'] for r in rows}, {'--no-pre-vote','--no-check-quorum'})
        self.assertTrue(all(r['repetitions']==3 for r in rows))
        self.assertAlmostEqual(rows[0]['throughput_ci95'], 4.303*10/(3**.5))

    def test_single_trial_gets_no_confidence_interval(self):
        row, = aggregate([sample(100)])
        self.assertEqual(row['repetitions'], 1)
        self.assertIsNone(row['throughput_ci95'])
        self.assertEqual(row['total_users'], 48)
        self.assertEqual(row['fulfilled_percent'], 90)


if __name__=='__main__':
    unittest.main()
