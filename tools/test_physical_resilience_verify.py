import copy
import unittest

from physical_resilience import matrix
from physical_resilience_verify import verify


class FinalVerificationTests(unittest.TestCase):
    def fixture(self):
        original=[dict(t,audit_problems=[],completed=10,failed_requests=0,answered_late=0,unmet_plans=1) for t in matrix(3)]
        repeated=[]
        for t in copy.deepcopy(original):
            if t['engine']=='direct':
                t['source_trial']=t['id']
                t['config_flags']+=['--retain-ms','300000']
                repeated.append(t)
        identities=dict(hosts={str(i):dict(passed=239,source_commit='a'*40,binaries={str(n):'b'*64 for n in range(4)}) for i in range(6)})
        stopped=dict(hosts={str(i):dict(owned_processes=[],campaign_listeners=[]) for i in range(6)})
        return dict(trials=original),dict(status='verified',totals=dict(audit_failed=0),trials=repeated),identities,stopped

    def test_qualifying_matrix_keeps_original_diagnostic_findings_explicit(self):
        args=self.fixture()
        first=next(r for r in args[0]['trials'] if r['engine']=='direct')
        first['audit_problems']=['Complete taken-plan inventories do not agree across all three peers']
        result=verify(*args)
        self.assertEqual(result['executed_trials'],108)
        self.assertEqual(result['qualifying_matrix_trials'],81)
        self.assertEqual(result['original_inventory_findings'],[first['id']])
        self.assertEqual(result['physical_corrected_test_executions'],1434)

    def test_retest_cannot_hide_new_conditions_or_original_safety_failures(self):
        args=self.fixture();args[1]['trials'][0]['effort']+=1
        with self.assertRaisesRegex(ValueError,'changed effort'):verify(*args)
        args=self.fixture();args[0]['trials'][0]['audit_problems']=['minority log advanced']
        with self.assertRaisesRegex(ValueError,'non-diagnostic'):verify(*args)

    def test_cleanup_and_source_identity_are_required(self):
        args=self.fixture();args[3]['hosts']['1']['owned_processes']=[dict(pid=123)]
        with self.assertRaisesRegex(ValueError,'still running'):verify(*args)
        args=self.fixture();args[2]['hosts']['1']['source_commit']='c'*40
        with self.assertRaisesRegex(ValueError,'different commits'):verify(*args)


if __name__=='__main__':unittest.main()
