import copy
from types import SimpleNamespace
import unittest

from physical_resilience import matrix, Resilience
from physical_campaign import complete_check
from physical_resilience_report import expected_rules, fault_problems


class ResilienceTests(unittest.TestCase):
    def test_convergence_gate_rejects_an_agreeing_intersection(self):
        state='node 1 applied 9 hash ab\nnode 2 applied 9 hash ab\nnode 3 applied 9 hash ab\nCONSISTENT\n'
        incomplete=state+'outcomes known: node 1 100, node 2 100, node 3 90; on every node 90; recorded differently 0\nOUTCOMES AGREE\n'
        self.assertFalse(complete_check(incomplete,True))
        self.assertTrue(complete_check(incomplete,False))
        self.assertTrue(complete_check(incomplete.replace('node 3 90','node 3 100').replace('every node 90','every node 100'),True))
        self.assertFalse(complete_check(state.replace('node 3 applied 9 hash ab\n',''),False))

    def test_matrix_covers_every_minority_and_all_engines_with_independent_seeds(self):
        plan=matrix(3)
        self.assertEqual(len(plan),81)
        self.assertEqual(len({t['id'] for t in plan}),81)
        self.assertEqual(plan,matrix(3))
        for engine in ['raft','paxos','direct']:
            for victim in [1,2,3]:
                cases=[t for t in plan if t['engine']==engine and t['scenario']=='partition' and t['victim']==victim]
                self.assertEqual(len(cases),3)
                self.assertEqual(len({t['seed'] for t in cases}),3)
        for t in plan:
            self.assertEqual(t['effort'],400)
            self.assertGreaterEqual(t['duration'],22)

    def test_each_node_uses_its_own_real_port_and_local_routes_for_other_peers(self):
        campaign=object.__new__(Resilience)
        campaign.root=__import__('pathlib').Path('/tmp/rescuemesh-rs-campaign-check')
        campaign.args=SimpleNamespace(port=17501)
        campaign.commands={}
        for node in [1,2,3]:
            argv=campaign.node_command(dict(engine='paxos'),node,'owned-data',[])
            cluster=argv[argv.index('--cluster')+1]
            self.assertEqual(cluster.count('127.0.0.1:'),2)
            self.assertNotIn(f'{node}=127.0.0.1:',cluster)
            self.assertIn(f':{17501}',cluster)

    def test_auditor_rejects_wrong_graph_missing_injection_and_unhealed_links(self):
        trial=dict(scenario='partition',victim=2,engine='paxos')
        expected=expected_rules(trial)
        stat={str(t):dict(dropped=0,duplicated=0,delayed=0) for t in [1,2,3]}
        start={n:dict(rules=rules,stats=copy.deepcopy(stat)) for n,rules in expected.items()}
        end=copy.deepcopy(start)
        for n in end:
            end[n]['rules']={}
            for target in expected[n]:end[n]['stats'][target]['dropped']=9
        final=copy.deepcopy(end)
        observations=[dict(label='fault-settled',time=1,nodes=[dict(chosen_upto=10),dict(chosen_upto=9),dict(chosen_upto=10)]),dict(label='fault-still-active',time=4,nodes=[dict(chosen_upto=20),dict(chosen_upto=9),dict(chosen_upto=20)])]
        self.assertEqual(fault_problems(trial,start,end,final,observations),[])
        bad=copy.deepcopy(start);bad['1']['rules']={}
        self.assertTrue(fault_problems(trial,bad,end,final,observations))
        bad=copy.deepcopy(end);bad['1']['stats']['2']['dropped']=0
        self.assertTrue(fault_problems(trial,start,bad,final,observations))
        bad=copy.deepcopy(final);bad['2']['rules']={'1':{'blocked':True}}
        self.assertTrue(fault_problems(trial,start,end,bad,observations))
        bad=copy.deepcopy(observations);bad[1]['nodes'][1]['chosen_upto']=10
        self.assertTrue(fault_problems(trial,start,end,final,bad))


if __name__=='__main__':unittest.main()
