import unittest

from physical_topology import converged, full_inventory


class MembershipEvidenceTests(unittest.TestCase):
    def test_four_agreeing_nodes_cannot_certify_a_five_node_cluster(self):
        states=[dict(id=n,ready=True,silent=False,eligible=[1,2,3,4,5],applied=17,state_hash=42) for n in range(1,6)]
        self.assertTrue(converged(states,5))
        self.assertFalse(converged(states[:4],5))
        self.assertFalse(converged(states[:4]+[None],5))
        states[-1]['eligible']=[1,2,3,4,9]
        self.assertFalse(converged(states,5))
        states[-1]['eligible']=[1,2,3,4,5]
        states[-1]['state_hash']=43
        self.assertFalse(converged(states,5))

    def test_complete_inventory_requires_every_member_and_identical_counts(self):
        complete='outcomes known: node 1 19, node 2 19, node 3 19, node 4 19, node 5 19; on every node 19; recorded differently 0\nOUTCOMES AGREE'
        self.assertTrue(full_inventory(complete,5))
        self.assertFalse(full_inventory(complete.replace(', node 5 19',''),5))
        self.assertFalse(full_inventory(complete.replace('node 5 19','node 5 18'),5))
        self.assertFalse(full_inventory(complete.replace('on every node 19','on every node 18'),5))
        self.assertFalse(full_inventory(complete.replace('differently 0','differently 1'),5))


if __name__=='__main__':unittest.main()
