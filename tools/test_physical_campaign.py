import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from physical_campaign import Campaign, CLOUD, snapshot_frontier


class PhysicalCampaignTests(unittest.TestCase):
    def test_retained_failed_raft_status_uses_last_index_without_paxos_field(self):
        path = Path(__file__).resolve().parents[1] / 'docs/physical-audit-2026-11-03/autonomous-24h/failed-trial/nodes-before.json'
        for state in json.loads(path.read_text()):
            self.assertNotIn('max_slot_seen', state)
            self.assertEqual(snapshot_frontier('raft', state), ('last_index', state['last_index']))

    def test_frontier_includes_unapplied_work_and_requires_explicit_protocol_schema(self):
        for engine, field in [('raft','last_index'),('paxos','max_slot_seen'),('direct','max_slot_seen')]:
            state = dict(applied=10,base_index=5,silent=True,**{field:100})
            self.assertEqual(snapshot_frontier(engine,state,require_fence=True),(field,100))
            for change in [{field:None},{field:True},{field:-1},{field:9},{'base_index':11},{'silent':False}]:
                with self.subTest(engine=engine,change=change), self.assertRaises(ValueError):
                    snapshot_frontier(engine,dict(state,**change),require_fence=True)
        with self.assertRaisesRegex(ValueError,'last_index'):
            snapshot_frontier('raft',dict(applied=10,base_index=5,max_slot_seen=100))

    def test_partial_parallel_start_retains_every_successful_pid_for_cleanup(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-test-') as root:
            campaign = Campaign(argparse.Namespace(root=root, port=17401))
            def remote(host, command, **kwargs):
                if host == CLOUD[0]:
                    raise RuntimeError('SSH unreachable')
                return subprocess.CompletedProcess([], 0, '12345\n')
            with patch.object(campaign, 'remote', side_effect=remote):
                with self.assertRaisesRegex(RuntimeError, 'Partial cluster startup'):
                    campaign.start(dict(id='partial-start', engine='direct', scenario='scale'))
            self.assertEqual({host for host, _, _ in campaign.owned}, set(CLOUD[1:]))
            with patch.object(campaign, 'remote') as cleanup:
                campaign.stop()
            self.assertEqual(cleanup.call_count, 2)
            for call in cleanup.call_args_list:
                self.assertIn(str(Path(root) / 'node-data/partial-start'), call.args[1])
                self.assertIn('/proc/12345/cmdline', call.args[1])
                self.assertNotIn('pkill', call.args[1])
            self.assertEqual(campaign.owned, [])

    def test_existing_team_directory_is_rejected_before_remote_actions(self):
        for root in ['~/rescuemesh', '~/RescueMesh', '~/RescueMesh-phase-1', '~/rescuemesh-rs']:
            with self.subTest(root=root), self.assertRaises(ValueError):
                Campaign(argparse.Namespace(root=root, port=17401))


if __name__ == '__main__':
    unittest.main()
