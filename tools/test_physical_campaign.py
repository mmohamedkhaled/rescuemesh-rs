import argparse
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from physical_campaign import Campaign, CLOUD


class PhysicalCampaignTests(unittest.TestCase):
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
