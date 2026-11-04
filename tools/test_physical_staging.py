import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest

from physical_openloop import staging_ready,launch_limits
from physical_openloop_prepare import verify_frozen_harness,prepare


class StagingTests(unittest.TestCase):
    def test_report_change_and_missing_source_fail_before_any_deployment(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);(root/'tools').mkdir();report=root/'tools/report.py';report.write_text('original')
            expected={'tools/report.py':hashlib.sha256(report.read_bytes()).hexdigest()}
            verify_frozen_harness(root,expected)
            report.write_text('queued optimization')
            with self.assertRaisesRegex(RuntimeError,'tools/report.py'):verify_frozen_harness(root,expected)
            report.unlink()
            with self.assertRaisesRegex(RuntimeError,'identity mismatch'):verify_frozen_harness(root,expected)

    def test_fresh_campaign_freezes_changed_source_without_rewriting_predecessor(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);report=root/'report.py';report.write_text('optimized before freezing')
            expected={'report.py':hashlib.sha256(report.read_bytes()).hexdigest()}
            verify_frozen_harness(root,expected)
            prior=1000;now=100000
            old=launch_limits(prior,now,9);new=launch_limits(prior,now,9,True)
            self.assertLess(old['latest_start_unix_s'],now)
            self.assertEqual(new['latest_start_unix_s'],now+7200)
            self.assertEqual(new['absolute_hard_deadline_unix_s'],now+11*3600)
            self.assertEqual(prior,1000)

    def test_already_idle_predecessor_cannot_bypass_staging_proof(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);self.assertFalse(staging_ready(root))
            proof=root/'scheduler-proof.json'
            proof.write_text(json.dumps(dict(status=dict(schedule=dict(controller_pid=os.getpid())))))
            self.assertFalse(staging_ready(root))
            marker=root/'STAGING_COMPLETE.json'
            marker.write_text(json.dumps(dict(scheduler_proof_sha256=hashlib.sha256(proof.read_bytes()).hexdigest())))
            self.assertTrue(staging_ready(root))
            proof.write_text(proof.read_text()+' ')
            with self.assertRaisesRegex(RuntimeError,'does not identify'):staging_ready(root)

    def test_staging_proof_cannot_be_reused_by_another_supervisor(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);proof=root/'scheduler-proof.json'
            proof.write_text(json.dumps(dict(status=dict(schedule=dict(controller_pid=-1)))))
            (root/'STAGING_COMPLETE.json').write_text(json.dumps(dict(scheduler_proof_sha256=hashlib.sha256(proof.read_bytes()).hexdigest())))
            with self.assertRaisesRegex(RuntimeError,'different supervisor'):staging_ready(root)


if __name__=='__main__':unittest.main()
