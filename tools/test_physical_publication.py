import json
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from physical_openloop import predecessor_ready
from physical_openloop_publish import finalized_marker,quiescent,readme


def execute_remote_locally(argv,**kwargs):
    command=shlex.split(argv[-1])
    return subprocess.check_output(command,text=True).strip()


class PublicationTests(unittest.TestCase):
    def test_actual_nul_separated_process_arguments_prevent_premature_archival(self):
        with tempfile.TemporaryDirectory() as temp:
            script=str(Path(temp)/'tools/physical_openloop.py')
            config=dict(root=temp,host='unused',ssh_key='unused')
            child=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)',script])
            try:
                with patch('physical_openloop_publish.run',side_effect=execute_remote_locally):
                    self.assertFalse(quiescent(config),'a live worker must prevent archival')
            finally:
                child.terminate();child.wait(timeout=5)
            with patch('physical_openloop_publish.run',side_effect=execute_remote_locally):
                self.assertTrue(quiescent(config))

    def test_successor_waits_for_verified_publication_not_just_stopped_load(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            with patch('physical_openloop.prior_ready',return_value=True):
                self.assertTrue(predecessor_ready(root))
                self.assertFalse(predecessor_ready(root,True))
                record=dict(terminal_published=True,release=dict(verified=False))
                (root/'PUBLISH_FINALIZED.json').write_text(json.dumps(record))
                self.assertFalse(predecessor_ready(root,True))
                record['release']['verified']=True
                (root/'PUBLISH_FINALIZED.json').write_text(json.dumps(record))
                self.assertTrue(predecessor_ready(root,True))

    def test_only_verified_final_publication_can_release_the_next_campaign(self):
        config=dict(root='/unused',host='unused',ssh_key='unused')
        with patch('physical_openloop_publish.run') as run:
            for record in [{},dict(terminal_published=False,release=dict(verified=True)),
                           dict(terminal_published=True,release=dict(verified=False))]:
                with self.assertRaises(RuntimeError):finalized_marker(config,record)
            run.assert_not_called()

    def test_sustained_report_does_not_describe_twenty_second_pulses(self):
        with tempfile.TemporaryDirectory() as temp:
            out=Path(temp);(out/'schedule.json').write_text(json.dumps(dict(profile='sustained',planned_trials=18)))
            readme(out,dict(status='queued',phase='waiting-for-predecessor',completed=0),dict(root='/dedicated',host='lab'))
            report=(out/'README.md').read_text()
            self.assertIn('30 minutes',report);self.assertIn('5 minutes',report)
            self.assertIn('18 fresh clusters',report);self.assertNotIn('45 fresh',report)


if __name__=='__main__':unittest.main()
