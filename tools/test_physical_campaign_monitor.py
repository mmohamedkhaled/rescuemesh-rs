import copy
import csv
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from types import SimpleNamespace

from physical_24h import performance_finding, save, supervise, wait_for_deadline
from physical_campaign_monitor import assess, due_hours, install_cron, retire_cron


class CampaignMonitoringTests(unittest.TestCase):
    def fixture(self,path):
        # The previous failure's key property: valid CSV arithmetic, a request
        # that fails near 60 seconds, and a fully converged three-peer state.
        result=dict(id='case',engine='paxos',scenario='stress',policy='metric',users=1024,
                    duration=180,warmup=10,status='failed',completed=3,failed_requests=3,
                    verification_error='Raw arithmetic, request failure, or direct-outcome acknowledgement check failed')
        for client in range(1,4):
            directory=path/f'client{client}';directory.mkdir(parents=True)
            save(directory/'summary.json',dict(measured_s=180,completed=1,failed=1,throughput=1/180,
                 latency_ms=dict(mean=1,p50=1,p95=1,p99=1),share_by_worker=dict(node1=1,node2=0,node3=0),
                 accept_conflicts=0,take_unacked=0))
            with (directory/'requests.csv').open('w') as f:
                writer=csv.DictWriter(f,fieldnames=['start_ms','latency_us','ok','worker','kind','unmet'])
                writer.writeheader()
                writer.writerow(dict(start_ms='1.000',latency_us=1000,ok=1,worker=1,kind='incident',unmet=0))
                writer.writerow(dict(start_ms='44604.777',latency_us=61658075,ok=0,worker=0,kind='incident',unmet=0))
        save(path/'nodes-after.json',[dict(ready=True,silent=False,eligible=[1,2,3]) for _ in range(3)])
        (path/'check.txt').write_text(''.join(f'node {n} applied 40808 hash 1cc6c24eedeae91a\n' for n in [1,2,3])+'CONSISTENT\n')
        return result

    def test_load_failures_are_retained_only_with_independent_evidence(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp);result=self.fixture(path)
            decision=performance_finding(path,result)
            self.assertTrue(decision['continue_campaign'],decision)
            self.assertEqual(sum(c['failed'] for c in decision['raw_checks']),3)
            self.assertEqual(result['status'],'failed')
            cases=[dict(error='convergence failed'),dict(collection_error='rsync failed'),
                   dict(scenario='partition'),dict(runner='resilience'),dict(failed_requests=2),dict(failed_requests=0)]
            for change in cases:
                with self.subTest(change=change):
                    self.assertFalse(performance_finding(path,dict(result,**change))['continue_campaign'])
            for field,value in [('completed',2),('take_unacked',1),('accept_conflicts',1)]:
                file=path/'client1/summary.json';original=json.loads(file.read_text())
                save(file,dict(original,**{field:value}))
                self.assertFalse(performance_finding(path,result)['continue_campaign'])
                save(file,original)
            (path/'check.txt').write_text('CONSISTENT\n')
            self.assertFalse(performance_finding(path,result)['continue_campaign'])

    def test_retained_failed_trial_does_not_stop_following_trials_or_skip_deadline(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-test-') as temp:
            root=Path(temp);(root/'evidence').mkdir()
            base=dict(engine='paxos',scenario='stress',policy='metric',duration=180,warmup=10,users=1024)
            def launch(argv,**kwargs):
                if '--trial' in argv:
                    path=Path(argv[argv.index('--trial')+1]).parent
                    trial=json.loads((path/'scheduled-trial.json').read_text())
                    if trial['scenario']=='stress':
                        value=self.fixture(path);value.update(id=trial['id'])
                    else:value=dict(trial,status='passed')
                    save(path/'result.json',value)
                return Mock(pid=12345,poll=Mock(return_value=0))
            args=SimpleNamespace(root=root,profile='autonomous',hours=8,port=18101,continue_performance_findings=True)
            with patch('physical_24h.block',side_effect=[[base,dict(base,scenario='scale')],[]]), \
                 patch('physical_24h.Performance.preflight'), \
                 patch('physical_24h.cleanup',return_value={'clean':True}), \
                 patch('physical_24h.subprocess.Popen',side_effect=launch), \
                 patch('physical_24h.subprocess.run',return_value=Mock(returncode=0)), \
                 patch('physical_24h.wait_for_deadline',return_value='completed') as wait:
                self.assertEqual(supervise(args),1)  # findings never become a clean exit
            state=json.loads((root/'status.json').read_text())
            self.assertEqual((state['status'],state['completed']),('completed-with-findings',2))
            wait.assert_called_once_with(root,state['schedule']['deadline_unix_s'])
            summary=json.loads((root/'report/summary.json').read_text())
            self.assertEqual((summary['passed'],summary['failed'],summary['totals']['failed_requests']),(1,1,3))

    def test_deadline_guard_race_preserves_full_window_but_other_stops_abort(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            for reason,expected in [('deadline','completed'),('capacity-guard','aborted'),('independent-monitor-stop','aborted')]:
                save(root/'guard-stop.json',dict(reason=reason))
                with patch('physical_24h.time.time',return_value=28801):
                    self.assertEqual(wait_for_deadline(root,28800),expected)

    def test_hourly_checks_are_aligned_and_restart_does_not_duplicate(self):
        schedule=dict(started_unix_s=100,deadline_unix_s=28900,hours=8)
        self.assertEqual(due_hours(schedule,100,set()),[0])
        self.assertEqual(due_hours(schedule,3699,{0}),[])
        self.assertEqual(due_hours(schedule,3700,{0}),[1])
        self.assertEqual(due_hours(schedule,28990,{0,1,2,3,4,5,6,7}),[8])
        self.assertEqual(due_hours(schedule,99999,set(range(9))),[])

    def test_cron_install_and_retirement_preserve_unrelated_jobs(self):
        with tempfile.TemporaryDirectory(prefix='rescuemesh-rs-campaign-test-') as temp:
            root=Path(temp);other='17 2 * * * /home/cse1/existing-job\n'
            current=other
            def crontab(argv,**kwargs):
                nonlocal current
                if argv==['crontab','-l']:return Mock(returncode=0,stdout=current)
                self.assertEqual(argv,['crontab','-'])
                current=kwargs['input'];return Mock(returncode=0)
            with patch('physical_campaign_monitor.subprocess.run',side_effect=crontab):
                install_cron(root)
                installed=current
                self.assertIn(other,current)
                self.assertIn('* * * * * /usr/bin/python3',current)
                install_cron(root)
                self.assertEqual(current,installed)
                retire_cron(root)
            self.assertEqual(current,other)

    def test_monitor_distinguishes_hour_soak_from_stalled_supervisor(self):
        schedule=dict(started_unix_s=100,deadline_unix_s=28900,hours=8,storage_audit_timeout_s=3600)
        state=dict(status='running',current=dict(scenario='soak'))
        pulse=dict(time=3800,phase='trial',worker_deadline_unix_s=4010)
        processes=dict(supervisor=[1],guard=[2])
        hosts=[dict(reachable=True,available_kb=8*1024**2,disk_free_bytes=100*1024**3)]*6
        self.assertEqual(assess(schedule,state,pulse,processes,hosts,3800),[])
        self.assertIn('trial-exceeded-time-bound',assess(schedule,state,pulse,processes,hosts,4101))
        self.assertIn('guard-missing',assess(schedule,state,pulse,dict(supervisor=[1],guard=[]),hosts,3800))
        self.assertIn('campaign-ended-early',assess(schedule,dict(status='aborted'),pulse,processes,hosts,3800))
        self.assertIn('invalid-early-completion',assess(schedule,dict(status='completed'),pulse,processes,hosts,3800))


if __name__=='__main__':unittest.main()
