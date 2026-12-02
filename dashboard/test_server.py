"""Measurement and validation regressions for the dashboard boundary."""
import csv
import json
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import server
from audit_campaigns import condition_errors


class DashboardTests(unittest.TestCase):
    def test_lab_routes_keep_host_origin_and_input_validation(self):
        from lab_monitor import LabMonitor
        from types import SimpleNamespace
        monitor=LabMonitor(runner=lambda config:{'campaigns':[]})
        httpd=server.ThreadingHTTPServer(('127.0.0.1',0),server.Handler)
        thread=threading.Thread(target=httpd.serve_forever,daemon=True);thread.start()
        base=f'http://127.0.0.1:{httpd.server_port}'
        try:
            with patch.object(server.Handler,'engine',SimpleNamespace(lab=monitor),create=True):
                with urlopen(base+'/api/lab/state') as response:
                    self.assertEqual(json.load(response)['connection'],'disconnected')
                for headers,body,code in [
                    ({'Origin':'http://external.example'}, {},403),
                    ({'Host':'external.example'}, {},403),
                    ({'Sec-Fetch-Site':'cross-site'}, {},403),
                    ({}, {'campaign':'rescuemesh-rs-campaign-$(echo injected)'},400),
                    ({}, {'trial':'../secret'},400),
                ]:
                    req=Request(base+'/api/lab/connect',data=json.dumps(body).encode(),headers={'Content-Type':'application/json',**headers})
                    with self.assertRaises(HTTPError) as error: urlopen(req)
                    self.assertEqual(error.exception.code,code)
                req=Request(base+'/api/lab/disconnect',data=b'{}',headers={'Content-Type':'application/json'})
                with urlopen(req) as response: self.assertTrue(json.load(response)['ok'])
        finally:
            monitor.close();httpd.shutdown();httpd.server_close();thread.join(5)

    def test_physical_json_download_and_report_file_whitelist(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(server,'ROOT',Path(temp)):
            report=Path(temp)/'docs/physical-audit-2026-11-03'
            report.mkdir(parents=True)
            (report/'audit.json').write_text('{"summary":{"audited_trials":171}}')
            (report/'private.txt').write_text('not an exposed artifact')
            for child in ['resilience','resilience/retest','performance']:
                directory=report/child;directory.mkdir(parents=True,exist_ok=True)
                (directory/'verification.json').write_text('{"status":"verified"}')
                (directory/'private.txt').write_text('not exposed')
            retest=report/'performance/raft-status-retest';retest.mkdir()
            (retest/'summary.json').write_text('{"trials":6}')
            (retest/'diagnostic-source.patch').write_text('--- old\n+++ corrected\n')
            httpd=server.ThreadingHTTPServer(('127.0.0.1',0),server.Handler)
            thread=threading.Thread(target=httpd.serve_forever,daemon=True)
            thread.start()
            base=f'http://127.0.0.1:{httpd.server_port}'
            try:
                with urlopen(base+'/physical-audit/audit.json') as response:
                    self.assertEqual(response.headers.get_content_type(),'application/json')
                    self.assertEqual(json.load(response),{'summary':{'audited_trials':171}})
                for child in ['resilience','resilience/retest','performance']:
                    with urlopen(base+'/physical-audit/'+child+'/verification.json') as response:
                        self.assertEqual(response.headers.get_content_type(),'application/json')
                        self.assertEqual(json.load(response),{'status':'verified'})
                with urlopen(base+'/physical-audit/performance/raft-status-retest/summary.json') as response:
                    self.assertEqual(json.load(response),{'trials':6})
                with urlopen(base+'/physical-audit/performance/raft-status-retest/diagnostic-source.patch') as response:
                    self.assertEqual(response.headers.get_content_type(),'text/plain')
                    self.assertEqual(response.read(),b'--- old\n+++ corrected\n')
                for path in ['private.txt','resilience/private.txt','resilience/retest/private.txt','performance/private.txt','../../Cargo.toml','%2e%2e/Cargo.toml']:
                    with self.subTest(path=path),self.assertRaises(HTTPError) as error:
                        urlopen(base+'/physical-audit/'+path)
                    self.assertEqual(error.exception.code,404)
            finally:
                httpd.shutdown();httpd.server_close();thread.join(timeout=5)

    def test_atomic_json_retries_a_windows_reader_lock_without_truncating_the_old_file(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'audit.json'
            path.write_text('{"old": true}')
            replace=Path.replace
            attempts=[]
            def locked_once(source,destination):
                attempts.append(source)
                if len(attempts)==1:
                    self.assertEqual(json.loads(path.read_text()),{'old':True})
                    raise PermissionError('destination held by a Windows reader')
                return replace(source,destination)
            with patch.object(Path,'replace',locked_once),patch.object(server.time,'sleep'):
                server.save_json(path,{'new':True})
            self.assertEqual(len(attempts),2)
            self.assertEqual(json.loads(path.read_text()),{'new':True})
            self.assertEqual(list(Path(temp).glob('*.tmp')),[])

    def test_atomic_json_does_not_hide_a_persistent_access_error(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'audit.json';path.write_text('{"old": true}')
            with patch.object(Path,'replace',side_effect=PermissionError('persistent denial')) as replace,patch.object(server.time,'sleep'):
                with self.assertRaises(PermissionError):server.save_json(path,{'new':True})
            self.assertEqual(replace.call_count,12)
            self.assertEqual(json.loads(path.read_text()),{'old':True})
            self.assertEqual(list(Path(temp).glob('*.tmp')),[])

    def test_delivered_transfer_can_time_out_and_remains_a_measured_outcome(self):
        run={'scenario':'transfer','summary':{'seed':5012,'leader_changes':0},'settings':{'seed':5012}}
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp)
            self.assertTrue(condition_errors(run,directory))
            (directory/'node2-events.jsonl').write_text(json.dumps({'ev':'transfer','node':2,'to':3})+'\n')
            self.assertEqual(condition_errors(run,directory),[])

    def test_a_delivered_fault_keeps_censored_recovery_as_an_outcome(self):
        run={'scenario':'prevote','summary':{'seed':6015,'fault_ms':8000,'recovered':False},'settings':{'seed':6015}}
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp)
            self.assertTrue(condition_errors(run,directory))
            (directory/'node3-events.jsonl').write_text(json.dumps({'ev':'silent_start','node':3,'duration_ms':8000})+'\n')
            self.assertEqual(condition_errors(run,directory),[])

    def test_periodic_delivery_does_not_require_recovery_before_the_observation_ends(self):
        run={'scenario':'periodic','summary':{'seed':8001,'recoveries':0},'settings':{'seed':8001}}
        with tempfile.TemporaryDirectory() as temp:
            directory=Path(temp)
            path=directory/'node1-events.jsonl'
            path.write_text(json.dumps({'ev':'fault_agreed','node':1})+'\n')
            self.assertTrue(condition_errors(run,directory))
            path.write_text(path.read_text()+json.dumps({'ev':'silent_start','node':1})+'\n')
            self.assertEqual(condition_errors(run,directory),[])

    def test_campaign_preserves_the_requested_seed_in_native_workload_settings(self):
        engine=server.Engine.__new__(server.Engine)
        engine.lock=threading.RLock()
        engine.jobs={}
        engine.campaign=None
        engine.config=server.startup({})
        engine.campaign_cancel=threading.Event()
        engine.start=lambda *args,**kwargs:None
        engine.configure=lambda *args,**kwargs:None
        observed=[]
        def run(settings,**kwargs):
            observed.append(settings.copy())
            job={'id':str(len(observed)),'status':'completed'}
            engine.jobs[job['id']]=job
            return job
        engine.run=run
        with patch.object(server.threading.Thread,'start',lambda thread:thread.run()),patch.object(server,'save_json'):
            campaign=engine.start_campaign({'seed':1234,'repeats':2,'levels':[8],'policies':['metric','random']})
        self.assertEqual(campaign['status'],'completed')
        self.assertEqual(sorted(s['seed'] for s in observed),[1234,1234,1235,1235])

    def test_scheduled_conditions_cannot_finish_before_the_injection(self):
        for scenario in ['imbalance','failure','recovery','periodic']:
            with self.subTest(scenario=scenario), self.assertRaises(ValueError):
                server.validate_scenario(server.workload({'requests':50}),scenario,1000)
        server.validate_scenario(server.workload({'requests':10000}),'normal',8000)

    def test_periodic_scenarios_allow_time_for_fault_and_recovery(self):
        with self.assertRaises(ValueError):
            server.validate_scenario(server.workload({'duration':15}),'periodic',20000)
        server.validate_scenario(server.workload({'duration':36}),'periodic',20000)

    def test_trial_order_is_reproducible_and_interleaves_policies(self):
        order=server.campaign_order(['metric','random','static'],[8,64],3,[None],1234)
        self.assertEqual(order,server.campaign_order(['metric','random','static'],[8,64],3,[None],1234))
        self.assertEqual(len(order),18)
        for repetition in range(1,4):
            block=order[(repetition-1)*6:repetition*6]
            self.assertEqual({row[2] for row in block},{repetition})
            self.assertEqual({(p,u) for p,u,_,_ in block},{(p,u) for p in ['metric','random','static'] for u in [8,64]})

    def test_invalid_loads_cannot_launch_processes(self):
        for value in [-1,0,257,1.5,True,float('nan')]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                server.workload({'users':value})

    def test_engine_settings_have_no_coordinator_timers(self):
        # The shared log has no coordinator; Raft's election timers and switches are gone.
        settings=server.startup({'election_min':400,'heartbeat':150,'pre_vote':False})
        self.assertEqual(sorted(settings),['bid_window','fsync','resources','suspect_ms','workers'])
        with self.assertRaises(ValueError): server.startup({'fsync':'yes'})

    def test_directory_mode_is_a_startup_setting_and_resource_clients_a_workload_one(self):
        # Design log D82, D144: the peers plan from the cloud (default) or from the directory.
        self.assertEqual(server.startup({})['resources'],'cloud')
        self.assertEqual(server.startup({'resources':'directory'})['resources'],'directory')
        with self.assertRaises(ValueError): server.startup({'resources':'elsewhere'})
        self.assertEqual(server.workload({})['resource_clients'],0)
        self.assertEqual(server.workload({'resource_clients':300})['resource_clients'],300)
        with self.assertRaises(ValueError): server.workload({'resource_clients':-1})

    def test_confidence_interval_uses_runs_not_request_count(self):
        mean, half=server.confidence([2,4,6,8])
        self.assertAlmostEqual(mean,5)
        self.assertAlmostEqual(half,4.108,places=2)
        self.assertEqual(server.confidence([100]),[100,None])

    def test_31_run_interval_does_not_understate_the_critical_value(self):
        values=list(range(31))
        _,half=server.confidence(values)
        expected=2.042*server.statistics.stdev(values)/(31**.5)
        self.assertAlmostEqual(half,expected)

    def test_histogram_excludes_warmup_failures_and_late_answers(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(server,'RUNTIME',Path(temp)):
            run='a'*32
            path=Path(temp)/'runs'/run
            path.mkdir(parents=True)
            with (path/'requests.csv').open('w',newline='') as out:
                writer=csv.writer(out)
                writer.writerow(['start_ms','latency_us','ok'])
                writer.writerows([['-0.000',1000,1],[0,1000,1],[10,2000,1],[900,200000,1],[0,1000,0]])
            engine=server.Engine.__new__(server.Engine)
            engine.jobs={run:{'id':run,'status':'completed','summary':{'measured_s':1}}}
            detail=engine.detail(run)
            self.assertEqual(sum(b['n'] for b in detail['histogram']),2)


if __name__=='__main__': unittest.main()
