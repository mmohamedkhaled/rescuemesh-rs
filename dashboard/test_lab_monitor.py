"""Data-boundary regressions: absence, pacing, truncation, clock scope and SSH lifecycle."""
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path
from lab_monitor import LabMonitor, TraceCache, client_sample, jsonlines, normalise
from lab_probe import collect


def raw_file(text, mtime=999): return {'text': text, 'mtime': mtime}


def fixture(terminal=False):
    return {'observed_unix_s': 1000, 'campaign': 'rescuemesh-rs-campaign-test', 'trial': '0001-paxos',
        'status': {'status': 'completed' if terminal else 'running', 'current': {'id': '0001-paxos'}},
        'recorded': terminal, 'sources': [{'role': 'client', 'host': str(i), 'index': i, 'observed_unix_s': 1000,
            'files': {'client-timeline.csv': raw_file('elapsed_ms,dispatched,finished,timed_out,generator_dropped,active,native_pending\n1000,100,80,10,0,20,20\n2000,300,260,20,1,40,40\n'),
            'nodes-timeline.jsonl': raw_file(json.dumps({'elapsed_ms': 2000, 'nodes': [None, {'id': 2, 'queue_len': 8}, None]})+'\n')},
            'traces': {}} for i in range(1,4)]}


class LabMonitorTests(unittest.TestCase):
    def test_observed_rates_and_timeout_semantics(self):
        out = normalise(fixture(), TraceCache(), now=1000)
        self.assertEqual(out['mode'], 'live')
        self.assertEqual(out['aggregate']['generated_rps'], 600)
        self.assertEqual(out['aggregate']['settled_rps'], 540)
        self.assertEqual(out['aggregate']['successful'], 720)
        self.assertEqual(out['aggregate']['timed_out'], 60)
        self.assertIsNone(out['nodes'][0])
        self.assertEqual(out['nodes'][1]['queue_len'], 8)

    def test_a_missing_generator_never_becomes_zero_or_partial_aggregate(self):
        raw = fixture(); raw['sources'][1] = {'role': 'client', 'host': '2', 'index': 2, 'error': 'SSH timeout'}
        out = normalise(raw, TraceCache(), now=1000)
        self.assertEqual(out['mode'], 'waiting')
        self.assertIsNone(out['aggregate']['generated_rps'])
        self.assertIsNone(out['aggregate']['timed_out'])
        self.assertIsNone(out['clients'][1]['sample'])
        self.assertIn('SSH timeout', out['warnings'][0])

    def test_completed_campaign_is_recorded_even_when_file_was_just_copied(self):
        out = normalise(fixture(True), TraceCache(), now=1000)
        self.assertEqual(out['mode'], 'recorded')
        self.assertFalse(any(c['fresh'] for c in out['clients']))
        self.assertFalse(out['nodes_fresh'])

    def test_stale_samples_and_cross_host_clock_offset(self):
        raw = fixture()
        for source in raw['sources']: source['files']['client-timeline.csv']['mtime'] = 980
        self.assertEqual(normalise(raw, TraceCache(), now=1000)['mode'], 'stale')
        # File age uses the data host's own clock, not the controller's clock.
        for source in raw['sources']:
            source['observed_unix_s'] = 1200
            source['files']['client-timeline.csv']['mtime'] = 1199
        self.assertEqual(normalise(raw, TraceCache(), now=1000)['mode'], 'live')
        raw['collection_duration_s']=9
        self.assertEqual(normalise(raw, TraceCache(), now=1000)['mode'], 'stale')

    def test_incomplete_rows_resets_and_nonfinite_values_are_not_fabricated(self):
        raw = raw_file('1000,100,80,10,0,20,20\n2000,200,160,20,0,40,40')
        row = client_sample(raw)
        self.assertEqual(row['dispatched'], 100)
        self.assertIsNone(row['generated_rps'])
        for text in ['2000,200,160,20,0,40,40\n1000,100,80,10,0,20,20\n', '1000,100,80,10,0,20,20\n2000,1,1,0,0,0,0\n']:
            self.assertIsNone(client_sample(raw_file(text))['generated_rps'])
        self.assertIsNone(client_sample(raw_file('NaN,1,1,0,0,0,0\n')))
        self.assertIsNone(client_sample(raw_file('1000,'+'9'*1000+',1,0,0,0,0\n')))
        self.assertEqual(jsonlines(raw_file('{bad}\n{"ok":true}\n{"partial":')), [{'ok': True}])

    def test_trace_dedup_large_ids_and_bounded_cache(self):
        cache = TraceCache()
        event = {'request': '18446744073709551615:23', 'clock': 'one', 'seq': 0, 'mono_ns': 7, 'wall_us': 1000000, 'stage': 'middleware.request'}
        batch = [('client1', {'segments': [raw_file(json.dumps(event)+'\n')]})]
        cache.add(batch); self.assertEqual(len(cache.add(batch)['events']), 1)
        self.assertEqual(cache.add(batch)['events'][0]['request'], event['request'])
        many = '\n'.join(json.dumps(dict(event, seq=i, wall_us=i)) for i in range(5100))+'\n'
        out = cache.add([('client1', {'segments': [raw_file(many)]})])
        self.assertEqual(len(out['events']), 5000)
        self.assertEqual(out['cache_evictions'], 100)

    def test_read_only_probe_finds_retained_evidence_and_never_traverses(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/'rescuemesh-rs-campaign-test'; path = root/'evidence'/'0001-paxos'/'client1'
            path.mkdir(parents=True)
            (root/'status.json').write_text('{"status":"completed"}')
            (path/'client-timeline.csv').write_text('1000,1,1,0,0,0,0\n')
            out = collect({'parent': tmp, 'campaign': root.name})
            self.assertTrue(out['recorded']); self.assertEqual(out['trial'], '0001-paxos')
            self.assertEqual(len(out['sources']), 6)
            for name in ['../secret', 'rescuemesh-rs-campaign-x/../../secret', 'x;echo secret']:
                with self.assertRaises(ValueError): collect({'parent': tmp, 'campaign': name})

    def test_disconnect_ignores_a_result_from_an_inflight_collection(self):
        entered, release = threading.Event(), threading.Event()
        def runner(config): entered.set(); release.wait(2); return fixture()
        monitor = LabMonitor(runner=runner)
        try:
            for value in ['../secret', 'rescuemesh-rs-campaign-$(echo secret)', 'rescuemesh-rs-campaign-a;b']:
                with self.assertRaises(ValueError): monitor.connect({'campaign': value})
            with self.assertRaises(ValueError): monitor.connect({'trial': '../data'})
            monitor.connect({'campaign': 'rescuemesh-rs-campaign-test'})
            self.assertTrue(entered.wait(2)); monitor.disconnect(); release.set()
            monitor.thread.join(.1)
            self.assertEqual(monitor.snapshot()['connection'], 'disconnected')
        finally: release.set(); monitor.close(); monitor.thread.join(2)

    def test_connection_failure_retains_explicitly_stale_evidence(self):
        monitor = LabMonitor(runner=lambda c: (_ for _ in ()).throw(TimeoutError('SSH timeout')))
        try:
            monitor.connect({})
            deadline=time.monotonic()+2
            while monitor.snapshot()['connection']=='connecting' and time.monotonic()<deadline: time.sleep(.01)
            self.assertEqual(monitor.snapshot()['connection'], 'error')
            self.assertIn('SSH timeout', monitor.snapshot()['error'])
        finally: monitor.close(); monitor.thread.join(2)

    def test_observer_recovers_after_an_unexpected_probe_failure(self):
        attempts=[]
        def runner(config):
            attempts.append(config)
            if len(attempts)==1: raise RuntimeError('corrupt probe response')
            return fixture()
        monitor=LabMonitor(runner=runner)
        try:
            monitor.connect({})
            deadline=time.monotonic()+2
            while monitor.snapshot()['connection']=='connecting' and time.monotonic()<deadline: time.sleep(.01)
            self.assertEqual(monitor.snapshot()['connection'],'error')
            self.assertTrue(monitor.thread.is_alive())
            monitor.wake.set()
            while monitor.snapshot()['connection']!='connected' and time.monotonic()<deadline: time.sleep(.01)
            self.assertEqual(monitor.snapshot()['connection'],'connected')
        finally: monitor.close(); monitor.thread.join(2)


if __name__ == '__main__': unittest.main()
