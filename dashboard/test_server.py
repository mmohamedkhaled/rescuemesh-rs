"""Measurement and validation regressions for the dashboard boundary."""
import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import server


class DashboardTests(unittest.TestCase):
    def test_invalid_loads_cannot_launch_processes(self):
        for value in [-1,0,257,1.5,True,float('nan')]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                server.workload({'users':value})

    def test_heartbeat_must_fit_the_election_window(self):
        for data in [{'heartbeat':150},{'election_min':400,'election_max':300}]:
            with self.assertRaises(ValueError): server.startup(data)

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
