"""Statistical and timing boundaries for real physical experiment reporting."""
import csv
import json
import math
from pathlib import Path
import tempfile
import unittest

from physical_performance_report import (aggregate, audit_trial, clock_audit, control_times, fairness,
                                         first_three, mean_ci, measure_client,
                                         node_metrics, percentile, provenance_audit,
                                         quantitative_observations, recovery_metrics, REVISIONS)


def save(path, value):
    path.write_text(json.dumps(value))


def client_fixture(path, nodes=3, users=1, offset=0):
    path.mkdir(parents=True)
    rows = [dict(start_ms='-0.000', latency_us=2000, ok=1, retries=0, worker=1, attempt=1, replied_by=1, kind='incident', unmet=0),
            dict(start_ms='0.000', latency_us=10000, ok=1, retries=0, worker=1, attempt=1, replied_by=1, kind='incident', unmet=0),
            dict(start_ms='100.000', latency_us=30000, ok=1, retries=2, worker=nodes, attempt=2, replied_by=1, kind='incident', unmet=1),
            dict(start_ms='999.000', latency_us=5000, ok=1, retries=1, worker=nodes, attempt=1, replied_by=1, kind='incident', unmet=0),
            dict(start_ms='900.000', latency_us=200000, ok=0, retries=2, worker=0, attempt=0, replied_by=0, kind='incident', unmet=0)]
    with (path / 'requests.csv').open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    shares = {f'node{n}': .5 if n in [1, nodes] else 0 for n in range(1, nodes + 1)}
    save(path / 'summary.json', dict(users=users, seed=11, policy='Metric', plan_effort=300,
                                    measured_s=1, completed=2, failed=1, throughput=2,
                                    answered_late=1, unmet_plans=1, retried=1,
                                    latency_ms=dict(mean=20, p50=20, p95=29, p99=29.8),
                                    share_by_worker=shares))
    save(path / 'run-start.json', dict(load_started_unix_ms=100000 + offset, warmup_ms=5000,
                                     measured_duration_ms=1000, seed=11, users=users))
    return dict(engine='paxos', policy='metric', users=users, effort=300, seed=1,
                warmup=5, server_count=nodes, client_count=1)


def resource_fixture(directory, count=3):
    (directory / 'client1').mkdir(exist_ok=True)
    rows = []
    # A restart resets CPU; the interval containing it has no meaningful delta.
    for t, cpu in [(0, 100), (1000, 200), (2000, 5), (3000, 105)]:
        for node in range(1, count + 1):
            rows.append(dict(t_ms=t, node=node, state='ready', queue=node, cost=0,
                             cpu_centis=cpu, rss_kb=1024 * node, log_bytes=1048576 * node,
                             applied=t, base_index=0, requests_kept=0, requests_open=0,
                             incidents=0, resources=0))
    with (directory / 'client1/nodes_timeline.csv').open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def trial(rate, repetition=1, effort=300, users=4, scenario='scale', nodes=3, clients=3):
    value = dict(engine='raft', policy='metric', scenario=scenario, users=users, effort=effort,
                 repetition=repetition, seed=100 + repetition, duration=20, workers=2,
                 server_count=nodes, client_count=clients, throughput=rate,
                 audit_problems=[], completed=round(rate * 20), failed_requests=0,
                 answered_late=1, censored_at_boundary=1, unmet_plans=0,
                 pooled_p99_ms=50, pooled_p50_ms=10, pooled_p95_ms=30,
                 fairness=1, fulfilled_percent=100, fulfilled_plans_per_s=rate,
                 resources={}, worker_shares=[1 / nodes] * nodes)
    return value


def recovery_fixture(recover=True):
    # Three separately timestamped client windows; each contributes 10/s.
    clients = [dict(measured_start_unix_ms=88000 + c * 100,
                    measured_end_unix_ms=125000 + c * 100) for c in range(3)]
    good = []
    for second in range(89, 125):
        if 100 <= second <= 108 or (not recover and second >= 100):
            continue
        for client in range(3):
            for k in range(10):
                good.append(dict(unix_ms=second * 1000 + k * 80 + 10 + client,
                                 latency_ms=10, client=client + 1))
    nodes = [dict(id=n, role='Leader' if n == 2 else 'Follower', applied=40,
                  state_hash=100, ready=True, silent=False, eligible=[1, 2, 3]) for n in [1, 2, 3]]
    events = [dict(kind='before-fault', time=99.9, nodes=nodes),
              dict(kind='kill', time=100, node=2, pid=123, data='/owned', signal='SIGKILL'),
              dict(kind='restart', time=106, node=2, pid=456, argv=['rm-node', '--data', '/owned']),
              dict(kind='sample', time=106.25, completed_at=106.40, nodes=nodes)]
    return dict(engine='raft', scenario='crash-recovery', victim=1), events, good, clients


class PerformanceReportTests(unittest.TestCase):
    def test_ci_uses_independent_trials_and_no_interval_for_a_single_soak(self):
        stats = mean_ci([10, 20, 30])
        self.assertAlmostEqual(stats['mean'], 20)
        self.assertAlmostEqual(stats['ci95'], 4.302652730 * 10 / math.sqrt(3))
        self.assertIsNone(mean_ci([100])['ci95'])
        self.assertEqual(mean_ci([]), dict(mean=None, ci95=None, n=0))

    def test_distinct_work_regimes_and_membership_do_not_get_pooled(self):
        records = [trial(rate, rep) for rep, rate in enumerate([10, 20, 30], 1)]
        records += [trial(50, effort=3000), trial(60, nodes=4, clients=1)]
        rows = aggregate(records)
        self.assertEqual(len(rows), 3)
        main = next(r for r in rows if r['repetitions'] == 3)
        self.assertEqual(main['total_users'], 12)
        self.assertEqual(main['throughput_mean'], 20)
        self.assertIsNotNone(main['throughput_ci95'])
        self.assertTrue(all(r['throughput_ci95'] is None for r in rows if r['repetitions'] == 1))
        self.assertEqual(next(r for r in rows if r['server_count'] == 4)['total_users'], 4)

    def test_duplicate_repetition_cannot_masquerade_as_independent_evidence(self):
        with self.assertRaisesRegex(ValueError, 'Duplicate repetition'):
            aggregate([trial(10), trial(20)])

    def test_recompute_excludes_negative_zero_warmup_and_retains_late_failures(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'client1'
            condition = client_fixture(root)
            result, records, good, problems, warnings = measure_client(root, condition, 1)
            self.assertEqual(problems, [])
            self.assertEqual(warnings, [])
            self.assertEqual(result['completed'], 2)
            self.assertEqual(result['started'], 4)
            self.assertEqual(result['failed_requests'], 1)
            self.assertEqual(result['answered_late'], 1)
            self.assertEqual(result['censored_at_boundary'], 2)
            self.assertEqual(result['fulfilled'], 1)
            self.assertEqual(result['retries_total'], 5)
            self.assertEqual(result['worker_counts'], [1, 0, 1])
            self.assertEqual(good[0]['unix_ms'], 105010)

    def test_membership_worker_four_and_five_are_included_from_raw_requests(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'client1'
            condition = client_fixture(root, nodes=5, offset=750)
            result, _, good, problems, _ = measure_client(root, condition, 1)
            self.assertEqual(problems, [])
            self.assertEqual(result['worker_counts'], [1, 0, 0, 0, 1])
            self.assertEqual(good[0]['unix_ms'], 105760)
            self.assertAlmostEqual(fairness(result['worker_counts']), .4)

    def test_optional_future_marker_calibration_subtracts_local_setup_delay(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'client1'
            condition = client_fixture(root)
            marker = json.loads((root / 'run-start.json').read_text())
            marker['load_elapsed_at_marker_ms'] = 12.5
            save(root / 'run-start.json', marker)
            result, _, good, problems, _ = measure_client(root, condition, 1)
            self.assertEqual(problems, [])
            self.assertTrue(result['marker_setup_offset_calibrated'])
            self.assertEqual(good[0]['unix_ms'], 104997.5)

    def test_tampered_summary_is_an_audit_finding(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / 'client1'
            condition = client_fixture(root)
            summary = json.loads((root / 'summary.json').read_text())
            summary['throughput'] = 100
            save(root / 'summary.json', summary)
            self.assertTrue(any('throughput' in p for p in measure_client(root, condition, 1)[3]))

    def test_complete_five_peer_inventory_is_required_even_when_common_rows_agree(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            condition = client_fixture(root / 'client1', nodes=5)
            condition.update(id='temporary-synthetic-evidence', status='passed', scenario='membership-scale',
                             repetition=1, duration=1, completed=2, failed_requests=1,
                             throughput=2, answered_late=1, unmet_plans=1,
                             resources=3000, started=100, ended=130)
            resource_fixture(root, 5)
            save(root / 'result.json', condition)
            cluster = ','.join(f'{n}=127.0.0.1:{17000 + n}' for n in range(1, 6))
            save(root / 'node-commands.json', {str(n): ['rm-node', '--id', str(n), '--cluster', cluster,
                                                       '--workers', '2', '--snapshot-every', '2000',
                                                       '--resources', 'directory'] for n in range(1, 6)})
            save(root / 'load-starts.json', {'1': json.loads((root / 'client1/run-start.json').read_text())})
            save(root / 'nodes-after.json', [dict(id=n, applied=5, state_hash=100, ready=True, silent=False,
                                                eligible=[1, 2, 3, 4, 5], config=dict(policy='Metric', plan_effort=300)) for n in range(1, 6)])
            check = ''.join(f'node {n} applied 5 hash 64\n' for n in range(1, 6)) + 'CONSISTENT\n'
            inventory = 'outcomes known: ' + ', '.join(f'node {n} 4' for n in range(1, 6)) + '; on every node 4; recorded differently 0\nOUTCOMES AGREE\n'
            (root / 'check.txt').write_text(check + inventory)
            condition['engine'] = 'direct'
            save(root / 'result.json', condition)
            measured = audit_trial(root)
            self.assertEqual(measured['audit_problems'], [])
            self.assertEqual(measured['total_users'], 1)
            self.assertEqual(measured['worker_counts'], [1, 0, 0, 0, 1])
            self.assertEqual(measured['resource_pool_size'],3000)
            self.assertEqual(measured['execution_started_unix_s'],100)
            (root / 'check.txt').write_text(check + inventory.replace('node 5 4', 'node 5 3'))
            measured = audit_trial(root)
            self.assertTrue(any('Complete direct outcome inventories' in p for p in measured['audit_problems']))

    def test_cpu_is_differentiated_once_and_restart_reset_interval_is_excluded(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            resource_fixture(root)
            result = node_metrics(root)
            self.assertEqual(result['cluster_cpu_mean_cores'], 3)
            self.assertEqual(result['cpu_counter_resets'], 3)
            self.assertEqual(result['cluster_peak_rss_mb'], 6)
            self.assertEqual(result['cluster_peak_log_mb'], 6)
            self.assertEqual(result['complete_cluster_samples'], 4)

    def test_recovery_requires_three_complete_bins_and_reports_confirmation_end(self):
        condition, events, good, clients = recovery_fixture()
        result = recovery_metrics(condition, events, good, clients)
        self.assertEqual(result['problems'], [])
        self.assertEqual(result['prefault_seconds'], 10)
        self.assertEqual(result['prefault_throughput'], 30)
        self.assertEqual(result['throughput_90pct']['window_start_s'], 9)
        self.assertEqual(result['throughput_90pct']['confirmed_at_s'], 12)
        self.assertEqual(result['throughput_90pct_after_restore']['after_restore_s'], 6)
        self.assertAlmostEqual(result['readiness']['target_ready']['upper_bound_s'], .4)
        self.assertEqual(result['prefault_applied_watermark'], 40)
        self.assertEqual(result['first_postrestore_survivor_applied_watermark'], 40)
        self.assertIn('restore_frontier_ready_eligible', result['readiness'])

    def test_no_completions_never_means_zero_latency_or_instant_recovery(self):
        condition, events, good, clients = recovery_fixture(recover=False)
        result = recovery_metrics(condition, events, good, clients)
        self.assertEqual(result['problems'], [])
        self.assertIsNone(result['throughput_90pct_after_restore'])
        self.assertIsNone(result['latency_2x_after_restore'])
        self.assertIsNone(result['throughput_and_latency_after_restore'])
        self.assertGreater(result['longest_completion_gap_ms'], 24000)

    def test_nonconsecutive_or_partial_evidence_does_not_satisfy_three_bins(self):
        bins = [dict(second=n, completed=10) for n in [0, 1, 3, 4]]
        self.assertIsNone(first_three(bins, lambda b: b['completed'] >= 9, 0))
        bins.append(dict(second=5, completed=10))
        self.assertEqual(first_three(bins, lambda b: True, 0), dict(window_start_s=3, confirmed_at_s=6))

    def test_proxy_actual_rule_change_range_supersedes_dispatch_timestamp(self):
        event = dict(time=100, controls={'1': dict(changed=[dict(at=99), dict(at=100.1)]),
                                        '2': dict(changed=[dict(at=100.3)]),
                                        '3': dict(changed=[dict(at=100.2)])})
        self.assertEqual(control_times(event), (100.1, 100.3))

    def test_all_peer_isolation_requires_real_drops_and_stopped_chosen_logs_after_drain(self):
        condition, _, good, clients = recovery_fixture()
        condition.update(engine='paxos', scenario='quorum-recovery')
        controls, healed = {}, {}
        for source in [1, 2, 3]:
            rules = {str(t): dict(blocked=True) for t in [1, 2, 3] if t != source}
            controls[str(source)] = dict(rules=rules, changed=[dict(at=100 + source / 100)],
                                          stats={target: dict(dropped=0) for target in rules})
            healed[str(source)] = dict(rules={}, changed=[dict(at=106 + source / 100)],
                                       stats={target: dict(dropped=10) for target in rules})
        nodes = [dict(id=n, applied=5, chosen_upto=5, state_hash=100, ready=True,
                      silent=False, eligible=[1, 2, 3]) for n in [1, 2, 3]]
        events = [dict(kind='isolate-all-peers', time=99.9, controls=controls),
                  dict(kind='sample', time=102.5, completed_at=102.6, nodes=nodes),
                  dict(kind='sample', time=105, completed_at=105.1, nodes=nodes),
                  dict(kind='restore-all-peers', time=105.9, controls=healed),
                  dict(kind='sample', time=107, completed_at=107.1, nodes=nodes)]
        result = recovery_metrics(condition, events, good, clients)
        self.assertEqual(result['problems'], [])
        self.assertAlmostEqual(result['fully_injected_s'], 5.98)
        events[2]['nodes'] = [dict(n, chosen_upto=6) for n in nodes]
        result = recovery_metrics(condition, events, good, clients)
        self.assertTrue(any('log advanced' in p for p in result['problems']))
        events[2]['nodes'] = nodes
        healed['1']['stats']['2']['dropped'] = 0
        result = recovery_metrics(condition, events, good, clients)
        self.assertTrue(any('no dropped-frame evidence' in p for p in result['problems']))

    def test_missing_provenance_hash_or_wrong_source_is_not_verified(self):
        hosts = ['a', 'b']
        identities = {h: {e: dict(node_source_revision=r, **{name: 'a' * 64 for name in ['rm-node', 'rm-load', 'rm-ctl', 'rm-audit-log', 'load_source_sha256']}) for e, r in REVISIONS.items()} for h in hosts}
        self.assertEqual(provenance_audit(identities, hosts), [])
        identities['a']['raft']['node_source_revision'] = 'unmeasured'
        del identities['b']['direct']['rm-node']
        problems = provenance_audit(identities, hosts)
        self.assertTrue(any('source revision' in p for p in problems))
        self.assertTrue(any('rm-node' in p for p in problems))

    def test_clock_offset_bounds_are_recomputed_from_raw_exchange_timestamps(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'clock.json'
            sample = dict(reference_started_ns=1000000, reference_finished_ns=2000000,
                          remote_unix_ns=1600000, offset_low_ms=-.4, offset_high_ms=.6)
            value = dict(hosts={'a': dict(samples=[sample], intersected_offset_interval_ms=[-.4, .6])},
                         conservative_pairwise_interval_width_ms=1)
            save(path, value)
            result = clock_audit(path, ['a'])
            self.assertEqual(result['problems'], [])
            self.assertEqual(result['max_possible_pairwise_offset_ms'], 1)
            value['hosts']['a']['samples'][0]['offset_low_ms'] = -.1
            save(path, value)
            self.assertTrue(clock_audit(path, ['a'])['problems'])

    def test_scale_observations_remain_explicitly_partial_until_all_four_three_repeat_points(self):
        records = [trial(rate, rep, users=users) for users, rate in [(4, 100), (32, 200), (128, 210), (512, 205)] for rep in [1, 2, 3]]
        observations = quantitative_observations(aggregate(records), records)
        scale = next(r for r in observations if r['kind'] == 'user-scale')
        self.assertTrue(scale['complete_condition_set'])
        self.assertEqual(scale['peak_users'], 384)
        self.assertAlmostEqual(scale['high_to_base_throughput_ratio'], 2.05)
        partial = quantitative_observations(aggregate(records[:-1]), records[:-1])[0]
        self.assertFalse(partial['complete_condition_set'])


if __name__ == '__main__':
    unittest.main()
