import copy
import json
import unittest

from check_client_history import check


def call(ident, start, end, kind, value=None, key='r', error=None):
    invoke = dict(type='invoke', op_id=ident, time_ns=start, kind=kind, key=key, clock_id='one-recorder')
    if kind == 'submit':
        invoke['input_hash'] = 'same-payload'
    events = [invoke]
    if end is not None:
        response = dict(type='info' if error else 'ok', op_id=ident, time_ns=end, clock_id='one-recorder')
        response.update(dict(error=error) if error else dict(value=value))
        events.append(response)
    return events


def value(worker=1, attempt=1, result='plan-A'):
    return dict(completed=True, worker=worker, attempt=attempt, result=result)


def run(*calls, **limits):
    events = sorted([e for c in calls for e in c], key=lambda x: x['time_ns'])
    return check(events, **limits)


class CompletionHistoryTests(unittest.TestCase):
    def test_acknowledged_write_then_matching_read(self):
        self.assertEqual(run(call(0, 1, 2, 'submit', value()), call(1, 3, 4, 'read', value()))['status'], 'passed')

    def test_stale_read_after_ack_is_a_violation(self):
        r = run(call(0, 1, 2, 'submit', value()), call(1, 3, 4, 'read', dict(completed=False)))
        self.assertEqual(r['status'], 'violation')

    def test_stale_read_overlapping_write_can_precede_write(self):
        self.assertEqual(run(call(0, 1, 5, 'submit', value()), call(1, 2, 4, 'read', dict(completed=False)))['status'], 'passed')

    def test_completed_read_without_any_submit_is_rejected(self):
        self.assertEqual(run(call(0, 1, 2, 'read', value()))['status'], 'violation')

    def test_two_concurrent_duplicate_results_cannot_disagree(self):
        self.assertEqual(run(call(0, 1, 4, 'submit', value()), call(1, 2, 3, 'submit', value(result='other-plan')))['status'], 'violation')

    def test_worker_change_after_completion_is_rejected(self):
        self.assertEqual(run(call(0, 1, 2, 'submit', value()), call(1, 3, 4, 'read', value(worker=2)))['status'], 'violation')

    def test_timed_out_write_can_become_visible_later(self):
        r = run(call(0, 1, 2, 'submit', error='timeout'), call(1, 3, 4, 'read', dict(completed=False)), call(2, 5, 6, 'read', value()))
        self.assertEqual(r['status'], 'passed')
        self.assertEqual(r['uncertain_submits'], 1)

    def test_timed_out_write_can_have_no_effect(self):
        self.assertEqual(run(call(0, 1, 2, 'submit', error='timeout'), call(1, 3, 4, 'read', dict(completed=False)))['status'], 'passed')

    def test_missing_reply_is_uncertain_not_an_ack(self):
        r = run(call(0, 1, None, 'submit'), call(1, 3, 4, 'read', value()))
        self.assertEqual(r['status'], 'passed')
        self.assertEqual(r['pending_operations'], 1)

    def test_unknown_before_any_write_and_duplicate_ack(self):
        r = run(call(0, 1, 2, 'read', dict(completed=False)), call(1, 3, 4, 'submit', value()), call(2, 5, 6, 'submit', value()))
        self.assertEqual(r['status'], 'passed')

    def test_independent_keys_do_not_share_state(self):
        self.assertEqual(run(call(0, 1, 2, 'submit', value(), key='a'), call(1, 3, 4, 'read', dict(completed=False), key='b'))['status'], 'passed')

    def test_reusing_id_with_different_input_is_invalid_workload(self):
        a, b = call(0, 1, 2, 'submit', value()), call(1, 3, 4, 'submit', value())
        b[0]['input_hash'] = 'different'
        self.assertEqual(run(a, b)['status'], 'invalid')

    def test_search_budget_never_yields_a_pass(self):
        self.assertEqual(run(call(0, 1, 2, 'submit', value()), max_states=0)['status'], 'inconclusive')

    def test_orphan_duplicate_and_reversed_events_are_invalid(self):
        events = call(0, 1, 2, 'submit', value())
        for invalid in [events[1:], events + [copy.deepcopy(events[1])], events[::-1], []]:
            self.assertEqual(check(invalid)['status'], 'invalid')

    def test_missing_observation_or_wrong_schema_is_invalid(self):
        events = call(0, 1, 2, 'read', {})
        self.assertEqual(check(events)['status'], 'invalid')

    def test_unrelated_monotonic_clocks_cannot_be_combined(self):
        events = call(0, 1, 2, 'submit', value())
        events[1]['clock_id'] = 'other-recorder'
        self.assertEqual(check(events)['status'], 'invalid')

    def test_native_payload_and_result_are_independently_recomputed(self):
        events = call(0, 1, 2, 'submit', value())
        payload = dict(SubmitIncident=dict(reporter=1, severity=1))
        events[0].update(key='1:2', request_id=dict(client=1, seq=2), input=payload, input_hash=json.dumps(payload))
        events[1]['value']['result'] = dict(Plan=dict(worker=1, attempt=1, plan=dict(items=[])))
        result = check(events)
        self.assertEqual(result['status'], 'passed')
        self.assertTrue(result['raw_inputs_verified'])
        for mutate in ['key', 'input', 'result']:
            bad = copy.deepcopy(events)
            if mutate == 'key':
                bad[0]['key'] = 'different-request'
            elif mutate == 'input':
                bad[0]['input']['SubmitIncident']['severity'] = 5
            else:
                bad[1]['value']['result']['Plan']['worker'] = 2
            self.assertEqual(check(bad)['status'], 'invalid', mutate)


if __name__ == '__main__':
    unittest.main()
