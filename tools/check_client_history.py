#!/usr/bin/env python3
"""Check the client completion-register contract, independently of replica state.

A submit publishes an immutable (worker, attempt) completion for one request ID.
A status read observes either no completion (Unknown/Assigned) or that completion.
Successful duplicate submits must also return the identical full result. This is
not a model of resource allocation, directory consistency, or the entire service.
Times must come from ONE monotonic clock; no wall-clock offset is assumed.
"""
import argparse
import hashlib
import json
from pathlib import Path
import time


class InvalidHistory(ValueError):
    pass


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def raw_observation(op, value):
    """Recompute the normalized observation from the recorded native result."""
    result = value.get('result')
    if not isinstance(result, dict) or len(result) != 1:
        raise InvalidHistory('native result must have exactly one variant')
    if op['kind'] == 'submit':
        body = result.get('Plan')
        if not isinstance(body, dict) or 'plan' not in body:
            raise InvalidHistory('native incident result must be a plan')
    else:
        body = result.get('Status')
        if body == 'Unknown' or isinstance(body, dict) and set(body) == {'Assigned'}:
            return dict(completed=False)
        if not isinstance(body, dict) or set(body) != {'Completed'}:
            raise InvalidHistory('unexpected native status result')
        body = body['Completed']
    return dict(completed=True, worker=body.get('worker'), attempt=body.get('attempt'))


def parse(events):
    calls = {}
    previous = -1
    clock = None
    for event in events:
        if not isinstance(event, dict):
            raise InvalidHistory('event must be an object')
        t = event.get('time_ns')
        if isinstance(t, bool) or not isinstance(t, int) or t < previous:
            raise InvalidHistory('events need ordered integer times from one monotonic clock')
        previous = t
        if not isinstance(event.get('clock_id'), str) or not event['clock_id']:
            raise InvalidHistory('every event must identify the common monotonic recorder')
        if clock is not None and event['clock_id'] != clock:
            raise InvalidHistory('histories from different monotonic clocks cannot be merged')
        clock = event['clock_id']
        ident = event.get('op_id')
        if isinstance(ident, bool) or not isinstance(ident, int) or ident < 0:
            raise InvalidHistory('invalid operation ID')
        typ = event.get('type')
        if typ == 'invoke':
            if ident in calls or event.get('kind') not in ('submit', 'read'):
                raise InvalidHistory('duplicate invocation or unknown operation kind')
            key = event.get('key')
            if not isinstance(key, str) or not key:
                raise InvalidHistory('request key must be a nonempty string')
            if event['kind'] == 'submit' and not event.get('input_hash'):
                raise InvalidHistory('submit must identify its payload')
            if 'input' in event:
                payload = event['input']
                variant = 'SubmitIncident' if event['kind'] == 'submit' else 'GetStatus'
                if not isinstance(payload, dict) or set(payload) != {variant}:
                    raise InvalidHistory('native input disagrees with operation kind')
                request = event.get('request_id') if event['kind'] == 'submit' else payload[variant]
                if not isinstance(request, dict) or set(request) != {'client', 'seq'}:
                    raise InvalidHistory('native request ID missing')
                if key != f"{request['client']}:{request['seq']}":
                    raise InvalidHistory('native request target disagrees with modeled key')
                if event['kind'] == 'submit' and json.loads(event['input_hash']) != payload:
                    raise InvalidHistory('input identity disagrees with recorded native payload')
            calls[ident] = dict(event, end=None, outcome='pending', value=None)
        elif typ in ('ok', 'info'):
            if ident not in calls or calls[ident]['outcome'] != 'pending':
                raise InvalidHistory('orphan or duplicate response')
            op = calls[ident]
            op.update(end=t, outcome=typ, value=event.get('value'))
            if typ == 'ok':
                v = op['value']
                if not isinstance(v, dict) or not isinstance(v.get('completed'), bool):
                    raise InvalidHistory('successful response needs a completion observation')
                if op['kind'] == 'submit' and (not v['completed'] or 'result' not in v):
                    raise InvalidHistory('successful submit needs its full result')
                if v['completed']:
                    if any(isinstance(v.get(k), bool) or not isinstance(v.get(k), int) or v[k] < 1 for k in ('worker', 'attempt')):
                        raise InvalidHistory('completed observation needs a positive worker and attempt')
                if 'input' in op:
                    actual = raw_observation(op, v)
                    if any(v.get(k) != x for k, x in actual.items()):
                        raise InvalidHistory('normalized observation disagrees with native response')
            elif not isinstance(event.get('error'), str) or not event['error']:
                raise InvalidHistory('uncertain operation needs an explicit error')
        else:
            raise InvalidHistory('unknown event type')
    if not calls:
        raise InvalidHistory('empty history cannot establish coverage')
    return list(calls.values())


def completed_value(op):
    value = op['value']
    return (value['worker'], value['attempt']) if value['completed'] else None


def check_key(ops, max_states=250_000, timeout_s=5):
    """Bounded exhaustive search; a bound hit is inconclusive, never a pass.

    A timed-out/incomplete write may have taken effect after its client gave up,
    so it has no real-time response bound. It may also have had no effect.
    """
    payloads = {op['input_hash'] for op in ops if op['kind'] == 'submit'}
    if len(payloads) > 1:
        return dict(status='invalid', reason='request ID reused with different payloads')
    results = {canonical(op['value']['result']) for op in ops if op['kind'] == 'submit' and op['outcome'] == 'ok'}
    if len(results) > 1:
        return dict(status='violation', reason='duplicate submits returned different full results')
    # Unanswered reads cannot change state and provide no observation.
    ops = [op for op in ops if op['kind'] == 'submit' or op['outcome'] == 'ok']
    if len(ops) > 80:
        return dict(status='inconclusive', reason='per-key operation bound exceeded')
    candidates = {completed_value(op) for op in ops if op['outcome'] == 'ok' and op['value']['completed']}
    predecessors = []
    for op in ops:
        mask = 0
        for i, before in enumerate(ops):
            if before['outcome'] == 'ok' and before['end'] < op['time_ns']:
                mask |= 1 << i
        predecessors.append(mask)
    all_done = (1 << len(ops)) - 1
    seen = set()
    until = time.monotonic() + timeout_s
    bounded = False

    def search(done, state):
        nonlocal bounded
        if done == all_done:
            return []
        token = (done, state)
        if token in seen:
            return None
        if len(seen) >= max_states or time.monotonic() > until:
            bounded = True
            return None
        seen.add(token)
        for i, op in enumerate(ops):
            bit = 1 << i
            if done & bit or predecessors[i] & ~done:
                continue
            if op['kind'] == 'read':
                options = [state] if completed_value(op) == state else []
            elif op['outcome'] == 'ok':
                value = completed_value(op)
                options = [value] if state is None or state == value else []
            else:
                # An uncertain write may have no effect; if it publishes, only
                # values actually observed need to be considered in this model.
                options = [state] + (sorted(candidates) if state is None else [])
            for new_state in options:
                tail = search(done | bit, new_state)
                if tail is not None:
                    return [dict(op_id=op['op_id'], state=new_state)] + tail
            if bounded:
                return None
        return None

    witness = search(0, None)
    if witness is not None:
        return dict(status='passed', states_searched=len(seen), witness=witness)
    return dict(status='inconclusive' if bounded else 'violation', states_searched=len(seen),
                reason='search bound reached' if bounded else 'no legal ordering respects observed responses and real-time precedence')


def check(events, **limits):
    try:
        ops = parse(events)
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        return dict(status='invalid', reason=str(exc))
    keys = sorted({op['key'] for op in ops})
    checks = {key: check_key([op for op in ops if op['key'] == key], **limits) for key in keys}
    statuses = {v['status'] for v in checks.values()}
    status = next((s for s in ['invalid', 'violation', 'inconclusive'] if s in statuses), 'passed')
    return dict(status=status, keys=checks, operations=len(ops),
                raw_inputs_verified=all('input' in op for op in ops),
                successful_submits=sum(op['kind'] == 'submit' and op['outcome'] == 'ok' for op in ops),
                successful_reads=sum(op['kind'] == 'read' and op['outcome'] == 'ok' for op in ops),
                uncertain_submits=sum(op['kind'] == 'submit' and op['outcome'] != 'ok' for op in ops),
                pending_operations=sum(op['outcome'] == 'pending' for op in ops),
                model='Immutable per-request completion register and identical duplicate-submit results; Unknown/Assigned mean not completed.',
                limitations='One monotonic recorder; no expiry inside the history. Does not verify resource allocation, assigned-state identity, directory freshness, or general service linearizability. Uncertain writes may take effect or not.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('history', type=Path)
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    raw = args.history.read_bytes()
    try:
        events = [json.loads(line) for line in raw.splitlines() if line.strip()]
        report = check(events)
    except (ValueError, UnicodeError) as exc:
        report = dict(status='invalid', reason=str(exc))
    report['input_sha256'] = hashlib.sha256(raw).hexdigest()
    text = json.dumps(report, indent=2) + '\n'
    if args.out:
        args.out.write_text(text)
    print(text, end='')
    raise SystemExit(0 if report['status'] == 'passed' else 1 if report['status'] == 'violation' else 2)


if __name__ == '__main__':
    main()
