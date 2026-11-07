"""Cached SSH telemetry and request observations. HTTP handlers never wait for remote hosts."""
from __future__ import annotations
import csv
import io
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import threading
import time

PROBE = Path(__file__).with_name('lab_probe.py').read_text()
CAMPAIGN = re.compile(r'rescuemesh-rs-campaign-[A-Za-z0-9_-]{1,100}')
TRIAL = re.compile(r'[A-Za-z0-9_-]{1,150}')
TERMINAL = {'completed', 'completed-with-findings', 'aborted', 'cancelled', 'failed'}
COUNTERS = ['dispatched', 'finished', 'timed_out', 'generator_dropped', 'active', 'native_pending']


def parsed(raw):
    try: return json.loads(raw.get('text', ''), parse_constant=lambda v: None)
    except (ValueError, AttributeError): return None


def lines(raw):
    # Never interpret an unfinished write as an event or a complete CSV observation.
    text = raw.get('text', '')
    return text.splitlines() if text.endswith('\n') else text.splitlines()[:-1]


def jsonlines(raw):
    out = []
    for line in lines(raw):
        try:
            value = json.loads(line, parse_constant=lambda v: None)
            if isinstance(value, dict): out.append(value)
        except ValueError: pass
    return out


def client_sample(raw):
    rows = []
    for row in csv.reader(lines(raw)):
        if len(row) != 7: continue
        try:
            values = [float(row[0]), *[int(v) for v in row[1:]]]
            if not math.isfinite(values[0]) or not 0 <= values[0] <= 1e12 or any(not 0 <= v <= 2**64-1 for v in values[1:]): continue
            rows.append(dict(zip(['elapsed_ms', *COUNTERS], values)))
        except ValueError: continue
    if not rows: return None
    last = rows[-1]
    last['generated_rps'] = last['settled_rps'] = None
    if len(rows) > 1:
        prev = rows[-2]; dt = (last['elapsed_ms']-prev['elapsed_ms'])/1000
        if dt > 0 and all(last[k] >= prev[k] for k in COUNTERS[:4]):
            generated = (last['dispatched']-prev['dispatched'])/dt
            settled = (last['finished']-prev['finished'])/dt
            last['generated_rps'] = generated if math.isfinite(generated) else None
            last['settled_rps'] = settled if math.isfinite(settled) else None
            last['window_s'] = dt
    return last


class TraceCache:
    def __init__(self):
        self.events = {}
        self.evicted = 0

    def add(self, batches):
        statuses, errors = [], []
        for source, trace in batches:
            for raw in trace.get('statuses', []):
                value = parsed(raw)
                if isinstance(value, dict): statuses.append(dict(value, source=source))
            for raw in trace.get('segments', []):
                if 'error' in raw: errors.append(raw['error']); continue
                for value in jsonlines(raw):
                    if not isinstance(value.get('request'), str) or not re.fullmatch(r'\d{1,20}:\d{1,20}', value['request']): continue
                    if not isinstance(value.get('clock'), str) or not isinstance(value.get('seq'), int): continue
                    if any(type(value.get(k)) is not int or not 0 <= value[k] <= 2**53-1 for k in ['mono_ns', 'wall_us']): continue
                    if not isinstance(value.get('stage'), str) or not isinstance(value.get('details', {}), dict): continue
                    key = (source, value['clock'], value['seq'])
                    self.events[key] = dict(value, source=source)
        if len(self.events) > 5000:
            remove = sorted(self.events, key=lambda k: self.events[k]['wall_us'])[:-5000]
            for key in remove: del self.events[key]
            self.evicted += len(remove)
        return {'events': sorted(self.events.values(), key=lambda e: (e['wall_us'], e['clock'], e['seq'])),
            'writers': statuses, 'cache_evictions': self.evicted, 'errors': errors,
            'scope': 'Sampled observations; wall clocks across PCs are approximate. Durations are measured only within one process clock. Missing stages do not prove a failure. File tails and the 5,000-event cache are bounded; retained traces may be incomplete.'}


def normalise(raw, cache, now=None):
    now = now or time.time()
    state = raw.get('status', {})
    recorded = raw.get('recorded', True) or state.get('status') in TERMINAL
    relay = max(0, raw.get('collection_duration_s', 0))
    clients, batches, warnings = [], [], []
    nodes, nodes_age, node_elapsed = None, None, None
    params = None
    for source in raw.get('sources', []):
        key = source.get('role', '?')+str(source.get('index', '?'))+'@'+source.get('host', '?')
        if 'error' in source: warnings.append(key+': '+source['error'])
        batches.append((key, source.get('traces', {})))
        files = source.get('files', {})
        if source.get('role') != 'client': continue
        timeline = files.get('client-timeline.csv', {})
        sample = client_sample(timeline)
        age = max(0, source.get('observed_unix_s', raw.get('observed_unix_s', now))-timeline['mtime'])+relay if 'mtime' in timeline else None
        clients.append(dict(id=source.get('index'), host=source.get('host'), sample=sample, age_s=age,
            fresh=not recorded and sample is not None and age is not None and age <= 8,
            error=source.get('error') or timeline.get('error')))
        p = parsed(files.get('params.json', {}))
        if isinstance(p, dict): params = p
        nraw = files.get('nodes-timeline.jsonl', {})
        snapshots = jsonlines(nraw)
        if snapshots and isinstance(snapshots[-1].get('nodes'), list):
            nodes = snapshots[-1]['nodes']
            node_elapsed = snapshots[-1].get('observed_elapsed_ms', snapshots[-1].get('elapsed_ms'))
            nodes_age = max(0, source.get('observed_unix_s', raw.get('observed_unix_s', now))-nraw['mtime'])+relay if 'mtime' in nraw else None
    complete = len(clients) == 3 and all(c['sample'] is not None for c in clients)
    fresh = complete and all(c['fresh'] for c in clients)
    rates = complete and all(c['sample']['generated_rps'] is not None for c in clients)
    # Sum each client's own observed interval, never divide counters by configured target rate.
    aggregate = {k: sum(c['sample'][k] for c in clients) if complete else None for k in COUNTERS}
    for key in ['generated_rps', 'settled_rps']:
        aggregate[key] = sum(c['sample'][key] for c in clients) if rates else None
    aggregate['successful'] = aggregate['finished']-aggregate['timed_out'] if complete else None
    guard = jsonlines(raw.get('guard', {}))
    health = guard[-1] if guard else None
    stage = None
    if params and complete:
        at = max(c['sample']['elapsed_ms'] for c in clients)
        for s in params.get('stages', []):
            if at < s.get('duration_ms', 0): stage = s; break
            at -= s.get('duration_ms', 0)
        if stage is None: stage = {'name': 'drain', 'rate_rps': 0}
    return dict(schema=1, connection='connected', campaign=raw.get('campaign'), campaigns=raw.get('campaigns', []),
        trial=raw.get('trial'), trials=raw.get('trials', []), trial_metadata=parsed(raw.get('trial_metadata', {})),
        status=state, mode='recorded' if recorded else ('live' if fresh else 'waiting' if not complete else 'stale'),
        collected_unix_s=now, remote_observed_unix_s=raw.get('observed_unix_s'), clients=clients, aggregate=aggregate,
        nodes=nodes, nodes_age_s=nodes_age, nodes_elapsed_ms=node_elapsed, nodes_fresh=not recorded and nodes_age is not None and nodes_age <= 8,
        host_health=health, health_age_s=max(0, raw.get('observed_unix_s', now)-health.get('time', 0))+relay if health else None,
        stage=stage, traces=cache.add(batches), warnings=warnings,
        metric_scope='Finished includes successes and timeouts. Rates sum independent per-client observed intervals; they are not packet counts. Missing samples remain unknown. Rejected/shed are replica command counters, not explicit RPC rejection replies. Latency percentiles and recovery assessments are final report results. Legacy rm-load timelines are written at completion and are not a live source.')


class LabMonitor:
    def __init__(self, host='cse1@10.7.57.215', key='~/.ssh/flagship_fanout', runner=None):
        self.host, self.key = host, str(Path(key).expanduser())
        self.runner = runner or self._ssh
        self.lock = threading.Lock(); self.stop = threading.Event(); self.wake = threading.Event()
        self.config = None; self.generation = 0; self.cache = TraceCache(); self.history = []
        self.data = {'connection': 'disconnected', 'campaigns': [], 'history': [], 'traces': {'events': [], 'writers': []}}
        self.thread = threading.Thread(target=self._loop, daemon=True, name='lab-metrics'); self.thread.start()

    def _ssh(self, config):
        cmd = ['ssh', '-i', self.key, '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=3', '-o', 'LogLevel=ERROR', self.host,
            'python3 - '+shlex.quote(json.dumps(config))]
        # tempfile avoids unbounded capture_output allocations if a remote login prints unexpected output.
        import tempfile
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
            proc = subprocess.run(cmd, input=PROBE.encode(), stdout=out, stderr=err, timeout=12)
            out.seek(0); body = out.read(5_000_001)
            err.seek(0); error = err.read(1000).decode(errors='replace')
        if proc.returncode: raise ValueError(error.strip() or 'SSH probe failed')
        if len(body) > 5_000_000: raise ValueError('Remote probe exceeded response bound')
        return json.loads(body)

    def connect(self, data):
        campaign, trial = data.get('campaign', ''), data.get('trial', '')
        if not isinstance(campaign, str) or (campaign and not CAMPAIGN.fullmatch(campaign)): raise ValueError('Invalid campaign name')
        if not isinstance(trial, str) or (trial and not TRIAL.fullmatch(trial)): raise ValueError('Invalid trial ID')
        with self.lock:
            self.config = {'campaign': campaign, 'trial': trial}; self.generation += 1
            self.cache = TraceCache(); self.history = []
            self.data = dict(connection='connecting', campaigns=self.data.get('campaigns', []), campaign=campaign, history=[])
        self.wake.set()
        return {'ok': True}

    def disconnect(self):
        with self.lock:
            self.config = None; self.generation += 1
            self.data = dict(self.data, connection='disconnected')
        self.wake.set()
        return {'ok': True}

    def snapshot(self):
        with self.lock:
            value = dict(self.data)
        value['server_unix_s'] = time.time()
        if value.get('connection') == 'connected' and time.time()-value.get('collected_unix_s', 0) > 10:
            value['connection'] = 'stale'
        return value

    def _loop(self):
        while not self.stop.is_set():
            with self.lock: config, generation, cache = self.config, self.generation, self.cache
            if config is not None:
                try:
                    began = time.monotonic()
                    raw = self.runner(config)
                    raw['collection_duration_s'] = time.monotonic()-began
                    value = normalise(raw, cache)
                    with self.lock:
                        if generation == self.generation:
                            at = max((c['sample']['elapsed_ms'] for c in value['clients'] if c['sample']), default=None)
                            point = dict(trial=value['trial'], elapsed_ms=at, mode=value['mode'], **value['aggregate'])
                            if not self.history or self.history[-1]['trial'] != point['trial']: self.history = []
                            if at is not None and (not self.history or self.history[-1]['elapsed_ms'] != at): self.history.append(point)
                            self.history = self.history[-180:]
                            self.data = dict(value, history=list(self.history))
                except Exception as exc:
                    # The observer must survive malformed files and unexpected probe failures.
                    # Keep the last evidence, mark it unavailable, and retry; never control the campaign.
                    with self.lock:
                        if generation == self.generation: self.data = dict(self.data, connection='error', error=str(exc)[:500], failed_unix_s=time.time())
            self.wake.wait(2); self.wake.clear()

    def close(self):
        self.stop.set(); self.wake.set()


def local_traces(session, cache):
    # Reuse the bounded file reader used on the physical hosts.
    from lab_probe import HOST_SCRIPT
    ns = {'__name__': 'helpers'}; exec(HOST_SCRIPT, ns)
    paths = sorted(session.glob('*/trace')) if session else []
    return cache.add([(p.parent.name, ns['traces'](p)) for p in paths[:4]])
