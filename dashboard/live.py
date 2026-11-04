"""The live view: a page that watches a running RescueMesh cloud, one machine or six.

It starts no servers. Point it at three running `rm-node` processes (started with
`--resources directory --trace-every N`):

    python3 dashboard/live.py --nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003

and open http://127.0.0.1:8770. On the lab machines, run it on a client machine and add
`--advertise <this machine>:7400`, so that the servers can reach the resources it hosts.
Python standard library only; everything shown comes from the servers through `rm-dashboard-bridge`.
"""
from __future__ import annotations
import argparse
import atexit
import collections
import json
import os
from pathlib import Path
import random
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
STATIC = HERE / 'static'
RUNTIME = HERE / 'runtime' / 'live'
EXT = '.exe' if os.name == 'nt' else ''
CATEGORIES = ['LabIncident', 'Flooding', 'PowerOutage', 'BlockedRoad', 'NetworkOutage', 'Medical', 'Technical']
# A multiple of every common --trace-every, so that a request from this page is always traced.
TRACED = 5040
KEEP_EVENTS = 60000
# The parts of a server's status the page draws. The rest would only make each poll larger.
FIELDS = ['id', 'silent', 'ready', 'applied', 'chosen_upto', 'max_slot_seen', 'queue_len', 'cost', 'components', 'jobs_done',
          'takes', 'recoveries', 'last_recovery_ms', 'rebids_after_suspicion', 'wrong_suspicions', 'late_bids', 'not_taken_in', 'eligible', 'proposals', 'slots_lost']


class Live:
    def __init__(self, args):
        self.nodes = args.nodes.split(',')
        if len(self.nodes) != 3:
            raise SystemExit('--nodes needs three addresses')
        self.bin = Path(args.bin)
        self.advertise, self.listen, self.resources = args.advertise, args.listen, args.resource_clients
        self.lock = threading.Lock()
        self.events = collections.deque(maxlen=KEEP_EVENTS)
        self.first = 0  # position of the oldest kept event
        self.after = [0, 0, 0]
        self.status = [None, None, None]
        self.enabled = None
        self.error = None
        self.rate, self.total, self.shares, self.last = 0.0, 0, [0, 0, 0], None
        self.loads, self.children = [], []
        self.fires = collections.deque(maxlen=50)
        self.sequence = int(time.time()) % 100000
        self.check = None
        RUNTIME.mkdir(parents=True, exist_ok=True)
        atexit.register(self.close)
        self.host = self.spawn_load(1, 86400, label='resources', think_ms=60000, warmup=0, resources=self.resources)
        threading.Thread(target=self.poll, daemon=True).start()

    def bridge(self, action, timeout=30, **kwargs):
        result = subprocess.run([str(self.bin / ('rm-dashboard-bridge' + EXT))], input=json.dumps(dict(action=action, nodes=self.nodes, **kwargs)),
                                capture_output=True, text=True, timeout=timeout, cwd=ROOT)
        try:
            data = json.loads(result.stdout)
        except ValueError:
            raise ValueError(result.stderr.strip() or 'the bridge returned nothing; was it built?')
        if result.returncode or 'error' in data:
            raise ValueError(data.get('error', 'the bridge failed'))
        return data

    def poll(self):
        while True:
            started = time.time()
            try:
                sample = self.bridge('sample', timeout=10)['nodes']
                trace = self.bridge('trace', timeout=10, after=self.after)['nodes']
                with self.lock:
                    self.error = None
                    self.status = [{k: s.get(k) for k in FIELDS} if s else None for s in sample]
                    self.enabled = any(t['enabled'] for t in trace)
                    for i, t in enumerate(trace):
                        self.after[i] = t['next']
                        for e in t['events']:
                            if len(self.events) == self.events.maxlen:
                                self.first += 1
                            self.events.append(e)
                    self.measure(started)
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                with self.lock:
                    self.error = str(exc)
            time.sleep(max(.05, .4 - (time.time() - started)))

    def measure(self, now):
        """Plans taken per second: every server hears each `Take`, so the highest count is the true one."""
        valid = [s for s in self.status if s]
        if not valid:
            return
        total = max(s['takes'] or 0 for s in valid)
        jobs = [(s['jobs_done'] or 0) if s else 0 for s in self.status]
        if self.last:
            t, old_total, old_jobs = self.last
            if now - t >= 1:
                self.rate = max(0.0, (total - old_total) / (now - t))
                self.shares = [max(0, a - b) for a, b in zip(jobs, old_jobs)]
                self.last = (now, total, jobs)
        else:
            self.last = (now, total, jobs)
        self.total = total

    def snapshot(self, after):
        with self.lock:
            start = max(after - self.first, 0)
            events = list(self.events)[start:start + 8000] if start < len(self.events) else []
            for load in self.loads:
                self.finish(load)
            return dict(nodes=self.status, enabled=self.enabled, error=self.error, rate=round(self.rate, 1), total=self.total, shares=self.shares,
                        events=events, next=self.first + start + len(events),
                        loads=[{k: v for k, v in l.items() if not k.startswith('_')} for l in self.loads[-6:]], check=self.check, now=time.time() * 1000)

    def finish(self, load):
        if load['status'] != 'running' or load['_proc'].poll() is None:
            return
        load['status'] = 'failed to run'
        try:
            s = json.loads((load['_dir'] / 'summary.json').read_text())
            latency = s['latency_ms']
            load.update(status='done', completed=s['completed'], failed=s['failed'], retried=s['retried'], throughput=round(s['throughput']),
                        p50=round(latency['p50'], 1), p95=round(latency['p95'], 1), p99=round(latency['p99'], 1))
        except (OSError, ValueError, KeyError):
            pass

    def spawn_load(self, users, seconds, label, think_ms=0, warmup=1, resources=None):
        directory = RUNTIME / f'{label}-{int(time.time() * 1000)}'
        directory.mkdir(parents=True)
        args = [str(self.bin / ('rm-load' + EXT)), '--nodes', ','.join(self.nodes), 'run', '--users', str(users), '--duration', str(seconds), '--warmup', str(warmup),
                '--think-ms', str(think_ms), '--resource-clients', str(resources if resources is not None else self.resources), '--label', label, '--out', str(directory)]
        if self.advertise:
            # Each load needs its own port on this machine; the resource host keeps the given one.
            host, port = self.advertise.rsplit(':', 1)
            port = int(port) + len(self.children)
            args += ['--claims-advertise', f'{host}:{port}', '--claims-listen', f'{self.listen}:{port}']
        with (directory / 'console.log').open('w') as out:
            proc = subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, cwd=ROOT)
        self.children.append(proc)
        return proc, directory

    def start_load(self, data):
        users, seconds = int(data.get('users', 16)), int(data.get('seconds', 30))
        if not (1 <= users <= 2048 and 3 <= seconds <= 600):
            raise ValueError('users must be 1 to 2048, seconds 3 to 600')
        proc, directory = self.spawn_load(users, seconds, 'load')
        with self.lock:
            self.loads.append(dict(users=users, seconds=seconds, started=time.time(), status='running', _proc=proc, _dir=directory))
        return {'ok': True}

    def fire(self, data):
        category = data.get('category', 'LabIncident')
        if category not in CATEGORIES:
            raise ValueError('unknown category')
        severity, zone = int(data.get('severity', 4)), random.randrange(0, 16)
        if not 1 <= severity <= 5:
            raise ValueError('severity must be 1 to 5')
        with self.lock:
            self.sequence += 1
            seq = self.sequence * TRACED
        spec = dict(reporter=7, category=category, zone=zone, severity=severity, created_ms=int(time.time() * 1000), ttl_ms=600000)
        result = self.bridge('request', id=dict(client=7, seq=seq), op=dict(SubmitIncident=spec), timeout=40)
        return dict(request=f'7:{seq}', latency_ms=result.get('latency_ms'), retries=result.get('retries'), replied_by=result.get('replied_by'))

    def control(self, data):
        action, node, ms = data.get('action'), int(data.get('node', 0)), int(data.get('ms', 8000))
        if node not in (1, 2, 3) or not 100 <= ms <= 20000:
            raise ValueError('node must be 1 to 3, and ms 100 to 20000')
        if action == 'silence':
            req = dict(Silence=dict(duration_ms=ms))
        elif action == 'slow':
            req = dict(Slow=dict(duration_ms=ms, delay_ms=60))
        else:
            raise ValueError('unknown action')
        return self.bridge('admin', node=node, admin=req)

    def run_check(self):
        with self.lock:
            self.check = dict(status='checking')

        def work():
            try:
                data = self.bridge('check', timeout=30)
                hashes = [format(s['state_hash'], '016x') if s else None for s in data['nodes']]
                out = dict(status='identical' if data['consistent'] else 'DIFFERENT', compared=data['compared'], hashes=hashes, at=[s['applied'] if s else None for s in data['nodes']])
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                out = dict(status='no answer', error=str(exc))
            with self.lock:
                self.check = out
        threading.Thread(target=work, daemon=True).start()
        return {'ok': True}

    def close(self):
        for proc in self.children:
            if proc.poll() is None:
                proc.terminate()


class Handler(BaseHTTPRequestHandler):
    live: Live

    def log_message(self, *args):
        pass

    def output(self, body, status=200, content_type='application/json'):
        if content_type == 'application/json':
            body = json.dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Security-Policy', "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == '/api/live':
            return self.output(self.live.snapshot(int(parse_qs(url.query).get('after', ['0'])[0])))
        files = {'/': ('live.html', 'text/html; charset=utf-8'), '/live.js': ('live.js', 'text/javascript; charset=utf-8'), '/live.css': ('live.css', 'text/css; charset=utf-8'),
                 '/favicon.svg': ('favicon.svg', 'image/svg+xml')}
        if url.path in files:
            name, mime = files[url.path]
            return self.output((STATIC / name).read_bytes(), content_type=mime)
        self.output({'error': 'not found'}, 404)

    def do_POST(self):
        origin = self.headers.get('Origin')
        if origin and origin != 'http://' + self.headers.get('Host', ''):
            return self.output({'error': 'same-origin requests only'}, 403)
        try:
            size = int(self.headers.get('Content-Length', 0))
            data = json.loads(self.rfile.read(min(size, 65536)) or b'{}')
            routes = {'/api/live/fire': self.live.fire, '/api/live/control': self.live.control, '/api/live/load': self.live.start_load}
            path = urlparse(self.path).path
            if path == '/api/live/check':
                return self.output(self.live.run_check())
            if path not in routes:
                return self.output({'error': 'not found'}, 404)
            self.output(routes[path](data))
        except (ValueError, TypeError, OSError, subprocess.SubprocessError) as exc:
            self.output({'error': str(exc)}, 400)


def main():
    parser = argparse.ArgumentParser(description='Watch a running RescueMesh cloud.')
    parser.add_argument('--nodes', required=True, help='host:port of the three servers, comma-separated')
    parser.add_argument('--port', type=int, default=8770)
    parser.add_argument('--bin', default=str(ROOT / 'target' / 'release'), help='folder with rm-load and rm-dashboard-bridge')
    parser.add_argument('--advertise', help='host:port the servers use to reach resources on this machine (lab only)')
    parser.add_argument('--listen', default='0.0.0.0', help='address the resource listeners bind to, with --advertise')
    parser.add_argument('--resource-clients', type=int, default=300)
    args = parser.parse_args()
    Handler.live = Live(args)
    # A plain `kill` must also stop the load this page started.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    server = ThreadingHTTPServer(('127.0.0.1', args.port), Handler)
    print(f'RescueMesh live view: http://127.0.0.1:{args.port}', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
