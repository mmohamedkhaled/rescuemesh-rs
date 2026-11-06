"""The live view: a page that watches a running RescueMesh cloud, one machine or six.

It starts no servers. Point it at three running `rm-node` processes (started with
`--resources directory --trace-every N`):

    python3 dashboard/live.py --nodes 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003

and open http://127.0.0.1:8770. Without `--machine`, one computer plays all six machines.

In the lab, run it on each of the six machines, which then opens on its own tab:

    python3 dashboard/live.py --machine S1  --nodes ...                                # the servers
    python3 dashboard/live.py --machine PC4 --nodes ... --advertise <this machine>:7400  # the clients

Python standard library only; everything shown comes from the servers through `rm-dashboard-bridge`.
"""
from __future__ import annotations
import argparse
import atexit
import collections
import json
import os
from pathlib import Path
import platform
import random
import socket
import signal
import subprocess
import sys
import threading
import time
import uuid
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
          'takes', 'claims', 'cpu_centis', 'rss_kb', 'recoveries', 'last_recovery_ms', 'rebids_after_suspicion', 'wrong_suspicions', 'late_bids', 'not_taken_in', 'eligible', 'proposals', 'slots_lost']


class Live:
    def __init__(self, args):
        self.nodes = args.nodes.split(',')
        self.machine = args.machine
        # The top byte of a client ID names its machine: PC4, PC5 or PC6. Alone, this computer plays all three.
        self.tags = [int(args.machine[2:])] if args.machine and args.machine.startswith('PC') else [] if args.machine else [4, 5, 6]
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
        self.wall = args.wall.split(',')
        if sorted(self.wall) != sorted(['S1', 'S2', 'S3', 'PC4', 'PC5', 'PC6']):
            raise SystemExit('--wall needs the six machines S1,S2,S3,PC4,PC5,PC6 in screen order')
        # Each server's clock minus this computer's, and the round trip it was measured with.
        self.offsets, self.rtts = [0, 0, 0], [None, None, None]
        self.scenario = None
        # Server processes this computer runs (id -> pid), and how to start a killed one again.
        self.local, self.killed = {}, {}
        RUNTIME.mkdir(parents=True, exist_ok=True)
        atexit.register(self.close)
        if self.tags:
            self.host = self.spawn_load(1, 86400, label='resources', think_ms=60000, warmup=0, resources=self.resources, tag=self.tags[0])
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
                data = self.bridge('live', timeout=10, after=self.after)
                sample, trace = data['nodes'], data['trace']
                with self.lock:
                    self.error = None
                    self.status = [{k: s.get(k) for k in FIELDS} if s else None for s in sample]
                    self.enabled = any(t['enabled'] for t in trace)
                    for i, t in enumerate(trace):
                        # A restarted server numbers its trace from 1 again: read it from the start.
                        if t.get('newest') is not None and t['newest'] < self.after[i]:
                            self.after[i] = 0
                            continue
                        self.after[i] = t['next']
                        if t.get('offset_ms') is not None and (self.rtts[i] is None or t['rtt_ms'] <= max(self.rtts[i], 5) * 2):
                            self.offsets[i], self.rtts[i] = t['offset_ms'], t['rtt_ms']
                        for e in t['events']:
                            # The moment it happened, on this computer's clock.
                            e['lt'] = e['t'] - self.offsets[i]
                            if len(self.events) == self.events.maxlen:
                                self.first += 1
                            self.events.append(e)
                    self.measure(started)
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                with self.lock:
                    self.error = str(exc)
            if int(started) % 2 == 0:
                self.find_local()
            time.sleep(max(.1, .7 - (time.time() - started)))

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
                self.shares = [round(max(0, a - b) / (now - t)) for a, b in zip(jobs, old_jobs)]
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
            return dict(machine=machine_info(self.machine), nodes=self.status, enabled=self.enabled, error=self.error, rate=round(self.rate, 1), total=self.total, shares=self.shares,
                        events=events, next=self.first + start + len(events),
                        loads=[{k: v for k, v in l.items() if not k.startswith('_')} for l in self.loads[-6:]], check=self.check, now=time.time() * 1000,
                        local=sorted(self.local), killed=sorted(self.killed),
                        wall=self.wall, offsets=self.offsets, rtts=self.rtts, tags=self.tags, fires=list(self.fires)[-12:],
                        scenario={k: v for k, v in self.scenario.items() if not k.startswith('_')} if self.scenario else None)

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

    def spawn_load(self, users, seconds, label, think_ms=0, warmup=1, resources=None, tag=0):
        directory = RUNTIME / f'{label}-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}'
        directory.mkdir(parents=True)
        args = [str(self.bin / ('rm-load' + EXT)), '--nodes', ','.join(self.nodes), 'run', '--users', str(users), '--duration', str(seconds), '--warmup', str(warmup),
                '--think-ms', str(think_ms), '--resource-clients', str(resources if resources is not None else self.resources), '--label', label, '--out', str(directory), '--client-tag', str(tag)]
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
        users, seconds, think_ms = int(data.get('users', 16)), int(data.get('seconds', 30)), int(data.get('think_ms', 0))
        if not (1 <= users <= 2048 and 3 <= seconds <= 600 and 0 <= think_ms <= 60000):
            raise ValueError('users must be 1 to 2048, seconds 3 to 600, pause 0 to 60000 ms')
        if not self.tags:
            raise ValueError('a server machine sends no load; start it from a client machine')
        for tag in self.tags:
            # Alone, this computer plays three client machines: they share the users.
            share = max(1, users // len(self.tags))
            proc, directory = self.spawn_load(share, seconds, 'load', think_ms=think_ms, resources=100, tag=tag)
            with self.lock:
                now = time.time()
                self.loads.append(dict(machine=f'PC{tag}', users=share, seconds=seconds, started=now, ends=now + seconds + 1, status='running', _proc=proc, _dir=directory))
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
            wanted = int(data.get('tag', 0))
            tag = wanted if wanted in self.tags else random.choice(self.tags) if self.tags else 0
        if not tag:
            raise ValueError('a server machine sends no requests; send it from a client machine')
        client = (tag << 56) | 7
        spec = dict(reporter=client, category=category, zone=zone, severity=severity, created_ms=int(time.time() * 1000), ttl_ms=600000)
        result = self.bridge('request', id=dict(client=client, seq=seq), op=dict(SubmitIncident=spec), timeout=40)
        out = dict(request=f'{client:x}:{seq}', machine=f'PC{tag}', category=category, zone=zone, severity=severity, latency_ms=result.get('latency_ms'),
                   retries=result.get('retries'), replied_by=result.get('replied_by'), sent_ms=result.get('sent_ms'), done_ms=result.get('done_ms'),
                   frame_hex=result.get('frame_hex'), frame_bytes=result.get('frame_bytes'))
        with self.lock:
            self.fires.append(out)
        return out

    def control(self, data):
        action, node, ms = data.get('action'), int(data.get('node', 0)), int(data.get('ms', 8000))
        if node not in (1, 2, 3) or not 100 <= ms <= 20000:
            raise ValueError('node must be 1 to 3, and ms 100 to 20000')
        if action == 'kill':
            return self.kill_node(node)
        if action == 'restart':
            return self.restart_node(node)
        if action == 'silence':
            req = dict(Silence=dict(duration_ms=ms))
        elif action == 'slow':
            req = dict(Slow=dict(duration_ms=ms, delay_ms=int(data.get('delay_ms', 60))))
        elif action == 'burn':
            req = dict(Burn=dict(threads=int(data.get('threads', 4)), duration_ms=ms))
        elif action == 'fault':
            # The servers agree on the victim themselves; any server may propose it.
            return self.bridge('admin', admin=dict(Fault=dict(victim=None, duration_ms=ms)))
        elif action == 'chaos':
            req = dict(Chaos=dict(drop_permille=int(data.get('drop', 100)), dup_permille=int(data.get('dup', 100)), duration_ms=ms))
            for n in (1, 2, 3):
                self.bridge('admin', node=n, admin=req)
            return {'ok': True}
        else:
            raise ValueError('unknown action')
        return self.bridge('admin', node=node, admin=req)

    def find_local(self):
        """Which of the three servers run on this computer."""
        found = {}
        try:
            out = subprocess.run(['pgrep', '-f', 'rm-node'], capture_output=True, text=True, timeout=5).stdout.split()
        except (OSError, subprocess.SubprocessError):
            out = []
        for pid in out:
            args, cwd = process_args(int(pid))
            if args and Path(args[0]).name.startswith('rm-node') and '--id' in args:
                found[int(args[args.index('--id') + 1])] = int(pid)
        with self.lock:
            self.local = found

    def kill_node(self, n):
        self.find_local()
        pid = self.local.get(n)
        if not pid:
            raise ValueError(f'S{n} does not run on this computer: press Kill on S{n}\'s own screen')
        args, cwd = process_args(pid)
        os.kill(pid, signal.SIGKILL)  # a real crash: no clean shutdown
        with self.lock:
            self.killed[n] = dict(args=args, cwd=cwd, at=time.time())
            self.local.pop(n, None)
        return {'ok': True, 'killed': n}

    def restart_node(self, n):
        with self.lock:
            k = self.killed.get(n)
        if not k:
            raise ValueError(f'S{n} was not killed from this screen, so there is nothing to start again here')
        log = (RUNTIME / f'node{n}-restart.log').open('a')
        # The same command, in the same folder, so it reads its own data back from disk and then catches up.
        subprocess.Popen(k['args'], cwd=k['cwd'], stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
        with self.lock:
            self.killed.pop(n, None)
        self.find_local()
        return {'ok': True, 'restarted': n}

    def busiest(self):
        with self.lock:
            shares = list(self.shares)
            status = list(self.status)
        alive = [i for i in range(3) if status[i] and not status[i].get('silent')]
        return 1 + max(alive or [1], key=lambda i: shares[i])

    def start_scenario(self, data):
        name = data.get('name')
        if name not in SCENARIOS:
            raise ValueError('unknown scenario')
        if not self.tags:
            raise ValueError('start a scenario from a client machine')
        with self.lock:
            if self.scenario and self.scenario['state'] == 'running':
                raise ValueError('a scenario is already running')
            title, steps = SCENARIOS[name]
            self.scenario = dict(name=name, title=title, steps=[dict(text=t, at=None) for _, t, _ in steps], step=-1, state='running', started=time.time(), note=None)
        threading.Thread(target=self.run_scenario, args=(steps,), daemon=True).start()
        return {'ok': True}

    def run_scenario(self, steps):
        start = time.time()
        try:
            for i, (at, _, action) in enumerate(steps):
                time.sleep(max(0, start + at - time.time()))
                with self.lock:
                    self.scenario['step'] = i
                    self.scenario['steps'][i]['at'] = time.time()
                note = action(self) if action else None
                if note:
                    with self.lock:
                        self.scenario['note'] = note
            with self.lock:
                self.scenario['state'] = 'done'
        except (ValueError, OSError, subprocess.SubprocessError) as exc:
            with self.lock:
                self.scenario.update(state='failed', note=str(exc))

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

    def check_now(self):
        self.run_check()
        for _ in range(60):
            time.sleep(.5)
            with self.lock:
                if self.check and self.check.get('status') != 'checking':
                    return f"Servers compared: {self.check.get('compared', 0)}, state {self.check['status']}"
        return 'The check did not answer'

    def read_log(self, kind, node, number):
        if node not in (1, 2, 3):
            raise ValueError('node must be 1, 2 or 3')
        if kind == 'records':
            req = dict(LogEntries={'from': max(0, number), 'count': 6})
        else:
            req = dict(LogFile=dict(last=max(1, min(number, 40))))
        return self.bridge('query', node=node, admin=req, timeout=20)['resp']

    def close(self):
        for proc in self.children:
            if proc.poll() is None:
                proc.terminate()


def _load(users, seconds):
    return lambda live: live.start_load(dict(users=users, seconds=seconds)) and None


def _control(action, ms, node=None, **extra):
    def run(live):
        n = node or live.busiest()
        live.control(dict(action=action, node=n, ms=ms, **extra))
        return f'S{n} chosen' if action in ('silence', 'slow', 'burn') else None
    return run


def _fire(live):
    live.fire(dict(category='LabIncident', severity=4, tag=live.tags[0]))


# (seconds after the start, what the screen says, what is done). Only existing controls are used.
SCENARIOS = {
    'one': ('One request, step by step', [
        (0, 'One client sends request to all three servers', _fire),
        (1, 'Watch: marshalling, bidding, the claim, the plan, Take and the shared log', None)]),
    'busy': ('One server is busy', [
        (0, 'Normal load: 48 users for 40 s. The three bids are about the same', _load(48, 40)),
        (10, 'The busiest server now takes 80 ms longer per plan for 20 s', _control('slow', 20000, delay_ms=80)),
        (12, 'Its service time rises, so its bid costs more and the others win the work', None),
        (30, 'The slowdown ends; its service time fades and it wins work again', None),
        (42, 'Check: do the three servers hold the same state?', lambda live: live.check_now())]),
    'outage': ('A server fails for 20 s', [
        (0, 'Normal load: 48 users for 45 s', _load(48, 45)),
        (10, 'The busiest server goes silent for 20 s: it ignores all traffic', _control('silence', 20000)),
        (11, 'Clients still get answers: the other two servers bid without it', None),
        (30, 'It returns and catches up from the shared log before it takes work', None),
        (47, 'Check: do the three servers hold the same state?', lambda live: live.check_now())]),
    'agreed': ('The servers choose the victim', [
        (0, 'Normal load: 48 users for 35 s', _load(48, 35)),
        (8, 'Ask the servers to agree on a victim themselves: no coordinator picks it', _control('fault', 8000)),
        (9, 'The agreed server is silent for 8 s; the other two continue', None),
        (37, 'Check: do the three servers hold the same state?', lambda live: live.check_now())]),
    'chaos': ('Lost and duplicated messages', [
        (0, 'Normal load: 48 users for 35 s', _load(48, 35)),
        (8, 'Every server now drops 10% of its server-to-server messages and sends 10% twice, for 15 s', _control('chaos', 15000, node=1, drop=100, dup=100)),
        (9, 'Lost bids wait for the bid window, copies are recognised; requests still finish once', None),
        (37, 'Check: do the three servers hold the same state?', lambda live: live.check_now())]),
    'ramp': ('From 16 to 512 users', [
        (0, '16 users for 15 s', _load(16, 15)),
        (17, '128 users for 15 s', _load(128, 15)),
        (34, '512 users for 20 s: answers take longer than the 1 s wait, so clients resend', _load(512, 20)),
        (56, 'Check: do the three servers hold the same state?', lambda live: live.check_now())]),
}


def process_args(pid):
    """A process's exact command line and folder (Linux /proc; elsewhere ps and lsof)."""
    try:
        raw = Path(f'/proc/{pid}/cmdline').read_bytes()
        return [a.decode() for a in raw.split(b'\0') if a], os.readlink(f'/proc/{pid}/cwd')
    except OSError:
        pass
    try:
        import shlex
        cmd = subprocess.run(['ps', '-o', 'command=', '-p', str(pid)], capture_output=True, text=True, timeout=5).stdout.strip()
        cwd = [l[1:] for l in subprocess.run(['lsof', '-a', '-d', 'cwd', '-p', str(pid), '-Fn'], capture_output=True, text=True, timeout=5).stdout.splitlines() if l.startswith('n')]
        return shlex.split(cmd), cwd[0] if cwd else str(ROOT)
    except (OSError, ValueError, subprocess.SubprocessError):
        return [], None


def machine_info(machine):
    """This computer's own details. Each machine can only report its own."""
    try:
        memory = round(os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES') / 2**30, 1)
    except (ValueError, OSError, AttributeError):
        memory = None
    return dict(name=machine, host=socket.gethostname(), system=f'{platform.system()} {platform.machine()}', cores=os.cpu_count(), memory_gb=memory)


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
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass  # the tab was closed or reloaded

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == '/api/live':
            return self.output(self.live.snapshot(int(parse_qs(url.query).get('after', ['0'])[0])))
        if url.path in ('/api/live/records', '/api/live/file'):
            q = parse_qs(url.query)
            try:
                return self.output(self.live.read_log('records' if url.path.endswith('records') else 'file', int(q.get('node', ['1'])[0]), int(q.get('n', ['0'])[0])))
            except (ValueError, OSError, subprocess.SubprocessError) as exc:
                return self.output({'error': str(exc)}, 400)
        files = {'/': ('wall.html', 'text/html; charset=utf-8'), '/wall.js': ('wall.js', 'text/javascript; charset=utf-8'), '/wall.css': ('wall.css', 'text/css; charset=utf-8'),
                 '/log': ('log.html', 'text/html; charset=utf-8'), '/log.js': ('log.js', 'text/javascript; charset=utf-8'),
                 '/classic': ('live.html', 'text/html; charset=utf-8'), '/live.js': ('live.js', 'text/javascript; charset=utf-8'), '/live.css': ('live.css', 'text/css; charset=utf-8'),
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
            routes = {'/api/live/fire': self.live.fire, '/api/live/control': self.live.control, '/api/live/load': self.live.start_load,
                      '/api/live/scenario': self.live.start_scenario}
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
    parser.add_argument('--machine', choices=['S1', 'S2', 'S3', 'PC4', 'PC5', 'PC6'], help='which of the six lab machines this is')
    parser.add_argument('--port', type=int, default=8770)
    parser.add_argument('--bin', default=str(ROOT / 'target' / 'release'), help='folder with rm-load and rm-dashboard-bridge')
    parser.add_argument('--advertise', help='host:port the servers use to reach resources on this machine (lab only)')
    parser.add_argument('--listen', default='0.0.0.0', help='address the resource listeners bind to, with --advertise')
    parser.add_argument('--resource-clients', type=int, default=300)
    parser.add_argument('--wall', default='PC4,PC5,PC6,S1,S2,S3', help='the six screens from left to right, the same on every machine')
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
