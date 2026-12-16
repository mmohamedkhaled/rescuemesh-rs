"""Local HTTP dashboard supervising the existing RescueMesh executables. Python standard library only."""
from __future__ import annotations
import argparse
import atexit
import csv
import io
import itertools
import json
import math
import os
import random
from pathlib import Path
import socket
import statistics
import subprocess
import threading
import time
import uuid
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse
from lab_monitor import LabMonitor, TraceCache, local_traces

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def dissemination_sweep():
    """The P2P panel's data (design log D114): the dissemination sweep's CSV, written by
    `cargo run --release --example gossip_sweep`. Empty until the sweep has run."""
    import csv
    path = ROOT / 'docs' / 'gossip-measurements' / 'sweep.csv'
    if not path.exists():
        return {'rows': [], 'source': str(path.relative_to(ROOT))}
    with path.open(newline='') as f:
        rows = list(csv.DictReader(f))
    return {'rows': rows, 'source': str(path.relative_to(ROOT))}
RUNTIME = HERE / 'runtime'
BIN = ROOT / 'target' / 'release'
EXT = '.exe' if os.name == 'nt' else ''
FLAGS = subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0
CATEGORIES = ['BlockedRoad', 'PowerOutage', 'LabIncident', 'Flooding', 'NetworkOutage', 'Medical', 'Technical']
KINDS = ['Medic', 'FirstAidKit', 'Technician', 'Electrician', 'Generator', 'Pump', 'Vehicle', 'NetworkKit', 'HazmatKit', 'Security']
POLICIES = {'metric': 'Metric', 'random': 'Random', 'static': 'StaticId'}


def number(data, key, default, low, high, integer=False):
    value = data.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f'{key} must be a finite number')
    if not low <= value <= high or (integer and int(value) != value):
        raise ValueError(f'{key} must be {"an integer " if integer else ""}between {low} and {high}')
    return int(value) if integer else float(value)


def choose(data, key, default, values):
    value = data.get(key, default)
    if value not in values:
        raise ValueError(f'Unsupported {key}')
    return value


def startup(data):
    out = {key: number(data, key, default, low, high, True) for key, default, low, high in [
        ('workers', 2, 1, 8), ('bid_window', 20, 1, 500), ('suspect_ms', 400, 100, 5000)]}
    # The shared log has no coordinator: no election timers, pre-vote or check-quorum (tag raft-final has them).
    for key in ['fsync']:
        if not isinstance(data.get(key, True), bool):
            raise ValueError(f'{key} must be true or false')
        out[key] = data.get(key, True)
    # Where the peers plan from (design log D82): the cloud's own resource table, or the directory,
    # whose resources are simulated clients that decide their own claims.
    out['resources'] = choose(data, 'resources', 'cloud', ['cloud', 'directory'])
    return out


def workload(data):
    # resource_clients: directory mode only; that many simulated resource clients, each with a
    # directory row, hosted by the workload process (rm-load --resource-clients).
    return {key: number(data, key, default, low, high, integer) for key, default, low, high, integer in [
        ('users', 8, 1, 256, True), ('duration', 15, 3, 600, False), ('warmup', 2, 0, 30, False),
        ('think_ms', 0, 0, 5000, False), ('offer_ratio', .05, 0, 1, False),
        ('resources', 400, 10, 10000, True), ('seed', 1, 1, 2**31-1, True), ('requests', 0, 0, 100000, True),
        ('resource_clients', 0, 0, 5000, True)]}


def validate_scenario(settings, scenario, fault_ms):
    timed = ['imbalance', 'failure', 'recovery', 'periodic']
    if settings['requests'] and scenario in timed:
        raise ValueError('Use a timed run (request budget 0) for scheduled conditions; a request budget can end before the fault or outlast the slowdown')
    minimum = fault_ms / 1000 + (16 if scenario == 'periodic' else 6)
    if scenario in ['failure', 'recovery', 'periodic'] and settings['duration'] < minimum:
        raise ValueError(f'This scenario requires at least {minimum:g} measured seconds to observe a fault and recovery')


def campaign_order(policies, levels, repeats, variants, seed):
    # Randomized blocks keep a policy from always running on a colder or quieter host.
    rng = random.Random(seed)
    order = []
    for repeat in range(1, repeats + 1):
        block = list(itertools.product(policies, levels, [repeat], variants))
        rng.shuffle(block)
        order.extend(block)
    return order


def read_json(path, default=None):
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return default


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name+'.'+uuid.uuid4().hex+'.tmp')
    try:
        temp.write_text(json.dumps(data, indent=2, allow_nan=False), encoding='utf-8')
        for attempt in range(12):
            try:
                temp.replace(path)
                return
            except PermissionError:
                # Windows readers may briefly open the destination without delete sharing.
                # Keep the old complete file until replacement succeeds; never truncate it.
                if attempt==11:raise
                time.sleep(min(.01*2**attempt,.25))
    finally:
        try:temp.unlink(missing_ok=True)
        except OSError:pass


def terminate(proc):
    if proc and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=4)


def confidence(values):
    if not values:
        return [0, 0]
    mean = statistics.mean(values)
    if len(values) == 1:
        return [mean, None]
    t = [12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
         2.201, 2.179, 2.160, 2.145, 2.131, 2.120, 2.110, 2.101, 2.093, 2.086,
         2.080, 2.074, 2.069, 2.064, 2.060, 2.056, 2.052, 2.048, 2.045, 2.042]
    critical = t[len(values)-2] if len(values) <= 31 else (2.042 if len(values) <= 41 else 2.021 if len(values) <= 61 else 2.0 if len(values) <= 121 else 1.98)
    return [mean, critical * statistics.stdev(values) / math.sqrt(len(values))]


class Engine:
    def __init__(self):
        (RUNTIME / 'runs').mkdir(parents=True, exist_ok=True)
        self.lab = LabMonitor()
        self.trace_cache = TraceCache()
        self.trace_permille = 0
        self.lock = threading.RLock()
        self.lifecycle = threading.RLock()
        self.nodes, self.addrs, self.samples, self.history, self.events = [], [], [], [], []
        self.offsets, self.cohorts, self.jobs, self.replies = {}, {}, {}, []
        self.session, self.config, self.error, self.transition = None, startup({}), None, False
        self.campaign = None
        self.campaign_cancel = threading.Event()
        self.closed = threading.Event()
        self.sequence = itertools.count(1)
        self.client_id = int(time.time() * 1000)
        for path in (RUNTIME / 'runs').glob('*/manifest.json'):
            data = read_json(path)
            if data:
                if data['status'] in ('running', 'starting'):
                    data.update(status='interrupted', error='Dashboard stopped before this run finished')
                    save_json(path, data)
                self.jobs[data['id']] = data
        threading.Thread(target=self.sampler, daemon=True).start()

    def trace_env(self, name):
        env = dict(os.environ)
        for key in ["RM_TRACE_DIR", "RM_TRACE_SAMPLE_PERMILLE", "RM_TRACE_REQUEST", "RM_TRACE_NODE"]:
            env.pop(key, None)
        if self.trace_permille and self.session:
            env.update(RM_TRACE_DIR=str(self.session/name/"trace"), RM_TRACE_SAMPLE_PERMILLE=str(self.trace_permille), RM_TRACE_NODE=name)
        return env

    def tracing(self, data):
        if any(p.poll() is None for p in self.nodes):
            raise ValueError("Stop the local cluster before changing trace sampling")
        self.trace_permille = number(data, "sample_permille", 1, 0, 1000, True)
        self.trace_cache = TraceCache()
        return {"sample_permille":self.trace_permille}

    def local_trace_state(self):
        with self.lock:
            return {"source":"local", "sample_permille":self.trace_permille, "running":any(p.poll() is None for p in self.nodes),
                "session":self.session.name if self.session else None, "traces":local_traces(self.session,self.trace_cache)}

    def bridge(self, action, **kwargs):
        if not self.addrs:
            raise ValueError('Start the cluster first')
        payload = dict(action=action, nodes=list(self.addrs), **kwargs)
        result = subprocess.run([str(BIN / ('rm-dashboard-bridge' + EXT))], input=json.dumps(payload),
            capture_output=True, text=True, timeout=40, creationflags=FLAGS, cwd=ROOT, env=self.trace_env("clients") if action=="request" else self.trace_env("observer"))
        try:
            data = json.loads(result.stdout)
        except ValueError:
            raise ValueError(result.stderr.strip() or 'Rust bridge returned no data')
        if result.returncode or 'error' in data:
            raise ValueError(data.get('error', 'Rust bridge failed'))
        return data

    def note(self, event, **kwargs):
        with self.lock:
            self.events.append(dict(ev=event, ts_ms=int(time.time()*1000), **kwargs))
            self.events = self.events[-200:]

    def active(self):
        with self.lock:
            return [job for job in self.jobs.values() if job['status'] == 'running']

    def start(self, settings=None, internal=False):
        settings = startup(settings or {})
        with self.lifecycle:
            if not internal and ((self.campaign and self.campaign['status'] == 'running') or self.active()):
                raise ValueError('Stop active workloads or the campaign before restarting the cluster')
            self.transition = True
            try:
                self.stop(internal=True)
                reservations = [socket.socket() for _ in range(3)]
                try:
                    for sock in reservations:
                        sock.bind(('127.0.0.1', 0))
                    addrs = [f'127.0.0.1:{s.getsockname()[1]}' for s in reservations]
                finally:
                    for sock in reservations:
                        sock.close()
                self.session = RUNTIME / 'clusters' / uuid.uuid4().hex
                self.session.mkdir(parents=True)
                self.trace_cache = TraceCache()
                self.config, self.addrs, self.history, self.events, self.offsets, self.replies = settings, addrs, [], [], {}, []
                cluster = ','.join(f'{i+1}={addr}' for i, addr in enumerate(addrs))
                for i, addr in enumerate(addrs, 1):
                    directory = self.session / f'node{i}'
                    directory.mkdir()
                    args = [str(BIN / ('rm-node' + EXT)), '--id', str(i), '--cluster', cluster,
                            '--listen', addr, '--data', str(directory)]
                    for key, flag in [('workers','workers'), ('bid_window','bid-window'), ('suspect_ms','suspect-ms')]:
                        args += ['--'+flag, str(settings[key])]
                    for key, flag in [('fsync','no-fsync')]:
                        if not settings[key]:
                            args.append('--'+flag)
                    if settings.get('resources') == 'directory':
                        args += ['--resources', 'directory']
                    with (directory / 'console.log').open('w', encoding='utf-8') as out:
                        self.nodes.append(subprocess.Popen(args, stdout=out, stderr=subprocess.STDOUT, creationflags=FLAGS, cwd=ROOT, env=self.trace_env(f"node{i}")))
                for _ in range(30):
                    if any(p.poll() is not None for p in self.nodes):
                        raise ValueError('A Rust node exited during startup; inspect dashboard/runtime/clusters logs')
                    sample = self.bridge('sample')['nodes']
                    if len(sample) == 3 and all(s and s['ready'] for s in sample):
                        self.samples, self.error = sample, None
                        self.note('cluster_started')
                        return {'ok': True}
                    time.sleep(.2)
                raise ValueError('Timed out waiting for three Rust peers')
            except Exception:
                self.stop(internal=True)
                raise
            finally:
                self.transition = False

    def stop(self, internal=False):
        with self.lifecycle:
            if not internal:
                self.campaign_cancel.set()
                for job in list(self.active()):
                    self.cancel(job['id'])
            for proc in self.nodes:
                terminate(proc)
            self.nodes, self.addrs, self.samples = [], [], []

    def configure(self, data, internal=False):
        if not internal and self.campaign and self.campaign['status'] == 'running':
            raise ValueError('The campaign owns cluster settings until it finishes')
        peers = self.bridge('sample')['nodes']
        configs = [s['config'] for s in peers if s and s.get('config')]
        if not configs:
            raise ValueError('No cluster configuration available')
        cfg = max(configs, key=lambda c: c['version']).copy()
        cfg['version'] += 1
        if 'policy' in data:
            cfg['policy'] = POLICIES[choose(data, 'policy', 'metric', POLICIES)]
        for key, low, high in [('plan_effort',1,10000), ('lease_ms',1,60000), ('work_timeout_ms',100,60000),
                                ('retain_ms',1000,3600000), ('fault_period_ms',0,300000), ('fault_max_ms',1001,20000),
                                ('max_queue',1,10000)]:
            if key in data:
                cfg[key] = number(data, key, cfg[key], low, high, True)
        if 'bucket' in data:
            cfg['bucket_micros'] = int(number(data,'bucket',.05,.001,1) * 1_000_000)
        if 'weights' in data:
            if not isinstance(data['weights'], list) or len(data['weights']) != 6:
                raise ValueError('Six weights required: queue, CPU, delay, service, IO, reliability')
            cfg['weights'] = [number({'w':v},'w',0,0,1000000,True) for v in data['weights']]
            if not sum(cfg['weights']):
                raise ValueError('At least one weight must be positive')
        self.bridge('admin', admin={'SetConfig': cfg})
        for _ in range(50):
            peers = self.bridge('sample')['nodes']
            applied = sum(bool(s and s.get('config') and s['config']['version'] >= cfg['version']) for s in peers)
            if applied >= (3 if internal else 2):
                break
            time.sleep(.1)
        else:
            raise ValueError('The new configuration has not reached the required replicas yet; inspect cluster state')
        with self.lock:
            for job in self.active():
                job.setdefault('configuration_changes', []).append(dict(time=time.time(),config=cfg))
                self.persist(job)
        self.note('settings_updated', policy=cfg['policy'])
        return cfg

    def control(self, data):
        if self.campaign and self.campaign['status'] == 'running':
            raise ValueError('Manual fault controls are locked during a controlled campaign')
        action = choose(data,'action','silence',['silence','slow','burn','fault','chaos'])
        node = number(data,'node',1,1,3,True)
        ms = number(data,'ms',8000,0,20000,True)
        if action == 'silence':
            req = {'Silence': {'duration_ms': ms}}
        elif action == 'slow':
            req = {'Slow': {'duration_ms': ms, 'delay_ms': number(data,'delay_ms',60,0,1000,True)}}
        elif action == 'burn':
            req = {'Burn': {'duration_ms': ms, 'threads': number(data,'threads',1,1,4,True)}}
        elif action == 'fault':
            req, node = {'Fault': {'victim': None, 'duration_ms': ms}}, None
        else:
            req = {'Chaos': {'duration_ms': ms, 'drop_permille': int(number(data,'drop',0,0,20)*10),
                             'dup_permille': int(number(data,'dup',0,0,20)*10)}}
            for i in range(1,4):
                self.bridge('admin',node=i,admin=req)
            self.note('chaos', **{k:v for k,v in data.items() if k != 'action'})
            return {'ok': True}
        result = self.bridge('admin', node=node, admin=req)
        self.note(action, node=node, duration_ms=ms)
        return result

    def request(self, data):
        if self.campaign and self.campaign['status'] == 'running':
            raise ValueError('Manual requests are disabled during controlled experiments')
        kind = choose(data,'kind','incident',['incident','offer','retry'])
        if kind == 'retry':
            old = next((r for r in self.replies if r['id'] == data.get('id')), None)
            if not old:
                raise ValueError('Unknown request')
            rid, op = old['id'], old['op']
        else:
            rid = {'client': self.client_id + number(data,'client',1,1,1000,True), 'seq': next(self.sequence)}
            zone = number(data,'zone',100,0,255,True)
            if kind == 'incident':
                op = {'SubmitIncident': {'reporter':rid['client'], 'category':choose(data,'category','Flooding',CATEGORIES),
                    'zone':zone, 'severity':number(data,'severity',3,1,5,True), 'created_ms':int(time.time()*1000), 'ttl_ms':600000}}
            else:
                op = {'OfferResource': {'owner':rid['client'], 'kind':choose(data,'resource','Pump',KINDS),
                    'quantity':number(data,'quantity',1,1,100,True), 'zone':zone, 'ttl_ms':600000}}
        result = self.bridge('request',id=rid,op=op)
        result.update(op=op, created=time.time(), kind=kind)
        with self.lock:
            self.replies.append(result)
            self.replies = self.replies[-30:]
        return result

    def run(self, settings, name='Workload', cohort=None, campaign=None, scenario='normal', fault_ms=8000, slow_ms=60, drop=0, dup=0):
        if not self.nodes or not all(p.poll() is None for p in self.nodes):
            raise ValueError('Start the cluster first')
        params = workload(settings)
        if params['resource_clients'] and self.config.get('resources') != 'directory':
            raise ValueError('Simulated resource clients need the engine in directory mode (Engine configuration)')
        run_id = uuid.uuid4().hex
        directory = RUNTIME / 'runs' / run_id
        directory.mkdir()
        meta = dict(id=run_id,name=str(name)[:80],status='running',created=time.time(),settings=params,
                    cohort=cohort,campaign=campaign,scenario=scenario,engine_settings=self.config.copy())
        meta['_session'] = self.session
        meta['monitoring'] = {'node_sample_ms':500,'dashboard_sample_ms':1000,'physical_hosts':1}
        configs = [s['config'] for s in self.bridge('sample')['nodes'] if s and s.get('config')]
        meta['shared_config'] = max(configs,key=lambda c:c['version']) if configs else None
        args = [str(BIN / ('rm-load'+EXT)), '--nodes', ','.join(self.addrs), 'run', '--label', str(name)[:80],
                '--out',str(directory),'--sample-ms','500']
        for key in ['users','duration','warmup','think_ms','offer_ratio','resources','seed']:
            args += ['--'+key.replace('_','-'),str(params[key])]
        if params['requests']:
            args += ['--requests',str(params['requests'])]
        if params['resource_clients']:
            args += ['--resource-clients',str(params['resource_clients'])]
        at = min(3, max(1, params['duration']/4))
        if scenario in ['failure','recovery']:
            args += ['--silence-at',str(at),'--silence-node','worker','--silence-ms',str(fault_ms)]
        elif scenario == 'imbalance':
            args += ['--slow-at',str(at),'--slow-node','3','--slow-delay-ms',str(slow_ms),'--slow-ms',str(int(params['duration']*1000))]
        elif scenario == 'lossy':
            args += ['--chaos-drop',str(drop),'--chaos-dup',str(dup)]
        meta['command'] = args
        with (directory/'console.log').open('w',encoding='utf-8') as output:
            proc = subprocess.Popen(args,stdout=output,stderr=subprocess.STDOUT,creationflags=FLAGS,cwd=ROOT,env=self.trace_env("clients"))
        meta['_proc'] = proc
        with self.lock:
            self.jobs[run_id] = meta
            self.persist(meta)
        threading.Thread(target=self.finish,args=(run_id,),daemon=True).start()
        return self.public(meta)

    def public(self, job):
        return {k:v for k,v in job.items() if not k.startswith('_')}

    def persist(self, meta):
        save_json(RUNTIME/'runs'/meta['id']/'manifest.json',self.public(meta))

    def finish(self, run_id):
        meta = self.jobs[run_id]
        code = meta['_proc'].wait()
        with self.lock:
            if meta['status'] == 'running':
                summary = read_json(RUNTIME/'runs'/run_id/'summary.json')
                meta.update(status='completed' if code == 0 and summary else 'failed',summary=summary,finished=time.time())
                if not summary:
                    meta['error'] = (RUNTIME/'runs'/run_id/'console.log').read_text(encoding='utf-8',errors='replace')[-1500:]
                for node in range(1,4):
                    source = meta['_session']/f'node{node}'/'events.jsonl'
                    if source.exists():
                        (RUNTIME/'runs'/run_id/f'node{node}-events.jsonl').write_bytes(source.read_bytes())
                self.persist(meta)
        self.note('run_'+meta['status'],name=meta['name'])

    def cancel(self, run_id):
        with self.lock:
            job = self.jobs.get(run_id)
            if not job:
                raise ValueError('Unknown run')
            if job['status'] != 'running':
                return
            job.update(status='cancelled',finished=time.time(),error='Stopped by operator; excluded from comparisons')
            self.persist(job)
        terminate(job.get('_proc'))

    def cohort(self, data):
        if self.transition or (self.campaign and self.campaign['status']=='running'):
            raise ValueError('Wait for the cluster or campaign to finish')
        params = workload(data)
        cohort_id = data.get('id') or uuid.uuid4().hex
        old = self.cohorts.get(cohort_id)
        if old and self.jobs.get(old['run_id'],{}).get('status') == 'running':
            self.cancel(old['run_id'])
        if sum(c['settings']['users'] for c in self.cohorts.values() if c['id'] != cohort_id and self.jobs.get(c['run_id'],{}).get('status')=='running') + params['users'] > 512:
            raise ValueError('This local dashboard supports at most 512 concurrent simulated users')
        result = self.run(params,name=data.get('name','Client group'),cohort=cohort_id)
        self.cohorts[cohort_id] = dict(id=cohort_id,name=str(data.get('name','Client group'))[:60],settings=params,run_id=result['id'])
        return self.cohorts[cohort_id]

    def start_campaign(self, data):
        if self.active() or (self.campaign and self.campaign['status']=='running'):
            raise ValueError('Stop active workloads before launching a controlled experiment')
        policies = data.get('policies',['metric'])
        if not isinstance(policies,list) or not policies or any(p not in POLICIES for p in policies):
            raise ValueError('Select valid policies')
        if len(policies) != len(set(policies)):
            raise ValueError('Policies must be distinct')
        levels = data.get('levels',[4,16,32])
        if not isinstance(levels,list) or not levels or len(levels)>8:
            raise ValueError('Use 1–8 client-load levels')
        levels = [number({'n':n},'n',4,1,256,True) for n in levels]
        if len(levels) != len(set(levels)):
            raise ValueError('Client-load levels must be distinct')
        repeats = number(data,'repeats',3,1,30,True)
        settings = workload(data)
        scenario = choose(data,'scenario','normal',['normal','imbalance','failure','recovery','periodic','lossy','durability'])
        fault_ms = number(data,'fault_ms',8000,1000,20000,True)
        slow_ms = number(data,'slow_ms',60,1,500,True)
        drop, dup = number(data,'drop',5,0,20), number(data,'dup',5,0,20)
        validate_scenario(settings, scenario, fault_ms)
        if settings['seed'] + repeats - 1 > 2**31-1:
            raise ValueError('Starting seed plus repetitions exceeds the supported seed range')
        config = startup(data.get('engine',self.config))
        variants = [True,False] if scenario in ['durability'] else [None]
        total = len(policies)*len(levels)*repeats*len(variants)
        if total > 720:
            raise ValueError('Limit the experiment to 720 runs')
        self.campaign_cancel.clear()
        order = campaign_order(policies, levels, repeats, variants, settings['seed'])
        self.campaign = dict(id=uuid.uuid4().hex,status='running',total=total,done=0,current=None,scenario=scenario,created=time.time(),runs=[],configuration=data,order=order)
        campaign = self.campaign
        def worker():
            try:
                for policy, users, repeat, variant in order:
                    if self.campaign_cancel.is_set(): break
                    engine = config.copy()
                    if scenario=='durability': engine['fsync']=variant
                    self.start(engine,internal=True)
                    if self.campaign_cancel.is_set(): break
                    self.configure({'policy':policy,'plan_effort':number(data,'effort',300,1,10000,True),
                                    'fault_period_ms':10000 if scenario=='periodic' else 0,'fault_max_ms':max(1001,fault_ms)},internal=True)
                    variant_name = '' if variant is None else (' / enabled' if variant else ' / disabled')
                    params = dict(settings,users=users,seed=settings['seed']+repeat-1)
                    job = self.run(params,name=f'{scenario} / {policy} / {users} users / r{repeat}{variant_name}',campaign=campaign['id'],
                                   scenario=scenario,fault_ms=fault_ms,slow_ms=slow_ms,drop=drop,dup=dup)
                    campaign['current'] = job['id']
                    campaign['runs'].append(job['id'])
                    while self.jobs[job['id']]['status']=='running':
                        if self.campaign_cancel.wait(.2):
                            self.cancel(job['id'])
                    campaign['done'] += 1
                    if self.jobs[job['id']]['status']=='failed':
                        raise ValueError(self.jobs[job['id']].get('error','Experiment run failed'))
                campaign['status'] = 'cancelled' if self.campaign_cancel.is_set() else 'completed'
            except Exception as exc:
                campaign.update(status='failed',error=str(exc))
            finally:
                campaign['finished'] = time.time()
                save_json(RUNTIME/'campaigns'/f"{campaign['id']}.json",campaign)
        threading.Thread(target=worker,daemon=True).start()
        return campaign

    def sampler(self):
        while not self.closed.wait(1):
            if not self.nodes or self.transition:
                continue
            session = self.session
            try:
                sample = self.bridge('sample')['nodes']
                if session != self.session: continue
                valid = [s for s in sample if s]
                if not valid: continue
                canonical = max(valid,key=lambda s:s['applied'])
                counts = dict(canonical['completed_by_node'])
                point = dict(t=time.time()*1000,total=sum(counts.values()),queue=sum(s['queue_len'] for s in valid),
                             cpu=sum(s['components'][1]/10000 for s in valid),counts=counts,
                             collisions=sum(s.get('slots_lost',0) for s in valid))
                with self.lock:
                    old = self.history[-1] if self.history else point
                    point['rate'] = max(0,(point['total']-old['total'])/max(.1,(point['t']-old['t'])/1000))
                    self.samples, self.error = sample, None
                    self.history.append(point)
                    self.history = self.history[-180:]
                for node in range(1,4):
                    path = session/f'node{node}'/'events.jsonl'
                    if not path.exists(): continue
                    with path.open('rb') as log:
                        log.seek(self.offsets.get(node,0))
                        chunk = log.read(262144)
                        end = chunk.rfind(b'\n')+1
                        self.offsets[node] = log.tell()-len(chunk)+end
                    for line in chunk[:end].splitlines():
                        try:
                            event = json.loads(line)
                            event.setdefault('node',node)
                            with self.lock:
                                self.events.append(event)
                        except ValueError:
                            pass
                with self.lock: self.events=self.events[-200:]
            except Exception as exc:
                self.error = str(exc)

    def state(self):
        with self.lock:
            return dict(running=bool(self.nodes),transition=self.transition,nodes=self.samples,history=self.history,
                events=self.events[-70:],cohorts=list(self.cohorts.values()),runs=sorted([self.public(j) for j in self.jobs.values()],key=lambda r:r['created'],reverse=True),
                replies=self.replies,campaign=self.campaign,engine=self.config,error=self.error,platform=os.name,
                definitions=dict(live_rate='Accepted incident plans / second; measured run throughput includes resource offers.',
                    memory='Resident memory is unavailable from the Rust engine on Windows; it is not zero.'),categories=CATEGORIES,resources=KINDS)

    def detail(self, run_id):
        if run_id not in self.jobs: raise ValueError('Unknown run')
        directory = RUNTIME/'runs'/run_id
        data = self.public(self.jobs[run_id]).copy()
        for key in ['timeline','nodes_timeline']:
            path=directory/(key+'.csv')
            data[key]=[]
            if path.exists():
                with path.open(newline='',encoding='utf-8') as stream:
                    data[key]=list(itertools.islice(csv.DictReader(stream),4000))
        values=[]
        path=directory/'requests.csv'
        if path.exists():
            end=(data.get('summary') or {}).get('measured_s',0)*1000
            with path.open(newline='',encoding='utf-8') as stream:
                for row in csv.DictReader(stream):
                    start=float(row['start_ms']); latency=float(row['latency_us'])/1000
                    if row['ok']=='1' and not row['start_ms'].startswith('-') and start+latency<=end+1:
                        values.append(latency)
        maximum=max(values,default=1)
        width=max(maximum/20,.01)
        buckets=[0]*20
        for v in values: buckets[min(19,int(v/width))]+=1
        data['histogram']=[dict(x=round(i*width,3),end=round((i+1)*width,3),n=n) for i,n in enumerate(buckets)]
        return data

    def close(self):
        self.lab.close()
        self.closed.set()
        self.campaign_cancel.set()
        self.stop()


class Handler(BaseHTTPRequestHandler):
    engine: Engine
    def log_message(self,*args): pass
    def output(self,data,status=200,content_type='application/json',filename=None):
        body=json.dumps(data,allow_nan=False).encode() if content_type=='application/json' else data
        self.send_response(status)
        self.send_header('Content-Type',content_type)
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Content-Security-Policy',"default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")
        if filename: self.send_header('Content-Disposition',f'attachment; filename="{filename}"')
        self.end_headers(); self.wfile.write(body)

    def do_GET(self):
        try:
            if urlparse('http://'+self.headers.get('Host','')).hostname not in ('127.0.0.1','localhost'):
                return self.output({'error':'Use the localhost dashboard address'},403)
            path=urlparse(self.path).path
            if path=='/api/lab/state': return self.output(self.engine.lab.snapshot())
            if path=='/api/traces/local': return self.output(self.engine.local_trace_state())
            if path=='/api/state': return self.output(self.engine.state())
            if path=='/api/health': return self.output({'ok':True,'app':'rescuemesh-dashboard','pid':os.getpid()})
            if path=='/api/dissemination': return self.output(dissemination_sweep())
            parts=path.strip('/').split('/')
            if len(parts)>=3 and parts[:2]==['api','results']:
                run_id=parts[2]
                if run_id not in self.engine.jobs: raise ValueError('Unknown run')
                if len(parts)==3: return self.output(self.engine.detail(run_id))
                directory=RUNTIME/'runs'/run_id
                if parts[3]=='export':
                    stream=io.BytesIO()
                    with zipfile.ZipFile(stream,'w',zipfile.ZIP_DEFLATED) as archive:
                        for file in directory.iterdir():
                            if file.is_file(): archive.write(file,file.name)
                    return self.output(stream.getvalue(),content_type='application/zip',filename=f'rescuemesh-{run_id[:8]}.zip')
            if path.startswith('/physical-audit/'):
                name=path[len('/physical-audit/'):] or 'index.html'
                if name in ['resilience/','resilience/retest/','performance/','performance/raft-status-retest/']: name+='index.html'
                if name=='supplement/': name='supplement/index.html'
                if name=='snapshots/': name='snapshots/index.html'
                if name=='snapshots-preliminary/': name='snapshots-preliminary/index.html'
                allowed={'index.html','report.md','conditions.csv','audit.json','scale.svg','latency.svg',
                         'verification.md','verification.json','storage-audit.json','mutation-check.txt','clocks.txt',
                         'supplement/index.html','supplement/report.md','supplement/conditions.csv',
                         'supplement/audit.json','supplement/storage-audit.json'}
                allowed.update({'snapshots/'+file for file in ['index.html','report.md','conditions.csv','audit.json','storage-audit.json']})
                allowed.update({'snapshots-preliminary/'+file for file in ['index.html','report.md','conditions.csv','audit.json']})
                allowed.update({prefix+file for prefix in ['resilience/','resilience/retest/'] for file in ['index.html','report.md','conditions.csv','audit.json','storage-audit.json','verification.json','verification.md','model-tests.txt','source-identities.json','stopped-processes.json']})
                allowed.update({'resilience/test-logs/'+host+'.txt' for host in ['10.7.57.146','10.7.57.18','10.7.57.72','10.7.57.215','10.7.57.225','10.7.57.21']})
                allowed.update({'performance/'+file for file in ['index.html','report.md','conditions.csv','trials.csv','summary.json','audit.json','storage-audit.json','topology-storage-audit.json','verification.json','verification.md','source-identities.json','stopped-processes.json','clock-audit-stream-early.json','clock-audit-stream-final.json','scale-throughput.svg','scale-latency.svg','scale-fulfilled.svg','scale-memory.svg','scale-cpu.svg','stress.svg','recovery.svg','soak.svg','membership-scale.svg']})
                allowed.update({'performance/raft-status-retest/'+file for file in ['index.html','report.md','conditions.csv','trials.csv','summary.json','audit.json','storage-audit.json','source-identities.json','recovery.svg','original-regression.txt','corrected-regression.txt','diagnostic-source.patch']})
                file=ROOT/'docs'/'physical-audit-2026-11-03'/name
                if name not in allowed or not file.is_file():
                    return self.output({'error':'Physical campaign artifact not available'},404)
                mime={'.html':'text/html; charset=utf-8','.md':'text/plain; charset=utf-8',
                      '.csv':'text/csv; charset=utf-8','.json':'application/json; charset=utf-8','.svg':'image/svg+xml','.txt':'text/plain; charset=utf-8','.patch':'text/plain; charset=utf-8'}
                return self.output(file.read_bytes(),content_type=mime[file.suffix])
            if path.startswith('/audit/'):
                name=path[len('/audit/'):] or 'index.html'
                allowed={'index.html','report.md','report.pdf','figures.pdf','runs.csv','recovery-order.csv',
                         'balanced-load.svg','balanced-load.png','slow-worker.svg','slow-worker.png',
                         'retention.svg','retention.png','failure-recovery.svg','failure-recovery.png',
                         'variants.svg','variants.png','latency-cdf.svg','latency-cdf.png','memory.svg','memory.png'}
                file=ROOT/'docs'/'dashboard-audit-2026-10-20'/name
                if name not in allowed or not file.is_file():
                    return self.output({'error':'Evaluation report artifact not available'},404)
                mime={'.html':'text/html; charset=utf-8','.md':'text/plain; charset=utf-8',
                      '.csv':'text/csv; charset=utf-8','.svg':'image/svg+xml','.png':'image/png','.pdf':'application/pdf'}
                return self.output(file.read_bytes(),content_type=mime[file.suffix])
            files={'/lab-monitor.js':'lab-monitor.js','/lab-monitor.css':'lab-monitor.css','/':'index.html','/app.js':'app.js','/styles.css':'styles.css','/flow.js':'flow.js','/flow-lab.js':'flow-lab.js','/flow.css':'flow.css','/flow-director.js':'flow-director.js','/flow-studio.js':'flow-studio.js','/flow-studio.css':'flow-studio.css','/favicon.svg':'favicon.svg'}
            if path in files:
                mime={'.html':'text/html; charset=utf-8','.js':'text/javascript; charset=utf-8','.css':'text/css; charset=utf-8','.svg':'image/svg+xml'}
                file=HERE/'static'/files[path]
                return self.output(file.read_bytes(),content_type=mime[file.suffix])
            self.output({'error':'Not found'},404)
        except (ValueError,OSError) as exc: self.output({'error':str(exc)},400)

    def do_POST(self):
        try:
            if urlparse('http://'+self.headers.get('Host','')).hostname not in ('127.0.0.1','localhost'):
                return self.output({'error':'Use the localhost dashboard address'},403)
            origin=self.headers.get('Origin')
            if origin and origin != 'http://'+self.headers.get('Host',''):
                return self.output({'error':'Only same-origin local requests are accepted'},403)
            if self.headers.get('Sec-Fetch-Site')=='cross-site':
                return self.output({'error':'Cross-site request rejected'},403)
            if not self.headers.get('Content-Type','').startswith('application/json'):
                raise ValueError('Expected application/json')
            size=int(self.headers.get('Content-Length',0))
            if not 0 <= size <= 65536: raise ValueError('Request body size must be between 0 and 65536')
            data=json.loads(self.rfile.read(size) or b'{}')
            if not isinstance(data,dict): raise ValueError('Expected a JSON object')
            path=urlparse(self.path).path
            if path=='/api/shutdown':
                self.engine.stop()
                self.output({'ok':True})
                threading.Thread(target=self.server.shutdown,daemon=True).start()
                return
            routes={'/api/lab/connect':lambda:self.engine.lab.connect(data),'/api/lab/disconnect':lambda:self.engine.lab.disconnect(),
                '/api/traces/config':lambda:self.engine.tracing(data),'/api/cluster/start':lambda:self.engine.start(data),'/api/cluster/stop':lambda:self.engine.stop(),
                '/api/cluster/config':lambda:self.engine.configure(data),'/api/control':lambda:self.engine.control(data),
                '/api/check':lambda:self.engine.bridge('check'),'/api/request':lambda:self.engine.request(data),
                '/api/cohort':lambda:self.engine.cohort(data),'/api/run/stop':lambda:self.engine.cancel(data.get('id')),
                '/api/campaign':lambda:self.engine.start_campaign(data),'/api/campaign/stop':lambda:self.engine.campaign_cancel.set()}
            if path not in routes: return self.output({'error':'Not found'},404)
            result=routes[path]()
            self.output(result if result is not None else {'ok':True})
        except (ValueError,TypeError,KeyError,subprocess.SubprocessError,OSError) as exc:
            self.output({'error':str(exc)},400)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--port',type=int,default=8765)
    parser.add_argument('--lab-host',default='cse1@10.7.57.215')
    parser.add_argument('--lab-key',default='~/.ssh/flagship_fanout')
    parser.add_argument('--trace-sample-permille',type=int,default=0,choices=range(1001),metavar='0..1000')
    args=parser.parse_args()
    for name in ['rm-node','rm-load','rm-dashboard-bridge']:
        if not (BIN/(name+EXT)).exists():
            raise SystemExit('Build the Rust executables first: cargo build --release --bins')
    engine=Engine()
    engine.lab.host, engine.lab.key = args.lab_host, str(Path(args.lab_key).expanduser())
    engine.trace_permille = args.trace_sample_permille
    Handler.engine=engine
    server=ThreadingHTTPServer(('127.0.0.1',args.port),Handler)
    atexit.register(engine.close)
    print(f'RescueMesh dashboard: http://127.0.0.1:{args.port}',flush=True)
    try: server.serve_forever()
    except KeyboardInterrupt: pass
    finally:
        server.server_close()
        engine.close()


if __name__=='__main__': main()
