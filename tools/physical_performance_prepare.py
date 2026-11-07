#!/usr/bin/env python3
"""Copy immutable campaign inputs into a fresh root; instrument only load timing.

Run on PC-04. Existing campaigns and node protocol binaries are never modified.
Builds the additive rm-load start-marker change on each of the six hosts.
"""
import argparse
import concurrent.futures
import hashlib
import json
from pathlib import Path
import shlex
import subprocess

from physical_campaign import CLOUD, CLIENTS

MARKER = '''
    // Physical campaign instrumentation: after bootstrap, before user tasks.
    std::fs::create_dir_all(&p.out).expect("create load output directory");
    let marker_unix_ms = now_ms();
    let load_elapsed_at_marker_ms = t0.elapsed().as_secs_f64() * 1000.0;
    std::fs::write(p.out.join("run-start.json"), serde_json::to_vec_pretty(
        &serde_json::json!({"load_started_unix_ms": marker_unix_ms,
          "load_elapsed_at_marker_ms": load_elapsed_at_marker_ms,
          "warmup_ms": p.warmup_s * 1000.0,
          "measured_duration_ms": p.duration_s * 1000.0,
          "users": p.users, "seed": p.seed})
    ).expect("serialize load marker")).expect("write load marker");
'''


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', required=True, type=Path)
    args = p.parse_args()
    root = args.root.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'):
        p.error('dedicated campaign root required')
    ssh = ['ssh', '-i', str(Path('~/.ssh/rescuemesh_rs').expanduser()), '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=5']
    script = '''import pathlib,shutil,subprocess,hashlib,json,time
root=pathlib.Path(ROOT)
root.mkdir(exist_ok=True)
for name,origin in [('direct','rescuemesh-rs-campaign-20261103-inventory03/direct'),('raft','rescuemesh-rs-campaign-20261103-01/raft')]:
    dest=root/name
    if not dest.exists():
        shutil.copytree(pathlib.Path('/home/cse1')/origin,dest,ignore=shutil.ignore_patterns('.git','node_modules'))
    source=dest/'src/bin/rm-load.rs'
    code=source.read_text()
    needle='    let warmup = Duration::from_secs_f64(p.warmup_s);'
    assert code.count(needle)==1
    if 'run-start.json' not in code:
        source.write_text(code.replace(needle,needle+'\\n'+MARKER))
    elif MARKER not in code:
        raise RuntimeError('unexpected pre-existing load instrumentation')
    subprocess.run([str(pathlib.Path.home()/'.cargo/bin/cargo'),'build','--offline','--release','--bin','rm-load'],cwd=dest,check=True)
identities={}
for engine in ['raft','direct']:
    identities[engine]={}
    for name in ['rm-node','rm-load','rm-ctl','rm-audit-log']:
        binary=root/engine/'target/release'/name
        identities[engine][name]=hashlib.sha256(binary.read_bytes()).hexdigest()
    identities[engine]['load_source_sha256']=hashlib.sha256((root/engine/'src/bin/rm-load.rs').read_bytes()).hexdigest()
    identities[engine]['node_source_revision']='09c328a2ab3f842f3c4a012ccea4804a463f6686' if engine=='raft' else '60e1a26ba763796314a6731cfeb410b213971be7'
(root/'binary-identities.json').write_text(json.dumps(identities,indent=2)+'\\n')
print(json.dumps(identities))
'''.replace('ROOT', repr(str(root))).replace('MARKER', repr(MARKER))
    logs = root / 'preparation'
    logs.mkdir(parents=True, exist_ok=True)
    def prepare(host):
        result = subprocess.run(ssh+[host, 'python3 -c '+shlex.quote(script)], text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=600)
        (logs / f'{host}.txt').write_text(result.stdout)
        print(host, result.returncode, flush=True)
        if result.returncode:
            raise RuntimeError(f'{host} preparation failed; inspect {logs}')
        # A successful native build is not enough: fault proxies run on each
        # cloud host, while the controller imports the same harness modules.
        subprocess.run(ssh+[host,'mkdir -p '+shlex.quote(str(root/'tools'))],check=True,timeout=20)
        names=['physical_campaign.py','physical_resilience.py','physical_performance.py','frame_proxy.py',
               'physical_topology.py','physical_topology_after.py','physical_watchdog.py','physical_clock_audit.py']
        files=[str(Path(__file__).resolve().parent/name) for name in names]
        subprocess.run(['rsync','-az','-e',shlex.join(ssh),*files,f'{host}:{root}/tools/'],check=True,timeout=60)
        subprocess.run(ssh+[host,'test -r '+shlex.quote(str(root/'tools/frame_proxy.py'))],check=True,timeout=20)
        return host, json.loads(result.stdout.splitlines()[-1])
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        identities = dict(pool.map(prepare, CLOUD+CLIENTS))
    (root/'source-identities.json').write_text(json.dumps(identities,indent=2)+'\n')


if __name__ == '__main__':
    main()
