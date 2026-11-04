#!/usr/bin/env python3
"""Independent physical campaign monitoring; run under a restarting user service.

Sample each minute, retain hour 0..N checks aligned to the immutable schedule,
record alerts immediately, and request a scoped stop if a live supervisor stalls.
No failed trial is retried, rewritten or changed to a passing result.
"""
import argparse
import fcntl
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import time

from physical_24h import cleanup, hosts_probe, save

TERMINAL = {'completed','completed-with-findings','cancelled','aborted'}


def roles(root):
    result = {'supervisor': [], 'guard': [], 'analysis': []}
    for path in Path('/proc').glob('[0-9]*/cmdline'):
        try:
            argv = path.read_bytes().decode().split('\0')
            if str(root/'tools/physical_24h.py') in argv:
                role = 'guard' if '--guard' in argv else 'supervisor' if '--trial' not in argv else None
            else:
                role = 'analysis' if str(root/'tools/physical_24h_analysis.py') in argv else None
            if role:
                result[role].append(int(path.parent.name))
        except (OSError, UnicodeError):
            pass
    return result


def assess(schedule, state, heartbeat, processes, hosts, now):
    alerts = []
    if not all(h['reachable'] for h in hosts):
        alerts.append('host-unreachable')
    if any(h['reachable'] and (h['available_kb']<1536*1024 or h['disk_free_bytes']<30*1024**3) for h in hosts):
        alerts.append('capacity-floor')
    status = state.get('status')
    if status in TERMINAL:
        if status in ['aborted','cancelled']:
            alerts.append('campaign-ended-early')
        if now < schedule['deadline_unix_s']-1 and status.startswith('completed'):
            alerts.append('invalid-early-completion')
    elif status == 'finalizing':
        if now-heartbeat.get('time',schedule['started_unix_s']) > schedule['storage_audit_timeout_s']+180:
            alerts.append('finalization-stalled')
    else:
        if not processes['supervisor']:
            alerts.append('supervisor-missing')
        if not processes['guard']:
            alerts.append('guard-missing')
        if heartbeat.get('phase') == 'trial':
            if now > heartbeat['worker_deadline_unix_s']+90:
                alerts.append('trial-exceeded-time-bound')
        elif state.get('phase') != 'deadline-cooling' and now-heartbeat.get('time',schedule['started_unix_s'])>300:
            alerts.append('supervisor-heartbeat-stale')
        if now > schedule['deadline_unix_s']+90:
            alerts.append('workload-exceeded-deadline')
    return alerts


def due_hours(schedule, now, existing):
    last = min(int(schedule['hours']),int(max(0,now-schedule['started_unix_s'])//3600))
    return [i for i in range(last+1) if i not in existing]


def inspect(root):
    now=time.time()
    schedule=json.loads((root/'schedule.json').read_text())
    state=json.loads((root/'status.json').read_text())
    pulse=json.loads((root/'heartbeat.json').read_text()) if (root/'heartbeat.json').exists() else {}
    processes=roles(root)
    hosts=hosts_probe(root)
    results=[json.loads(p.read_text()) for p in sorted((root/'evidence').glob('*/result.json'))]
    decisions=[json.loads(p.read_text()) for p in sorted((root/'evidence').glob('*/continuation-decision.json'))]
    return dict(checked_unix_s=now,deadline_unix_s=schedule['deadline_unix_s'],state=state,heartbeat=pulse,
                processes=processes,hosts=hosts,executions=len(results),passed=sum(r['status']=='passed' for r in results),
                failed=sum(r['status']!='passed' for r in results),failed_requests=sum(r.get('failed_requests',0) for r in results),
                continued_findings=sum(d['continue_campaign'] for d in decisions),
                alerts=assess(schedule,state,pulse,processes,hosts,now))


def retire_cron(root):
    """Remove only this campaign's exact cron line after its final check."""
    metadata=root/'monitor/scheduler.json'
    if not metadata.exists():return
    line=json.loads(metadata.read_text()).get('cron_line')
    if not line:return
    current=subprocess.run(['crontab','-l'],text=True,capture_output=True,check=True).stdout
    kept=[entry for entry in current.splitlines() if entry!=line]
    if len(kept)!=len(current.splitlines()):
        subprocess.run(['crontab','-'],input='\n'.join(kept)+'\n',text=True,check=True)


def install_cron(root):
    out=root/'monitor';out.mkdir(exist_ok=True)
    current=subprocess.run(['crontab','-l'],text=True,capture_output=True)
    if current.returncode not in [0,1]:raise RuntimeError(current.stderr)
    if current.returncode==1 and 'no crontab for' not in current.stderr:
        raise RuntimeError(current.stderr)
    command=shlex.join(['/usr/bin/python3',str(root/'tools/physical_campaign_monitor.py'),'--root',str(root),'--once'])
    line='* * * * * '+command+' >> '+shlex.quote(str(out/'cron.log'))+' 2>&1 # RM_MONITOR:'+root.name
    if line not in current.stdout.splitlines():
        subprocess.run(['crontab','-'],input=current.stdout.rstrip()+'\n'+line+'\n',text=True,check=True)
    save(out/'scheduler.json',dict(mechanism='user crontab; fresh independent check every minute',
         hourly_records='monitor/hourly/00.json through 08.json for an eight-hour campaign',
         cron_line=line,installed_unix_s=time.time(),preserves_existing_entries=True,
         cleanup='Only this exact cron line is removed after the terminal check'))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root',required=True,type=Path);p.add_argument('--once',action='store_true')
    p.add_argument('--install-cron',action='store_true')
    a=p.parse_args();root=a.root.resolve()
    if not root.name.startswith('rescuemesh-rs-campaign-'):p.error('dedicated root required')
    if a.install_cron:
        install_cron(root)
        return 0
    out=root/'monitor';out.mkdir(exist_ok=True);(out/'hourly').mkdir(exist_ok=True)
    lock=(out/'monitor.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if (out/'final.json').exists():
        retire_cron(root)
        return 0
    schedule=json.loads((root/'schedule.json').read_text())
    while True:
        record=inspect(root)
        now=record['checked_unix_s']
        existing={int(path.stem) for path in (out/'hourly').glob('*.json')}
        for hour in due_hours(schedule,now,existing):
            save(out/'hourly'/f'{hour:02d}.json',dict(record,hour=hour,
                 scheduled_unix_s=schedule['started_unix_s']+hour*3600,
                 delay_s=now-(schedule['started_unix_s']+hour*3600)))
        alerts=record['alerts']
        if alerts:
            with (out/'alerts.jsonl').open('a') as f:f.write(json.dumps(record)+'\n')
        status=record['state'].get('status')
        if status not in TERMINAL and status!='finalizing':
            # Restore only the independent guard, never restart the campaign.
            if 'guard-missing' in alerts and record['processes']['supervisor'] and not (root/'guard-stop.json').exists():
                with (root/'guard.log').open('a') as log:
                    child=subprocess.Popen([sys.executable,str(root/'tools/physical_24h.py'),'--root',str(root),
                            '--guard','--controller-pid',str(schedule['controller_pid'])],stdin=subprocess.DEVNULL,
                            stdout=log,stderr=subprocess.STDOUT,start_new_session=True)
                record['action']=dict(restarted_guard_pid=child.pid)
            stalled=any(reason in alerts for reason in ['supervisor-heartbeat-stale','trial-exceeded-time-bound','workload-exceeded-deadline','supervisor-missing'])
            if stalled:
                if not (root/'guard-stop.json').exists():
                    save(root/'guard-stop.json',dict(reason='independent-monitor-stop',alerts=alerts,time=now))
                # The guard's exact-root cleanup still applies. A hung live
                # supervisor is terminated only after a second full minute.
                if now-(root/'guard-stop.json').stat().st_mtime>60:
                    clean=cleanup(root)
                    for pid in record['processes']['supervisor']:
                        try:
                            if str(root/'tools/physical_24h.py').encode() in Path(f'/proc/{pid}/cmdline').read_bytes():
                                os.kill(pid,signal.SIGTERM)
                        except (OSError,ProcessLookupError):pass
                    save(root/'status.json',dict(record['state'],status='aborted',reason='independent-monitor-stop',cleanup=clean))
                    record['action']=dict(stopped_stalled_supervisor=True)
        save(out/'status.json',record)
        with (out/'checks.jsonl').open('a') as f:f.write(json.dumps(record)+'\n')
        if status in TERMINAL:
            save(out/'final.json',record)
            retire_cron(root)
            return 0
        if a.once:return 0
        time.sleep(60)


if __name__=='__main__':raise SystemExit(main())
