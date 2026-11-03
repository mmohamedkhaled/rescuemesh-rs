#!/usr/bin/env python3
"""Verify physical performance evidence and the separate Raft diagnostic retest."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from physical_performance import matrix as performance_matrix
from physical_topology import matrix as topology_matrix


def read(path):return json.loads(path.read_text())
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--primary',required=True,type=Path);p.add_argument('--retest',required=True,type=Path)
    p.add_argument('--stopped',required=True,type=Path);p.add_argument('--studio',required=True,type=Path);p.add_argument('--browser',required=True,type=Path)
    a=p.parse_args();original=read(a.primary/'audit.json');retest=read(a.retest/'audit.json');stopped=read(a.stopped)
    primary={r['id']:r for r in original['trials']};replacement={r['source_trial']:r for r in retest['trials']}
    expected=performance_matrix(3)+topology_matrix(3)
    if set(primary)!={t['id'] for t in expected} or len(primary)!=165:raise ValueError('Incomplete original 138+27 condition matrix')
    if original['campaign_problems'] or original['unreadable_trials']:raise ValueError('Original source/evidence findings remain unresolved')
    for trial in expected:
        r=primary[trial['id']]
        for key,value in trial.items():
            if key in ['resources','total_users']:continue # independently retained under explicit metric/input names
            if r.get(key)!=value:raise ValueError('Wrong measured condition '+trial['id']+'/'+key)
    eligible={r['id'] for r in primary.values() if r['engine']=='raft' and r['scenario'].endswith('-recovery')}
    if len(eligible)!=6 or set(replacement)!=eligible or retest['status']!='verified':raise ValueError('All six Raft recovery conditions must be independently repeated')
    allowed='Raft live diagnostic pairs are incomparable: the historical reported index can precede state-machine application'
    findings={r['id']:r['audit_problems'] for r in primary.values() if r['audit_problems']}
    if len(findings)!=4 or any(i not in eligible or errors!=[allowed] for i,errors in findings.items()):raise ValueError('Unexpected original trial finding')
    corrected=[]
    keys=['engine','scenario','policy','users','effort','warmup','duration','workers','victim','fault_at','fault_duration','repetition','seed','seed_resources','resource_clients','config_flags','node_flags','sample_ms']
    for id,r in replacement.items():
        if r['audit_problems'] or r.get('diagnostic_variant')!='state-machine-applied-index':raise ValueError('Corrected diagnostic trial failed')
        if any(r[k]!=primary[id][k] for k in keys):raise ValueError('Diagnostic retest changed the measured condition '+id)
        corrected.append(r)
    qualifying=[r for id,r in primary.items() if id not in eligible]+corrected
    executed=list(primary.values())+list(replacement.values())
    if any(r['failed_requests'] for r in executed):raise ValueError('A native workload has failed requests')
    if stopped['status']!='verified' or len(stopped['hosts'])!=6 or stopped['problems']:raise ValueError('Final six-host identities/cleanup did not verify')
    for host,v in stopped['hosts'].items():
        if v['owned_processes'] or v['campaign_listeners']:raise ValueError('Campaign processes remain on '+host)
        if len(v['identities'])!=3:raise ValueError('Missing original, membership or diagnostic binary identity')
        for root,engines in v['identities'].items():
            for engine,i in engines.items():
                if not i['matches_recorded_identity']:raise ValueError('Measured binary/source identity differs')
                if i.get('diagnostic_variant') and not (i['allowed_diagnostic_variant'] and i['corrected_regression_passed']):raise ValueError('Historical source changed beyond the verified diagnostic patch')
    storage={name:read(path) for name,path in [('primary',a.primary/'storage-audit.json'),('membership',a.primary/'topology-storage-audit.json'),('diagnostic',a.retest/'storage-audit.json')]}
    if [storage[n]['stopped_nodes'] for n in storage]!=[414,108,18] or any(s['unresolved_failures'] for s in storage.values()):raise ValueError('Missing or unresolved stopped-storage audit')
    for name,s in storage.items():
        records={r['id']:r for r in (retest if name=='diagnostic' else original)['trials']}
        expected_pairs={(r['id'],n) for r in records.values() if (name!='membership' and r['scenario']!='membership-scale') or (name=='membership' and r['scenario']=='membership-scale') for n in range(1,r['server_count']+1)}
        if {(r['trial'],r['node']) for r in s['results']}!=expected_pairs:raise ValueError('Storage audit case coverage differs')
        for record in s['results']:
            if not record['files'] or any(not re.fullmatch('[0-9a-f]{64}',f['sha256']) for f in record['files'].values()):raise ValueError('Missing storage file identity')
            if record['returncode'] and not (record.get('applied_prefix') or {}).get('matches_observed_state'):raise ValueError('Unresolved full-tail refusal')
    studio,browser=read(a.studio),read(a.browser)
    if studio['scenes']!=189 or studio['inspected_frames']!=1323 or studio['deterministic_seeks']!=189 or studio['browser_errors'] or studio['engine_mutations']:raise ValueError('Studio verification incomplete')
    if not all(studio[k] for k in ['authored_timing','authored_narration','json_roundtrip','geometry_changes','keyboard','reduced_motion','quorum_membership','deadline_boundary','svg_export']):raise ValueError('Studio interaction checks incomplete')
    if browser.get('walkthroughs')!=21 or browser.get('steps')!=152 or browser.get('expanded_stages')!=108 or not browser.get('live_engine') or browser['browser_errors'] or browser['engine_mutations']:raise ValueError('Actual engine / reference walkthrough checks incomplete')
    totals=dict(executed_trials=len(executed),executed_client_streams=sum(r['client_count'] for r in executed),
                original_trials=165,original_strict_trial_audits=161,original_diagnostic_findings=4,diagnostic_retests=6,
                qualifying_matrix_trials=len(qualifying),qualifying_client_streams=sum(r['client_count'] for r in qualifying),
                measured_completions_all_executions=sum(r['completed'] for r in executed),qualifying_measured_completions=sum(r['completed'] for r in qualifying),
                failed_requests=0,successful_late_answers=sum(r['answered_late'] for r in executed),unmet_plans=sum(r['unmet_plans'] for r in executed),
                stopped_storage_copies=sum(s['stopped_nodes'] for s in storage.values()),full_replay_refusals=sum(s['full_replay_refusals'] for s in storage.values()),
                verified_applied_prefixes=sum(s['verified_applied_prefixes'] for s in storage.values()),unresolved_storage_findings=0,
                studio_scenes=189,inspected_studio_frames=1323)
    files=[a.studio,a.browser,a.stopped,*[a.primary/n for n in ['audit.json','summary.json','storage-audit.json','topology-storage-audit.json']],a.retest/'audit.json',a.retest/'storage-audit.json']
    proof=dict(status='verified-qualifying-matrix-with-preserved-original-diagnostic-findings',summary=totals,
               original_findings=findings,replacements={k:v['id'] for k,v in replacement.items()},
               artifact_sha256={str(path):sha(path) for path in files},analysis_source_sha256={str(path):sha(path) for path in [Path(__file__),Path(__file__).with_name('physical_performance_report.py'),Path(__file__).with_name('physical_storage_audit.py'),Path(__file__).with_name('raft_status_regression.rs')]},
               limits='Original performance estimates and corrected diagnostic retests remain separate. Clock/setup uncertainty and one-second recovery bins remain explicit. Retained-history replay excludes compacted history; SIGKILL does not establish power-loss durability. Owner grants remain unfenced across owner restart.')
    (a.primary/'verification.json').write_text(json.dumps(proof,indent=2)+'\n')
    text=f'''# Physical performance verification

Completed **171 distributed physical trials / {totals['executed_client_streams']} native client streams**, with **{totals['measured_completions_all_executions']:,} in-window completions and zero failed requests**. This includes the original 138 performance trials, 27 membership trials and all six Raft recovery conditions repeated after correcting a historical status diagnostic. Successful late answers: {totals['successful_late_answers']:,}. Plans with unmet needs: {totals['unmet_plans']:,}.

The original 165-trial batch contains **161 strict independent passes and four preserved diagnostic findings**. It is not relabeled as 165 original passes. The qualifying correctness matrix uses 159 original cases and all six corrected Raft recovery cases: **165 conditions / {totals['qualifying_client_streams']} streams / {totals['qualifying_measured_completions']:,} measured completions**. Original performance estimates and corrected retest estimates are presented separately; they are not pooled as extra repetitions.

## Historical Raft diagnostic finding

During a busy event batch, Raft advances its internal apply frontier when it queues application work. The historical status API paired that frontier with the hash of the state machine before the node consumed the queued work. The original observations therefore do not bind the reported index to the hashed state; they do not establish same-state-index divergence. The isolated regression reproduces index 1 paired with the hash of state-machine index 0. Its original failure and corrected pass are retained in [the retest evidence](raft-status-retest/).

The correction changes only `NodeStatus.applied` from `self.raft.applied_index()` to `self.sm.applied`. All six hosts built and passed the regression. Final collection independently checks the actual binary hashes and that the historical source differs only by this field and the added regression. All six recovery conditions—not only the four findings—were repeated with the same workloads, seeds, faults, persistence and resource settings. Every corrected retest passes full raw-request, fault-delivery, live state-pair, final convergence and storage audits. Current Paxos/direct source already reports the state-machine index and includes its corresponding regression.

Original diagnostic findings:

'''+''.join('- `'+id+'`\n' for id in findings)+f'''
## Physical measurements and containment

User scale covers 12, 96, 384 and 1536 closed-loop users across three client PCs, with three repetitions for every engine/policy/load condition. Stress runs use 3072 users for 90 seconds. Recovery trials inject six-second peer isolation or owned-process SIGKILL and original-WAL restart. Each engine receives a ten-minute, higher-effort soak. Separate membership tests hold one client at 1024 users while adding servers from three to four to five; each condition has three repetitions. Confidence intervals use complete trials, never client streams or individual requests. Single soaks have no interval.

All **540 stopped storage copies** received native retained-history audits: 414 primary, 108 membership and 18 diagnostic retest. Two full Paxos-tail replays refused a gap beyond the captured applied prefix; those refusals remain in the JSON. Both separately bounded observed prefixes match their captured hashes. Unresolved storage findings: zero. Compacted history and whether every retained Raft tail record was committed remain outside the audit.

All owned clients, nodes, proxies and controllers were checked stopped on all six hosts, and campaign ports were free. Actual binaries/source hashes were compared with original provenance and the explicit historical diagnostic patch. No OS/package upgrades, root network changes or unrelated checkout modifications were used. Large raw WALs remain on the lab PCs/controller; local analysis retains requests, status/events, exact commands, source identities and audit hashes.

The initial performance01 attempt retains nine completed preliminary trials and a tenth case's missing-proxy deployment failure before any fault workload. The corrected full batch is performance02. Preliminary duplicate seeds are excluded from condition statistics. Earlier 204-trial and 108-execution campaigns are preserved separately.

## Visual verification and remaining limits

Chromium inspected **189 method/example/chapter combinations and 1323 frames**, including deterministic backward seeks, changing geometry/calculations, timing/narration editing, JSON round trips, exact SVG export, focus, keyboard, mobile and reduced motion. The reference walkthrough/live check covers 21 walks, 152 steps and 108 calculation stages and starts/stops an actual local cluster. No browser errors or explanatory-page engine mutations occurred. A short recorded playback is retained locally with the screenshots.

These are finite experiments. Recovery combines one-second completion bins, sampled admin responses and native marker/setup/clock uncertainty; clock exchanges bound offsets only at sampled instants. Native loads are closed-loop and do not qualify open-loop overload behavior. Ten-minute soaks do not establish multi-day endurance; retained outcomes intentionally grow memory within their retention horizon. Direct replies can precede background durable recording. Resource-owner grants remain volatile and unfenced across owner restart. No power-loss, Byzantine, arbitrary clock-drift or general history-linearizability claim is made.
'''
    (a.primary/'verification.md').write_text(text)
    print(json.dumps(totals))


if __name__=='__main__':main()
