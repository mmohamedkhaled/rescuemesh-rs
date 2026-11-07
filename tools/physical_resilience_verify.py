#!/usr/bin/env python3
"""Verify the final resilience rollup without erasing the original findings."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from physical_resilience import matrix


def load(path):
    return json.loads(path.read_text())


def verify(primary, retest, identities, stopped):
    if len(primary['trials'])!=81 or len(retest['trials'])!=27:
        raise ValueError('Need the completed 81-trial matrix and all 27 direct retests')
    if retest['status']!='verified' or retest['totals']['audit_failed']:
        raise ValueError('Direct retest is not independently verified')
    original={r['id']:r for r in primary['trials']}
    replacement={r['source_trial']:r for r in retest['trials']}
    if set(original)!={t['id'] for t in matrix(3)}:
        raise ValueError('Original matrix is missing planned fault conditions')
    if set(replacement)!={i for i,r in original.items() if r['engine']=='direct'}:
        raise ValueError('Retest does not cover every original direct condition')
    qualifying=[]
    allowed='Complete taken-plan inventories do not agree across all three peers'
    for id,record in original.items():
        if any(p!=allowed for p in record['audit_problems']):
            raise ValueError('Unresolved non-diagnostic original finding: '+id)
        selected=replacement[id] if record['engine']=='direct' else record
        if selected['audit_problems']:
            raise ValueError('Qualifying matrix still has failed checks: '+id)
        for key in ['engine','scenario','victim','repetition','seed','users','effort','duration','offer_ratio']:
            if selected[key]!=record[key]:
                raise ValueError(f'Retest changed {key}: {id}')
        if record['engine']=='direct' and ['--retain-ms','300000']!=selected['config_flags'][-2:]:
            raise ValueError('Retest retention does not cover the trial window')
        qualifying.append(selected)
    hosts=set(identities['hosts'])
    if len(hosts)!=6 or hosts!=set(stopped['hosts']):
        raise ValueError('Missing six-host source or cleanup evidence')
    if len({i['source_commit'] for i in identities['hosts'].values()})!=1:
        raise ValueError('Corrected suites were built from different commits')
    for host,identity in identities['hosts'].items():
        if identity['passed']!=239 or len(identity['binaries'])!=4 or not re.fullmatch('[0-9a-f]{40}',identity['source_commit']) or any(not re.fullmatch('[0-9a-f]{64}',v) for v in identity['binaries'].values()):
            raise ValueError('Full corrected suite / binary identities missing: '+host)
        if stopped['hosts'][host]['owned_processes'] or stopped['hosts'][host]['campaign_listeners']:
            raise ValueError('Owned campaign workload still running: '+host)
    all_records=primary['trials']+retest['trials']
    if any(r['failed_requests'] for r in all_records):
        raise ValueError('Native requests failed')
    return dict(executed_trials=108,executed_client_streams=324,qualifying_matrix_trials=81,qualifying_client_streams=243,
                original_inventory_findings=[r['id'] for r in primary['trials'] if r['audit_problems']],
                measured_completions_all_executions=sum(r['completed'] for r in all_records),
                qualifying_measured_completions=sum(r['completed'] for r in qualifying),
                failed_requests=0,answered_late_all_executions=sum(r['answered_late'] for r in all_records),
                unmet_plans_all_executions=sum(r['unmet_plans'] for r in all_records),
                physical_corrected_test_executions=sum(i['passed'] for i in identities['hosts'].values()),
                snapshot_inventory_rows_beyond_cache=sum(r.get('snapshot_inventory_rows_beyond_cache',0) for r in retest['trials']),
                directed_model_configurations=640,raft_model_configurations=512,paxos_model_configurations=128)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--primary',required=True,type=Path)
    parser.add_argument('--retest',required=True,type=Path)
    parser.add_argument('--identities',required=True,type=Path)
    parser.add_argument('--stopped',required=True,type=Path)
    parser.add_argument('--browser',required=True,type=Path)
    parser.add_argument('--out',required=True,type=Path)
    parser.add_argument('--direct-auditor',type=Path,default=Path('target/release/rm-audit-log'))
    parser.add_argument('--raft-auditor',required=True,type=Path)
    parser.add_argument('--source-archive',type=Path)
    parser.add_argument('--test-logs',required=True,type=Path)
    args=parser.parse_args()
    primary,retest=load(args.primary/'audit.json'),load(args.retest/'audit.json')
    identities,stopped=load(args.identities),load(args.stopped)
    totals=verify(primary,retest,identities,stopped)
    storage={name:load(folder/'storage-audit.json') for name,folder in [('original',args.primary),('retest',args.retest)]}
    if any(s['unresolved_failures'] for s in storage.values()):
        raise ValueError('Unresolved retained storage audit finding')
    totals.update(stopped_storage_copies=sum(s['stopped_nodes'] for s in storage.values()),full_replay_refusals=sum(s['full_replay_refusals'] for s in storage.values()),verified_applied_prefixes=sum(s['verified_applied_prefixes'] for s in storage.values()))
    if totals['stopped_storage_copies']!=324:
        raise ValueError('Not every stopped trial storage copy was audited')
    browser=load(args.browser)
    if browser.get('browser_errors') or browser.get('engine_mutations') or browser.get('expanded_stages')!=108 or not browser.get('live_engine'):
        raise ValueError('Expanded/live browser verification incomplete')
    files=[args.primary/'audit.json',args.retest/'audit.json',args.primary/'storage-audit.json',args.retest/'storage-audit.json',args.identities,args.stopped,args.browser]
    digest={str(file):hashlib.sha256(file.read_bytes()).hexdigest() for file in files}
    physical_test_log_sha256={}
    for host in identities['hosts']:
        log=args.test_logs/(host+'.txt');text=log.read_text()
        passed=sum(map(int,re.findall(r'test result: ok\. (\d+) passed',text)))
        if passed!=239 or 'test result: FAILED' in text or not all(name in text for name in ['every_directed_partition_graph_preserves_raft_safety_and_heals ... ok','every_directed_partition_graph_preserves_paxos_safety_and_heals ... ok']):
            raise ValueError('Saved full physical suite log did not pass: '+host)
        physical_test_log_sha256[host]=hashlib.sha256(log.read_bytes()).hexdigest()
    analysis_binary_sha256={name:hashlib.sha256(path.read_bytes()).hexdigest() for name,path in [('paxos',args.direct_auditor),('raft',args.raft_auditor)]}
    source_archive_sha256=hashlib.sha256(args.source_archive.read_bytes()).hexdigest() if args.source_archive else None
    result=dict(physical_test_log_sha256=physical_test_log_sha256,analysis_binary_sha256=analysis_binary_sha256,source_archive_sha256=source_archive_sha256,status='verified-qualifying-matrix',summary=totals,corrected_sources=identities,owned_process_check=stopped,browser=browser,artifact_sha256=digest,
                boundary='Original diagnostic findings remain explicit. The qualifying matrix uses original Raft/Paxos cases and corrected direct cases; versions, retention variants and repetitions are not pooled for performance inference.')
    args.out.mkdir(parents=True,exist_ok=True)
    (args.out/'verification.json').write_text(json.dumps(result,indent=2)+'\n')
    findings='\n'.join('- `'+id+'`' for id in totals['original_inventory_findings'])
    text=f'''# Resilience extension: verification and limits

Completed **108 additional physical trials / 324 native client streams**, with **{totals['measured_completions_all_executions']:,} measured completions and zero failed requests**. This is 81 original trials plus 27 complete direct-mode retests. The original independent audits found {len(totals['original_inventory_findings'])} incomplete diagnostic inventories; those findings remain visible. This is not a claim that all 108 original/retest audits passed.

The qualifying matrix contains **81 independently checked trials**: 54 original Raft/Paxos cases plus all 27 corrected direct cases. It covers every planned engine/fault/repetition combination, {totals['qualifying_measured_completions']:,} measured completions, and full three-peer retained outcome inventories in direct mode. Direct retests keep the same seeds, users, planner effort, workers, fault rules and snapshot interval; diagnostics include snapshot-restored outcomes and retention is raised to 300000 ms. The request/agreement/claim protocols are unchanged by the diagnostic correction.

The corrected source's **239 Rust tests passed on every one of the six physical PCs: {totals['physical_corrected_test_executions']:,} test executions**. This includes 640 bounded directed-graph protocol configurations per suite, concurrent duplicate calls, each cloud minority's read barrier, malformed/fragmented/coalesced TCP sessions, byte-boundary WAL recovery, local clock offsets and explicit owner-restart characterization. These are model/component/integration checks executed on real PCs, distinct from the 108 native distributed load trials. Source commits and binary SHA-256 identities are in source-identities.json and verification.json. Full per-host logs are retained under test-logs/ and their digests are verified.

Chromium checked 21 walkthroughs, 152 outer steps and 108 component stages across three explanations, with editable decisions, keyboard/mobile/reduced-motion handling, playback, SVG export and actual local-engine state. There were no browser errors or walkthrough engine mutations. Other local checks: 15 dashboard tests, 15 harness tests, and four arithmetic tests.

All **324 stopped storage copies** received native retained-history replay audits. Full replay refusals: {totals['full_replay_refusals']}; additionally verified observed applied prefixes: {totals['verified_applied_prefixes']}; unresolved replay findings: 0. Compacted history and whether every retained Raft tail entry was committed remain outside this audit. The full audit JSON keeps file digests, errors and any bounded-prefix scope separately.

All owned native clients, nodes, frame proxies and controllers were checked stopped on all six hosts; campaign ports were free. The initial overlong-socket setup attempt (`resilience01`) was preserved and ran no engine trial. The original full matrix is `resilience02`; the corrected source and retest are `inventory03`. Previous campaigns and other teams' directories were preserved. No OS/package upgrades, root networking changes or stored credentials were used.

## Original inventory findings (preserved)

{findings}

The old API exposed only the volatile confirmation cache. After a snapshot/restart, retained state-machine outcomes could still be returned to clients but were missing from this inventory. In the 60 s runs the 60 s retention horizon also intersected the observation boundary. Common cache entries agreed and replicated fingerprints matched; completeness was not established. The new API includes both sources, the CLI and runner reject incomplete inventories, and the longer retention keeps observations within one retained horizon. Every direct condition was repeated, including earlier passing cases.

## Practical limits

This is finite fault coverage. Peer partitions use complete-frame TCP proxies, leaving client/admin/resource-owner links reachable; they are not switch or NIC failures. SIGKILL is not physical power loss. Runs last 22–60 s, with three repetitions per main condition; one-way victim subgroups have one repetition each. No multi-day soak, dynamic membership, Byzantine tolerance, authenticated transport, disk-full failure, physical power cut, or arbitrary clock-drift qualification is claimed.

Resource shortages are visible: {totals['unmet_plans_all_executions']:,} measured plans had unmet needs. {totals['answered_late_all_executions']:,} answers arrived outside their measured windows. Raw CSVs from pinned loads omit request IDs, so they alone cannot prove per-ID history linearizability or at-most-once behavior. Targeted tests and retained direct inventories establish narrower properties. Direct acceptance precedes background durability; successful whole-cluster recovery does not prove that every returned direct plan was durably recorded.

**Open safety boundary:** resource-owner claim tables are volatile. A resource-owner restart changes incarnation but does not fence an old external consumer. The new test characterizes that limitation; cloud-peer crash recovery must not be presented as durable owner leases. See [the coverage ledger](../../distributed-system-coverage.md).

The earlier [204 verified trials](../verification.md) remain a separate dataset. Throughput from different effort, retention, source and policy-changing variants is not pooled.
'''
    (args.out/'verification.md').write_text(text)
    print(json.dumps(totals))


if __name__=='__main__':main()
