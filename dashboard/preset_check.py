"""Real-engine acceptance checks for the remaining experiment presets."""
import json
from pathlib import Path
import time
import urllib.request

BASE='http://127.0.0.1:8765'


def request(path,data=None):
    req=urllib.request.Request(BASE+path,data=json.dumps(data).encode() if data is not None else None,
        headers={'Content-Type':'application/json'} if data is not None else {})
    with urllib.request.urlopen(req,timeout=40) as response:
        return json.load(response)


checked=[]
for scenario in ['imbalance','lossy','transfer','durability','prevote','periodic','recovery']:
    duration=18 if scenario=='periodic' else 8 if scenario in ['prevote','recovery'] else 3
    data=dict(scenario=scenario,levels=[2],policies=['metric'],repeats=1,duration=duration,
        warmup=0,resources=40,effort=20,fault_ms=1000,slow_ms=30,drop=2,dup=2)
    campaign=request('/api/campaign',data)
    deadline=time.time()+100
    while time.time()<deadline:
        state=request('/api/state')
        campaign=state['campaign']
        if campaign['status']!='running': break
        time.sleep(.4)
    assert campaign['status']=='completed',campaign
    runs=[r for r in state['runs'] if r.get('campaign')==campaign['id']]
    assert all(r['status']=='completed' and r['summary']['consistent'] for r in runs),runs
    for run in runs:
        assert run['shared_config']['policy']==run['summary']['policy']
        if scenario in ['prevote','recovery']:
            assert run['summary']['fault_ms']==1000
            assert run['summary']['recovered'],run['summary']
    if scenario=='prevote': assert {r['engine_settings']['pre_vote'] for r in runs}=={True,False}
    if scenario=='durability': assert {r['engine_settings']['fsync'] for r in runs}=={True,False}
    if scenario=='lossy': assert sum(r['summary']['chaos_dropped']+r['summary']['chaos_duplicated'] for r in runs)>0
    if scenario=='periodic': assert any(r['summary']['recoveries']>0 for r in runs)
    checked.append(dict(scenario=scenario,runs=[r['id'] for r in runs]))
    print('PASS',scenario,len(runs),'real runs',flush=True)
path=Path(__file__).parent/'test-artifacts'/'preset-check-results.json'
path.write_text(json.dumps(checked,indent=2),encoding='utf-8')
