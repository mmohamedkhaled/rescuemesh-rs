"""Exercise the real local Rust dashboard through Chromium; leaves actual small-run results."""
import json
import time
import zipfile
from pathlib import Path
from playwright.sync_api import sync_playwright

ART=Path(__file__).resolve().parent/'test-artifacts'
ART.mkdir(exist_ok=True)


with sync_playwright() as p:
    browser=p.chromium.launch(headless=True)
    page=browser.new_page(viewport={'width':1440,'height':1050},device_scale_factor=1)
    errors=[]
    page.on('pageerror',lambda e:errors.append(str(e)))
    page.request.post('http://127.0.0.1:8765/api/cluster/stop',data={})
    page.goto('http://127.0.0.1:8765',wait_until='networkidle')
    page.screenshot(path=str(ART/'overview-stopped.png'),full_page=True)
    page.locator('#start-button').click()
    page.locator('#connection-text').get_by_text('Local engine connected',exact=True).wait_for(timeout=30000)
    page.locator('#node-cards .badge.orange').wait_for(timeout=15000)
    page.locator('.nav[data-view=clients]').click()
    page.locator('#resource-form [name=quantity]').fill('2')
    page.locator('#resource-form button[type=submit]').click()
    page.locator('#toast').get_by_text('Resource offer committed.',exact=True).wait_for(timeout=20000)
    page.locator('#incident-form button[type=submit]').click()
    page.locator('#replies').get_by_text('Incident response',exact=True).first.wait_for(timeout=20000)
    before=page.request.get('http://127.0.0.1:8765/api/state').json()['replies'][-1]
    assert before['result']['Plan']['plan']['items'],before
    page.locator('#replies [data-action=retry]').first.click()
    page.wait_for_timeout(1700)
    after=page.request.get('http://127.0.0.1:8765/api/state').json()['replies'][-1]
    assert before['id']==after['id'] and before['result']==after['result']
    page.locator('#replies details').first.locator('summary').click()
    page.screenshot(path=str(ART/'interactive-client.png'),full_page=True)
    form=page.locator('#cohort-form')
    group_name=f'Browser QA {int(time.time())}'
    form.locator('[name=name]').fill(group_name)
    for key,value in {'users':'2','duration':'12','resources':'40','warmup':'0','think_ms':'10'}.items():
        form.locator(f'[name={key}]').fill(value)
    form.locator('button[type=submit]').click()
    card=page.locator('.cohort-card').filter(has_text=group_name)
    card.locator('[data-action=edit-cohort]').wait_for(timeout=15000)
    card.locator('[data-action=edit-cohort]').click()
    form.locator('[name=users]').fill('3')
    form.locator('[name=duration]').fill('4')
    form.locator('button[type=submit]').click()
    page.wait_for_timeout(9000)
    snapshot=page.request.get('http://127.0.0.1:8765/api/state').json()
    assert any(r['status']=='cancelled' for r in snapshot['runs'])
    assert any(r['status']=='completed' and r['settings']['users']==3 for r in snapshot['runs']),snapshot['runs']
    assert len([c for c in snapshot['cohorts'] if c['name']==group_name])==1, 'Editing must preserve group identity'
    page.locator('.nav[data-view=overview]').click()
    page.locator('[data-action=silence][data-node="1"]').click()
    page.locator('#control-form [name=ms]').fill('4000')
    page.locator('#control-form button[type=submit]').click()
    page.locator('#node-cards .badge.red').wait_for(timeout=10000)
    page.screenshot(path=str(ART/'failure-live.png'),full_page=True)
    page.wait_for_timeout(6500)
    page.locator('#check-button').click()
    page.locator('#toast').filter(has_text='Consistent state across 3/3').wait_for(timeout=20000)
    page.locator('.nav[data-view=experiments]').click()
    form=page.locator('#experiment-form')
    for key,value in {'levels':'2','repeats':'2','duration':'3','warmup':'0','resources':'40','effort':'20'}.items():
        form.locator(f'[name={key}]').fill(value)
    form.locator('[name=policies][value=static]').uncheck()
    form.locator('button[type=submit]').click()
    deadline=time.time()+100
    while time.time()<deadline:
        snapshot=page.request.get('http://127.0.0.1:8765/api/state').json()
        campaign=snapshot.get('campaign')
        if campaign and campaign['status']!='running': break
        page.wait_for_timeout(1000)
    assert campaign and campaign['status']=='completed',campaign
    assert campaign['done']==4,campaign
    for run in snapshot['runs']:
        if run.get('campaign')==campaign['id']:
            assert run['shared_config']['policy']==run['summary']['policy']
            assert run['monitoring']['dashboard_sample_ms']==1000
    page.screenshot(path=str(ART/'experiment-completed.png'),full_page=True)
    page.locator('.nav[data-view=results]').click()
    page.locator('#run-detail .result-stats').wait_for(timeout=20000)
    total=page.locator('#run-detail .mini-bar span').evaluate_all('(els)=>els.reduce((n,e)=>n+parseFloat(e.style.width),0)')
    assert 99<total<101, f'Worker shares must sum to 100%, got {total}'
    page.evaluate('window.scrollTo(0,0)')
    page.screenshot(path=str(ART/'results-desktop.png'),full_page=True)
    assert page.locator('#comparison-throughput svg').count()==1
    assert page.locator('#latency-histogram svg').count()==1
    with page.expect_download() as info:
        page.locator('[data-action=svg][data-id=comparison-throughput]').click()
    info.value.save_as(str(ART/'throughput.svg'))
    with page.expect_download() as info:
        page.locator('#run-detail a[href$="/export"]').first.click()
    info.value.save_as(str(ART/'result-export.zip'))
    with zipfile.ZipFile(ART/'result-export.zip') as archive:
        assert {'requests.csv','summary.json','manifest.json','node1-events.jsonl','node2-events.jsonl','node3-events.jsonl'}<=set(archive.namelist())
    negative=page.request.post('http://127.0.0.1:8765/api/cohort',data={'users':-4})
    assert negative.status==400
    cross=page.request.post('http://127.0.0.1:8765/api/cluster/stop',data={},headers={'Origin':'http://example.com'})
    assert cross.status==403
    page.set_viewport_size({'width':390,'height':844})
    page.locator('.nav[data-view=clients]').click()
    page.wait_for_timeout(1200)
    page.screenshot(path=str(ART/'clients-mobile.png'),full_page=True)
    assert page.evaluate('document.documentElement.scrollWidth <= innerWidth'), 'Mobile page overflows'
    assert page.evaluate('new Set([...document.querySelectorAll("[id]")].map(e=>e.id)).size===document.querySelectorAll("[id]").length'), 'Form IDs must be unique'
    page.locator('.nav[data-view=overview]').click()
    page.wait_for_timeout(1500)
    page.screenshot(path=str(ART/'overview-mobile.png'),full_page=True)
    assert not errors,errors
    (ART/'check-results.json').write_text(json.dumps({'browser_errors':errors,'campaign':campaign,'passed':True},indent=2),encoding='utf-8')
    print('PASS: real cluster, incident, idempotent retry, changed client load, silence/recovery, 4-run campaign, charts, exports, validation and mobile layout',flush=True)
    browser.close()
