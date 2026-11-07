"""Check measured trace playback, export, accessibility and source labels in Chromium.

--exercise-local starts and stops a fresh local cluster; refuses an active one.
The physical collector is read-only. Existing Chromium/Playwright are required.
"""
import argparse
import json
import os
from pathlib import Path
import time
from playwright.sync_api import sync_playwright, expect


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url',default='http://127.0.0.1:8765')
    parser.add_argument('--out',type=Path,default=Path('dashboard/test-artifacts/lab-monitor'))
    parser.add_argument('--exercise-local',action='store_true')
    args=parser.parse_args();args.out.mkdir(parents=True,exist_ok=True)
    errors=[];report={'checks':[],'started_unix_s':time.time()}
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True,executable_path=os.environ.get('FLOW_BROWSER_EXECUTABLE'))
        context=browser.new_context(viewport={'width':1600,'height':1100},accept_downloads=True)
        def call(path,data=None):
            response=context.request.get(args.url+path) if data is None else context.request.post(args.url+path,data=data)
            assert response.ok,(path,response.text())
            return response.json()
        owned=False
        try:
            if args.exercise_local:
                assert not call('/api/state')['running'],'Refusing to replace an existing local cluster'
                call('/api/traces/config',{'sample_permille':1000});call('/api/cluster/start',{});owned=True
                reply=call('/api/request',{'kind':'incident','category':'Flooding','severity':3,'zone':100})
                report['native_request_id']=str(reply['id']['client'])+':'+str(reply['id']['seq'])
            page=context.new_page();page.on('pageerror',lambda exc:errors.append(str(exc)))
            page.goto(args.url+'/#lab');expect(page.locator('#lm-mode')).to_be_visible()
            page.screenshot(path=str(args.out/'physical.png'),full_page=True)
            page.get_by_role('button',name='Local cluster traces',exact=True).click()
            if args.exercise_local:
                expect(page.locator('#lm-request-id')).to_have_text(report['native_request_id'],timeout=10000)
                page.locator('[data-lm-stage="planner"]').click()
                expect(page.locator('#lm-event-card')).to_contain_text('planner / start')
                page.locator('.lm-event-log summary').click()
                priority=page.locator('[data-lm-event]').filter(has_text='planner.priority').first
                priority.click();expect(page.locator('.lm-calculation')).to_be_visible()
                terms=page.locator('.lm-calculation b').all_text_contents()
                assert sum(int(v.replace(',','')) for v in terms[:4])==int(terms[4].replace(',',''))
                report['checks'].append('recorded priority terms sum to the observed score')
                page.evaluate('scrollTo(0,0)')
                page.screenshot(path=str(args.out/'priority.png'),full_page=True)
                before=page.locator('#lm-event-position').inner_text()
                page.get_by_role('button',name='Play observations',exact=True).click()
                page.wait_for_timeout(1700)
                page.get_by_role('button',name='Pause observations',exact=True).click()
                assert page.locator('#lm-event-position').inner_text()!=before
                page.locator('#lm-seek').focus();page.keyboard.press('Home')
                expect(page.locator('#lm-event-position')).to_contain_text('1 /')
                page.locator('#lm-filter').fill(report['native_request_id']);expect(page.locator('.lm-request')).to_have_count(1)
                with page.expect_download() as download: page.get_by_role('button',name='Export snapshot ↓',exact=True).click()
                download.value.save_as(str(args.out/'export.json'))
                exported=json.loads((args.out/'export.json').read_text())
                assert exported['selected_request']==report['native_request_id']
                assert {'middleware','tcp','ipc','planner','agreement'} <= {v['stage'].split('.')[0] for v in exported['selected_events']}
                report['checks']+=['real native request has all five component families','play/pause, keyboard seek and exact-ID filtering','JSON export contains the selected observed events']
            page.get_by_role('button',name='Pause view',exact=True).click();expect(page.locator('#lm-mode')).to_have_text('View paused')
            page.get_by_role('button',name='Resume view',exact=True).click()
            report['checks'].append('view pause and resume')
            for width in [390,768,1600]:
                page.set_viewport_size({'width':width,'height':900});page.wait_for_timeout(150)
                assert page.evaluate('document.documentElement.scrollWidth <= innerWidth+1'),f'horizontal overflow at {width}'
                page.evaluate('scrollTo(0,0)')
                page.screenshot(path=str(args.out/f'local-{width}.png'),full_page=True)
            report['checks'].append('390, 768 and 1600 pixel layouts have no page overflow')
            page.emulate_media(reduced_motion='reduce')
            assert page.locator('.lm-stage').first.evaluate('(el)=>getComputedStyle(el).transitionDuration')=='0s'
            report['checks'].append('reduced-motion transitions disabled')
            page.locator('.nav[data-view="flow"]').click();expect(page.locator('#page-title')).to_have_text('How RescueMesh works')
            page.locator('.nav[data-view="lab"]').click();expect(page.locator('#lab-monitor')).to_be_visible()
            report['checks'].append('Flow Studio and lab routing round-trip')
            # Explicit fixture, not evidence of a physical disconnection.
            offline=call('/api/lab/state');offline.update(connection='error',error='Fixture: SSH disconnected')
            page.route('**/api/lab/state',lambda route:route.fulfill(json=offline))
            page.get_by_role('button',name='Six physical PCs',exact=True).click()
            expect(page.locator('#lm-mode')).to_have_text('Connection stale / unavailable',timeout=7000)
            assert all(v=='—' for v in page.locator('.lm-card strong').all_text_contents())
            report['checks'].append('offline fixture labels retained evidence stale and suppresses live rate cards')
            assert not errors,errors
        finally:
            if owned:call('/api/cluster/stop',{})
            report['page_errors']=errors;report['finished_unix_s']=time.time()
            (args.out/'verification.json').write_text(json.dumps(report,indent=2))
            browser.close()
    print(json.dumps(report,indent=2))


if __name__=='__main__':main()
