"""Exercise all flow walkthroughs against a running local dashboard.

Requires optional Playwright and an installed Chromium; no lab access needed.
FLOW_BROWSER_EXECUTABLE can point to an existing browser installation.
"""
import argparse
import json
import os
from pathlib import Path
import xml.etree.ElementTree as ET

from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8765')
    parser.add_argument('--out', type=Path, default=Path('dashboard/test-artifacts/flow'))
    parser.add_argument('--live', action='store_true', help='Also start and stop this dashboard’s local cluster')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True, executable_path=os.environ.get('FLOW_BROWSER_EXECUTABLE'))
        page = browser.new_page(viewport={'width': 1440, 'height': 1100})
        errors, posts = [], []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.on('request', lambda request: posts.append(request.url) if request.method == 'POST' else None)
        page.goto(args.url+'/#flow', wait_until='networkidle')
        assert page.locator('#page-title').inner_text() == 'How RescueMesh works', 'Flow permalink did not open the page'
        page.locator('.nav[data-view=flow]').click()
        assert page.locator('#page-title').inner_text() == 'How RescueMesh works'
        page.locator('.flow-reference').evaluate_all("nodes => nodes.forEach(node => node.open = true)")
        walks, total_steps = 0, 0
        for method in ['direct', 'paxos', 'raft']:
            page.select_option('#flow-method', method)
            for scenario in ['normal', 'imbalance', 'failure', 'recovery', 'quorum', 'duplicate', 'conflict']:
                page.select_option('#flow-scenario', scenario)
                steps = page.locator('[data-flow-step]').count()
                assert steps >= 3
                assert page.locator('[data-flow=previous]').is_disabled()
                for index in range(steps):
                    if index:
                        page.locator('[data-flow=next]').click()
                    assert page.locator('#flow-count').inner_text() == f'{index+1} / {steps}'
                    assert page.locator(f'[data-flow-step="{index}"]').get_attribute('aria-current') == 'step'
                    assert page.locator('#flow-active code').inner_text()
                    assert page.locator('#flow-svg').get_attribute('aria-labelledby') == 'flow-svg-title'
                assert page.locator('[data-flow=next]').is_disabled()
                total_steps += steps
                walks += 1
                if scenario == 'quorum':
                    text = page.locator('#flow-steps').inner_text()
                    assert ('Direct requests have a different boundary' in text) == (method == 'direct')
        page.select_option('#flow-method', 'direct')
        page.select_option('#flow-scenario', 'normal')
        page.locator('[data-flow-component=planner]').focus()
        page.keyboard.press('Enter')
        assert 'Planner worker pool' in page.locator('#flow-component').inner_text()
        page.locator('[data-flow-step="2"]').click()
        assert 'Enter the IPC service' in page.locator('#flow-active').inner_text()
        page.select_option('#flow-speed','4500')
        page.locator('[data-flow=play]').click()
        page.wait_for_timeout(4700)
        assert page.locator('#flow-count').inner_text().startswith('4 /')
        page.locator('[data-flow=play]').click()
        assert page.locator('[data-flow=play]').inner_text() == 'Play steps'
        with page.expect_download() as info:
            page.locator('[data-flow=export]').click()
        svg_path = args.out / 'component-flow.svg'
        info.value.save_as(str(svg_path))
        assert ET.parse(svg_path).getroot().tag == '{http://www.w3.org/2000/svg}svg'
        # Expand all nine components and inspect all 36 internal stages.
        expanded = 0
        for internal_method in ['direct','paxos','raft']:
            page.select_option('#flow-method', internal_method)
            for component in ['app','middleware','transport','loop','bidding','log','planner','resources','wal']:
                page.locator(f'[data-flow-component="{component}"]').focus()
                page.keyboard.press('Enter')
                for phase in range(4):
                    page.locator(f'[data-lab-phase="{phase}"]').click()
                    assert page.locator('.flow-calculation-panel').get_attribute('data-phase') == str(phase)
                    assert page.locator('.flow-calculation-panel').inner_text() or page.locator('.flow-route svg').count()
                    expanded += 1
                if component=='resources' and internal_method!='direct':
                    page.locator('[data-flow-value="actualVersion"]').fill('13')
                    page.locator('[data-flow-value="actualVersion"]').press('Tab')
                    assert 'Reject conflicting plan' in page.locator('.flow-calculation-panel').inner_text()
        page.select_option('#flow-method','direct')
        # Editable inputs change a real decision, not only its label.
        page.locator('[data-flow-component=bidding]').focus()
        page.keyboard.press('Enter')
        for key,value in [('queue','0'),('promised','0'),('cpu','0'),('rtt','0'),('service','0'),('io','0'),('reliability','100')]:
            page.locator(f'[data-flow-value="{key}"]').fill(value)
            page.locator(f'[data-flow-value="{key}"]').press('Tab')
        page.locator('[data-lab-phase="3"]').click()
        assert '0 / 1,000,000 → Node 2 wins' in page.locator('.flow-calculation-panel').inner_text()
        page.locator('[data-lab=collapse]').click()
        assert page.locator('#flow-lab-body').is_hidden()
        page.locator('[data-lab=collapse]').click()
        page.locator('[data-lab=replay]').click()
        page.wait_for_timeout(1600)
        assert page.locator('[data-lab-phase="1"]').get_attribute('aria-current') == 'step'
        page.locator('[data-lab=play]').click()
        page.locator('[data-lab-phase="2"]').click()
        page.wait_for_timeout(700)
        page.screenshot(path=str(args.out / 'flow-desktop.png'), full_page=True)
        page.locator('[data-flow=play]').click()
        page.locator('.nav[data-view=overview]').click()
        page.wait_for_timeout(2600)
        page.locator('.nav[data-view=flow]').click()
        page.locator('.flow-reference').evaluate_all("nodes => nodes.forEach(node => node.open = true)")
        assert page.locator('[data-flow=play]').inner_text() == 'Play steps'
        page.set_viewport_size({'width': 390, 'height': 844})
        assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth'), 'Page overflows on mobile'
        page.screenshot(path=str(args.out / 'flow-mobile.png'), full_page=True)
        page.locator('[data-flow=reset]').click()
        assert page.locator('#flow-count').inner_text().startswith('1 /')
        page.select_option('#flow-method','paxos')
        page.select_option('#flow-scenario','quorum')
        page.locator('[data-flow-component=log]').focus()
        page.keyboard.press('Enter')
        assert 'Node 3' in page.locator('.flow-quorum-viz .acked').inner_text()
        assert page.locator('.flow-quorum-viz .unreachable').count()==2
        # Keyboard operability and reduced motion remain available.
        page.emulate_media(reduced_motion='reduce')
        page.locator('[data-flow=next]').click()
        assert page.locator('[data-lab=play]').inner_text() == 'Animate inside'
        assert page.locator('.flow-map-packet').evaluate("e => getComputedStyle(e).display") == 'none'
        page.emulate_media(reduced_motion='no-preference')
        assert not posts, f'Walkthrough must not mutate the engine: {posts}'
        assert not errors, errors
        page.locator('.nav[data-view=requirements]').click()
        assert 'Engine available' in page.locator('#page').inner_text()
        assert 'Physical report' in page.locator('#page').inner_text()
        page.locator('.nav[data-view=flow]').click()
        report = dict(walkthroughs=walks, steps=total_steps, browser_errors=errors, engine_mutations=posts, keyboard=True, mobile=True, playback=True, svg_export=True, expanded_stages=expanded, editable_calculations=True, reduced_motion=True)
        if args.live:
            assert not page.request.get(args.url + '/api/state').json()['running'], 'Live QA requires a stopped dashboard cluster'
            try:
                response = page.request.post(args.url + '/api/cluster/start', data={})
                assert response.ok, response.text()
                page.select_option('#flow-method', 'raft')
                page.locator('#flow-live').get_by_text('Node 1', exact=True).wait_for(timeout=30000)
                assert 'Paxos shared log' in page.locator('#flow-live').inner_text()
                assert 'cloud resources' in page.locator('#flow-live').inner_text()
                assert 'Raft' not in page.locator('#flow-live').inner_text()
                reply = page.request.post(args.url + '/api/request', data={'kind': 'incident', 'client': 1, 'category': 'Flooding', 'zone': 7, 'severity': 2})
                assert reply.ok, reply.text()
                assert page.request.post(args.url + '/api/check', data={}).json()['consistent']
                report['live_engine'] = True
            finally:
                page.request.post(args.url + '/api/cluster/stop', data={})
        (args.out / 'browser-check.json').write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(report))
        browser.close()


if __name__ == '__main__':
    main()
