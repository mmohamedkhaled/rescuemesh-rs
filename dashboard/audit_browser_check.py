"""Check completed evaluation UI/exports and print its report with Chromium.

Run after campaigns and protocol checks. No cluster or workload is started by this script.
Requires the optional Playwright package and Chromium installation.
"""
import argparse
import csv
import json
from pathlib import Path

from playwright.sync_api import sync_playwright


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base', default='http://127.0.0.1:8765')
    parser.add_argument('--out', type=Path, default=Path(__file__).resolve().parent/'test-artifacts/audit')
    parser.add_argument('--interim', action='store_true', help='Check a partial report before retention figures exist')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    report = Path(__file__).resolve().parent.parent/'docs/dashboard-audit-2026-10-20'
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(headless=True)
        page = browser.new_page(viewport={'width':1440,'height':1050})
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        snapshot = page.request.get(args.base+'/api/state').json()
        assert (snapshot.get('campaign') or {}).get('status') != 'running', 'A campaign is active'
        assert not any(r['status']=='running' for r in snapshot['runs']), 'A workload is active'
        page.goto(args.base, wait_until='networkidle')
        page.locator('.nav[data-view=experiments]').click()
        assert page.locator('#experiment-form [name=seed]').count()==1
        assert 'timed' in page.locator('#experiment-form').inner_text()
        negative = page.request.post(args.base+'/api/campaign', data=dict(
            scenario='imbalance', levels=[8], policies=['metric'], repeats=1,
            duration=10, requests=50, seed=1234))
        assert negative.status==400, negative.text()
        page.locator('.nav[data-view=results]').click()
        page.locator('#comparison-throughput svg').wait_for()
        assert page.locator('a[href="/audit/"]').count()==1
        colors = page.evaluate('''() => {
            const variants=state.runs.filter(r=>r.status==='completed'&&r.scenario==='durability');
            if(!variants.length)throw Error('No actual durability variants to inspect');
            const campaign=variants[0].campaign;
            ui.selected=new Set(variants.filter(r=>r.campaign===campaign).map(r=>r.id));
            const a=compareGroups('throughput').map(g=>({name:g.name,color:g.color,n:g.points.reduce((n,p)=>n+p.n,0)}));
            state.runs.reverse();
            const b=compareGroups('throughput').map(g=>({name:g.name,color:g.color,n:g.points.reduce((n,p)=>n+p.n,0)}));
            state.runs.reverse();ui.lastRuns='';updateResults();
            return {a,b};
        }''')
        assert colors['a']==colors['b'], colors
        assert len(colors['a'])==2 and len({g['color'] for g in colors['a']})==2, colors
        assert all(g['n']==30 for g in colors['a']), colors
        with page.expect_download() as download:
            page.locator('[data-action=export-comparison]').click()
        download.value.save_as(str(args.out/'variant-summary.csv'))
        rows=list(csv.DictReader((args.out/'variant-summary.csv').open(encoding='utf-8')))
        assert len(rows)==60 and {r['fsync'] for r in rows}=={'true','false'}, rows[:2]
        assert all(r['pre_vote']=='true' and r['planner_effort']=='30' for r in rows)
        with page.expect_download() as download:
            page.locator('[data-action=svg][data-id=comparison-throughput]').click()
        download.value.save_as(str(args.out/'variant-throughput.svg'))
        page.locator('#result-search').fill('coordinator-silence-20s-never-a-run-name')
        page.wait_for_timeout(300)
        assert page.locator('#results-table tr').count()==0
        page.locator('#result-search').fill('durability')
        page.wait_for_timeout(300)
        assert page.locator('#results-table tr').count()>=60
        page.screenshot(path=str(args.out/'variant-results-desktop.png'),full_page=True)
        page.set_viewport_size({'width':390,'height':844})
        page.wait_for_timeout(300)
        assert page.evaluate('document.documentElement.scrollWidth<=innerWidth'), 'Results page overflows'
        page.screenshot(path=str(args.out/'variant-results-mobile.png'),full_page=True)
        assets=['','report.md','runs.csv','recovery-order.csv','figures.pdf',
                     'balanced-load.svg','slow-worker.svg','failure-recovery.svg','variants.svg',
                     'latency-cdf.svg']
        if not args.interim:assets+=['retention.svg','memory.svg']
        for name in assets:
            response=page.request.get(args.base+'/audit/'+name)
            assert response.status==200, (name,response.status)
        denied=page.request.get(args.base+'/audit/%2e%2e%2fknown-issues.md')
        assert denied.status==404
        page.goto(args.base+'/audit/',wait_until='networkidle')
        assert page.locator('h1').inner_text().startswith('RescueMesh dashboard evaluation')
        assert page.evaluate('document.documentElement.scrollWidth<=innerWidth'), 'Report page overflows'
        assert page.locator('img').count()>=(5 if args.interim else 7)
        assert page.locator('img').evaluate_all('(els)=>els.every(e=>e.complete&&e.naturalWidth>0)')
        page.screenshot(path=str(args.out/'report-mobile.png'),full_page=True)
        page.set_viewport_size({'width':1440,'height':1050})
        page.screenshot(path=str(args.out/'report-desktop.png'),full_page=True)
        page.pdf(path=str(report/'report.pdf'),format='A3',landscape=True,print_background=True,
                 margin={'top':'12mm','bottom':'12mm','left':'12mm','right':'12mm'},
                 display_header_footer=True,header_template='<span></span>',
                 footer_template='<div style="width:100%;text-align:center;font-size:8px;color:#586673">RescueMesh local evaluation - <span class="pageNumber"></span> / <span class="totalPages"></span></div>')
        assert page.request.get(args.base+'/audit/report.pdf').status==200
        assert not errors, errors
        (args.out/'checks.json').write_text(json.dumps(dict(passed=True,interim=args.interim,colors=colors,browser_errors=errors),indent=2),encoding='utf-8')
        browser.close()
    print('PASS: actual variants, stable distinct colors, CSV/SVG exports, filtering, report assets, mobile layout and report PDF')


if __name__=='__main__':main()
