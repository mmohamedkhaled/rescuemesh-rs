"""Review-specific checks for readable, causal, authored animation scenes."""
import argparse
import json
import os
from pathlib import Path
from playwright.sync_api import sync_playwright

CHAPTERS=['app','middleware','transport','loop','bidding','log','planner','resources','wal']


def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--out',type=Path,required=True)
    args=parser.parse_args();args.out.mkdir(parents=True,exist_ok=True)
    errors=[];posts=[];frames=[];bounds=[];timings=[]
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True,executable_path=os.environ.get('FLOW_BROWSER_EXECUTABLE'))
        page=browser.new_page(viewport={'width':1440,'height':1000},accept_downloads=True)
        page.on('pageerror',lambda e:errors.append(str(e)))
        page.on('request',lambda r:posts.append(r.url) if r.method=='POST' else None)
        page.goto('http://127.0.0.1:8765/#flow',wait_until='networkidle')
        # Exact fragment boundaries, rather than an unrelated eased counter.
        assert page.evaluate('FlowDirector.receivedBytes({bytes:300,chunk:64,missingTail:0},8.44)')==64
        assert page.evaluate('FlowDirector.receivedBytes({bytes:300,chunk:64,missingTail:0},9)')==128
        assert page.evaluate('FlowDirector.receivedBytes({bytes:300,chunk:64,missingTail:0},18)')==304
        assert page.evaluate('FlowDirector.receivedBytes({bytes:300,chunk:64,missingTail:10},18)')==294
        for chapter in CHAPTERS:
            page.evaluate('c=>FlowStudio.select(c)',chapter)
            for phase in range(6):
                t=phase*3+1.4
                page.evaluate('t=>FlowStudio.seekModel(t)',t)
                before=page.locator('#studio-detail').inner_html()
                page.evaluate('FlowStudio.seekModel(17.9)');page.evaluate('t=>FlowStudio.seekModel(t)',t)
                assert before==page.locator('#studio-detail').inner_html(),(chapter,phase,'nondeterministic close-up')
                label=page.locator('.director-illustration svg').get_attribute('aria-label')
                assert page.locator('.director-illustration svg').evaluate("n=>getComputedStyle(n).overflow")=='hidden'
                value=page.locator('#director-value').text_content()
                assert value in label,(chapter,phase,'text alternative stale')
                frames.append(dict(chapter=chapter,phase=phase+1,model_time=t,value=value,label=label))
                if phase in [1,3,5]:page.locator('#flow-studio').screenshot(path=str(args.out/f'{chapter}-beat{phase+1}.png'))
        # The two renderers show the same live arithmetic.
        page.evaluate("FlowStudio.select('app');FlowStudio.seekModel(8)")
        assert page.locator('#st-app-count').text_content()==page.locator('[data-d=total]').text_content()
        page.evaluate("FlowStudio.select('bidding');FlowStudio.seekModel(7)")
        assert page.locator('#st-bid-total').text_content()==page.locator('[data-d=total]').text_content()
        # Edited scenario inputs remain authoritative in both renderers.
        page.select_option('#studio-scenario','quorum');page.evaluate("FlowStudio.select('log')")
        for key in ['reachable','durable']:
            page.locator(f'[data-studio-value={key}]').fill('3');page.locator(f'[data-studio-value={key}]').press('Tab')
        page.evaluate('FlowStudio.seekModel(13)')
        assert page.locator('[data-d=count]').text_content()=='3 / 2'
        assert page.locator('#st-agree-count').text_content()=='3 / 2'
        page.select_option('#studio-scenario','normal');page.select_option('#studio-scenario','quorum');page.evaluate("FlowStudio.select('log');FlowStudio.seekModel(17)")
        assert 'No ordered progress' in page.locator('.director-illustration').text_content()
        assert page.locator('[data-d=apply]').count()==0
        page.select_option('#studio-scenario','normal');page.evaluate("FlowStudio.select('middleware')")
        page.locator('[data-studio-value=elapsed]').fill('60000');page.locator('[data-studio-value=elapsed]').press('Tab');page.evaluate('FlowStudio.seekModel(17)')
        assert page.locator('[data-d=done]').text_content()=='0'
        assert 'Deadline exhausted' in page.locator('#director-value').text_content()
        # Input / timeline authoring is replayable, including custom narration.
        page.evaluate("FlowStudio.select('bidding')")
        page.locator('[data-studio-value=requestSeq]').fill('81');page.locator('[data-studio-value=requestSeq]').press('Tab')
        page.locator('[data-studio=author]').click();page.locator('#studio-beat-weight').fill('6');page.locator('#studio-beat-weight').press('Tab')
        page.locator('[data-studio-narration=title]').fill('Our causal worker decision')
        assert page.locator('#studio-detail h3').text_content()=='Our causal worker decision'
        with page.expect_download() as saved:page.click('[data-studio=save]')
        saved.value.save_as(str(args.out/'authored-story.json'))
        story=json.loads((args.out/'authored-story.json').read_text());assert story['pacing']['bidding'][0]==6
        page.locator('#studio-file').set_input_files(str(args.out/'authored-story.json'))
        page.wait_for_function("document.querySelector('#studio-story-status').textContent.includes('Opened example')")
        assert page.locator('#studio-detail h3').text_content()=='Our causal worker decision'
        page.evaluate("FlowStudio.select('middleware')")
        assert '42:81' in page.locator('.director-request').text_content()
        assert '42 : 81' in page.locator('#st-mw-identity').text_content()
        with page.expect_download() as exported:page.click('[data-studio=export]')
        exported.value.save_as(str(args.out/'directed-frame.svg'))
        svg=(args.out/'directed-frame.svg').read_text();assert '42:81' in svg and 'RESCUEMESH' in svg
        # Cinema has its own accessible chapter picker; editing remains available
        # on exit. No hidden controls should appear to act on the visible scene.
        page.click('[data-studio=present]');page.click('[data-studio=focus]')
        page.select_option('#studio-chapter-select','planner')
        assert page.evaluate('FlowStudio.state().component')=='planner'
        assert not page.locator('[data-studio=in]').is_visible()
        page.locator('#flow-studio').screenshot(path=str(args.out/'cinema.png'))
        # All information panels must fit within the visible stage on phone,
        # tablet and desktop. This catches visual overflow beyond document width.
        for width in [1440,1280,1024,768,390]:
            page.set_viewport_size({'width':width,'height':1000})
            for chapter in CHAPTERS:
                page.select_option('#studio-chapter-select',chapter)
                for phase in [0,2,4,5]:
                    page.evaluate('t=>FlowStudio.seekModel(t)',phase*3+1.4)
                    geometry=page.evaluate("""()=>{const outer=document.querySelector('.studio-canvas-wrap').getBoundingClientRect(),a=document.querySelector('.director-heading').getBoundingClientRect(),b=document.querySelector('.director-illustration').getBoundingClientRect(),c=document.querySelector('.director-readout').getBoundingClientRect();return {bottom:c.bottom-outer.bottom,right:c.right-outer.right,overlap:a.bottom>b.top+1,captionOverlap:Math.min(b.right,c.right)>Math.max(b.left,c.left)+2&&Math.min(b.bottom,c.bottom)>Math.max(b.top,c.top)+2,overflow:document.documentElement.scrollWidth>window.innerWidth}}""")
                    assert geometry['bottom']<=-20 and geometry['right']<=0 and not geometry['overlap'] and not geometry['captionOverlap'] and not geometry['overflow'],(width,chapter,phase,geometry)
                    bounds.append(dict(width=width,chapter=chapter,phase=phase+1,**geometry))
            if width in [1440,390]:page.locator('#flow-studio').screenshot(path=str(args.out/f'cinema-{width}.png'))
        # Measure real requestAnimationFrame pacing with no screenshot work in
        # the measurement window. Capture/encoder speed is a separate concern.
        page.set_viewport_size({'width':1440,'height':1000})
        for chapter in CHAPTERS:
            page.select_option('#studio-chapter-select',chapter)
            timing=page.evaluate("""async()=>{FlowStudio.seekModel(8.7);const before=FlowStudio.state().beat;FlowStudio.play();const frames=[],tasks=[];const observer=new PerformanceObserver(list=>tasks.push(...list.getEntries().map(x=>x.duration)));observer.observe({type:'longtask',buffered:false});await new Promise(resolve=>{let last=performance.now(),start=last;function tick(now){if(now-start>250)frames.push(now-last);last=now;if(now-start<1800)requestAnimationFrame(tick);else resolve();}requestAnimationFrame(tick);});FlowStudio.stop();observer.disconnect();frames.sort((a,b)=>a-b);return {frames:frames.length,median_ms:frames[Math.floor(frames.length/2)],p95_ms:frames[Math.floor(frames.length*.95)],long_tasks:tasks,crossed_beat:FlowStudio.state().beat>before};}""")
            assert timing['median_ms']<25 and timing['p95_ms']<40 and timing['crossed_beat'] and not timing['long_tasks'],(chapter,timing)
            timings.append(dict(chapter=chapter,**timing))
        page.emulate_media(reduced_motion='reduce');page.evaluate("FlowStudio.select('wal');FlowStudio.seekModel(10)")
        assert page.locator('#studio-detail').evaluate('n=>n.getAnimations().length')==0
        page.locator('[data-studio=play]').focus();page.keyboard.press('ArrowRight')
        assert page.evaluate('FlowStudio.state().beat')==4
        page.keyboard.press('Escape');assert 'studio-focus' not in page.locator('#flow-studio').get_attribute('class')
        page.locator('.nav[data-view=overview]').click();assert not page.evaluate('FlowStudio.state().playing')
        assert not posts and not errors,(posts,errors)
        report=dict(closeup_frames=frames,deterministic_closeups=54,layout_checks=bounds,runtime_timings=timings,
                    fragment_causality=True,synchronized_arithmetic=True,edited_quorum=True,deadline=True,
                    authored_pacing=True,authored_headline=True,shared_request_id=True,directed_export=True,
                    cinema_navigation=True,keyboard=True,reduced_motion=True,browser_errors=errors,engine_mutations=posts)
        (args.out/'review-check.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps(dict(deterministic_closeups=54,layout_checks=len(bounds),runtime_timings=timings,browser_errors=errors,engine_mutations=posts)))
        browser.close()


if __name__=='__main__':main()
