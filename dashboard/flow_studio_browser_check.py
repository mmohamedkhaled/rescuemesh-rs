"""Check deterministic Flow Studio scenes and editable protocol examples in Chromium.

Use an existing Chromium via FLOW_BROWSER_EXECUTABLE. This read-only UI check does
not start a cluster or mutate the engine. --record saves a focused playback montage.
"""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import time as clock_time
from pathlib import Path
import xml.etree.ElementTree as ET

from playwright.sync_api import sync_playwright


CHAPTERS = ['app', 'middleware', 'transport', 'loop', 'bidding', 'log', 'planner', 'resources', 'wal']
SCENARIOS = ['normal', 'imbalance', 'failure', 'recovery', 'quorum', 'duplicate', 'conflict']


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--url', default='http://127.0.0.1:8765')
    parser.add_argument('--out', type=Path, default=Path('dashboard/test-artifacts/flow-studio'))
    parser.add_argument('--record', action='store_true')
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    errors, posts = [], []
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, executable_path=os.environ.get('FLOW_BROWSER_EXECUTABLE'))
        context = browser.new_context(viewport={'width': 1600, 'height': 1100}, accept_downloads=True)
        page = context.new_page()
        page.on('pageerror', lambda e: errors.append(str(e)))
        page.on('request', lambda r: posts.append(r.url) if r.method == 'POST' else None)
        page.goto(args.url + '/#flow', wait_until='networkidle')
        assert page.locator('#flow-studio').is_visible()
        assert page.locator('#flow-studio').get_attribute('data-component') == 'app'
        checks = 0
        for method in ['direct', 'paxos', 'raft']:
            page.select_option('#flow-method', method)
            for scenario in SCENARIOS:
                page.select_option('#flow-scenario', scenario)
                for chapter in CHAPTERS:
                    page.click(f'[data-studio-chapter={chapter}]')
                    assert page.locator('#flow-studio').get_attribute('data-component') == chapter
                    assert page.locator('[data-studio-beat]').count() == 6
                    frames = page.evaluate("""times => times.map(t => {
                        FlowStudio.seekModel(t);
                        const stage=document.querySelector('#studio-scene');
                        return {title:document.querySelector('#studio-caption-title').textContent,
                          caption:document.querySelector('#studio-caption-text').textContent,
                          finite:!stage.innerHTML.includes('NaN')&&!stage.innerHTML.includes('undefined'),
                          viewbox:document.querySelector('#studio-svg').getAttribute('viewBox').split(' ').map(Number)};
                    })""", [0, 3.2, 6.2, 9.2, 12.2, 15.2, 18])
                    for frame in frames:
                        assert frame['title'] and frame['caption'] and frame['finite']
                        assert len(frame['viewbox']) == 4 and all(x == x for x in frame['viewbox'])
                        checks += 1
                    # A backwards seek must reproduce the exact same SVG state.
                    assert page.evaluate("""() => {
                        FlowStudio.seekModel(7.25);
                        const before=document.querySelector('#studio-scene').innerHTML;
                        FlowStudio.seekModel(15.5);FlowStudio.seekModel(7.25);
                        return before===document.querySelector('#studio-scene').innerHTML;
                    }"""), (method, scenario, chapter, 'non-deterministic seek')
        page.select_option('#flow-method', 'direct')
        page.select_option('#flow-scenario', 'normal')
        page.click('[data-studio-chapter=bidding]')
        for key, value in [('queue', '0'), ('promised', '0'), ('cpu', '0'), ('rtt', '0'), ('service', '0'), ('io', '0'), ('reliability', '100')]:
            page.locator(f'[data-studio-value={key}]').fill(value)
            page.locator(f'[data-studio-value={key}]').press('Tab')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'Node 2' in page.locator('#studio-caption-formula').text_content()
        assert page.locator('#st-bid-total').text_content() == '0'
        assert page.locator('#st-bid-peerbox2').evaluate("n => getComputedStyle(n).stroke") == 'rgb(117, 223, 197)'
        page.select_option('#studio-policy', 'static')
        assert 'Node 3' in page.locator('#studio-caption-formula').text_content()
        page.select_option('#studio-policy', 'metric')
        # Timing and narration are editable without changing model calculations.
        old_time=page.evaluate('FlowStudio.state().time')
        old_duration=page.evaluate('FlowStudio.state().duration')
        expected_time=old_time*36/old_duration
        page.click('[data-studio=author]')
        page.locator('#studio-duration').fill('36')
        page.locator('#studio-duration').press('Tab')
        assert abs(page.evaluate('FlowStudio.state().time')-expected_time)<1e-6
        page.locator('[data-studio-narration=title]').fill('Our worker decision')
        page.locator('[data-studio-narration=caption]').fill('This is a saved explanation for the class demonstration.')
        assert page.locator('#studio-caption-title').text_content() == 'Our worker decision'
        assert page.locator('#st-bid-total').text_content() == '0'
        # The editable file is a round trip, including all component values and time.
        with page.expect_download() as saved:
            page.click('[data-studio=save]')
        example = args.out / 'edited-example.json'
        saved.value.save_as(str(example))
        assert json.loads(example.read_text())['values']['bidding']['queue'] == 0
        page.click('[data-studio=author]')
        page.locator('[data-studio=defaults]').click()
        page.locator('#studio-file').set_input_files(str(example))
        page.wait_for_function("() => document.querySelector('#studio-story-status').textContent.includes('Opened example')")
        assert page.locator('[data-studio-value=queue]').input_value() == '0'
        assert abs(page.evaluate('FlowStudio.state().time')-expected_time)<1e-6
        assert page.locator('#studio-caption-title').text_content() == 'Our worker decision'
        assert page.locator('#studio-duration').input_value() == '36'
        page.click('[data-studio=author]')
        page.locator('#studio-duration').fill('18')
        page.locator('#studio-duration').press('Tab')
        page.click('[data-studio=original]')
        page.click('[data-studio=author]')
        # Malformed files must not replace the scene or call the engine.
        page.locator('#studio-file').set_input_files({'name': 'bad.json', 'mimeType': 'application/json', 'buffer': b'{"format":"other"}'})
        page.wait_for_function("() => document.querySelector('#studio-story-status').textContent.includes('Could not open')")
        assert page.locator('#flow-studio').get_attribute('data-component') == 'bidding'
        with page.expect_download() as exported:
            page.click('[data-studio=export]')
        frame = args.out / 'edited-frame.svg'
        exported.value.save_as(str(frame))
        assert ET.parse(frame).getroot().tag == '{http://www.w3.org/2000/svg}svg'
        assert 'Node 2' in frame.read_text()
        # SVG scene paint remains explicit, above shared CSS defaults.
        page.click('[data-studio-chapter=app]')
        assert page.locator('#st-app-road').evaluate("n => getComputedStyle(n).strokeWidth") == '16px'
        page.click('[data-studio-chapter=planner]')
        page.evaluate('FlowStudio.seekModel(13)')
        assert page.locator('#st-plan-best').evaluate("n => getComputedStyle(n).stroke") == 'rgb(105, 221, 199)'
        assert page.locator('#st-plan-best').evaluate("n => getComputedStyle(n).strokeWidth") == '4px'
        # Packet motion and reassembly are actual geometry changes, with a typed frame.
        page.click('[data-studio-chapter=transport]')
        page.evaluate('FlowStudio.seekModel(6.5)')
        a = page.locator('#st-tcp-chunk0').get_attribute('transform')
        page.evaluate('FlowStudio.seekModel(7.1)')
        b = page.locator('#st-tcp-chunk0').get_attribute('transform')
        assert a != b
        page.evaluate('FlowStudio.seekModel(13.3)')
        assert float(page.locator('#st-tcp-decoded').get_attribute('opacity')) > .99
        assert '304 / 304' in page.locator('#st-tcp-bytes').text_content()
        page.locator('[data-studio-value=bytes]').fill('1024')
        page.locator('[data-studio-value=bytes]').press('Tab')
        page.evaluate('FlowStudio.seekModel(13.3)')
        assert '1,028 / 1,028' in page.locator('#st-tcp-bytes').text_content()
        page.locator('[data-studio-value=missingTail]').fill('12')
        page.locator('[data-studio-value=missingTail]').press('Tab')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'Waiting for tail bytes' in page.locator('#st-tcp-decoded').text_content()
        assert page.locator('#st-tcp-event').get_attribute('opacity') == '0'
        page.locator('[data-studio-value=missingTail]').fill('0')
        page.locator('[data-studio-value=missingTail]').press('Tab')
        page.locator('[data-studio-value=bytes]').fill('0')
        page.locator('[data-studio-value=bytes]').press('Tab')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'Empty payload / error' in page.locator('#st-tcp-decoded').text_content()
        assert page.locator('#st-tcp-event').get_attribute('opacity') == '0'
        # An exhausted overall deadline returns an error, with no accepted plan.
        page.click('[data-studio-chapter=middleware]')
        page.locator('[data-studio-value=elapsed]').fill('60000')
        page.locator('[data-studio-value=elapsed]').press('Tab')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'Timeout' in page.locator('#st-mw-result').text_content()
        assert 'timeout' in page.locator('#studio-caption-title').text_content()
        assert page.locator('#st-mw-complete').get_attribute('opacity') == '0'
        # Distinct quorum members and resource authority boundaries remain truthful.
        for method in ['direct', 'paxos', 'raft']:
            page.select_option('#flow-method', method)
            page.select_option('#flow-scenario', 'quorum')
            page.click('[data-studio-chapter=log]')
            page.evaluate('FlowStudio.seekModel(16)')
            assert page.locator('#st-agree-count').text_content() == '1 / 2'
            assert page.locator('#st-agree-n3').get_attribute('opacity') == '1'
            assert page.locator('#st-agree-n1').get_attribute('opacity') == '0.42'
            assert 'NO LOG PROGRESS' in page.locator('#st-agree-applied').text_content()
            assert 'Proposer / Node 3' in page.locator('#studio-scene').text_content() if method != 'raft' else True
            page.locator('#flow-studio').screenshot(path=str(args.out / f'{method}-quorum.png'))
            page.click('[data-studio-chapter=bidding]')
            page.evaluate('FlowStudio.seekModel(16)')
            assert 'Node 3' in page.locator('#studio-caption-formula').text_content()
            assert 'unreachable / excluded' in page.locator('#studio-scene').text_content()
        page.select_option('#flow-method', 'paxos')
        page.select_option('#flow-scenario', 'conflict')
        page.click('[data-studio-chapter=resources]')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'REJECT / ALLOCATE NOTHING' in page.locator('#st-res-atomic').text_content()
        page.select_option('#flow-method', 'direct')
        page.select_option('#flow-scenario', 'normal')
        page.click('[data-studio-chapter=resources]')
        page.evaluate('FlowStudio.seekModel(16)')
        assert 'volatile' in page.locator('#studio-caption-text').text_content()
        page.click('[data-studio-chapter=wal]')
        page.locator('[data-studio-value=base]').fill('300')
        page.locator('[data-studio-value=base]').press('Tab')
        page.evaluate('FlowStudio.seekModel(13)')
        assert 'frontier crossed' in page.locator('#studio-caption-formula').text_content()
        # Keyboard beat controls, focus mode, zoom and reduced motion.
        page.click('[data-studio=focus]')
        page.select_option('#studio-method', 'raft')
        page.select_option('#studio-scenario', 'failure')
        assert page.locator('#flow-method').input_value() == 'raft'
        assert page.locator('#flow-scenario').input_value() == 'failure'
        assert 'studio-focus' in page.locator('#flow-studio').get_attribute('class')
        page.keyboard.press('Escape')
        assert 'studio-focus' not in page.locator('#flow-studio').get_attribute('class')
        page.click('[data-studio=director]')
        page.click('[data-studio=in]')
        assert page.evaluate('FlowStudio.state().zoom') > 1
        page.click('[data-studio=fit]')
        assert page.locator('#studio-svg').get_attribute('viewBox') == '0 0 1000 540'
        page.locator('#st-wal-history').focus()
        page.keyboard.press('Enter')
        assert page.evaluate('FlowStudio.state().beat') == 2
        page.locator('[data-studio=play]').focus()
        page.keyboard.press('Space')
        page.wait_for_timeout(250)
        assert page.evaluate('FlowStudio.state().playing')
        page.keyboard.press('Space')
        assert not page.evaluate('FlowStudio.state().playing')
        page.emulate_media(reduced_motion='reduce')
        page.click('[data-studio-chapter=planner]')
        page.evaluate('FlowStudio.seekModel(10)')
        assert page.locator('#studio-svg').get_attribute('viewBox') == '0 0 1000 540'
        assert page.locator('#studio-scene').evaluate("n => getComputedStyle(n).animationName") == 'none'
        page.emulate_media(reduced_motion='no-preference')
        # Automatic chapter progression and leaving the page stop owned clocks.
        page.select_option('#studio-mode', 'sequence')
        page.evaluate('FlowStudio.seekModel(17.9); FlowStudio.play()')
        page.wait_for_timeout(450)
        assert page.evaluate('FlowStudio.state().component') == 'resources'
        page.locator('.nav[data-view=overview]').click()
        assert not page.evaluate('FlowStudio.state().playing')
        page.locator('.nav[data-view=flow]').click()
        if page.evaluate('FlowDirector.state().view') != 'directed':
            page.click('[data-studio=director]')
        # Screenshot the full stage and representative mechanism frames.
        for chapter, time in [('app',13), ('middleware',12.5), ('transport',10), ('loop',11), ('bidding',13), ('log',10.7), ('planner',13), ('resources',8.5), ('wal',13)]:
            page.click(f'[data-studio-chapter={chapter}]')
            page.evaluate('time => FlowStudio.seekModel(time)', time)
            page.locator('#flow-studio').screenshot(path=str(args.out / f'{chapter}.png'))
        sizes = []
        for width in [1600, 1440, 1280, 1024, 768, 390]:
            page.set_viewport_size({'width': width, 'height': 1000})
            page.click('[data-studio-chapter=transport]')
            page.evaluate('FlowStudio.seekModel(13.2)')
            assert page.evaluate('document.documentElement.scrollWidth <= window.innerWidth'), width
            assert page.locator('#studio-scrubber').is_visible()
            sizes.append(width)
            if width in [1280, 390]:
                page.locator('#flow-studio').screenshot(path=str(args.out / f'viewport-{width}.png'))
        assert not posts, posts
        assert not errors, errors
        report = dict(scenes=189, inspected_frames=checks, deterministic_seeks=189, viewports=sizes, editable_calculations=True, json_roundtrip=True, authored_timing=True, authored_narration=True, in_focus_context=True, deadline_boundary=True, svg_export=True, geometry_changes=True, quorum_membership=True, conditional_atomicity=True, owner_restart_limit_visible=True, keyboard=True, reduced_motion=True, chapter_playback=True, engine_mutations=posts, browser_errors=errors)
        (args.out / 'studio-browser-check.json').write_text(json.dumps(report, indent=2) + '\n')
        print(json.dumps(report))
        context.close()
        if args.record:
            encoder = os.environ.get('FLOW_FFMPEG_EXECUTABLE') or shutil.which('ffmpeg')
            if not encoder:
                print('Playback montage skipped: no existing ffmpeg executable.')
            else:
                # Use the existing system encoder, without installing Playwright's private ffmpeg.
                recording = browser.new_context(viewport={'width':1440,'height':1000})
                film = recording.new_page()
                recorded_sources = {}
                def source_loaded(response):
                    name = response.url.rsplit('/',1)[-1]
                    if name in ['flow-director.js','flow-studio.js','flow-lab.js','flow-studio.css']:
                        recorded_sources[name] = hashlib.sha256(response.body()).hexdigest()
                film.on('response',source_loaded)
                film.goto(args.url + '/#flow', wait_until='networkidle')
                film.click('[data-studio=focus]')
                film.click('[data-studio=present]')
                film.select_option('#studio-speed', '2')
                film.select_option('#studio-mode', 'hold')
                destination = args.out / 'flow-studio-playback.webm'
                with tempfile.TemporaryFile() as encoder_log:
                    process = subprocess.Popen([encoder,'-hide_banner','-loglevel','error','-y',
                        '-f','image2pipe','-vcodec','mjpeg','-framerate','12','-i','pipe:0',
                        '-c:v','libvpx-vp9','-deadline','realtime','-cpu-used','6','-row-mt','1','-crf','27','-b:v','0','-threads','2',
                        '-pix_fmt','yuv420p',str(destination)],stdin=subprocess.PIPE,stderr=encoder_log)
                    try:
                        for chapter, position in [('app',1),('middleware',6),('transport',4),('loop',7),('bidding',3),('log',3),('planner',5),('resources',3),('wal',1)]:
                            film.select_option('#studio-chapter-select',chapter)
                            for frame_index in range(180):
                                # Each encoded frame has an explicit model timestamp.
                                # 180 frames / 12 fps = 15 s, covering one full
                                # 30-second scene at precisely 2x timeline speed.
                                film.evaluate('t => FlowStudio.seek(t)',frame_index/12*2)
                                process.stdin.write(film.screenshot(type='jpeg',quality=94))
                    finally:
                        process.stdin.close()
                        code = process.wait(timeout=120)
                        recording.close()
                    if code:
                        encoder_log.seek(0)
                        raise RuntimeError(encoder_log.read().decode(errors='replace')[-2000:])
                print('Recorded',destination)
                (args.out/'recording.json').write_text(json.dumps(dict(frames=1620,fps=12,duration_s=135,
                    timeline_speed=2,method='Explicit timeline timestamp per encoded frame; nine full scenes',
                    browser_loaded_sha256=recorded_sources),indent=2)+'\n')
        browser.close()


if __name__ == '__main__':
    main()
