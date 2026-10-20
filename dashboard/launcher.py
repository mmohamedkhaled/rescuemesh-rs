"""Start/reuse the local dashboard and open it in the default browser."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.request
import webbrowser

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent


def health(url):
    try:
        with urllib.request.urlopen(url+'/api/health',timeout=1) as response:
            data=json.load(response)
            if data.get('app')!='rescuemesh-dashboard':
                raise SystemExit('Another application is using this port; choose --port 8766.')
            return data
    except (urllib.error.URLError,TimeoutError,OSError):
        return None


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--port',type=int,default=8765)
    parser.add_argument('--no-browser',action='store_true')
    parser.add_argument('--stop',action='store_true')
    args=parser.parse_args()
    url=f'http://127.0.0.1:{args.port}'
    current=health(url)
    if args.stop:
        if current:
            req=urllib.request.Request(url+'/api/shutdown',data=b'{}',headers={'Content-Type':'application/json'},method='POST')
            with urllib.request.urlopen(req,timeout=20) as response:
                response.read()
            for _ in range(30):
                if not health(url):
                    break
                time.sleep(.2)
            print('Dashboard and its owned Rust processes stopped.')
        else:
            print('Dashboard is already stopped.')
        return
    if not current:
        result=subprocess.run(['cargo','build','--release','--bins'],cwd=ROOT)
        if result.returncode:
            raise SystemExit(result.returncode)
        runtime=HERE/'runtime'
        runtime.mkdir(exist_ok=True)
        with (runtime/'server.log').open('a',encoding='utf-8') as log:
            proc=subprocess.Popen([sys.executable,'-B',str(HERE/'server.py'),'--port',str(args.port)],cwd=ROOT,
                stdout=log,stderr=subprocess.STDOUT,creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
        for _ in range(40):
            if proc.poll() is not None:
                raise SystemExit('Server exited; see dashboard/runtime/server.log')
            if health(url): break
            time.sleep(.25)
        else:
            raise SystemExit('Server did not become ready; see dashboard/runtime/server.log')
    print('RescueMesh dashboard: '+url)
    if not args.no_browser:
        webbrowser.open(url)


if __name__=='__main__': main()
