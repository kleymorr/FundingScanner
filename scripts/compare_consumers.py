"""One concurrent 120-second comparison; public collector and minimal quote receiver."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parent.parent


def now():return datetime.now(timezone.utc).isoformat()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,required=True,choices=(120,))
    args=parser.parse_args()
    started=time.monotonic()
    directory=ROOT/'var/comparisons'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    directory.mkdir(parents=True,mode=0o700)
    report=dict(seconds_each=args.seconds,started_at_utc=now(),preexisting_probe_dirs=[p.name for p in (ROOT/'var/probes').iterdir()],children={})
    children={};logs={}
    print(directory,flush=True)
    try:
        commands=dict(main=[sys.executable,'-u','-m','fundingscanner.probe','--seconds',str(args.seconds),'--storage','compact'],
                      minimal=[sys.executable,'-u',str(ROOT/'scripts/check_ws_quotes.py'),'--seconds',str(args.seconds)])
        for name,command in commands.items():
            logs[name]=(directory/(name+'.log')).open('w',buffering=1)
            child=subprocess.Popen(command,cwd=ROOT,stdin=subprocess.DEVNULL,stdout=logs[name],stderr=subprocess.STDOUT)
            children[name]=child
            report['children'][name]=dict(pid=child.pid,started_at_utc=now())
        (directory/'started.json').write_text(json.dumps(report,indent=2)+'\n')
        next_notice=30
        while any(child.poll() is None for child in children.values()):
            elapsed=time.monotonic()-started
            if elapsed>150:raise TimeoutError('comparison_watchdog_150_seconds')
            for name,child in children.items():
                if child.poll() is not None and 'finished_at_utc' not in report['children'][name]:
                    report['children'][name].update(returncode=child.returncode,finished_at_utc=now())
            if elapsed>=next_notice:
                print(f'elapsed={elapsed:.1f}s '+ ' '.join(name+('=running' if child.poll() is None else '=finished('+str(child.returncode)+')') for name,child in children.items()),flush=True)
                next_notice+=30
            time.sleep(.25)
    except BaseException as error:
        report['orchestrator_error']=type(error).__name__+':'+str(error)
    finally:
        for name,child in children.items():
            if child.poll() is None:
                child.terminate()
                try:child.wait(timeout=15)
                except subprocess.TimeoutExpired:child.kill();child.wait(timeout=5)
            report['children'][name].update(returncode=child.returncode,finished_at_utc=report['children'][name].get('finished_at_utc',now()))
        for log in logs.values():log.close()
        prior=set(report['preexisting_probe_dirs'])
        report['new_probe_dirs']=[str(p) for p in (ROOT/'var/probes').iterdir() if p.name not in prior]
        simple_log=directory/'minimal.log'
        if simple_log.exists():
            first=simple_log.read_text().splitlines()
            report['minimal_directory']=first[0] if first else None
        report.update(finished_at_utc=now(),elapsed_seconds=time.monotonic()-started)
        (directory/'result.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps(report,indent=2),flush=True)
    return 0 if not report.get('orchestrator_error') and all(c.returncode==0 for c in children.values()) else 2


if __name__=='__main__':raise SystemExit(main())
