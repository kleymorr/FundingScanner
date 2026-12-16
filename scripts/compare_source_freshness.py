"""Prepare/run exactly one bounded 120s source-age comparison. No implicit reruns."""
import argparse
from collections import Counter
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.source_comparison import read_snapshot,compare_checkpoints

def now():return datetime.now(timezone.utc).isoformat()

def run_children(directory,*,commands=None,watchdog_seconds=150,poll_seconds=.05):
    """commands injection is for local tests only; CLI always uses fixed project tools."""
    clock=directory/'clock.json';children={};logs={};snapshot=None;clock_sha=None
    report=dict(version=1,planned_seconds=120,started_at_utc=now(),children={})
    commands=commands or dict(main=[sys.executable,'-u','-m','fundingscanner.probe','--seconds','120','--storage','compact','--comparison-ready-path',str(clock)],
        light=[sys.executable,'-u',str(ROOT/'scripts/check_source_freshness.py'),'--seconds','120','--clock-snapshot',str(clock),'--output',str(directory/'light')])
    def launch(name):
        logs[name]=(directory/(name+'.log')).open('x',buffering=1)
        child=subprocess.Popen(commands[name],cwd=ROOT,stdin=subprocess.DEVNULL,stdout=logs[name],stderr=subprocess.STDOUT)
        children[name]=child;report['children'][name]=dict(pid=child.pid,started_at_utc=now())
    started=time.monotonic()
    try:
        launch('main')
        while True:
            if time.monotonic()-started>watchdog_seconds:raise TimeoutError('comparison_watchdog')
            if snapshot is None:
                if clock.exists():
                    try:snapshot,clock_sha=read_snapshot(clock)
                    except (ValueError,json.JSONDecodeError):
                        # An exclusive write may still be incomplete. Wait only
                        # while the main child is alive, within the watchdog.
                        if children['main'].poll() is not None:raise
                    else:
                        report.update(clock_sha256=clock_sha,main_run_id=snapshot['main_run_id'],capture_directory=snapshot['capture_directory'])
                        launch('light')
                if snapshot is None and children['main'].poll() is not None:raise RuntimeError('main_finished_before_clock_snapshot')
            if snapshot is not None and all(c.poll() is not None for c in children.values()):break
            time.sleep(poll_seconds)
    except BaseException as exc:
        report['orchestrator_error']=type(exc).__name__+':'+str(exc)
    finally:
        for name,child in children.items():
            if child.poll() is None:
                child.terminate()
                try:child.wait(timeout=15)
                except subprocess.TimeoutExpired:child.kill();child.wait(timeout=5)
            report['children'][name].update(returncode=child.returncode,finished_at_utc=now())
        for log in logs.values():log.close()
        report.update(elapsed_seconds=time.monotonic()-started,finished_at_utc=now())
        if clock.exists() and clock_sha is not None and hashlib.sha256(clock.read_bytes()).hexdigest()!=clock_sha:
            report['orchestrator_error']='clock_snapshot_changed'
        report['result']='PASS' if not report.get('orchestrator_error') and set(children)=={'main','light'} and all(c.returncode==0 for c in children.values()) else 'INCOMPLETE'
        (directory/'result.json').write_text(json.dumps(report,indent=2)+'\n')
    return report

def review(directory):
    report=json.loads((directory/'result.json').read_text())
    if 'capture_directory' not in report:return
    capture=Path(report['capture_directory']).resolve()
    if capture.parent!=ROOT/'var/probes':raise ValueError('foreign_capture_directory')
    main=json.loads((capture/'summary.json').read_text());light=json.loads((directory/'light/result.json').read_text())
    assert main['run_id']==report['main_run_id']==light['main_run_id']
    assert hashlib.sha256((directory/'clock.json').read_bytes()).hexdigest()==light['clock_sha256']==report['clock_sha256']
    raw=(directory/'light/events.jsonl').read_bytes()
    assert hashlib.sha256(raw).hexdigest()==light['events_sha256']
    snapshot=json.loads((directory/'clock.json').read_text())
    assert main['clock_estimates']['binance']==snapshot['binance_clock']
    events=[json.loads(line) for line in raw.splitlines()]
    main_rows=[json.loads(line)['data'] for line in (capture/'accepted.jsonl').read_text().splitlines()]
    comparisons=compare_checkpoints(main_rows,events)
    categories=Counter()
    for row in comparisons:
        main_ok=row['main_active'] and not row['main_time_reasons'];light_ok=row['light_active'] and not row['light_time_reasons']
        categories[('main_fresh' if main_ok else 'main_not_fresh')+':'+('light_fresh' if light_ok else 'light_not_fresh')]+=1
    # Count comparison outcomes only at covered historical main checkpoints.
    # PASS means files agree, not healthy market coverage or a diagnosed cause.
    sources=[r['selected_payload']['data'] for r in main_rows if r.get('selected_payload',{}).get('type')=='source_observation']
    light_start=next((datetime.fromisoformat(e['received_at']).timestamp() for e in events if e['source']=='ws_connected'),None)
    light_end=next((datetime.fromisoformat(e['received_at']).timestamp() for e in events if e['source']=='before_cleanup'),None)
    overlap=0
    if light_start is not None and light_end is not None:
        for event in sources:
            if event['source']!='ws_connected' or event['selected_payload']['kind']!='quotes':continue
            end=next(x for x in sources if x['source']=='ws_disconnected' and x['connection_id']==event['connection_id'])
            overlap+=max(0,min(light_end,datetime.fromisoformat(end['received_at']).timestamp())-max(light_start,datetime.fromisoformat(event['received_at']).timestamp()))
    result=dict(result='PASS',socket_overlap_seconds=overlap,comparison_count=len(comparisons),categories=dict(categories),comparisons=comparisons,
        common_clock_sha256=report['clock_sha256'],main_status=main['status'],light_status=light['status'],
        coverage_note='Previous light checkpoint within 2s; re-evaluated at main UTC sample. Not identical frames or exact simultaneous samples.',
        restrictions=['Timestamp quality only; does not compare quote-price validity or recommend trades.','No comparison when previous light checkpoint is missing or over 2 seconds old.','Separate TCP connections and fixed RTT-based calibration cannot locate a network/server/client fault by themselves.','No reproduced delay is an inconclusive diagnosis.'])
    (directory/'analysis.json').write_text(json.dumps(result,indent=2)+'\n')
    return result

def main():
    os.umask(0o077);parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--seconds',type=int,required=True,choices=(120,))
    args=parser.parse_args()
    from fundingscanner.probe import dbtool,connection_kwargs
    import psycopg
    dbtool.verify_identity()
    with psycopg.connect(**connection_kwargs()) as connection:
        connection.execute('SET TRANSACTION READ ONLY')
        if connection.execute("SELECT count(*) FROM probe_runs WHERE status IN ('preparing','running')").fetchone()[0]:raise RuntimeError('another_probe_is_active')
    directory=ROOT/'var/comparisons'/('source-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ'));directory.mkdir(parents=True,mode=0o700)
    print(directory,flush=True)
    # SIGTERM must reach the finally block so that only owned children stop.
    def stop(signum,frame):raise KeyboardInterrupt('comparison_stop_signal')
    signal.signal(signal.SIGTERM,stop)
    report=run_children(directory)
    try:analysis=review(directory)
    except Exception as exc:
        report['analysis_error']=type(exc).__name__+':'+str(exc);report['result']='INCOMPLETE';(directory/'result.json').write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2),flush=True)
    return 0 if report['result']=='PASS' else 2
if __name__=='__main__':raise SystemExit(main())
