"""Own temporary HTTPS tunnel and Telegram gateway. Never starts collectors."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import signal
import socket
import subprocess
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
STATE = ROOT/'.local/miniapp-runtime.json'
PYTHON = ROOT/'.venv/bin/python'
SCRIPT = ROOT/'scripts/miniapp_control.py'
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def tunnel_origin(text):
    matches = re.findall(r'https://[a-z0-9]+(?:-[a-z0-9]+)*\.trycloudflare\.com(?=[\s|/]|$)', text)
    return matches[0] if matches else None


def read_state():
    return json.loads(STATE.read_text()) if STATE.exists() else None


def own_process(state):
    if not state or type(state.get('pid')) is not int or not re.fullmatch('[0-9a-f]{32}',state.get('instance','')):
        return False
    result = subprocess.run(['ps','-ww','-p',str(state['pid']),'-o','command='],capture_output=True,text=True)
    command = result.stdout.strip()
    return result.returncode == 0 and str(SCRIPT) in command and command.endswith(' run '+state['instance'])


def write_state(value):
    tmp = STATE.with_suffix('.tmp')
    fd = os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_TRUNC,0o600)
    with os.fdopen(fd,'w') as stream:json.dump(value,stream)
    os.replace(tmp,STATE)


def health(origin):
    request = urllib.request.Request('http://127.0.0.1:55801/health',headers={'Host':origin.removeprefix('https://')})
    with HTTP.open(request,timeout=2) as response:
        data = json.load(response)
    return data == {'project':'fundingscanner-telegram','authentication_required':True}


def run(instance):
    lock = (ROOT/'.local/miniapp.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    with socket.socket() as probe:
        probe.bind(('127.0.0.1',55801))  # Refuse an occupied port before exposing anything.
    state = {'pid':os.getpid(),'instance':instance,'phase':'starting','origin':None}
    write_state(state)
    children=[]
    def stopping(*args):raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM,stopping)
    signal.signal(signal.SIGINT,stopping)
    now=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    logfile=ROOT/'var/log'/('miniapp-tunnel-'+now+'.log')
    gatewaylog=ROOT/'var/log'/('miniapp-gateway-'+now+'.log')
    config=ROOT/'.local/cloudflared-empty.yml';config.write_text('{}\n')
    environment={k:v for k,v in os.environ.items() if not k.startswith(('TUNNEL_','CLOUDFLARE_'))}
    try:
        with logfile.open('w') as output:
            tunnel=subprocess.Popen([str(ROOT/'.local/tools/cloudflared'),'--config',str(config),'tunnel',
                '--no-autoupdate','--url','http://127.0.0.1:55801','--protocol','http2',
                '--metrics','127.0.0.1:0'],cwd=ROOT,env=environment,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
        children.append(tunnel)
        deadline=time.monotonic()+60
        origin=None
        while time.monotonic()<deadline:
            if tunnel.poll() is not None:raise RuntimeError('Tunnel exited before ready')
            origin=tunnel_origin(logfile.read_text(errors='replace'))
            if origin:break
            time.sleep(.2)
        if not origin:raise RuntimeError('Tunnel URL not received within 60 seconds')
        state.update(origin=origin,tunnel_pid=tunnel.pid,tunnel_log=str(logfile),gateway_log=str(gatewaylog));write_state(state)
        with gatewaylog.open('w') as output:
            gateway=subprocess.Popen([str(PYTHON),'-u','-m','fundingscanner.telegram_server','--origin',origin,'--port','55801'],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
        children.append(gateway)
        deadline=time.monotonic()+40
        while time.monotonic()<deadline:
            if gateway.poll() is not None or tunnel.poll() is not None:raise RuntimeError('Gateway/tunnel exited')
            try:
                if health(origin):break
            except OSError:pass
            time.sleep(.2)
        else:raise RuntimeError('Gateway did not become ready')
        state.update(phase='running',gateway_pid=gateway.pid);write_state(state)
        print('RUNNING '+origin,flush=True)
        while all(child.poll() is None for child in children):time.sleep(.5)
        raise RuntimeError('Gateway or tunnel exited; stopping both')
    except KeyboardInterrupt:
        print('Stopping own Mini App processes',flush=True)
    finally:
        for child in reversed(children):
            if child.poll() is None:child.terminate()
        for child in reversed(children):
            try:child.wait(timeout=8)
            except subprocess.TimeoutExpired:child.kill();child.wait(timeout=3)
        current=read_state()
        if current and current.get('instance')==instance:STATE.unlink()
        lock.close()


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('start','stop','status','run'))
    parser.add_argument('instance',nargs='?')
    args=parser.parse_args()
    if args.command=='run':
        if not args.instance or not re.fullmatch('[0-9a-f]{32}',args.instance):raise ValueError('Invalid instance')
        return run(args.instance)
    state=read_state()
    if state and not own_process(state):
        try:os.kill(state['pid'],0)
        except ProcessLookupError:STATE.unlink();state=None
        else:raise RuntimeError('Runtime identity not confirmed; no process will be stopped')
    if args.command=='status':
        print(('RUNNING '+str(state.get('origin'))+' · '+state['phase']) if state else 'STOPPED');return
    if args.command=='stop':
        if not state:print('STOPPED');return
        os.kill(state['pid'],signal.SIGTERM)
        for _ in range(150):
            if not STATE.exists():print('STOPPED: only own gateway/tunnel');return
            time.sleep(.1)
        raise RuntimeError('Stop requested, completion not yet confirmed')
    if state:print('RUNNING '+str(state.get('origin')));return
    (ROOT/'.local').mkdir(mode=0o700,exist_ok=True)
    logdir=ROOT/'var/log';logdir.mkdir(parents=True,exist_ok=True)
    logfile=logdir/('miniapp-supervisor-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')+'.log')
    instance=secrets.token_hex(16)
    with logfile.open('w') as output:
        child=subprocess.Popen([str(PYTHON),'-u',str(SCRIPT),'run',instance],cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL,start_new_session=True)
    deadline=time.monotonic()+100
    while time.monotonic()<deadline:
        if child.poll() is not None:raise RuntimeError('Start failed; see '+str(logfile))
        state=read_state()
        if state and state.get('instance')==instance and state['phase']=='running':
            print('RUNNING '+state['origin']);print('Market collection remains stopped');return
        time.sleep(.2)
    raise RuntimeError('Startup not confirmed; inspect scripts/miniapp status and '+str(logfile))


if __name__=='__main__':
    try:main()
    except Exception as error:raise SystemExit(str(error))
