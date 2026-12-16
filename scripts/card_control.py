"""Start/stop only the FundingScanner loopback card, identified by instance/token."""
import argparse
from datetime import datetime,timezone
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

ROOT=Path(__file__).resolve().parent.parent
CONTROL=ROOT/'.local/card-ui.json'
HTTP=urllib.request.build_opener(urllib.request.ProxyHandler({}))


def request(state,path,stop=False):
    headers={'X-Local-Token':state['token']} if stop else {}
    req=urllib.request.Request(f"http://127.0.0.1:{state['port']}"+path,
        data=b'' if stop else None,headers=headers,method='POST' if stop else 'GET')
    with HTTP.open(req,timeout=1) as response:
        return json.load(response)


def checked(state):
    health=request(state,'/health')
    if health.get('project')!='fundingscanner-local-card' or health.get('instance')!=state['instance']:
        raise RuntimeError('Порт занят другим процессом. Он не будет остановлен.')


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('start','stop','status'))
    parser.add_argument('--port',type=int,default=55800)
    args=parser.parse_args()
    state=json.loads(CONTROL.read_text()) if CONTROL.exists() else None
    if state:
        try:
            checked(state)
        except OSError:
            try:
                os.kill(state['pid'],0)
            except ProcessLookupError:
                CONTROL.unlink()  # Dead runtime record, never market/history data.
                state=None
            else:
                raise RuntimeError('Процесс из runtime-записи существует, но сервер не отвечает; автоматическая остановка запрещена.')
    if args.command=='status':
        print(f"RUNNING http://127.0.0.1:{state['port']} · архивный просмотр" if state else 'STOPPED')
        return
    if args.command=='stop':
        if not state:
            print('STOPPED'); return
        request(state,'/internal/stop',True)
        for _ in range(30):
            if not CONTROL.exists():
                print('STOPPED: локальная карточка FundingScanner'); return
            time.sleep(.1)
        raise RuntimeError('Остановка отправлена, завершение ещё не подтверждено.')
    if state:
        print(f"RUNNING http://127.0.0.1:{state['port']}"); return
    logfile=ROOT/'var/log'/('card-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')+'.log')
    logfile.parent.mkdir(parents=True,exist_ok=True)
    with logfile.open('w') as output:
        child=subprocess.Popen([str(ROOT/'.venv/bin/python'),'-u','-m','fundingscanner.local_card','--port',str(args.port)],
            cwd=ROOT,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL,start_new_session=True)
    for _ in range(100):
        if child.poll() is not None:
            raise RuntimeError('Не удалось запустить карточку. Журнал: '+str(logfile))
        if CONTROL.exists():
            state=json.loads(CONTROL.read_text())
            checked(state)
            print(f"RUNNING http://127.0.0.1:{state['port']} · архивный просмотр")
            print('Журнал: '+str(logfile)); return
        time.sleep(.1)
    raise RuntimeError('Запуск ещё не подтверждён. Журнал: '+str(logfile))


if __name__=='__main__':
    try:
        main()
    except (RuntimeError,OSError,ValueError) as error:
        raise SystemExit(str(error))
