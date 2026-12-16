"""Verify temporary public access and configure only the owner's menu button."""
import argparse
import asyncio
import json
import os
from pathlib import Path
import ssl
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit,urlunsplit

ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.telegram_server import load_credentials
from miniapp_control import read_state,own_process
import aiohttp
import certifi

CHECK=ROOT/'var/checks/miniapp-https-20261106'
CONTEXT=ssl.create_default_context(cafile=certifi.where())
HTTP=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=CONTEXT))
BACKUP=ROOT/'.local/telegram-menu-backup.json'


def menu_equal(first,second):
    def canonical(value):
        value=json.loads(json.dumps(value))
        if isinstance(value,dict) and value.get('type')=='web_app':
            app=value.get('web_app')
            if isinstance(app,dict) and isinstance(app.get('url'),str):
                parts=urlsplit(app['url'])
                if parts.scheme=='https' and parts.netloc and not parts.path:
                    app['url']=urlunsplit(parts._replace(path='/'))
        return value
    return canonical(first)==canonical(second)


def atomic_json(path,data):
    tmp=path.with_suffix('.tmp')
    fd=os.open(tmp,os.O_CREAT|os.O_TRUNC|os.O_WRONLY,0o600)
    with os.fdopen(fd,'w') as stream:json.dump(data,stream,indent=2);stream.write('\n');stream.flush();os.fsync(stream.fileno())
    os.replace(tmp,path)


def verify(state):
    origin=state['origin']
    cases=[('GET','/health',200),('GET','/',200),('GET','/app.js',200),('GET','/telegram.js',200),
           ('GET','/style.css',200),('GET','/api/card',401),('GET','/api/settings',401),('GET','/api/pins',401),
           ('POST','/api/card',401),('POST','/api/settings',401),('POST','/api/pins',401),('POST','/api/pins/view',401),
           ('POST','/api/auth',401),('POST','/internal/stop',404),('GET','/.local/telegram.json',404)]
    results=[]
    for method,path,expected in cases:
        headers={'Origin':origin,'Content-Type':'application/json'}
        payload=b'{}' if method=='POST' else None
        request=urllib.request.Request(origin+path,data=payload,headers=headers,method=method)
        try:response=HTTP.open(request,timeout=15)
        except urllib.error.HTTPError as error:response=error
        with response:
            body=response.read(2000000);status=response.status
            if response.geturl()!=origin+path:raise RuntimeError('Unexpected redirect')
            if status!=expected:raise RuntimeError(f'Unexpected public status: {method} {path}: {status}, expected {expected}')
            if response.headers.get('Cache-Control')!='no-store':raise RuntimeError('Missing no-store')
            if response.headers.get('Access-Control-Allow-Origin'):raise RuntimeError('Unexpected CORS access')
            if path=='/health' and json.loads(body)!={'project':'fundingscanner-telegram','authentication_required':True}:raise RuntimeError('Wrong health identity')
            if path=='/' and b'class="telegram-locked"' not in body:raise RuntimeError('Missing login lock')
        results.append({'method':method,'path':path,'status':status})
    CHECK.mkdir(parents=True,exist_ok=True)
    result={'origin':origin,'instance':state['instance'],'verified_at':int(time.time()),'tls_certificate_verified':True,
            'unauthenticated_api_blocked':True,'cases':results,'market_collection_started':False}
    atomic_json(CHECK/'public-access.json',result)
    print('HTTPS certificate, public shell and all unauthenticated API checks: PASS')
    return result


async def menu(state,restore=False):
    token,owner=load_credentials(ROOT/'.local/telegram.json')
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15),trust_env=False) as session:
        async def call(method,data=None):
            async with session.post('https://api.telegram.org/bot'+token+'/'+method,json=data or {},ssl=CONTEXT,allow_redirects=False) as response:
                if response.status!=200:raise RuntimeError('Telegram request failed (details suppressed)')
                result=await response.json()
                if result.get('ok') is not True:raise RuntimeError('Telegram rejected request (details suppressed)')
                return result['result']
        bot=await call('getMe')
        if bot.get('id')!=int(token.split(':',1)[0]) or bot.get('username')!='FunUnlockBot':raise RuntimeError('Bot identity mismatch')
        current=await call('getChatMenuButton',{'chat_id':owner})
        if restore:
            if not BACKUP.exists():print('No saved menu to restore');return
            backup=json.loads(BACKUP.read_text())
            if backup['bot_id']!=bot['id'] or backup['owner_id']!=owner:raise RuntimeError('Menu backup identity mismatch')
            if not menu_equal(current,backup['installed_menu']):
                if menu_equal(current,backup['previous_menu']):print('Previous menu already restored');return
                raise RuntimeError('Menu changed elsewhere; refusing to overwrite it')
            wanted=backup['previous_menu']
        else:
            proof=json.loads((CHECK/'public-access.json').read_text())
            if (proof['origin']!=state['origin'] or proof['instance']!=state['instance']
                    or not 0<=time.time()-proof['verified_at']<600):raise RuntimeError('Run fresh HTTPS verify before menu')
            wanted={'type':'web_app','text':'Открыть сканер','web_app':{'url':state['origin']+'/'}}
            if BACKUP.exists():
                backup=json.loads(BACKUP.read_text())
                if backup['bot_id']!=bot['id'] or backup['owner_id']!=owner:raise RuntimeError('Menu backup identity mismatch')
                if not menu_equal(current,backup['installed_menu']) and not menu_equal(current,backup['previous_menu']):raise RuntimeError('Menu changed elsewhere; refusing to overwrite it')
                backup['installed_menu']=wanted
            else:backup={'bot_id':bot['id'],'owner_id':owner,'previous_menu':current,'installed_menu':wanted}
            atomic_json(BACKUP,backup)  # Save rollback before changing Telegram.
        if await call('setChatMenuButton',{'chat_id':owner,'menu_button':wanted}) is not True:raise RuntimeError('Menu update not acknowledged')
        confirmed=await call('getChatMenuButton',{'chat_id':owner})
        if not menu_equal(confirmed,wanted):raise RuntimeError('Menu readback mismatch')
        CHECK.mkdir(parents=True,exist_ok=True)
        atomic_json(CHECK/('menu-restored.json' if restore else 'menu-configured.json'),
                    {'bot_username':bot['username'],'owner_only':True,'menu_confirmed':True,'outgoing_messages':0,
                     'url':None if restore else state['origin'],'checked_at':int(time.time())})
        print('Previous owner menu restored' if restore else 'Owner-only «Открыть сканер» menu configured and verified')


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('verify','menu','restore-menu'))
    args=parser.parse_args()
    state=read_state()
    if args.command=='restore-menu':return asyncio.run(menu(state,restore=True))
    if not state or not own_process(state) or state['phase']!='running':raise RuntimeError('Own HTTPS gateway is not running')
    if args.command=='verify':verify(state)
    else:asyncio.run(menu(state))


if __name__=='__main__':
    try:main()
    except Exception:
        raise SystemExit('HTTPS/menu operation failed. Secrets and Telegram request details suppressed; inspect service status and public-access report.')
