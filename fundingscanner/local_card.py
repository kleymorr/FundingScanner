"""Loopback card with separate archive and passive live-cache modes. No market requests."""
import argparse
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from pathlib import Path
import secrets
import threading
import traceback

import psycopg
from psycopg.rows import dict_row
from .probe import ROOT, connection_kwargs, dbtool, dumps
from .calculation_archive import archive_frames, epoch_ms
from .calculations import Fees, calculate, format_percent, METRICS
from .live_card import read_live,read_live_all,MARKET_VENUES,VENUES,ADDITIONAL_INSTRUMENTS,market_symbol
from .pins import PinKey,pin,unpin,list_pins
from .pin_cards import pinned_payload
from .settings import read_settings,save_settings,validate_settings,SettingsConflict,apply_settings,enabled_venues

from .scope import ASSETS
from .model import market_quality
WEB=ROOT/'web/card'
CONTROL=ROOT/'.local/card-ui.json'
LINKS={'binance':'https://www.binance.com/en/futures/BTCUSDT',
       'bybit':'https://www.bybit.com/trade/usdt/BTCUSDT',
       'okx':'https://www.okx.com/trade-swap/BTCUSDT',
       'kucoin':'https://www.kucoin.com/futures/trade/BTCUSDT',
       'gate':'https://www.gate.com/futures/USDT/BTCUSDT'}
NAMES = {'binance': 'Binance', 'bybit': 'Bybit', 'okx': 'OKX', 'kucoin': 'KuCoin', 'gate': 'Gate'}
MODES={'convergence':'Схождение цен','funding':'Фандинг','combined':'Совместная выгода'}


def load_card(asset='BTC',run_id=None):
    if asset not in ASSETS:raise ValueError('Unsupported asset')
    dbtool.verify_identity()
    params=connection_kwargs()|{'application_name':'fundingscanner_local_card_readonly'}
    with psycopg.connect(**params,autocommit=True,row_factory=dict_row) as connection:
        connection.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        run=connection.execute("SELECT r.id,r.storage_format,r.started_at,r.finished_at FROM public.probe_runs r "
            "WHERE r.purpose='capture' AND r.status='complete' AND "
            "(SELECT count(DISTINCT c.exchange_id) FROM public.probe_samples s JOIN public.contracts c ON c.id=s.contract_id "
            "JOIN public.assets a ON a.id=c.asset_id JOIN public.exchanges e ON e.id=c.exchange_id "
            "WHERE s.run_id=r.id AND a.code=%s AND e.code IN ('binance','bybit'))=2 AND (%s::uuid IS NULL OR r.id=%s::uuid) "
            "ORDER BY r.started_at DESC LIMIT 1",(asset,run_id,run_id)).fetchone()
        if not run:
            raise ValueError('Нет завершённого сбора BTC на двух биржах')
        contracts={row['id']:row for row in connection.execute(
            'SELECT DISTINCT c.id,e.id AS exchange_id,e.code AS exchange,a.code AS asset,c.exchange_symbol AS symbol,'
            'c.market_type,c.settlement_currency,c.base_units_per_contract,e.execution_fee_rate '
            'FROM public.contracts c JOIN public.exchanges e ON e.id=c.exchange_id '
            'JOIN public.assets a ON a.id=c.asset_id JOIN public.probe_samples s ON s.contract_id=c.id '
            "WHERE s.run_id=%s AND a.code=%s AND e.code IN ('binance','bybit') ORDER BY c.id",(run['id'],asset))}
        ids=list(contracts)
        wrappers=[]
        for table,kind in (('market_observations','observation'),('probe_samples','sample')):
            if kind=='observation':
                extra=" AND (contract_id=ANY(%s) OR contract_id IS NULL) AND (storage_format=2 OR source IN ('instrument','clock_calibration'))"
            else:
                extra=' AND contract_id=ANY(%s)'
            wrappers.extend(dict(table=kind,data=json.loads(dumps(row))) for row in connection.execute(
                f'SELECT * FROM public.{table} WHERE run_id=%s'+extra+' ORDER BY seq',(run['id'],ids)))
        latest=None
        for now,markets in archive_frames(wrappers,contracts):
            if len(markets)==2:
                latest=(now,{market.exchange:market for market in markets})
        connection.execute('ROLLBACK')
    if latest is None:
        raise ValueError('Недостаточно сохранённых котировок и фандинга')
    return dict(run_id=str(run['id']),asset=asset,as_of_ms=latest[0],markets=latest[1])


def fee_input(value):
    if value is None or value=='':
        return None
    if not isinstance(value,str) or len(value)>32:
        raise ValueError('Комиссия: введи число в процентах')
    text=value.strip()
    if not re.fullmatch(r'(?:[0-9]{1,3}(?:[.,][0-9]{1,8})?|[.,][0-9]{1,8})',text):
        raise ValueError('Комиссия: число без экспоненты, до 8 знаков после запятой')
    try:
        rate=Decimal(text.replace(',','.'))
    except InvalidOperation:
        raise ValueError('Комиссия: введи число в процентах') from None
    if not rate.is_finite() or rate<0 or rate>=100:
        raise ValueError('Комиссия должна быть от 0 до значения меньше 100%')
    return rate/100


def unavailable_reason(reason):
    if ':fee_' in reason:
        return 'Не заданы комиссии обеих бирж.'
    if 'turnover_not_above' in reason:
        return 'Оборот одной из сторон не превышает 1 000 000 USDT.'
    if 'turnover_' in reason:
        return 'Оборот одной из сторон не подтверждён или устарел.'
    if 'interval_' in reason or 'next_funding' in reason:
        return 'Расписание фандинга не подтверждено.'
    if 'source_age_exceeds' in reason:return 'Время источника котировок или фандинга устарело.'
    if 'cross_exchange' in reason:return 'Котировки бирж расходятся по времени более чем на 3 секунды.'
    if 'receipt_age' in reason or 'response_age' in reason:return 'Данные давно не подтверждались.'
    return 'Часть данных не прошла проверку свежести или полноты.'


def supports_direction(asset, direction):
    parts = direction.split('_') if isinstance(direction, str) else ()
    return (len(parts) == 2 and parts[0] != parts[1] and set(parts) <= set(MARKET_VENUES)
            and all(market_symbol(venue, asset) is not None for venue in parts))


def card_payload(dataset, request):
    if not isinstance(request,dict) or set(request)-{'direction','hours','mode','fees'}:
        raise ValueError('Неизвестные параметры просмотра')
    direction=request.get('direction','binance_bybit'); hours=request.get('hours',1); mode=request.get('mode','combined')
    asset = dataset.get('asset') or next(iter(dataset['markets'].values())).asset
    if not supports_direction(asset, direction) or type(hours) is not int or hours not in (1,8) or mode not in MODES:
        raise ValueError('Выбери направление, период 1/8 часов и режим расчёта')
    supplied=request.get('fees')
    if supplied is not None and (not isinstance(supplied,dict) or not set(VENUES) <= set(supplied) <= set(MARKET_VENUES)):
        raise ValueError('Нужны поля комиссий поддерживаемых бирж')
    long, short = direction.split('_')
    markets = dict(dataset['markets'])
    if not dataset.get('historical', True):
        from .calculations import Market
        for venue in (long, short):
            if venue in ADDITIONAL_INSTRUMENTS and venue not in markets:
                markets[venue] = Market(venue, asset, market_symbol(venue, asset), False)
    if long not in markets or short not in markets:
        raise ValueError('Нет данных для выбранной пары')
    for venue in markets:
        if supplied is not None and venue in supplied:
            markets[venue]=replace(markets[venue],fees=Fees.uniform(fee_input(supplied[venue])))
    now=dataset['as_of_ms']
    historical=dataset.get('historical',True)
    scenario=calculate(markets[long],markets[short],now,hours)
    legs=[]
    for role,venue in (('long',long),('short',short)):
        market=markets[venue]; offset=Decimal(str(market.funding_clock.get('offset_ms',0)))
        next_ms=market.funding.values.get('next_funding_ms')
        evidence=market.funding.evidence.get('funding_rate',{})
        quality={}
        for kind,state,clock in (('quotes',market.quotes,market.quote_clock),('funding',market.funding,market.funding_clock)):
            reasons=market_quality(venue, state, kind, now, clock)
            status='fresh' if not reasons else ('unavailable' if not state.active else 'stale')
            quality[kind]=dict(status=status,reasons=reasons,source_age_ms=now+clock.get('offset_ms',0)-state.source_ms if state.source_ms is not None else None)
        legs.append(dict(role=role,exchange=venue,name=NAMES[venue],url=LINKS[venue].replace('BTCUSDT',market.symbol.lower() if venue=='okx' else market.symbol),
            quality=quality,bid=market.quotes.values.get('bid'),ask=market.quotes.values.get('ask'),
            funding=format_percent(market.funding.values.get('funding_rate'),8),next_funding_ms=next_ms,
            countdown_seconds=max(0,int((Decimal(next_ms)-now-offset)/1000)) if next_ms else None,
            interval_minutes=market.interval.get('minutes'),turnover=market.turnover.get('value'),
            turnover_window_end_ms=market.turnover.get('window_end_ms'),
            quote_received_ms=market.quotes.received_ms,funding_received_ms=market.funding.received_ms,
            quote_age_at_snapshot_ms=now-market.quotes.received_ms if market.quotes.received_ms is not None else None,
            funding_age_at_snapshot_ms=now-market.funding.received_ms if market.funding.received_ms is not None else None,
            funding_observed_ms=evidence.get('field_observed_ms'),
            funding_changed_ms=market.funding.changed_at.get('funding_rate'),
            quote_source_ms=market.quotes.source_ms,funding_source_ms=market.funding.source_ms,
            funding_response_ms=market.funding.response_ms))
    market_reasons=[r for r in scenario.reasons if ':fees:' not in r]
    collector=dataset.get('collector_status','unavailable')
    status='archive' if historical else ('unavailable' if collector!='running' or any(not m.quotes.active or not m.funding.active for m in (markets[long], markets[short])) else 'stale' if market_reasons else 'fresh')
    percentages=scenario.percentages()
    blocked=not historical and status!='fresh'
    if blocked:
        for field in ('convergence_before_fees','fee_fraction','convergence_after_fees','funding_contribution','combined','immediate_close_before_fees'):percentages[field]=None
    notices=list(dict.fromkeys(unavailable_reason(reason) for reason in scenario.reasons))
    if not historical and collector!='running':notices.insert(0,'Обновления сборщика недоступны. Показаны последние значения, если они есть.')
    score=getattr(scenario,METRICS[mode])
    exact_percent=None if blocked or score is None else Decimal((score.as_tuple().sign,score.as_tuple().digits,score.as_tuple().exponent+2))
    asset=markets[long].asset
    return dict(asset=asset,symbol=markets[long].symbol,sort_value_percent=exact_percent,contract='Бессрочный · USDT',historical=historical,live_eligible=not historical and status=='fresh' and scenario.eligible_at_as_of,
        source='archive' if historical else 'live',data_status=status,collector_status=collector,cache_reason=dataset.get('cache_reason'),published_ms=dataset.get('published_ms'),
        run_id=dataset['run_id'],as_of_ms=now,served_at_ms=epoch_ms(datetime.now(timezone.utc)),
        direction=direction,hours=hours,mode=mode,mode_label=MODES[mode],legs=legs,
        percentages=percentages,score=percentages[METRICS[mode]],
        snapshot_eligible=scenario.eligible_at_as_of,
        notices=notices,quality_reasons=list(scenario.reasons),
        fees_for_view={venue:format_percent(markets[venue].fees.open_rate) for venue in markets},
        fee_inputs={venue:str(markets[venue].fees.open_rate*100) if markets[venue].fees.open_rate is not None else ''
                    for venue in markets},
        fee_scope='view' if supplied is not None else 'settings',
        common_exit_price=None if blocked else scenario.common_exit_price,
        events={'long':None if blocked else scenario.long_events_ms,'short':None if blocked else scenario.short_events_ms})


def read_current_datasets(path):
    datasets=read_live_all(path)
    missing = {asset for asset, dataset in datasets.items()
               if not any(m.quotes.values for m in dataset['markets'].values())}
    missing_venues = {(asset, venue) for venue, instruments in ADDITIONAL_INSTRUMENTS.items()
                      for asset in instruments if asset in datasets and venue not in datasets[asset]['markets']}
    if missing or missing_venues:
        from .latest_store import read_last_datasets
        try:
            dbtool.verify_identity()
            with psycopg.connect(**connection_kwargs()) as connection:
                connection.execute('SET TRANSACTION READ ONLY')
                saved = read_last_datasets(connection)
            for asset in missing & saved.keys():
                datasets[asset] = saved[asset]
            for asset, venue in missing_venues:
                if asset in saved and venue in saved[asset]['markets']:
                    datasets[asset]['markets'].setdefault(venue, saved[asset]['markets'][venue])
        except (psycopg.Error, OSError, RuntimeError):
            pass  # Fallback never starts a collector or marks retained data fresh.

    return datasets


def response_payload(server,request):
    request=dict(request) if isinstance(request,dict) else request
    if not isinstance(request,dict):raise ValueError('Invalid request')
    source=request.pop('source','archive');asset=request.pop('asset','BTC')
    if asset not in ASSETS:raise ValueError('Unknown asset')
    if source in ('live','pinned'):datasets=read_current_datasets(getattr(server,'live_path',ROOT/'.local/live-card.json'))
    elif source=='archive':datasets=getattr(server,'datasets',{'BTC':server.dataset})
    else:raise ValueError('Unknown data source')
    if asset not in datasets:raise ValueError('Asset unavailable in this archive')
    settings=server.settings_reader() if getattr(server,'settings_reader',None) else None
    datasets=apply_settings(datasets,settings)
    archives=apply_settings(getattr(server,'datasets',{}),settings)
    if source=='pinned':
        options=dict(request);direction=options.pop('direction','binance_bybit')
        rows=pinned_payload(read_pin_memberships(),datasets,options,archives,enabled_venues(settings))['items']
        payload=next((row for row in rows if row['asset']==asset and row['direction']==direction and row['detail_supported']),None)
        if payload is None:raise ValueError('Pinned combination unavailable')
        payload['source']='pinned'
    else:payload=card_payload(datasets[asset],request)
    from .opportunity_list import list_payload
    payload['listing']=list_payload(datasets,request,enabled_venues(settings))
    payload['settings']=settings
    return payload


def pin_request(request):
    if not isinstance(request,dict) or set(request)!={'action','asset','direction'}:
        raise ValueError('Invalid pin request')
    if request['action'] not in ('add','remove') or not isinstance(request['direction'],str):
        raise ValueError('Unsupported pin')
    parts=request['direction'].split('_')
    if len(parts)!=2:raise ValueError('Invalid direction')
    key=PinKey(request['asset'],*parts)
    if request['action']=='add' and (key.asset not in ASSETS or not supports_direction(key.asset, request['direction'])):
        raise ValueError('Unsupported new pin')
    return key


def read_pin_memberships():
    dbtool.verify_identity()
    with psycopg.connect(**connection_kwargs()) as connection:
        connection.execute('SET TRANSACTION READ ONLY')
        return list_pins(connection)


def pin_view(server,request):
    pins=read_pin_memberships()
    datasets=read_current_datasets(getattr(server,'live_path',ROOT/'.local/live-card.json'))
    settings=server.settings_reader() if getattr(server,'settings_reader',None) else None
    datasets=apply_settings(datasets,settings)
    return pinned_payload(pins,datasets,request,apply_settings(getattr(server,'datasets',{}),settings),enabled_venues(settings))


def pin_mutation(request):
    key=pin_request(request)
    dbtool.verify_identity()
    with psycopg.connect(**connection_kwargs()) as connection:
        if request['action']=='add':pin(connection,key)
        else:unpin(connection,key)
    return dict(id=key.asset+':'+key.long_exchange+'_'+key.short_exchange,
                pinned=request['action']=='add')


def fetch_settings():
    dbtool.verify_identity()
    with psycopg.connect(**connection_kwargs()) as connection:
        connection.execute('SET TRANSACTION READ ONLY')
        return read_settings(connection)


def settings_mutation(request):
    validate_settings(request)
    dbtool.verify_identity()
    with psycopg.connect(**connection_kwargs()) as connection:
        return save_settings(connection,request)


class Handler(BaseHTTPRequestHandler):
    def log_message(self,format,*args):
        print(self.log_date_time_string(),format%args,flush=True)

    def allowed_host(self):
        return self.headers.get('Host') in (f'127.0.0.1:{self.server.server_port}',f'localhost:{self.server.server_port}')

    def allowed_origin(self):
        return self.headers.get('Origin') in (f'http://127.0.0.1:{self.server.server_port}',f'http://localhost:{self.server.server_port}')

    def send(self,status,body,content_type='application/json; charset=utf-8'):
        if not isinstance(body,bytes):
            body=dumps(body).encode()
        self.send_response(status)
        self.send_header('Content-Type',content_type)
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
        self.end_headers(); self.wfile.write(body)

    def do_GET(self):
        if not self.allowed_host():
            return self.send(403,{'error':'Недопустимый адрес'})
        if self.path=='/health':
            return self.send(200,dict(project='fundingscanner-local-card',instance=self.server.instance))
        if self.path=='/api/card':
            return self.send(200,response_payload(self.server,{}))
        if self.path=='/api/settings':
            try:return self.send(200,fetch_settings())
            except Exception:
                traceback.print_exc()
                return self.send(503,{'error':'Не удалось загрузить настройки.'})
        if self.path=='/api/pins':
            try:return self.send(200,pin_view(self.server,{}))
            except Exception:
                traceback.print_exc()
                return self.send(503,{'error':'Не удалось прочитать закрепления. Последние карточки сохранены на экране.'})
        files={'/':('index.html','text/html; charset=utf-8'),'/app.js':('app.js','text/javascript; charset=utf-8'),
               '/style.css':('style.css','text/css; charset=utf-8')}
        if self.path not in files:
            return self.send(404,{'error':'Страница не найдена'})
        name,mime=files[self.path]
        self.send(200,(WEB/name).read_bytes(),mime)

    def do_POST(self):
        if not self.allowed_host():
            return self.send(403,{'error':'Недопустимый адрес'})
        if self.path=='/internal/stop':
            if not secrets.compare_digest(self.headers.get('X-Local-Token',''),self.server.token):
                return self.send(403,{'error':'Недопустимый запрос'})
            self.send(200,{'stopping':True})
            threading.Thread(target=self.server.shutdown,daemon=True).start()
            return
        if not self.allowed_origin():
            return self.send(403,{'error':'Запрос должен быть с локальной страницы'})
        if self.path not in ('/api/card','/api/pins','/api/pins/view','/api/settings'):
            return self.send(404,{'error':'Страница не найдена'})
        try:
            length=int(self.headers.get('Content-Length','0'))
            if not 0<length<=4096 or self.headers.get('Content-Type','').split(';')[0]!='application/json':
                raise ValueError('Недопустимый запрос')
            request=json.loads(self.rfile.read(length))
            if self.path=='/api/settings':return self.send(200,settings_mutation(request))
            if self.path=='/api/pins':return self.send(200,pin_mutation(request))
            if self.path=='/api/pins/view':return self.send(200,pin_view(self.server,request))
            return self.send(200,response_payload(self.server,request))
        except SettingsConflict as error:
            return self.send(409,{'error':str(error)})
        except (ValueError,TypeError,KeyError):
            if self.path=='/api/settings':
                return self.send(400,{'error':'Проверь выбор бирж и комиссии: от 0 до значения меньше 100%, либо оставь поле пустым.'})
            return self.send(400,{'error':'Проверь сочетание, параметры просмотра и комиссии.'})
        except Exception:
            traceback.print_exc()
            if self.path=='/api/settings':
                return self.send(500,{'error':'Не удалось подтвердить сохранение настроек. Загрузи сохранённые значения.'})
            return self.send(500,{'error':'Не удалось выполнить запрос. Прежние карточки остаются на экране; закрепление не подтверждено.'})


def initial_datasets():
    """History is optional: gateway startup must not depend on diagnostic captures."""
    datasets=read_current_datasets(ROOT/'.local/live-card.json')
    for asset in ('BTC','ETH'):
        try:datasets[asset]=load_card(asset)
        except ValueError:pass
    return datasets


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port',type=int,default=55800)
    args=parser.parse_args()
    server=ThreadingHTTPServer(('127.0.0.1',args.port),Handler)
    server.settings_reader=fetch_settings
    server.datasets=initial_datasets(); server.dataset=server.datasets['BTC']; server.instance=secrets.token_hex(16); server.token=secrets.token_hex(32)
    CONTROL.parent.mkdir(parents=True,exist_ok=True)
    # Existing control state must be inspected by the launcher, never overwritten blindly.
    with CONTROL.open('x') as file:
        json.dump(dict(port=args.port,instance=server.instance,token=server.token,pid=os.getpid()),file)
    print(f'FundingScanner card ready: http://127.0.0.1:{args.port}',flush=True)
    try:
        server.serve_forever(poll_interval=.2)
    finally:
        server.server_close()
        if CONTROL.exists() and json.loads(CONTROL.read_text()).get('instance')==server.instance:
            CONTROL.unlink()


if __name__=='__main__':
    main()
