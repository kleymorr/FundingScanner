"""Finite two-lane quote diagnostic. No database, trading, UI or tick journal."""
import argparse
import asyncio
from collections import Counter
from datetime import datetime,timezone
import json
from pathlib import Path
import random
import signal
import time
from types import SimpleNamespace
import uuid

import aiohttp
import certifi
import ssl

from .scope import BASELINE_SYMBOLS as SYMBOLS
from .model import State,normalize
from .close_evidence import select,SCHEMA
from .ws_diagnostics import socket_details
from .ws_transport import ObservedWebSocketResponse
from .collector_control import CollectorControl
from .ws_recovery import backoff_seconds,recoverable_ws_error

ROOT=Path(__file__).resolve().parents[1]
LANES={'small':SYMBOLS[:2],'wide':SYMBOLS}
# Alternate the fixed scope to put BTC and ETH in different groups.
SPLIT_LANES={'combined':SYMBOLS,'group_a':SYMBOLS[::2],'group_b':SYMBOLS[1::2]}

def comparison_layout(profile,attempt_limit):
    if profile=='scope':return LANES,{name:attempt_limit for name in LANES}
    if profile!='split' or attempt_limit<2:raise ValueError('invalid_comparison_profile')
    # Six openings per scheme: six combined, three per group. No unbounded fan-out.
    return SPLIT_LANES,{'combined':attempt_limit,'group_a':attempt_limit//2,'group_b':attempt_limit-attempt_limit//2}

def split_scores(rows):
    symbols={s:{'total':len(rows),'combined_usable':0,'split_usable':0,'both_usable':0} for s in SYMBOLS}
    schemes={name:{'symbol_points_total':len(rows)*len(SYMBOLS),'symbol_points_usable':0,'all_symbols_usable_checkpoints':0,'checkpoints_total':len(rows)} for name in ('combined','split')}
    for row in rows:
        good={'combined':0,'split':0}
        for symbol,counts in symbols.items():
            group='group_a' if symbol in SPLIT_LANES['group_a'] else 'group_b'
            combined=not row['lanes']['combined'][symbol]['reasons']
            split=not row['lanes'][group][symbol]['reasons']
            counts['combined_usable']+=combined;counts['split_usable']+=split;counts['both_usable']+=combined and split
            good['combined']+=combined;good['split']+=split
        for name,n in good.items():
            schemes[name]['symbol_points_usable']+=n
            schemes[name]['all_symbols_usable_checkpoints']+=n==len(SYMBOLS)
    return {'symbols':symbols,'schemes':schemes}


def utc():return datetime.now(timezone.utc).isoformat()
def endpoint(symbols):return 'wss://fstream.binance.com/public/stream?streams='+'/'.join(s.lower()+'@bookTicker' for s in symbols)

async def calibrate(session):
    start=time.time_ns()/1e6;mono=time.monotonic()
    async with session.get('https://fapi.binance.com/fapi/v1/time',timeout=aiohttp.ClientTimeout(total=5)) as response:
        response.raise_for_status();body=await response.json()
    end=time.time_ns()/1e6;rtt=(time.monotonic()-mono)*1000
    server=body.get('serverTime')
    if type(server) is not int or server<=0:raise ValueError('invalid_server_time')
    return dict(offset_ms=server-(start+end)/2,uncertainty_ms=rtt/2+1,rtt_ms=rtt)

async def compare(session,seconds,clock,stop,*,urls=None,period=1,attempt_limit=6,watchdog=15,backoff_base=2,backoff_cap=120,profile='scope'):
    """Also accepts local URLs and short durations for offline transport tests."""
    if not 0<seconds<=120 or period<=0 or attempt_limit not in range(1,7):raise ValueError('invalid_limits')
    if any(type(clock.get(k)) not in (int,float) or not __import__('math').isfinite(clock[k]) for k in ('offset_ms','uncertainty_ms')) or clock['uncertainty_ms']<0:raise ValueError('invalid_clock')
    lanes,attempt_limits=comparison_layout(profile,attempt_limit)
    started=time.monotonic();deadline=started+seconds
    states={name:{s:State() for s in symbols} for name,symbols in lanes.items()}
    rows=[];result={name:dict(symbols=list(symbols),attempts=[],messages=0,failures=0,consecutive_failures=0,rejected=Counter()) for name,symbols in lanes.items()}
    async def pause(delay):
        try:await asyncio.wait_for(stop.wait(),min(delay,max(0,deadline-time.monotonic())))
        except TimeoutError:pass
    async def lane(name,symbols):
        lane_result=result[name];seq=0
        for attempt in range(1,attempt_limits[name]+1):
            if stop.is_set() or time.monotonic()>=deadline:break
            ws=None;connected=None;closure={};reason='deadline';healthy=None
            last_fresh={};phase='handshake';record={'attempt':attempt,'started_at':utc(),'start_seconds':time.monotonic()-started}
            lane_result['attempts'].append(record)
            try:
                async with asyncio.timeout(min(5,max(.001,deadline-time.monotonic()))):
                    ws=await session.ws_connect((urls or {}).get(name) or endpoint(symbols),autoping=False,max_msg_size=2**20,timeout=aiohttp.ClientWSTimeout(ws_close=1))
                connected=time.monotonic();record['connected_seconds']=connected-started
                while not stop.is_set() and time.monotonic()<deadline:
                    phase='receive';now=time.monotonic()
                    if any(now-last_fresh.get(s,connected)>=watchdog for s in symbols):
                        reason='freshness_watchdog';raise ConnectionError('freshness_watchdog')
                    if any(now-last_fresh.get(s,connected)>6 for s in symbols):healthy=None
                    try:msg=await ws.receive(timeout=min(5,max(.001,deadline-now)))
                    except TimeoutError:continue
                    if msg.type==aiohttp.WSMsgType.PING:
                        await ws.pong(msg.data);continue
                    if msg.type==aiohttp.WSMsgType.PONG:continue
                    if msg.type in (aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.CLOSED,aiohttp.WSMsgType.ERROR):
                        closure=socket_details(ws,msg);phase='close_event';reason='transport_closed';raise ConnectionError('transport_closed')
                    if msg.type!=aiohttp.WSMsgType.TEXT:continue
                    seq+=1;lane_result['messages']+=1
                    if seq>2_000_000:phase='process_text';raise ValueError('input_limit')
                    phase='process_text';payload=json.loads(msg.data);payload=payload.get('data',payload)
                    s=payload.get('s')
                    if s not in symbols:lane_result['rejected']['unselected']+=1;continue
                    if payload.get('st',1)!=1:lane_result['rejected']['non_UM']+=1;continue
                    values=normalize('binance_quotes',payload)
                    if any(values.get(k) is None for k in ('bid','ask')):lane_result['rejected']['missing_prices']+=1;continue
                    received=time.time_ns()//1_000_000
                    accepted,why=states[name][s].update(values,payload.get('E'),received,seq,'event')
                    if not accepted:lane_result['rejected'][why]+=1
                    elif not states[name][s].quality('quotes',received,clock['offset_ms'],clock['uncertainty_ms']):last_fresh[s]=time.monotonic()
                    now=time.monotonic()
                    if all(s in last_fresh and now-last_fresh[s]<=6 for s in symbols):
                        healthy=healthy or now
                        if now-healthy>=60:lane_result['consecutive_failures']=0
                    else:healthy=None
                reason='user_stop' if stop.is_set() else 'deadline'
            except asyncio.CancelledError:
                reason='cancelled';raise
            except Exception as exc:
                lane_result['failures']+=1;lane_result['consecutive_failures']+=1
                record['error_type']=type(exc).__name__
                if reason=='deadline':reason='request_error'
                if not recoverable_ws_error(exc,phase,closure):
                    record['fatal']=True
            finally:
                if ws is not None:
                    # Save the original failure evidence before local cleanup.
                    closure=closure or socket_details(ws)
                    try:await asyncio.wait_for(ws.close(),1)
                    except Exception:record['cleanup_incomplete']=True
                record.update(reason=reason,ended_seconds=time.monotonic()-started,
                    connected_duration_seconds=time.monotonic()-connected if connected is not None else None,
                    details=select(closure,SCHEMA))
                for state in states[name].values():state.disconnect()
            if reason in ('deadline','user_stop','cancelled') or record.get('fatal'):break
            delay=backoff_seconds(lane_result['consecutive_failures'],backoff_base,backoff_cap,random.random() if backoff_base else 0)
            record['retry_delay_seconds']=delay
            if delay>=deadline-time.monotonic():record['retry_skipped']='deadline';break
            await pause(delay)
    async def sample():
        while not stop.is_set() and time.monotonic()<deadline:
            now=time.time_ns()//1_000_000
            rows.append({'elapsed_seconds':time.monotonic()-started,'lanes':{name:{s:dict(reasons=state.quality('quotes',now,clock['offset_ms'],clock['uncertainty_ms']),source_ms=state.source_ms,received_ms=state.received_ms) for s,state in lane_states.items()} for name,lane_states in states.items()}})
            await pause(period)
    await asyncio.gather(sample(),*(lane(name,symbols) for name,symbols in lanes.items()))
    shared={symbol:{'total':len(rows),'small_usable':0,'wide_usable':0,'both_usable':0} for symbol in (LANES['small'] if profile=='scope' else ())}
    for row in rows:
        for symbol,counts in shared.items():
            small=not row['lanes']['small'][symbol]['reasons'];wide=not row['lanes']['wide'][symbol]['reasons']
            counts['small_usable']+=small;counts['wide_usable']+=wide;counts['both_usable']+=small and wide
    return dict(version=1 if profile=='scope' else 2,profile=profile,scheme_comparison=split_scores(rows) if profile=='split' else None,planned_seconds=seconds,elapsed_seconds=time.monotonic()-started,stop_requested=stop.is_set(),clock=clock,lanes=result,shared_checkpoints=shared,checkpoints=rows,database_connections=0,tick_history=False,
        limits=dict(attempts_per_lane=attempt_limit if profile=='scope' else attempt_limits,max_total_openings=sum(attempt_limits.values()),attempts_per_scheme=attempt_limit if profile=='split' else None,watchdog_seconds=watchdog,healthy_reset_seconds=60,backoff_base_seconds=backoff_base,backoff_cap_seconds=backoff_cap,checkpoint_seconds=period))

async def run_cli(seconds,profile='scope'):
    comparison_layout(profile,6)
    # Shared control lock prevents overlap with the main collector; probe-stop works.
    with CollectorControl(ROOT/'.local') as control:
        directory=ROOT/'var/comparisons'/(profile+'-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ'))
        directory.mkdir(parents=True,mode=0o700)
        stop=asyncio.Event();run_id=uuid.uuid4();reason=None
        def finish(value):
            nonlocal reason
            reason=value;stop.set()
        owner=SimpleNamespace(run_id=run_id,duration=seconds,directory=directory,stop=stop,finish_early=finish)
        control.publish(owner);watch=asyncio.create_task(control.watch(owner))
        loop=asyncio.get_running_loop()
        for sig in (signal.SIGINT,signal.SIGTERM):loop.add_signal_handler(sig,finish,'signal_stop')
        report={'run_id':str(run_id),'started_at':utc(),'status':'incomplete'}
        print(directory,flush=True)
        try:
            context=ssl.create_default_context(cafile=certifi.where())
            async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=context),ws_response_class=ObservedWebSocketResponse) as session:
                clock=await calibrate(session)
                if stop.is_set():report['stop_requested']=True
                else:report.update(await compare(session,seconds,clock,stop,**({'profile':profile} if profile!='scope' else {})))
            report['status']='stopped' if stop.is_set() else 'complete'
        except Exception as exc:report['error_type']=type(exc).__name__
        finally:
            watch.cancel();await asyncio.gather(watch,return_exceptions=True)
            for sig in (signal.SIGINT,signal.SIGTERM):loop.remove_signal_handler(sig)
            report.update(finished_at=utc(),stop_reason=reason)
            (directory/'result.json').write_text(json.dumps(report,indent=2)+'\n')
        return 0 if report['status']=='complete' else 2

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,choices=(120,),required=True)
    parser.add_argument('--profile',choices=('scope','split'),default='scope')
    args=parser.parse_args()
    return asyncio.run(run_cli(args.seconds,args.profile))

if __name__=='__main__':raise SystemExit(main())
