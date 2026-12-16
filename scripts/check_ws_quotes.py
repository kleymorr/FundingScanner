"""One bounded Binance quote-transport check; no REST, database, or price calculations."""
import argparse
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import ssl
import sys
import time
import uuid

import aiohttp
import certifi

ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.ws_diagnostics import exception_info,socket_details
from fundingscanner.ws_transport import ObservedWebSocketResponse,handshake_trace

URL='wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker'


async def run(seconds,directory,*,url=URL):
    directory.mkdir(parents=True,mode=0o700)
    journal=(directory/'events.jsonl').open('w',buffering=1)
    started=time.monotonic();deadline=started+seconds
    count=0;received_bytes=0;max_gap_ms=0;last_ns=None;max_lag_ms=0
    window=dict(count=0,bytes=0,first_received_at=None,last_received_at=None,max_gap_ms=0)
    connection_id=str(uuid.uuid4())
    parsed=__import__('urllib.parse',fromlist=['urlsplit']).urlsplit(url)
    class Sink:
        handshake_context={(parsed.hostname,parsed.path):dict(venue='binance',kind='quotes_isolated',attempt=1,connection_id=connection_id)}
        def observation(self,venue,source,payload,**extra):
            emit(source,payload)
    def emit(source,payload):
        journal.write(json.dumps(dict(source=source,received_at=datetime.now(timezone.utc).isoformat(),
            received_monotonic_ns=time.monotonic_ns(),payload=payload),default=str,separators=(',',':'))+'\n')
    def flush():
        nonlocal window
        emit('receive_window',window)
        window=dict(count=0,bytes=0,first_received_at=None,last_received_at=None,max_gap_ms=0)
    async def monitor():
        nonlocal max_lag_ms
        target=time.monotonic()+1;ticks=0
        while True:
            await asyncio.sleep(max(0,target-time.monotonic()))
            now=time.monotonic();lag=(now-target)*1000;max_lag_ms=max(max_lag_ms,lag)
            flush();ticks+=1
            if ticks%10==0:
                print(f'elapsed={now-started:.1f}s text_messages={count} bytes={received_bytes} lag_max_ms={max_lag_ms:.2f}',flush=True)
            target=now+1
    monitor_task=None;status='failed';phase='preflight';ws=None;error=None
    try:
        if shutil.disk_usage(directory).free<2*1024**3:raise RuntimeError('free_disk_below_2GiB')
        emit('started',dict(seconds=seconds,url=url,maximum_connections=1,rest=False,database=False,
                            retained_fields='transport counters/times/control events; no quote prices or full market frames'))
        monitor_task=asyncio.create_task(monitor())
        context=ssl.create_default_context(cafile=certifi.where())
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=context,limit=1),
            timeout=aiohttp.ClientTimeout(total=5),trust_env=False,ws_response_class=ObservedWebSocketResponse,
            trace_configs=[handshake_trace(Sink())]) as session:
            phase='handshake'
            async with asyncio.timeout(min(5,max(0,deadline-time.monotonic()))):
                ws=await session.ws_connect(url,autoping=False,timeout=aiohttp.ClientWSTimeout(ws_close=1),max_msg_size=2**20)
            emit('ws_connected',dict(connection_id=connection_id))
            async with ws:
                phase='receive'
                while time.monotonic()<deadline:
                    try:message=await ws.receive(timeout=min(5,deadline-time.monotonic()))
                    except TimeoutError:
                        if time.monotonic()>=deadline:break
                        emit('receive_timeout',dict(last_text_gap_ms=(time.monotonic_ns()-last_ns)/1e6 if last_ns else None))
                        continue
                    at=datetime.now(timezone.utc).isoformat();ns=time.monotonic_ns()
                    if message.type==aiohttp.WSMsgType.TEXT:
                        # Deliberately no JSON decoding/quote state/DB/compaction in the consumer.
                        size=len(message.data.encode());count+=1;received_bytes+=size
                        gap=(ns-last_ns)/1e6 if last_ns is not None else 0
                        max_gap_ms=max(max_gap_ms,gap);last_ns=ns
                        window['count']+=1;window['bytes']+=size
                        window['first_received_at']=window['first_received_at'] or at
                        window['last_received_at']=at;window['max_gap_ms']=max(window['max_gap_ms'],gap)
                        if received_bytes>64*1024**2:
                            status='traffic_limit';break
                    elif message.type==aiohttp.WSMsgType.PING:
                        await ws.pong(message.data);emit('ping_answered',dict(payload_bytes=len(message.data)))
                    elif message.type==aiohttp.WSMsgType.PONG:emit('pong_received',{})
                    elif message.type in (aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.CLOSED,aiohttp.WSMsgType.ERROR):
                        emit('ws_close_event',socket_details(ws,message));status='disconnected';break
                else:status='deadline_reached'
                if status=='failed' and time.monotonic()>=deadline:status='deadline_reached'
    except asyncio.CancelledError:
        status='interrupted';raise
    except Exception as exc:
        error=exception_info(exc);status='handshake_failed' if phase=='handshake' else 'failed'
        emit('exception',dict(phase=phase,exception=error))
    finally:
        if monitor_task:
            monitor_task.cancel();await asyncio.gather(monitor_task,return_exceptions=True)
        flush()
        if ws:emit('local_cleanup',dict(details=socket_details(ws),reason=status))
        result=dict(status=status,planned_seconds=seconds,elapsed_seconds=time.monotonic()-started,
            text_messages=count,text_bytes=received_bytes,max_text_gap_ms=max_gap_ms,event_loop_lag_max_ms=max_lag_ms,
            connection_attempts=1,automatic_reconnects=0,rest_requests=0,database_connections=0,
            retained_market_prices=False,exception=error,finished_at_utc=datetime.now(timezone.utc).isoformat())
        emit('finished',result);journal.flush();os.fsync(journal.fileno());journal.close()
        result['events_sha256']=hashlib.sha256((directory/'events.jsonl').read_bytes()).hexdigest()
        (directory/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    return result


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,required=True,choices=range(1,121),metavar='1..120')
    args=parser.parse_args()
    directory=ROOT/'var/transport-checks'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    print(directory,flush=True)
    result=asyncio.run(run(args.seconds,directory))
    print(json.dumps(result,indent=2),flush=True)
    return 0 if result['status']=='deadline_reached' else 2


if __name__=='__main__':raise SystemExit(main())
