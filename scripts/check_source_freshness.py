"""Bounded timestamp-only quote receiver using the main collector's fixed clock."""
import argparse
from contextlib import asynccontextmanager
import asyncio
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import ssl
import sys
import time

import aiohttp
import certifi
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.source_comparison import FreshnessObserver,read_snapshot
from fundingscanner.ws_diagnostics import exception_info,socket_details
from fundingscanner.ws_transport import ObservedWebSocketResponse
from fundingscanner.ws_buffers import BufferDiagnostics
URL='wss://fstream.binance.com/public/stream?streams=btcusdt@bookTicker/ethusdt@bookTicker'

async def run(seconds,directory,snapshot_path,*,url=URL,checkpoint_period=1,buffer_period=1):
    snapshot,digest=read_snapshot(snapshot_path)
    directory.mkdir(parents=True,mode=0o700)
    journal=(directory/'events.jsonl').open('x',buffering=1)
    observer=FreshnessObserver(snapshot['binance_clock'])
    buffer_diagnostic=BufferDiagnostics();buffers_active=False;next_buffer_sample=None
    started=time.monotonic();deadline=min(started+seconds,snapshot['deadline_monotonic_ns']/1e9)
    journal_bytes=0;frames=0;traffic=0;ws=None;monitor_task=None;status='failed';error=None;max_lag=0
    def emit(source,payload):
        nonlocal journal_bytes
        text=json.dumps(dict(source=source,received_at=datetime.now(timezone.utc).isoformat(),received_monotonic_ns=time.monotonic_ns(),payload=payload),separators=(',',':'))+'\n'
        size=len(text.encode());
        if journal_bytes+size>8*1024**2:raise RuntimeError('journal_limit_8MiB')
        journal.write(text);journal_bytes+=size
    def record_buffer(phase):emit('ws_buffer_sample',buffer_diagnostic.sample(ws,phase))
    def checkpoint():emit('timestamp_checkpoint',observer.checkpoint(int(datetime.now(timezone.utc).timestamp()*1000),time.monotonic_ns()))
    async def monitor():
        nonlocal max_lag,next_buffer_sample
        target=time.monotonic()+checkpoint_period
        while True:
            await asyncio.sleep(max(0,target-time.monotonic()))
            measured=time.monotonic();max_lag=max(max_lag,(measured-target)*1000)
            checkpoint()
            if buffers_active and measured>=next_buffer_sample and measured<deadline:
                record_buffer('periodic');next_buffer_sample=time.monotonic()+buffer_period
            if shutil.disk_usage(directory).free<2*1024**3:raise RuntimeError('free_disk_below_2GiB')
            target=time.monotonic()+checkpoint_period
    @asynccontextmanager
    async def bounded_socket():
        nonlocal buffers_active
        try:
            yield
        finally:
            observer.active=False;buffers_active=False
            record_buffer('before_cleanup')
            emit('before_cleanup',socket_details(ws))
            try:
                async with asyncio.timeout(1):await ws.close()
            except TimeoutError:emit('cleanup_timeout',dict(limit_seconds=1))
    try:
        if shutil.disk_usage(directory).free<2*1024**3:raise RuntimeError('free_disk_below_2GiB')
        emit('started',dict(seconds_limit=seconds,deadline_monotonic_ns=int(deadline*1e9),clock_sha256=digest,
             main_run_id=snapshot['main_run_id'],clock=snapshot['binance_clock'],maximum_connections=1,
             retained_fields='E,T,u,UTC/monotonic receipt witnesses and 1s windows; no prices or full frames',rest_requests=0,database_connections=0))
        context=ssl.create_default_context(cafile=certifi.where())
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=context,limit=1),timeout=aiohttp.ClientTimeout(total=5),trust_env=False,ws_response_class=ObservedWebSocketResponse) as session:
            async with asyncio.timeout(min(5,max(0,deadline-time.monotonic()))):
                ws=await session.ws_connect(url,autoping=False,timeout=aiohttp.ClientWSTimeout(ws_close=1),max_msg_size=2**20)
            observer.active=True;buffers_active=True;next_buffer_sample=time.monotonic()+buffer_period
            emit('ws_connected',{});record_buffer('connected');checkpoint()
            monitor_task=asyncio.create_task(monitor())
            async with bounded_socket():
                while time.monotonic()<deadline:
                    if monitor_task.done():raise monitor_task.exception() or RuntimeError('monitor_ended')
                    try:message=await ws.receive(timeout=min(1,max(.0001,deadline-time.monotonic())))
                    except TimeoutError:continue
                    received_ns=time.monotonic_ns();received_ms=int(datetime.now(timezone.utc).timestamp()*1000)
                    if message.type==aiohttp.WSMsgType.TEXT:
                        frames+=1;traffic+=len(message.data.encode())
                        if traffic>64*1024**2:raise RuntimeError('traffic_limit_64MiB')
                        observer.receive(json.loads(message.data),received_ms,received_ns)
                    elif message.type==aiohttp.WSMsgType.PING:
                        async with asyncio.timeout(min(1,max(.0001,deadline-time.monotonic()))):await ws.pong(message.data)
                        emit('ping_answered',dict(payload_bytes=len(message.data)))
                    elif message.type==aiohttp.WSMsgType.PONG:emit('pong_received',{})
                    elif message.type in (aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.CLOSED,aiohttp.WSMsgType.ERROR):
                        emit('ws_close_event',socket_details(ws,message));status='disconnected';break
                else:status='deadline_reached'
    except asyncio.CancelledError:
        status='interrupted';raise
    except Exception as exc:
        error=exception_info(exc);emit('exception',error)
    finally:
        # Mark receipt ended before closing, and bound the whole close operation.
        observer.active=False
        if monitor_task:
            if monitor_task.done() and not monitor_task.cancelled() and monitor_task.exception() is not None:
                status='failed'
                error=error or exception_info(monitor_task.exception())
                emit('monitor_failed',exception_info(monitor_task.exception()))
            monitor_task.cancel();await asyncio.gather(monitor_task,return_exceptions=True)
        checkpoint()
        result=dict(version=1,ws_buffer_diagnostics_version=1,ws_buffer_metrics=buffer_diagnostic.summary(),status=status,elapsed_seconds=time.monotonic()-started,text_frames=frames,text_bytes=traffic,
            selected_frames=sum(observer.counts.values()),selected_by_symbol=observer.counts,rejected=observer.rejected,
            clock_sha256=digest,main_run_id=snapshot['main_run_id'],event_loop_lag_max_ms=max_lag,
            connection_attempts=1,automatic_reconnects=0,rest_requests=0,database_connections=0,exception=error)
        emit('finished',result);journal.flush();os.fsync(journal.fileno());journal.close()
        result['events_sha256']=hashlib.sha256((directory/'events.jsonl').read_bytes()).hexdigest()
        (directory/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    return result

async def cli_run(seconds,output,snapshot):
    loop=asyncio.get_running_loop();task=asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM,task.cancel)
    return await run(seconds,output,snapshot)

def main():
    os.umask(0o077);parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,required=True,choices=range(1,121),metavar='1..120')
    parser.add_argument('--clock-snapshot',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();result=asyncio.run(cli_run(args.seconds,args.output,args.clock_snapshot));print(json.dumps(result,indent=2))
    return 0 if result['status']=='deadline_reached' else 2
if __name__=='__main__':raise SystemExit(main())
