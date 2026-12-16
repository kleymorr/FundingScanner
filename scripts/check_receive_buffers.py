"""Bounded loopback-only experiments: decoded queue backlog versus delayed source.

No configurable remote URL; no REST or PostgreSQL. No dependency monkeypatches.
"""
import argparse
import asyncio
from datetime import datetime,timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import time

import aiohttp
from aiohttp import web
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.ws_buffers import ReceiveBufferProbe
from fundingscanner.ws_transport import ObservedWebSocketResponse

async def exercise(mode):
    if mode not in ('paused_consumer','paused_consumer_high_water','delayed_before_send'):raise ValueError(mode)
    release=asyncio.Event();sent=asyncio.Event()
    count={'paused_consumer':400,'paused_consumer_high_water':1200,'delayed_before_send':1}[mode]
    server_times=[]
    async def handler(request):
        ws=web.WebSocketResponse();await ws.prepare(request)
        await release.wait()
        try:
            if mode=='delayed_before_send':
                created_ns=time.monotonic_ns();source_ms=int(time.time()*1000)
                await asyncio.sleep(.18)
                sent_ns=time.monotonic_ns();server_times.append(dict(created_ns=created_ns,sent_ns=sent_ns))
                await ws.send_json(dict(s='BTCUSDT',E=source_ms,T=source_ms,u=1,padding='X'*512))
            else:
                for i in range(count):
                    now=int(time.time()*1000)
                    await ws.send_json(dict(s='BTCUSDT',E=now,T=now,u=i+1,padding='X'*512))
            sent.set()
            async for _ in ws:pass
        except ConnectionError:pass
        return ws
    app=web.Application();app.router.add_get('/local-only',handler)
    runner=web.AppRunner(app,shutdown_timeout=.1);await runner.setup()
    site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
    url=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/local-only'
    snapshots=[];received=[];probe=ReceiveBufferProbe();ws=None
    def snap(label):
        value=probe.snapshot(ws);snapshots.append(dict(label=label,**value));return value
    started=time.monotonic()
    try:
        async with asyncio.timeout(4):
            async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
                ws=await session.ws_connect(url,autoping=False,timeout=aiohttp.ClientWSTimeout(ws_close=.2),max_msg_size=2**20)
                try:
                    if not snap('before_release')['supported']:raise RuntimeError('queue_layout_unavailable')
                    release.set()
                    if mode.startswith('paused_consumer'):
                        # Let aiohttp admit frames while THIS consumer yields.
                        # The loop and local server remain active.
                        async with asyncio.timeout(1):
                            while not snap('waiting_for_backlog')['queue_messages']:await asyncio.sleep(.002)
                        snap('pause_start');await asyncio.sleep(.18);snap('pause_end')
                    for i in range(count):
                        snap('before_receive')
                        message=await ws.receive(timeout=1)
                        receipt_ns=time.monotonic_ns();receipt_ms=int(time.time()*1000)
                        if message.type!=aiohttp.WSMsgType.TEXT:raise AssertionError('unexpected local frame')
                        payload=json.loads(message.data)
                        received.append(dict(u=payload['u'],source_ms=payload['E'],received_monotonic_ns=receipt_ns,arrival_age_ms=receipt_ms-payload['E']))
                        snap('after_receive')
                    snap('drained')
                finally:
                    async with asyncio.timeout(.5):await ws.close()
        assert [r['u'] for r in received]==list(range(1,count+1))
        assert snapshots[-1]['queue_messages']==0
        result=dict(result='PASS',mode=mode,aiohttp_version=aiohttp.__version__,queue_implementation=type(ws._reader).__module__+'.'+type(ws._reader).__name__,
            synthetic_messages_sent=count,synthetic_messages_received=len(received),observed_queue_peak_messages=max(x['queue_messages'] or 0 for x in snapshots),
            observed_queue_peak_accounted_bytes=max(x['queue_accounted_bytes'] or 0 for x in snapshots),
            observed_pause_reading=any(x['protocol_reading_paused'] for x in snapshots),
            observed_parser_stalled=any(x['parser_stalled_on_queue'] for x in snapshots),
            max_oldest_observed_lower_bound_ms=max((x['oldest_observed_age_lower_bound_ms'] for x in snapshots if x['oldest_observed_age_lower_bound_ms'] is not None),default=None),
            max_arrival_age_ms=max(x['arrival_age_ms'] for x in received),server_times=server_times,
            elapsed_seconds=time.monotonic()-started,snapshots=snapshots,selected_receipts=received,
            limitations=['Queue size is accounted payload plus per-message overhead, not process RSS or OS receive buffer.',
                'Observed oldest age is a LOWER BOUND since first observation; not exact enqueue-to-read time.',
                'An empty decoded queue does not rule out TLS, OS, parser, scheduling, or upstream delay.',
                'Synthetic sub-second delay is for isolating mechanisms, not changing the 6-second market freshness gate.'])
        return result
    finally:
        release.set();await runner.cleanup()

def main():
    os.umask(0o077);parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    args.output.mkdir(parents=True,mode=0o700,exist_ok=False)
    async def experiments():return [await exercise(mode) for mode in ('paused_consumer','paused_consumer_high_water','delayed_before_send')]
    results=asyncio.run(experiments())
    for result in results:
        (args.output/(result['mode']+'.json')).write_text(json.dumps(result,indent=2)+'\n')
    report=dict(result='PASS',market_calls=0,database_connections=0,external_network_connections=0,
        cases=[{k:v for k,v in result.items() if k not in ('snapshots','selected_receipts','limitations')} for result in results],
        artifact_sha256={path.name:hashlib.sha256(path.read_bytes()).hexdigest() for path in args.output.glob('*.json')})
    (args.output/'result.json').write_text(json.dumps(report,indent=2)+'\n');print(json.dumps(report,indent=2))
if __name__=='__main__':main()
