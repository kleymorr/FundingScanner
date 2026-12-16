"""Local stale-stream recovery and evidence before aiohttp cleanup overwrites it."""
import asyncio
from datetime import datetime,timezone,timedelta
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock,patch

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe,run_limits
from fundingscanner.ws_diagnostics import socket_details
from fundingscanner.ws_transport import ObservedWebSocketResponse,reader_close_evidence


class EvidenceTests(unittest.TestCase):
    def test_reader_inspection_is_read_only_and_version_gated(self):
        reader=SimpleNamespace(is_eof=lambda:True,exception=lambda:ValueError('original cause'))
        ws=SimpleNamespace(_reader=reader,_writer=SimpleNamespace(transport=SimpleNamespace(is_closing=lambda:True)))
        d=reader_close_evidence(ws)
        self.assertTrue(d['supported']);self.assertTrue(d['reader_eof'])
        self.assertEqual(d['reader_exception']['type'],'ValueError');self.assertTrue(d['transport_is_closing'])
        self.assertIs(ws._reader,reader)
        with patch('fundingscanner.ws_transport.aiohttp.__version__','unsupported'):
            d=reader_close_evidence(ws)
        self.assertFalse(d['supported']);self.assertIsNone(d['reader_eof'])
        self.assertEqual(d['unavailable_reason'],'unverified_aiohttp_version')

    def test_reader_failure_and_missing_transport_are_explicit(self):
        d=reader_close_evidence(object())
        self.assertFalse(d['supported']);self.assertIsNone(d['reader_eof'])
        ws=SimpleNamespace(_reader=SimpleNamespace(is_eof=lambda:False,exception=lambda:None))
        d=reader_close_evidence(ws)
        self.assertTrue(d['supported']);self.assertIsNone(d['transport_is_closing'])


class StaleEOFTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):self.probe=Probe(120)
        self.probe.clock={v:dict(offset_ms=0,uncertainty_ms=1) for v in ('binance','bybit')}
        self.runner=None;self.details=[]
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.probe.journal.flush()
        folder=os.environ.get('FUNDINGSCANNER_STALE_EOF_ARTIFACTS')
        if folder:
            p=Path(folder);p.mkdir(parents=True,exist_ok=True)
            (p/(self._testMethodName+'.jsonl')).write_bytes((self.probe.directory/'accepted.jsonl').read_bytes())
            (p/(self._testMethodName+'.json')).write_text(json.dumps(self.details,indent=2)+'\n')
        self.probe.journal.close();self.temp.cleanup()
    def events(self,source):
        return [r['data']['selected_payload'] for r in map(json.loads,(self.probe.directory/'accepted.jsonl').read_text().splitlines()) if r['data'].get('source')==source]
    async def serve(self,routes):
        app=web.Application()
        for path,handler in routes.items():app.router.add_get(path,handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
    async def test_eof_reader_fact_survives_secondary_close_failure(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            request.transport.abort();return ws
        base=await self.serve({'/ws':handler})
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            async with session.ws_connect(base+'/ws') as ws:
                d=socket_details(ws,await ws.receive(timeout=1));first=d['first_local_close']
                await ws.close()
                self.assertEqual(first,ws.first_close_context)
        self.details.append(d)
        self.assertEqual(d['message_type'],'CLOSED');self.assertEqual(d['close_code'],1006)
        self.assertTrue(first['reader_before_close']['supported']);self.assertTrue(first['reader_before_close']['reader_eof'])
        self.assertIsNone(first['reader_before_close']['reader_exception'])
        self.assertIsNone(first['exception_before']);self.assertEqual(first['close_code_before'],1000)
        self.assertEqual(d['transport_exception']['type'],'ClientConnectionResetError')
        self.assertNotIn('peer_close_code',d)

    async def test_original_reader_error_survives_overwritten_socket_exception(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        base=await self.serve({'/ws':handler})
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            async with session.ws_connect(base+'/ws') as ws:
                ws._reader.set_exception(ValueError('synthetic original read error'))
                with patch.object(ws._writer,'close',new=AsyncMock(side_effect=aiohttp.ClientConnectionResetError('synthetic secondary close error'))):
                    d=socket_details(ws,await ws.receive(timeout=1))
        self.details.append(d)
        self.assertEqual(d['transport_exception']['type'],'ClientConnectionResetError')
        first=d['first_local_close'];self.assertEqual(first['exception_before']['type'],'ValueError')
        self.assertEqual(first['reader_before_close']['reader_exception']['type'],'ValueError')
        self.assertEqual(d['message_exception']['type'],'ValueError');self.assertNotIn('peer_close_code',d)

    async def test_optional_snapshot_failure_does_not_prevent_peer_close(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            await ws.close(code=1012,message=b'maintenance');return ws
        base=await self.serve({'/ws':handler})
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            async with session.ws_connect(base+'/ws') as ws:
                with patch('fundingscanner.ws_transport.aiohttp.__version__','unsupported'):
                    d=socket_details(ws,await ws.receive(timeout=1))
        self.details.append(d)
        self.assertEqual(d['peer_close_code'],1012);self.assertEqual(d['peer_close_reason'],'maintenance')
        self.assertFalse(d['first_local_close']['reader_before_close']['supported'])

    async def test_stale_traffic_reconnects_but_new_socket_needs_fresh_data(self):
        p=self.probe;calls=0;second_old=asyncio.Event();release=asyncio.Event()
        p.limits.update(ws_attempts_per_channel=2,ws_unconfirmed_reconnect_seconds=.1,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        p.first_request=time.monotonic();p.deadline=p.first_request+3
        original=p.message
        def observe(venue,kind,body,*args,**kwargs):
            original(venue,kind,body,*args,**kwargs)
            if kind=='quotes' and calls==2 and not release.is_set():second_old.set()
        async def quotes(request):
            nonlocal calls
            calls+=1;attempt=calls;ws=web.WebSocketResponse();await ws.prepare(request)
            async def send():
                try:
                    while not ws.closed:
                        now=int(datetime.now(timezone.utc).timestamp()*1000)
                        source=now if attempt==2 and release.is_set() else now-60000
                        for symbol in ('BTCUSDT','ETHUSDT'):
                            await ws.send_json({'data':{'s':symbol,'E':source,'T':source,'b':'100','a':'101','st':1}})
                        await asyncio.sleep(.003)
                except ConnectionError:pass
            task=asyncio.create_task(send())
            try:
                async for _ in ws:pass
            finally:task.cancel();await asyncio.gather(task,return_exceptions=True)
            return ws
        async def funding(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async def send():
                try:
                    while not ws.closed:
                        now=int(datetime.now(timezone.utc).timestamp()*1000)
                        for symbol in ('BTCUSDT','ETHUSDT'):
                            await ws.send_json({'data':{'s':symbol,'E':now,'r':'0','T':now+28800000,'st':1}})
                        await asyncio.sleep(.003)
                except ConnectionError:pass
            task=asyncio.create_task(send())
            try:
                async for _ in ws:pass
            finally:task.cancel();await asyncio.gather(task,return_exceptions=True)
            return ws
        base=await self.serve({'/quotes':quotes,'/funding':funding})
        tasks=[]
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            with patch.object(p,'message',side_effect=observe):
                tasks=[asyncio.create_task(p.websocket(session,'binance',kind,base+'/'+kind)) for kind in ('quotes','funding')]
                try:
                    await asyncio.wait_for(second_old.wait(),2)
                    self.assertTrue(self.events('ws_freshness_watchdog'))
                    self.assertNotIn(('binance','BTCUSDT','quotes'),p.fresh_market_confirmations)
                    self.assertFalse([e for e in self.events('ws_channel_data_ready') if e['kind']=='quotes'])
                    state=p.states['binance','BTCUSDT','quotes']
                    self.assertIn('source_age_exceeds_6s',state.quality('quotes',int(datetime.now(timezone.utc).timestamp()*1000),0,1))
                    before=p.sources['binance:binance_funding'];release.set()
                    async with asyncio.timeout(1):
                        while not any(e['kind']=='quotes' and e['attempt']==2 for e in self.events('ws_channel_data_ready')):await asyncio.sleep(.001)
                        while p.sources['binance:binance_funding']<=before:await asyncio.sleep(.001)
                    self.assertFalse(p.stop.is_set());self.assertIsNone(p.reason)
                    self.assertEqual(p.ws_channels['binance:funding']['attempts'],1)
                    self.assertEqual(p.ws_channels['binance:funding']['failures'],0)
                    self.assertEqual(p.ws_channels['binance:quotes']['failures'],1)
                    self.assertFalse(state.quality('quotes',int(datetime.now(timezone.utc).timestamp()*1000),0,1))
                    self.details.append(dict(quote_attempts=calls,funding_attempts=1,watchdog_threshold_test_seconds=.1,production_threshold_seconds=run_limits(120,'compact')['ws_unconfirmed_reconnect_seconds'],new_socket_stale_until_fresh=True,funding_continues=True))
                    p.deadline=time.monotonic();await asyncio.wait_for(asyncio.gather(*tasks),1)
                finally:
                    release.set()
                    for task in tasks:task.cancel()
                    await asyncio.gather(*tasks,return_exceptions=True)

    async def test_six_second_own_age_and_fifteen_second_confirmation_timer_differ(self):
        p=self.probe;at=datetime.now(timezone.utc);now=int(at.timestamp()*1000);key=('binance','BTCUSDT','quotes')
        def message(age_ms,ns,received=at):
            wall=int(received.timestamp()*1000);source=wall-age_ms
            p.message('binance','quotes',{'data':{'s':'BTCUSDT','E':source,'T':source,'b':'100','a':'101','st':1}},None,received_monotonic_ns=ns,received_at=received)
        message(4000,10**9)
        self.assertEqual(p.fresh_market_confirmations[key],10**9)
        self.assertFalse(p.states[key].quality('quotes',now,0,1))
        # Advancing wall/source monotonically: event source progresses but still old.
        later=at+timedelta(seconds=10);message(7000,11*10**9,later)
        self.assertEqual(p.fresh_market_confirmations[key],10**9)
        self.assertIn('source_age_exceeds_6s',p.states[key].quality('quotes',now+10000,0,1))
        self.assertEqual(p.ws_confirmation_ages('binance','quotes',0,15*10**9)['BTCUSDT:quotes'],14)
        self.assertEqual(p.ws_confirmation_ages('binance','quotes',0,16*10**9)['BTCUSDT:quotes'],15)
        message(0,17*10**9,later+timedelta(seconds=1))
        self.assertEqual(p.fresh_market_confirmations[key],17*10**9)
        self.details.append(dict(own_age_4s_confirms=True,own_age_7s_does_not_confirm=True,production_watchdog_seconds=15))

if __name__=='__main__':unittest.main()
