import asyncio
from datetime import datetime,timezone
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
import aiohttp
from aiohttp import web
from fundingscanner.close_evidence import CloseEvidence
from fundingscanner.probe import Probe
from fundingscanner.ws_transport import ObservedWebSocketResponse
from fundingscanner.ws_diagnostics import socket_details

class BoundedEvidenceTests(unittest.TestCase):
    def test_bound_counts_allowlist_sanitization_and_copy(self):
        c=CloseEvidence()
        p=dict(kind='quotes',phase='close_event',peer_close_code=1012,
            peer_close_reason='token=SECRET; https://example.com/private 192.0.2.1',
            exception={'type':'ConnectionError','message':'Bearer PRIVATE','cause':{'type':'OSError','message':'PRIVATE'}},
            bid='PRICE_NOT_TO_STORE',headers={'Authorization':'SECRET'},data='RAW_FRAME')
        for i in range(1000):c.capture('binance',dict(source='ws_error',selected_payload=p,received_at=datetime.now(timezone.utc),connection_id=str(i)))
        export=c.export();row=export['channels']['binance:quotes']
        self.assertEqual(row['observed'],1000);self.assertEqual(row['dropped'],980);self.assertEqual(len(row['events']),20)
        serialized=json.dumps(export)
        for item in ('SECRET','PRIVATE','PRICE_NOT_TO_STORE','RAW_FRAME','192.0.2.1','example.com'):self.assertNotIn(item,serialized)
        p['peer_close_code']=1;self.assertEqual(row['events'][-1]['details']['peer_close_code'],1012)
        row['events'].clear();self.assertEqual(len(c.export()['channels']['binance:quotes']['events']),20)
        self.assertTrue(all(len(json.dumps(v).encode())<=c.MAX_EVENT_BYTES for v in c.export()['channels']['binance:quotes']['events']))
    def test_oversized_details_truncation_is_explicit(self):
        c=CloseEvidence();c.MAX_EVENT_BYTES=512
        payload={'kind':'quotes','phase':'receive','peer_close_reason':'x'*500,
            'exception':{'type':'x'*500,'cause':{'type':'y'*500,'cause':{'type':'z'*500}}}}
        c.capture('binance',dict(source='ws_error',selected_payload=payload))
        row=c.export()['channels']['binance:quotes']
        self.assertEqual(row['truncated'],1);self.assertTrue(row['events'][0]['details_truncated'])
        self.assertLessEqual(len(json.dumps(row['events'][0]).encode()),512)
    def test_market_and_unknown_channels_ignored(self):
        c=CloseEvidence()
        for source,venue,kind in [('binance_quotes','binance','quotes'),('ws_error','unexpected','quotes'),('ws_error','bybit','quotes')]:
            c.capture(venue,dict(source=source,selected_payload={'kind':kind,'bid':'1'}))
        self.assertEqual(sum(v['observed'] for v in c.export()['channels'].values()),0)

class LocalCloseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):self.p=Probe(1,'latest')
        self.p.exchanges={'binance':1,'bybit':2}
        self.p.first_request=time.monotonic();self.p.deadline=self.p.first_request+1
        self.p.limits.update(ws_attempts_per_channel=1,ws_unconfirmed_reconnect_seconds=.035)
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.p.journal.close();self.temp.cleanup()
    def events(self):return self.p.close_evidence.export()['channels']['binance:quotes']['events']
    async def serve(self,handler):
        app=web.Application();app.router.add_get('/ws',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.05);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return 'http://127.0.0.1:'+str(site._server.sockets[0].getsockname()[1])+'/ws'
    def session(self):return aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse)
    async def test_peer_close_retains_original_code_and_cleanup_separately(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.close(code=1012,message=b'maintenance');return ws
        url=await self.serve(handler)
        async with self.session() as session:await self.p.websocket(session,'binance','quotes',url)
        close=next(v for v in self.events() if v['source']=='ws_close_event')
        self.assertEqual(close['details']['peer_close_code'],1012)
        self.assertEqual(close['details']['first_local_close']['close_code_before'],1012)
        self.assertEqual(close['details']['peer_close_reason'],'maintenance')
        self.assertTrue(any(v['source']=='ws_disconnected' for v in self.events()))
        summary=self.p.summary('complete');self.assertEqual(summary['ws_close_evidence']['channels']['binance:quotes']['observed'],3)
        self.assertEqual(self.p.seq,0);self.assertFalse((self.p.directory/'accepted.jsonl').exists())
    async def test_eof_is_not_invented_peer_close(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);request.transport.abort();return ws
        url=await self.serve(handler)
        async with self.session() as session:await self.p.websocket(session,'binance','quotes',url)
        event=next(v for v in self.events() if v['source']=='ws_close_event')
        self.assertEqual(event['details']['message_type'],'CLOSED');self.assertNotIn('peer_close_code',event['details'])
        before=event['details']['first_local_close'];self.assertTrue(before['during_receive'])
        self.assertTrue(before['reader_before_close']['reader_eof'])
        self.assertEqual(before['close_code_before'],1000)
        self.assertEqual(event['details']['close_code'],1006)
    async def test_receive_timeout_retained_without_claiming_peer_disconnect(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await asyncio.sleep(.07);return ws
        url=await self.serve(handler)
        async with self.session() as session:
            async with session.ws_connect(url,autoping=False) as ws:
                with self.assertRaises(TimeoutError):await ws.receive(timeout=.01)
                self.assertFalse(ws.closed)
                self.p.observation('binance','ws_receive_timeout',{'kind':'quotes'},transport='internal')
        event=self.events()[0];self.assertEqual(event['source'],'ws_receive_timeout')
        self.assertNotIn('peer_close_code',event['details'])
    async def keepalive(self,request):
        ws=web.WebSocketResponse();await ws.prepare(request)
        try:
            while not ws.closed:await ws.pong(b'control');await asyncio.sleep(.003)
        except (ConnectionError,RuntimeError):pass
        return ws
    async def test_freshness_watchdog_distinct_from_closed(self):
        url=await self.serve(self.keepalive)
        async with self.session() as session:await self.p.websocket(session,'binance','quotes',url)
        self.assertTrue(any(v['source']=='ws_freshness_watchdog' for v in self.events()))
        error=next(v for v in self.events() if v['source']=='ws_error')
        self.assertEqual(error['details']['local_failure'],'market_confirmation_watchdog')
    async def test_user_stop_cleanup_survives_finalizing_admission_rejection(self):
        self.p.limits['ws_unconfirmed_reconnect_seconds']=10
        self.p.deadline=time.monotonic()+5
        url=await self.serve(self.keepalive)
        async with self.session() as session:
            task=asyncio.create_task(self.p.websocket(session,'binance','quotes',url))
            await asyncio.sleep(.025);self.p.finalizing=True;self.p.finish_early('user_requested_stop')
            await asyncio.wait_for(task,2)
        event=next(v for v in self.events() if v['source']=='ws_disconnected')
        self.assertTrue(event['details']['stop_requested']);self.assertEqual(event['stop_reason'],'user_requested_stop')
        self.assertFalse(event['details']['deadline_reached']);self.assertEqual(self.p.seq,0)
    async def test_deadline_stop_is_distinct(self):
        self.p.limits['ws_unconfirmed_reconnect_seconds']=10
        self.p.deadline=time.monotonic()+.04
        url=await self.serve(self.keepalive)
        async with self.session() as session:await self.p.websocket(session,'binance','quotes',url)
        event=next(v for v in self.events() if v['source']=='ws_disconnected')
        self.assertTrue(event['details']['deadline_reached']);self.assertFalse(event['details']['stop_requested'])
        self.assertIsNone(event['stop_reason'])
    async def test_task_cancellation_distinct_from_user_stop(self):
        self.p.limits['ws_unconfirmed_reconnect_seconds']=10
        self.p.deadline=time.monotonic()+5
        url=await self.serve(self.keepalive)
        async with self.session() as session:
            task=asyncio.create_task(self.p.websocket(session,'binance','quotes',url))
            await asyncio.sleep(.025);self.p.finalizing=True;task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
        event=next(v for v in self.events() if v['source']=='ws_disconnected')
        self.assertTrue(event['details']['local_task_cancelled']);self.assertFalse(event['details']['stop_requested'])
        self.assertIsNone(event['stop_reason'])

if __name__=='__main__':unittest.main()
