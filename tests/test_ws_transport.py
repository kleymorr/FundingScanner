"""Real loopback WS/HTTP only: distinguish EOF cleanup, pool/DNS/HTTP, and recovery."""
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe
from fundingscanner.ws_diagnostics import socket_details
from fundingscanner.ws_transport import ObservedWebSocketResponse, handshake_trace


class TransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):
            self.probe=Probe(1)
        self.probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.runner=None

    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.probe.journal.flush()
        artifacts=os.environ.get('FUNDINGSCANNER_TRANSPORT_ARTIFACTS')
        if artifacts:
            target=Path(artifacts);target.mkdir(parents=True,exist_ok=True)
            (target/(self._testMethodName+'.jsonl')).write_bytes((self.probe.directory/'accepted.jsonl').read_bytes())
        self.probe.journal.close();self.temp.cleanup()

    def events(self,source):
        return [r['data']['selected_payload'] for r in map(json.loads,(self.probe.directory/'accepted.jsonl').read_text().splitlines()) if r['data']['source']==source]

    async def serve(self,handler):
        app=web.Application();app.router.add_get('/ws',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return site._server.sockets[0].getsockname()[1]

    def register(self,host='127.0.0.1'):
        self.probe.handshake_context[host,'/ws']=dict(venue='binance',kind='quotes',attempt=1,connection_id='11111111-1111-4111-8111-111111111111')

    def session(self,**kwargs):
        return aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse,trace_configs=[handshake_trace(self.probe)],**kwargs)

    async def test_eof_cleanup_can_replace_local_ok_with_1006(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            request.transport.abort()
            return ws
        port=await self.serve(handler);self.register()
        async with self.session() as session:
            async with session.ws_connect(f'http://127.0.0.1:{port}/ws') as ws:
                message=await ws.receive(timeout=1)
                details=socket_details(ws,message)
        self.probe.observation('binance','observed_abort',details,transport='internal')
        self.assertEqual(details['message_type'],'CLOSED')
        self.assertEqual(details['first_local_close']['close_code_before'],1000)
        self.assertIsNone(details['first_local_close']['exception_before'])
        self.assertTrue(details['first_local_close']['during_receive'])
        self.assertEqual(details['close_code'],1006)
        self.assertEqual(details['transport_exception']['type'],'ClientConnectionResetError')
        self.assertNotIn('peer_close_code',details)

    async def test_peer_reason_remains_distinct_from_local_close_context(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            await ws.close(code=1012,message=b'maintenance')
            return ws
        port=await self.serve(handler);self.register()
        async with self.session() as session:
            async with session.ws_connect(f'http://127.0.0.1:{port}/ws') as ws:
                details=socket_details(ws,await ws.receive(timeout=1))
        self.assertEqual(details['peer_close_code'],1012)
        self.assertEqual(details['peer_close_reason'],'maintenance')
        self.assertEqual(details['first_local_close']['close_code_before'],1012)
        self.assertEqual(self.events('ws_handshake_trace')[0]['http_status'],101)

    async def test_delayed_http_upgrade_has_connected_but_no_response_headers(self):
        async def handler(request):
            await asyncio.sleep(.1)
            return web.Response(status=503)
        port=await self.serve(handler);self.register()
        async with self.session() as session:
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(.025):
                    await session.ws_connect(f'http://127.0.0.1:{port}/ws?token=NOT_TO_LOG')
        event=self.events('ws_handshake_trace')[0]
        phases=[s['phase'] for s in event['phases']]
        self.assertIn('connection_create_end',phases)
        self.assertIn('request_headers_sent',phases)
        self.assertEqual(event['outcome'],'request_exception')
        self.assertIsNone(event['http_status'])
        self.assertNotIn('NOT_TO_LOG',json.dumps(event))
        self.assertGreater(event['elapsed_ms'],0)

    async def test_connector_pool_wait_is_distinct_from_dns_or_connect(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        port=await self.serve(handler)
        async with self.session(connector=aiohttp.TCPConnector(limit=1)) as session:
            first=await session.ws_connect(f'http://127.0.0.1:{port}/ws')
            self.register()
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(.025):
                    await session.ws_connect(f'http://127.0.0.1:{port}/ws')
            await first.close()
        event=self.events('ws_handshake_trace')[0]
        phases=[s['phase'] for s in event['phases']]
        self.assertIn('pool_wait_start',phases)
        self.assertNotIn('connection_create_start',phases)

    async def test_dns_steps_are_traced_with_custom_local_resolver(self):
        class Resolver(aiohttp.abc.AbstractResolver):
            async def resolve(self,host,port=0,family=socket.AF_INET):
                return [dict(hostname=host,host='127.0.0.1',port=port,family=socket.AF_INET,proto=0,flags=0)]
            async def close(self):pass
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.close();return ws
        port=await self.serve(handler);self.register('ws-diagnostic.invalid')
        connector=aiohttp.TCPConnector(resolver=Resolver())
        async with self.session(connector=connector) as session:
            async with session.ws_connect(f'http://ws-diagnostic.invalid:{port}/ws') as ws:
                await ws.receive(timeout=1)
        phases=[s['phase'] for s in self.events('ws_handshake_trace')[0]['phases']]
        self.assertIn('dns_start',phases);self.assertIn('dns_end',phases)
        self.assertLess(phases.index('dns_end'),phases.index('connection_create_end'))

    async def test_unregistered_http_is_not_mislabeled_as_websocket(self):
        async def handler(request):return web.Response(text='ok')
        port=await self.serve(handler)
        async with self.session() as session:
            async with session.get(f'http://127.0.0.1:{port}/ws') as response:
                self.assertEqual(await response.text(),'ok')
        self.assertEqual(self.events('ws_handshake_trace'),[])

    async def test_session_total_timeout_does_not_limit_upgraded_ws_lifetime(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            await asyncio.sleep(.08)
            await ws.send_str('after HTTP timeout');await ws.close();return ws
        port=await self.serve(handler);self.register()
        async with self.session(timeout=aiohttp.ClientTimeout(total=.05)) as session:
            async with session.ws_connect(f'http://127.0.0.1:{port}/ws') as ws:
                message=await ws.receive(timeout=.3)
                self.assertEqual(message.data,'after HTTP timeout')

    async def test_reconnect_and_pong_do_not_validate_quotes_before_new_event(self):
        count=0;second_ready=asyncio.Event();release=asyncio.Event();fresh=asyncio.Event()
        probe=self.probe
        async def handler(request):
            nonlocal count
            count+=1
            ws=web.WebSocketResponse();await ws.prepare(request)
            if count==2:
                await ws.ping(b'recovery')
                second_ready.set()
                await release.wait()
            now=int(datetime.now(timezone.utc).timestamp()*1000)
            await ws.send_json({'data':{'s':'BTCUSDT','E':now,'T':now,'b':'100','a':'101','st':1}})
            if count==2:
                await asyncio.wait_for(fresh.wait(),1)
            await ws.close(code=1012)
            return ws
        port=await self.serve(handler)
        async with self.session() as session:
            task=asyncio.create_task(probe.websocket(session,'binance','quotes',f'http://127.0.0.1:{port}/ws'))
            try:
                await asyncio.wait_for(second_ready.wait(),1)
                # A PING or a new TCP connection cannot make the old quote usable.
                state=probe.states['binance','BTCUSDT','quotes']
                self.assertFalse(state.active);self.assertFalse(state.initialized)
                release.set()
                async with asyncio.timeout(1):
                    while not state.active:await asyncio.sleep(0)
                self.assertTrue(state.initialized);fresh.set()
                await asyncio.wait_for(task,1)
                self.assertEqual(probe.ws_openings,2)
                self.assertIsNone(probe.reason)
                self.assertFalse(probe.stop.is_set())
                self.assertEqual(probe.ws_channels['binance:quotes']['status'],'unavailable')
                self.assertEqual(probe.handshake_context,{})
            finally:
                release.set();fresh.set();task.cancel()
                await asyncio.gather(task,return_exceptions=True)


if __name__=='__main__':unittest.main()
