"""No exchange calls: synthetic messages and a real loopback WebSocket server."""
import asyncio
import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe
from fundingscanner.ws_diagnostics import safe_text, exception_info


class DiagnosticTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT', Path(self.temp.name)):
            self.probe = Probe(1, 'compact')
        self.probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.runner = None

    async def asyncTearDown(self):
        if self.runner:
            await self.runner.cleanup()
        self.probe.journal.flush()
        artifact_root = os.environ.get('FUNDINGSCANNER_DIAGNOSTIC_ARTIFACTS')
        if artifact_root:
            target = Path(artifact_root)
            target.mkdir(parents=True, exist_ok=True)
            (target/(self._testMethodName+'.jsonl')).write_bytes((self.probe.directory/'accepted.jsonl').read_bytes())
        self.probe.journal.close()
        self.temp.cleanup()

    def events(self, source):
        self.probe.journal.flush()
        rows = [json.loads(line)['data'] for line in (self.probe.directory/'accepted.jsonl').read_text().splitlines()]
        return [r['selected_payload']['data']['selected_payload'] for r in rows if r['source']==source]

    async def serve(self, handler):
        app = web.Application()
        app.router.add_get('/ws', handler)
        async def denied(request):
            return web.Response(status=403)
        app.router.add_get('/denied', denied)
        self.runner = web.AppRunner(app, shutdown_timeout=.1)
        await self.runner.setup()
        site = web.TCPSite(self.runner, '127.0.0.1', 0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        return f'http://127.0.0.1:{port}'

    async def test_real_peer_close_preserves_code_and_reason(self):
        async def handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            await ws.close(code=1012, message=b'local maintenance')
            return ws
        base = await self.serve(handler)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/ws')
        closed = self.events('ws_close_event')
        self.assertEqual(len(closed),2)
        self.assertTrue(all(e['message_type']=='CLOSE' and e['peer_close_code']==1012 for e in closed))
        self.assertEqual(closed[0]['peer_close_reason'], 'local maintenance')
        self.assertIsNone(self.probe.reason)
        self.assertFalse(self.probe.stop.is_set())
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'unavailable')
        self.assertEqual(self.probe.ws_openings,2)
        self.assertIsNotNone(self.events('ws_connected')[1]['since_previous_disconnect_ms'])

    async def test_real_tcp_abort_keeps_underlying_exception(self):
        async def handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            request.transport.abort()
            return ws
        base = await self.serve(handler)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/ws')
        events = self.events('ws_close_event')
        self.assertEqual(len(events),2)
        self.assertTrue(all(e['close_code']==1006 for e in events))
        self.assertTrue(all(e.get('transport_exception') or e.get('message_exception') for e in events))
        self.assertTrue(all('peer_close_reason' not in e for e in events))

    async def test_failed_second_handshake_does_not_reuse_old_socket(self):
        async def handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            await ws.close(code=1012)
            return ws
        base = await self.serve(handler)
        async with aiohttp.ClientSession() as real:
            class Session:
                calls = 0
                async def ws_connect(inner, url, **kwargs):
                    inner.calls += 1
                    return await real.ws_connect(base+('/ws' if inner.calls==1 else '/denied'), **kwargs)
            await self.probe.websocket(Session(),'binance','quotes',base+'/ws')
        errors = self.events('ws_error')
        self.assertEqual(errors[-1]['phase'],'handshake')
        self.assertEqual(errors[-1]['exception']['http_status'],403)
        self.assertIsNone(errors[-1]['close_code'])
        self.assertIsNone(self.events('ws_disconnected')[-1]['connected_duration_ms'])

    async def test_invalid_json_is_processing_error_without_logging_frame(self):
        async def handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            await ws.send_str('private-frame-not-json')
            async for _ in ws:
                pass
            return ws
        base = await self.serve(handler)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/ws')
        self.assertEqual(self.events('ws_error')[0]['exception']['type'],'JSONDecodeError')
        self.assertEqual(self.events('ws_error')[0]['phase'],'process_text')
        self.assertEqual(self.events('ws_close_event'),[])
        self.assertNotIn('private-frame-not-json',(self.probe.directory/'accepted.jsonl').read_text())

    async def test_local_cancellation_is_not_peer_failure(self):
        ready = asyncio.Event()
        async def handler(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            ready.set()
            async for _ in ws:
                pass
            return ws
        base = await self.serve(handler)
        async with aiohttp.ClientSession() as session:
            task = asyncio.create_task(self.probe.websocket(session,'binance','quotes',base+'/ws'))
            await asyncio.wait_for(ready.wait(),2)
            while not self.events('ws_connected'):
                await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(self.events('ws_error'),[])
        ended = self.events('ws_disconnected')[0]
        self.assertTrue(ended['local_task_cancelled'])
        self.assertEqual(ended['reason'],'run_stopping')
        self.assertFalse(self.probe.stop.is_set())
        self.assertEqual(self.probe.ws_openings,1)

    async def test_error_and_closed_details_survive_context_cleanup(self):
        for typ in (aiohttp.WSMsgType.ERROR,aiohttp.WSMsgType.CLOSED):
            class Socket:
                close_code = 1006
                closed = False
                async def __aenter__(self):
                    return self
                async def __aexit__(self,*args):
                    self.close_code = 1000
                def exception(self):
                    return OSError(104,'synthetic reset')
                async def receive(self,**kwargs):
                    return SimpleNamespace(type=typ,data=ConnectionResetError(54,'message reset'),extra=None)
            class Session:
                async def ws_connect(self,*args,**kwargs):
                    return Socket()
            # A fresh run is not needed to test event taxonomy; clear only synthetic stop state.
            self.probe.stop.clear()
            self.probe.ws_channels.pop('binance:quotes',None)
            self.probe.reason = None
            await self.probe.websocket(Session(),'binance','quotes','wss://unused.invalid')
            event = self.events('ws_disconnected')[-1]
            self.assertEqual(event['message_type'],typ.name)
            self.assertEqual(event['close_code'],1006)
            self.assertEqual(event['transport_exception']['errno'],104)
            self.assertEqual(event['transport_exception']['type'],type(OSError(104,'reset')).__name__)
            self.assertNotIn('peer_close_code',event)
            if typ==aiohttp.WSMsgType.ERROR:
                self.assertEqual(event['message_exception']['errno'],54)

    async def test_diagnostic_health_does_not_refresh_stale_market_state(self):
        state = self.probe.states['binance','BTCUSDT','quotes']
        state.update({'bid':1,'ask':2},1000,1000,1)
        self.probe.clock['binance'] = dict(offset_ms=0,uncertainty_ms=1)
        before = json.dumps(state.export(),sort_keys=True)
        report = self.probe.ws_health('binance','quotes','unknown')
        info = report['market_states']['BTCUSDT:quotes']
        self.assertIn('source_age_exceeds_6s',info['quality_reasons'])
        self.assertGreater(info['receipt_age_ms'],6000)
        self.assertIsNone(report['last_processed_text_gap_ms'])
        self.assertEqual(before,json.dumps(state.export(),sort_keys=True))

    async def test_diagnostic_strings_are_bounded_and_redacted(self):
        original = 'token=SECRET password=HIDDEN wss://host/path?key=PRIVATE\n'+'x'*2000
        text = safe_text(original)
        self.assertLessEqual(len(text),512)
        for value in ('SECRET','HIDDEN','PRIVATE','\n'):
            self.assertNotIn(value,text)
        root = OSError(54,'reset')
        error = ConnectionError('outer')
        error.__cause__=root
        self.assertEqual(exception_info(error)['cause']['errno'],54)


if __name__=='__main__':
    unittest.main()
