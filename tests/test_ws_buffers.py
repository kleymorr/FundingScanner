import asyncio
from collections import deque
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp
from fundingscanner.ws_buffers import ReceiveBufferProbe

ROOT=Path(__file__).resolve().parent.parent
spec=importlib.util.spec_from_file_location('local_receive_buffers',ROOT/'scripts/check_receive_buffers.py')
lab=importlib.util.module_from_spec(spec);spec.loader.exec_module(lab)

class QueueSnapshotTests(unittest.TestCase):
    def queue(self):
        message=SimpleNamespace(type=aiohttp.WSMsgType.TEXT,data='DO_NOT_RETAIN_PAYLOAD')
        queue=SimpleNamespace(_buffer=deque([(message,20)]),_size=148,_limit=512,
            _protocol=SimpleNamespace(_reading_paused=False),_stalled_reader=None)
        return SimpleNamespace(_reader=queue),message
    def test_peek_is_read_only_and_age_is_only_since_first_observation(self):
        ws,message=self.queue();probe=ReceiveBufferProbe();before=list(ws._reader._buffer)
        first=probe.snapshot(ws,now_ns=10**9);second=probe.snapshot(ws,now_ns=1200*10**6)
        self.assertEqual(list(ws._reader._buffer),before);self.assertEqual(ws._reader._size,148)
        self.assertEqual(first['oldest_observed_age_lower_bound_ms'],0)
        self.assertEqual(second['oldest_observed_age_lower_bound_ms'],200)
        self.assertNotIn('DO_NOT_RETAIN_PAYLOAD',json.dumps(second))
        self.assertEqual(second['queue_messages'],1)
    def test_head_change_and_empty_queue_reset_lower_bound(self):
        ws,_=self.queue();probe=ReceiveBufferProbe();probe.snapshot(ws,now_ns=10**9)
        ws._reader._buffer[0]=(SimpleNamespace(type=aiohttp.WSMsgType.TEXT),20)
        self.assertEqual(probe.snapshot(ws,now_ns=2*10**9)['oldest_observed_age_lower_bound_ms'],0)
        ws._reader._buffer.clear();ws._reader._size=0
        snapshot=probe.snapshot(ws,now_ns=3*10**9)
        self.assertIsNone(snapshot['oldest_observed_age_lower_bound_ms'])
        self.assertIsNone(snapshot['os_receive_bytes']);self.assertIsNone(snapshot['tls_buffer_bytes']);self.assertIsNone(snapshot['parser_unparsed_bytes'])
    def test_control_frame_does_not_receive_a_payload_queue_age(self):
        ws,_=self.queue();ws._reader._buffer[0]=(aiohttp.WSMessage(aiohttp.WSMsgType.CLOSING,None,None),0)
        probe=ReceiveBufferProbe();probe.snapshot(ws,now_ns=10**9)
        snapshot=probe.snapshot(ws,now_ns=2*10**9)
        self.assertEqual(snapshot['queue_messages'],1)
        self.assertIsNone(snapshot['oldest_observed_age_lower_bound_ms'])

    def test_unknown_library_version_returns_unknown_instead_of_zero(self):
        with patch('fundingscanner.ws_buffers.aiohttp.__version__','future-version'):
            result=ReceiveBufferProbe().snapshot(object())
        self.assertFalse(result['supported']);self.assertIsNone(result['queue_messages'])
        self.assertEqual(result['unavailable_reason'],'unverified_aiohttp_version')
    def test_changed_private_layout_returns_unavailable(self):
        ws,_=self.queue();ws._reader._buffer=[]
        result=ReceiveBufferProbe().snapshot(ws)
        self.assertFalse(result['supported']);self.assertEqual(result['unavailable_reason'],'unverified_queue_layout')
    def test_monotonic_regression_never_invents_negative_queue_age(self):
        ws,_=self.queue();probe=ReceiveBufferProbe();probe.snapshot(ws,now_ns=2*10**9)
        self.assertEqual(probe.snapshot(ws,now_ns=10**9)['oldest_observed_age_lower_bound_ms'],0)

class NativeQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_runtime_queue_accounting_and_order_are_not_modified(self):
        from aiohttp._websocket.reader import WebSocketDataQueue
        class Protocol:
            _reading_paused=False
            def pause_reading(self):self._reading_paused=True
            def resume_reading(self):self._reading_paused=False
        queue=WebSocketDataQueue(Protocol(),256,loop=asyncio.get_running_loop())
        messages=[aiohttp.WSMessage(aiohttp.WSMsgType.TEXT,'SYNTHETIC',None) for _ in range(3)]
        for message in messages:queue.feed_data(message,9)
        probe=ReceiveBufferProbe();ws=SimpleNamespace(_reader=queue)
        snapshot=probe.snapshot(ws);self.assertTrue(snapshot['supported'])
        self.assertEqual(snapshot['queue_messages'],3);self.assertEqual(snapshot['queue_accounted_bytes'],3*(9+128))
        actual=[await queue.read() for _ in range(3)]
        self.assertTrue(all(a is b for a,b in zip(messages,actual)))
        self.assertEqual(probe.snapshot(ws)['queue_messages'],0)

class LocalQueueTests(unittest.IsolatedAsyncioTestCase):
    async def test_paused_consumer_accumulates_and_drains_without_loss(self):
        result=await lab.exercise('paused_consumer')
        self.assertEqual(result['synthetic_messages_received'],400)
        self.assertGreater(result['observed_queue_peak_messages'],0)
        self.assertGreater(result['max_oldest_observed_lower_bound_ms'],120)
        self.assertEqual(result['snapshots'][-1]['queue_messages'],0)
    async def test_high_water_pauses_transport_and_resumes_after_drain(self):
        result=await lab.exercise('paused_consumer_high_water')
        self.assertEqual(result['synthetic_messages_received'],1200)
        self.assertTrue(result['observed_pause_reading']);self.assertTrue(result['observed_parser_stalled'])
        self.assertGreater(result['observed_queue_peak_accounted_bytes'],result['snapshots'][0]['queue_high_water_accounted_bytes'])
        self.assertFalse(result['snapshots'][-1]['protocol_reading_paused'])
        self.assertFalse(result['snapshots'][-1]['parser_stalled_on_queue'])
    async def test_http_read_bufsize_does_not_set_ws_queue_high_water(self):
        from aiohttp import web
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        app=web.Application();app.router.add_get('/ws',handler)
        runner=web.AppRunner(app,shutdown_timeout=.1);await runner.setup()
        site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
        url=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws'
        try:
            limits=[]
            for read_bufsize in (1024,262144):
                async with aiohttp.ClientSession(read_bufsize=read_bufsize) as session:
                    async with session.ws_connect(url,max_msg_size=2**20) as ws:
                        snapshot=ReceiveBufferProbe().snapshot(ws)
                        self.assertTrue(snapshot['supported']);limits.append(snapshot['queue_high_water_accounted_bytes'])
            self.assertEqual(limits,[524288,524288])
        finally:await runner.cleanup()

    async def test_source_delayed_by_server_can_have_empty_sampled_queue(self):
        result=await lab.exercise('delayed_before_send')
        self.assertEqual(result['synthetic_messages_received'],1)
        self.assertEqual(result['observed_queue_peak_messages'],0)
        self.assertIsNone(result['max_oldest_observed_lower_bound_ms'])
        self.assertGreater(result['max_arrival_age_ms'],150)
        timing=result['server_times'][0]
        self.assertGreater((timing['sent_ns']-timing['created_ns'])/1e6,150)
