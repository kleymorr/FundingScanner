import asyncio
from collections import deque
from datetime import datetime,timezone
import importlib.util
import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web
from fundingscanner.probe import Probe
from fundingscanner.recording import decode_stored
from fundingscanner.source_comparison import write_snapshot
from fundingscanner.ws_buffers import BufferDiagnostics
ROOT=Path(__file__).resolve().parent.parent
spec=importlib.util.spec_from_file_location('buffer_light',ROOT/'scripts/check_source_freshness.py');light=importlib.util.module_from_spec(spec);spec.loader.exec_module(light)
SMOKE_RESULTS=[]

class AggregateTests(unittest.TestCase):
    def test_unavailable_remains_unknown(self):
        diagnostic=BufferDiagnostics();payload=diagnostic.sample(object(),'connected')
        self.assertFalse(payload['snapshot']['supported']);self.assertEqual(diagnostic.summary()['unavailable_samples'],1)
        self.assertIsNone(diagnostic.summary()['peak_queue_messages'])
    def test_unexpected_sensor_exception_is_disabled_and_sanitized(self):
        diagnostic=BufferDiagnostics()
        with patch('fundingscanner.ws_buffers.ReceiveBufferProbe.snapshot',side_effect=RuntimeError('PRIVATE_TEXT_NOT_TO_LOG')) as spy:
            first=diagnostic.sample(object(),'connected');last=diagnostic.sample(object(),'before_cleanup')
        self.assertEqual(spy.call_count,1)
        self.assertEqual(first['snapshot']['unavailable_reason'],'diagnostic_exception')
        self.assertEqual(last['totals']['unavailable_samples'],2)
        self.assertNotIn('PRIVATE_TEXT_NOT_TO_LOG',json.dumps([first,last]))
    def test_totals_have_constant_structure_and_preserve_known_peaks(self):
        diagnostic=BufferDiagnostics();ws=SimpleNamespace(_reader=SimpleNamespace(_buffer=deque([(aiohttp.WSMessage(aiohttp.WSMsgType.TEXT,'SECRET',None),6)]),_size=134,_limit=512,_protocol=SimpleNamespace(_reading_paused=True),_stalled_reader=None))
        first=diagnostic.sample(ws,'connected');ws._reader._buffer.clear();ws._reader._size=0;ws._reader._protocol._reading_paused=False
        last=diagnostic.sample(ws,'periodic');missing=diagnostic.sample(object(),'before_cleanup')
        self.assertEqual(first['totals'].keys(),missing['totals'].keys());self.assertEqual(missing['totals']['peak_queue_accounted_bytes'],134)
        self.assertEqual(missing['totals']['supported_samples'],2);self.assertEqual(missing['totals']['paused_snapshots'],1)
        self.assertEqual(first['totals']['samples'],1)
        self.assertNotIn('SECRET',json.dumps([first,last,missing]))

class BufferIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name).resolve();self.runner=None
        with patch('fundingscanner.probe.ROOT',self.root):self.probe=Probe(120,'compact')
        self.probe.clock={'binance':dict(offset_ms=0,uncertainty_ms=1),'bybit':dict(offset_ms=0,uncertainty_ms=1)}
        self.probe.exchanges={'binance':1,'bybit':2}
        self.probe.contracts={('binance','BTCUSDT'):1,('binance','ETHUSDT'):2,('bybit','BTCUSDT'):3,('bybit','ETHUSDT'):4}
        for venue in ('binance','bybit'):self.probe.observation(venue,'clock_calibration',self.probe.clock[venue])
        self.probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.probe.journal.close()
        if self.probe.batch_journal:self.probe.batch_journal.close()
        self.temp.cleanup()
    def rows(self):
        self.probe.journal.flush();return [json.loads(line) for line in (self.probe.directory/'accepted.jsonl').read_text().splitlines()]
    def events(self):
        return [r['data']['selected_payload']['data'] for r in self.rows() if r['data'].get('source')=='ws_buffer_sample']
    async def serve(self,handler):
        app=web.Application();app.router.add_get('/ws',handler);self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start();return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws'
    async def pair(self,*,fault=False,seconds=.15):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                while not ws.closed:
                    now=int(time.time()*1000)
                    for symbol in ('BTCUSDT','ETHUSDT'):
                        await ws.send_json({'data':{'s':symbol,'E':now,'T':now,'u':now,'b':'100','a':'101','st':1}})
                    try:
                        message=await ws.receive(timeout=.002)
                        if message.type in (aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.CLOSED):break
                    except TimeoutError:pass
            except ConnectionError:pass
            return ws
        url=await self.serve(handler);probe=self.probe;probe.first_request=time.monotonic();probe.deadline=probe.first_request+seconds
        snapshot=self.root/'clock.json';write_snapshot(snapshot,run_id=probe.run_id,capture_directory=probe.directory,clock=probe.clock['binance']|{'rtt_ms':0},deadline=probe.deadline)
        async def run():
            async with aiohttp.ClientSession() as session:
                return await asyncio.gather(probe.websocket(session,'binance','quotes',url),probe.samples('quotes',.025),probe.diagnostics(),light.run(seconds,self.root/'light',snapshot,url=url))
        if fault:
            with patch('fundingscanner.ws_buffers.ReceiveBufferProbe.snapshot',side_effect=RuntimeError('PRIVATE_TEXT_NOT_TO_LOG')):results=await run()
        else:results=await run()
        result=results[-1];probe.compact.finish();rows=self.rows();decoded=list(decode_stored(rows))
        self.assertEqual(len(decoded),sum(r['table']=='sample' for r in rows));self.assertFalse(probe.stop.is_set())
        self.assertEqual(probe.active_buffer_probes,{})
        self.assertEqual(result['status'],'deadline_reached');self.assertGreater(result['selected_frames'],0)
        self.assertTrue(probe.fresh_market_confirmations)
        self.assertFalse(any('source_age_exceeds_6s' in r['reasons'] for r in decoded if r['contract_id'] in (1,2)))
        events=self.events();lightrows=[json.loads(l) for l in (self.root/'light/events.jsonl').read_text().splitlines()]
        levents=[e for e in lightrows if e['source']=='ws_buffer_sample']
        self.assertGreaterEqual(len(events),2);self.assertGreaterEqual(len(levents),2)
        if fault:
            self.assertTrue(all(not e['selected_payload']['snapshot']['supported'] for e in events))
            self.assertTrue(all(not e['payload']['snapshot']['supported'] for e in levents))
            self.assertNotIn('PRIVATE_TEXT_NOT_TO_LOG',json.dumps(rows+lightrows))
        if seconds>1:
            self.assertEqual(len(events),3);self.assertEqual(len(levents),3)
            self.assertGreater(result['selected_frames'],100)
        summary=dict(fault_injected=fault,seconds=seconds,incoming_records=probe.input_seq,main_buffer_records=len(events),light_frames=result['selected_frames'],light_buffer_records=len(levents),main_metrics=probe.buffer_metrics,light_metrics=result['ws_buffer_metrics'],serialized_main_buffer_bytes=sum(len(json.dumps(e).encode()) for e in events),serialized_light_buffer_bytes=sum(len(json.dumps(e).encode()) for e in levents),compact_quality_checkpoints=len(decoded),market_calls=0,database_connections=0)
        SMOKE_RESULTS.append(summary)
        return summary
    async def test_main_and_light_periodic_samples_are_bounded_under_traffic(self):await self.pair(seconds=1.3)
    async def test_both_continue_when_optional_sensor_raises(self):await self.pair(fault=True)
    async def test_reconnect_starts_new_statistics_and_unregisters_old_socket(self):
        class Socket:
            close_code=1012
            def __init__(self,count):self._reader=SimpleNamespace(_buffer=deque([(aiohttp.WSMessage(aiohttp.WSMsgType.TEXT,'x',None),1)]*count),_size=129*count,_limit=512,_protocol=SimpleNamespace(_reading_paused=False),_stalled_reader=None)
            def exception(self):return None
            async def __aenter__(self):return self
            async def __aexit__(self,*args):pass
            async def receive(self,**kwargs):return aiohttp.WSMessage(aiohttp.WSMsgType.CLOSE,1012,'maintenance')
        class Session:
            calls=0
            async def ws_connect(self,*args,**kwargs):self.calls+=1;return Socket(self.calls)
        session=Session();await self.probe.websocket(session,'binance','quotes','wss://unused.invalid/ws')
        self.assertEqual(len(self.probe.buffer_metrics),2);self.assertFalse(self.probe.active_buffer_probes)
        metrics=list(self.probe.buffer_metrics.values());self.assertEqual([m['samples'] for m in metrics],[2,2]);self.assertEqual([m['peak_queue_messages'] for m in metrics],[1,2])
        self.assertFalse(self.probe.stop.is_set())
    async def test_buffer_journal_failure_is_fatal_instead_of_network_retry(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        url=await self.serve(handler);original=self.probe.observation
        def observation(venue,source,*args,**kwargs):
            if source=='ws_buffer_sample':raise OSError('synthetic journal failure')
            return original(venue,source,*args,**kwargs)
        async with aiohttp.ClientSession() as session:
            with patch.object(self.probe,'observation',side_effect=observation):
                await self.probe.websocket(session,'binance','quotes',url)
        self.assertTrue(self.probe.stop.is_set());self.assertIn('BufferPersistenceError',self.probe.reason)
        self.assertEqual(self.probe.ws_openings,1);self.assertFalse(self.probe.active_buffer_probes)
    async def test_final_sample_and_unregister_happen_on_cancellation(self):
        connected=asyncio.Event()
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);connected.set()
            async for _ in ws:pass
            return ws
        url=await self.serve(handler)
        async with aiohttp.ClientSession() as session:
            task=asyncio.create_task(self.probe.websocket(session,'binance','quotes',url));await connected.wait()
            while not self.probe.active_buffer_probes:await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
        self.assertFalse(self.probe.active_buffer_probes)
        self.assertEqual([e['selected_payload']['phase'] for e in self.events()],['connected','before_cleanup'])
