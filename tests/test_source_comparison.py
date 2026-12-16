import asyncio
from datetime import datetime,timezone
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web
from fundingscanner.probe import Probe
from fundingscanner.source_comparison import FreshnessObserver,write_snapshot,read_snapshot,validate_snapshot,compare_checkpoints
ROOT=Path(__file__).resolve().parent.parent

def module(name,file):
    spec=importlib.util.spec_from_file_location(name,ROOT/'scripts'/file);result=importlib.util.module_from_spec(spec);spec.loader.exec_module(result);return result
light=module('source_light','check_source_freshness.py');coordinator=module('source_coordinator','compare_source_freshness.py')
LOCAL_COMPARISONS=[]
CLOCK=dict(offset_ms=0,uncertainty_ms=1,rtt_ms=0)
def frame(E=1000,T=999,u=1):return {'data':{'s':'BTCUSDT','E':E,'T':T,'u':u,'b':'PRICE_SENTINEL','a':'ASK_SENTINEL','st':1}}
def mainrow(at,*,active=True):
    return dict(kind='quotes',sampled_at=datetime.fromtimestamp(at/1000,timezone.utc).isoformat(),reasons=[],state=dict(stream='binance:BTCUSDT:quotes',witness=dict(active=active),context=dict(clock=CLOCK)))

class ObserverTests(unittest.TestCase):
    def observer(self):
        o=FreshnessObserver(CLOCK);o.active=True;return o
    def test_repeated_old_source_is_stale_despite_current_receipt(self):
        o=self.observer();o.receive(frame(),1000,10**9);o.receive(frame(u=2),12000,12*10**9)
        c=o.checkpoint(12000,12*10**9)['states']['BTCUSDT']
        self.assertEqual(c['receipt_age_ms'],0);self.assertIn('source_age_exceeds_6s',c['reasons']);self.assertNotIn('PRICE_SENTINEL',json.dumps(c))
        self.assertEqual(c['window']['count'],2)
    def test_out_of_order_does_not_refresh_witness(self):
        o=self.observer();o.receive(frame(2000,1999),2000,2*10**9);o.receive(frame(),3000,3*10**9)
        c=o.checkpoint(3000,3*10**9)['states']['BTCUSDT']
        self.assertEqual(c['witness']['received_ms'],2000);self.assertEqual(c['window']['older_source_messages'],1)
    def test_future_source_and_missing_fields_never_mark_fresh(self):
        o=self.observer();o.receive(frame(E=20000,T=19999),1000,10**9)
        self.assertIn('source_time_in_future',o.checkpoint(1000,10**9)['states']['BTCUSDT']['reasons'])
        o=FreshnessObserver(CLOCK)
        for data in [None,[],{'data':None},frame(E=True),frame(T=None),frame(u=0)]:o.receive(data,1000,10**9)
        c=o.checkpoint(1000,10**9);self.assertFalse(c['states']['BTCUSDT']['timestamp_usable']);self.assertFalse(o.last)
    def test_window_counts_reset_but_gap_and_last_witness_survive(self):
        o=self.observer();o.receive(frame(),1000,10**9);a=o.checkpoint(1000,10**9)
        o.receive(frame(E=2000,T=1999,u=2),2000,2*10**9);b=o.checkpoint(2000,2*10**9)
        self.assertEqual(a['states']['BTCUSDT']['window']['count'],1);self.assertEqual(b['states']['BTCUSDT']['window']['count'],1)
        self.assertEqual(b['states']['BTCUSDT']['window']['max_receipt_gap_ms'],1000)
        self.assertIsNone(o.checkpoint(3000,3*10**9)['states']['BTCUSDT']['window'])
    def test_disconnect_and_missing_coin_are_explicit(self):
        o=self.observer();o.receive(frame(),1000,10**9);o.active=False;c=o.checkpoint(1000,10**9)
        self.assertFalse(c['states']['BTCUSDT']['timestamp_usable']);self.assertIn('stream_disconnected',c['states']['BTCUSDT']['reasons'])
        self.assertIn('missing_source_confirmation',c['states']['ETHUSDT']['reasons'])
    def test_comparison_never_uses_future_or_distant_light_checkpoint(self):
        o=self.observer();o.receive(frame(),1000,10**9);checkpoint=o.checkpoint(1100,1100*10**6)
        events=[dict(source='timestamp_checkpoint',payload=checkpoint)]
        self.assertEqual(compare_checkpoints([mainrow(1099)],events),[])
        self.assertEqual(compare_checkpoints([mainrow(3101)],events),[])
    def test_comparison_reevaluates_previous_witness_at_main_time(self):
        o=self.observer();o.receive(frame(),1000,10**9);c=o.checkpoint(6500,6500*10**6)
        self.assertTrue(c['states']['BTCUSDT']['timestamp_usable'])
        result=compare_checkpoints([mainrow(7502)], [dict(source='timestamp_checkpoint',payload=c)])
        self.assertIn('source_age_exceeds_6s',result[0]['light_time_reasons'])
        self.assertEqual(result[0]['light_checkpoint_gap_ms'],1002)
    def test_snapshot_is_exclusive_validated_and_expiring(self):
        with tempfile.TemporaryDirectory() as temp:
            path=Path(temp)/'clock.json'
            write_snapshot(path,run_id='synthetic',capture_directory='/synthetic',clock=CLOCK,deadline=time.monotonic()+10)
            snapshot,digest=read_snapshot(path);self.assertEqual(snapshot['binance_clock'],CLOCK);self.assertEqual(len(digest),64)
            with self.assertRaises(FileExistsError):write_snapshot(path,run_id='synthetic',capture_directory='/synthetic',clock=CLOCK,deadline=time.monotonic()+10)
            with self.assertRaises(ValueError):validate_snapshot(snapshot,now_ns=snapshot['deadline_monotonic_ns'])
            snapshot['binance_clock']['offset_ms']=float('nan')
            with self.assertRaises(ValueError):validate_snapshot(snapshot)
    def test_probe_comparison_requires_120_compact_and_project_path(self):
        with tempfile.TemporaryDirectory() as temp,patch('fundingscanner.probe.ROOT',Path(temp)):
            path=Path(temp)/'var/comparisons/test/clock.json';path.parent.mkdir(parents=True)
            with self.assertRaises(ValueError):Probe(300,'compact',comparison_ready_path=path)
            with self.assertRaises(ValueError):Probe(120,'full',comparison_ready_path=path)
            with self.assertRaises(ValueError):Probe(120,'compact',comparison_ready_path=Path(temp)/'foreign.json')
            probe=Probe(120,'compact',comparison_ready_path=path)
            self.assertEqual(probe.limits['source_comparison_version'],1);probe.journal.close()
    def test_coordinator_missing_snapshot_never_launches_light(self):
        with tempfile.TemporaryDirectory() as temp:
            commands=dict(main=[sys.executable,'-c','raise SystemExit(2)'],light=[sys.executable,'-c','raise SystemExit(0)'])
            r=coordinator.run_children(Path(temp),commands=commands,watchdog_seconds=1,poll_seconds=.001)
            self.assertEqual(r['result'],'INCOMPLETE');self.assertEqual(set(r['children']),{'main'})
    def test_coordinator_waits_for_common_snapshot_and_bounds_owned_children(self):
        for timeout in [False,True]:
            with self.subTest(timeout=timeout),tempfile.TemporaryDirectory() as temp:
                directory=Path(temp);clock=directory/'clock.json'
                code="from fundingscanner.source_comparison import write_snapshot; import time; write_snapshot("+repr(str(clock))+",run_id='synthetic',capture_directory='/synthetic',clock="+repr(CLOCK)+",deadline=time.monotonic()+3); time.sleep("+('5' if timeout else '.1')+")"
                commands=dict(main=[sys.executable,'-c',code],light=[sys.executable,'-c','import time;time.sleep('+('5' if timeout else '.02')+')'])
                outsider=subprocess.Popen([sys.executable,'-c','import time;time.sleep(10)'])
                try:
                    r=coordinator.run_children(directory,commands=commands,watchdog_seconds=.3 if timeout else 2,poll_seconds=.002)
                    self.assertEqual(r['result'],'INCOMPLETE' if timeout else 'PASS');self.assertEqual(set(r['children']),{'main','light'})
                    self.assertIsNone(outsider.poll())
                    for child in r['children'].values():
                        with self.assertRaises(ProcessLookupError):__import__('os').kill(child['pid'],0)
                finally:outsider.terminate();outsider.wait()

class LocalReceiverTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name);self.runner=None
        self.snapshot=self.root/'clock.json';self.make_clock(3)
    def make_clock(self,seconds):
        if self.snapshot.exists():self.snapshot.unlink()
        write_snapshot(self.snapshot,run_id='local-only',capture_directory='/synthetic',clock=CLOCK,deadline=time.monotonic()+seconds)
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.temp.cleanup()
    async def serve(self,handler):
        app=web.Application();app.router.add_get('/ws',handler);self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start();return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws'
    async def exercise(self,handler,seconds=.08):
        url=await self.serve(handler);directory=self.root/'light'
        result=await light.run(seconds,directory,self.snapshot,url=url,checkpoint_period=.015)
        rows=[json.loads(line) for line in (directory/'events.jsonl').read_text().splitlines()];return result,rows
    async def test_old_quotes_and_ping_have_truthful_source_age_without_prices(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);now=int(time.time()*1000)
            await ws.ping(b'test');await ws.send_json(frame(now-20000,now-20001));await asyncio.sleep(.04);await ws.close(code=1012);return ws
        result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'disconnected');self.assertEqual(result['selected_frames'],1)
        self.assertEqual(sum((e['payload']['states']['BTCUSDT']['window'] or {}).get('count',0) for e in rows if e['source']=='timestamp_checkpoint'),1)
        active=[e['payload']['states']['BTCUSDT'] for e in rows if e['source']=='timestamp_checkpoint' and e['payload']['states']['BTCUSDT']['active']]
        self.assertTrue(any('source_age_exceeds_6s' in e['reasons'] for e in active))
        self.assertNotIn('PRICE_SENTINEL',json.dumps(rows));self.assertEqual(result['database_connections'],0)
        self.assertTrue(any(e['source']=='ping_answered' for e in rows))
    async def test_quiet_deadline_does_not_invent_data(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'deadline_reached');self.assertEqual(result['selected_frames'],0)
        self.assertLess(result['elapsed_seconds'],1)
        self.assertTrue(all(not e['payload']['states']['BTCUSDT']['timestamp_usable'] for e in rows if e['source']=='timestamp_checkpoint'))
    async def test_shared_deadline_shortens_light_run(self):
        self.make_clock(.08)
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        result,_=await self.exercise(handler,seconds=10)
        self.assertLess(result['elapsed_seconds'],.5)
    async def test_peer_ignoring_close_is_bounded(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.send_str('{bad')
            try:
                while not ws.closed:
                    now=int(time.time()*1000);await ws.send_json(frame(now,now));await asyncio.sleep(.003)
            except ConnectionError:pass
            return ws
        result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'failed');self.assertLess(result['elapsed_seconds'],1.5)
        self.assertTrue(any(e['source']=='cleanup_timeout' for e in rows))
    async def test_malformed_json_is_explicit_failure(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.send_str('{bad')
            async for _ in ws:pass
            return ws
        result,_=await self.exercise(handler)
        self.assertEqual(result['status'],'failed');self.assertEqual(result['exception']['type'],'JSONDecodeError')
    async def test_monitor_failure_at_deadline_is_not_reported_as_success(self):
        from types import SimpleNamespace
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            async for _ in ws:pass
            return ws
        with patch.object(light.shutil,'disk_usage',side_effect=[SimpleNamespace(free=3*1024**3),SimpleNamespace(free=0)]):
            result,rows=await self.exercise(handler)
        self.assertEqual(result['status'],'failed')
        self.assertEqual(result['exception']['message'],'free_disk_below_2GiB')
        self.assertTrue(any(e['source']=='monitor_failed' for e in rows))

    async def test_cancellation_keeps_result_and_final_window(self):
        connected=asyncio.Event()
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);connected.set()
            async for _ in ws:pass
            return ws
        url=await self.serve(handler);directory=self.root/'light'
        task=asyncio.create_task(light.run(2,directory,self.snapshot,url=url))
        await connected.wait();await asyncio.sleep(.01);task.cancel()
        with self.assertRaises(asyncio.CancelledError):await task
        result=json.loads((directory/'result.json').read_text());self.assertEqual(result['status'],'interrupted')


class LocalComparisonTests(unittest.IsolatedAsyncioTestCase):
    async def exercise(self,main_old,light_old):
        with tempfile.TemporaryDirectory() as temp,patch('fundingscanner.probe.ROOT',Path(temp).resolve()),patch.object(coordinator,'ROOT',Path(temp).resolve()):
            root=Path(temp);directory=root/'var/comparisons/local';directory.mkdir(parents=True)
            probe=Probe(120,'compact',comparison_ready_path=directory/'clock.json')
            probe.clock={'binance':CLOCK.copy()};probe.exchanges={'binance':1,'bybit':2}
            probe.contracts={('binance','BTCUSDT'):1,('binance','ETHUSDT'):2,('bybit','BTCUSDT'):3,('bybit','ETHUSDT'):4}
            probe.observation('binance','clock_calibration',CLOCK)
            probe.first_request=time.monotonic();probe.deadline=probe.first_request+.22
            write_snapshot(directory/'clock.json',run_id=probe.run_id,capture_directory=probe.directory,clock=CLOCK,deadline=probe.deadline)
            async def handler(request):
                old=main_old if request.path=='/main' else light_old
                ws=web.WebSocketResponse();await ws.prepare(request)
                try:
                    while not ws.closed:
                        now=int(time.time()*1000)-(20000 if old else 0)
                        for symbol in ('BTCUSDT','ETHUSDT'):
                            await ws.send_json({'data':{'s':symbol,'E':now,'T':now,'u':now,'b':'100','a':'101','st':1}})
                        try:
                            message=await ws.receive(timeout=.004)
                            if message.type in (aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.CLOSED):break
                        except TimeoutError:pass
                except ConnectionError:pass
                return ws
            app=web.Application();app.router.add_get('/main',handler);app.router.add_get('/light',handler)
            runner=web.AppRunner(app,shutdown_timeout=.1);await runner.setup()
            site=web.TCPSite(runner,'127.0.0.1',0);await site.start();base=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
            try:
                async with aiohttp.ClientSession() as session:
                    await asyncio.gather(probe.websocket(session,'binance','quotes',base+'/main'),probe.samples('quotes',.02),light.run(1,directory/'light',directory/'clock.json',url=base+'/light',checkpoint_period=.01))
                probe.compact.finish();probe.journal.flush()
                summary=probe.summary('complete');(probe.directory/'summary.json').write_text(json.dumps(summary,default=str))
                _,digest=read_snapshot_unchecked(directory/'clock.json')
                (directory/'result.json').write_text(json.dumps(dict(capture_directory=str(probe.directory),main_run_id=str(probe.run_id),clock_sha256=digest)))
                result=coordinator.review(directory)
                self.assertGreater(result['comparison_count'],0)
                category=('main_not_fresh' if main_old else 'main_fresh')+':'+('light_not_fresh' if light_old else 'light_fresh')
                self.assertGreater(result['categories'].get(category,0),0)
                self.assertFalse(probe.stop.is_set())
                LOCAL_COMPARISONS.append(dict(main_old=main_old,light_old=light_old,analysis=result))
            finally:
                await runner.cleanup();probe.journal.close()
                if probe.batch_journal:probe.batch_journal.close()
    async def test_main_fresh_light_stale_are_distinguished(self):await self.exercise(False,True)
    async def test_main_stale_light_fresh_are_distinguished(self):await self.exercise(True,False)


def read_snapshot_unchecked(path):
    import hashlib
    raw=path.read_bytes();return json.loads(raw),hashlib.sha256(raw).hexdigest()
