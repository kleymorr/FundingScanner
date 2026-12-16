"""Two-scope diagnostic tests: loopback sockets only, no database or exchanges."""
import asyncio,json,time,unittest,tempfile
from pathlib import Path
from unittest.mock import AsyncMock
from fundingscanner.collector_control import CollectorControl,request_stop,read_runtime
from fundingscanner import scope_comparison as module
from unittest.mock import patch
import aiohttp
from aiohttp import web
from fundingscanner.scope_comparison import compare,LANES,endpoint
from fundingscanner.ws_transport import ObservedWebSocketResponse

CLOCK={'offset_ms':0,'uncertainty_ms':1}
class ScopeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.runner=None;self.stop=asyncio.Event()
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
    async def exercise(self,handler,seconds=.15,attempts=1,watchdog=15):
        app=web.Application();app.router.add_get('/{lane}',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.01);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        base=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            return await compare(session,seconds,CLOCK,self.stop,urls={k:base+'/'+k for k in LANES},period=.01,attempt_limit=attempts,watchdog=watchdog,backoff_base=0)
    async def send(self,ws,lane,old=False):
        now=int(time.time()*1000)-(60000 if old else 0)
        for s in LANES[lane]:await ws.send_json({'data':{'s':s,'E':now,'b':'12345.67','a':'12345.68','st':1}})
    async def stream(self,request,old=False):
        lane=request.match_info['lane'];ws=web.WebSocketResponse();await ws.prepare(request)
        try:
            for _ in range(25):
                if ws.closed:break
                await self.send(ws,lane,old);await asyncio.sleep(.005)
        except ConnectionResetError:pass
        await ws.close();return ws
    async def test_scopes_concurrent_and_no_prices_or_sql_in_output(self):
        r=await self.exercise(self.stream)
        self.assertEqual(len(r['lanes']['small']['symbols']),2);self.assertEqual(len(r['lanes']['wide']['symbols']),10)
        self.assertTrue(any(all(not row['lanes'][k]['BTCUSDT']['reasons'] for k in LANES) for row in r['checkpoints']))
        self.assertEqual(r['database_connections'],0)
        self.assertNotIn('12345.67',json.dumps(r));self.assertNotIn('12345.68',json.dumps(r))
        self.assertLess(abs(r['lanes']['small']['attempts'][0]['connected_seconds']-r['lanes']['wide']['attempts'][0]['connected_seconds']),.1)
    async def test_old_source_never_becomes_fresh(self):
        async def handler(request):return await self.stream(request,old=True)
        r=await self.exercise(handler)
        rows=[v for row in r['checkpoints'] for lane in row['lanes'].values() for v in lane.values() if v['source_ms'] is not None]
        self.assertTrue(rows);self.assertTrue(all('source_age_exceeds_6s' in v['reasons'] for v in rows))
    async def test_failure_isolated_and_peer_close_retained(self):
        async def handler(request):
            if request.match_info['lane']=='wide':
                ws=web.WebSocketResponse();await ws.prepare(request);await ws.close(code=1012);return ws
            return await self.stream(request)
        r=await self.exercise(handler,attempts=2)
        self.assertEqual(r['lanes']['wide']['failures'],2)
        self.assertEqual(r['lanes']['wide']['attempts'][0]['details']['peer_close_code'],1012)
        self.assertGreater(r['lanes']['small']['messages'],0)
        self.assertTrue(any(not row['lanes']['small']['BTCUSDT']['reasons'] and row['lanes']['wide']['BTCUSDT']['reasons'] for row in r['checkpoints']))
    async def test_watchdog_distinguished_from_peer_close_and_attempts_bounded(self):
        async def handler(request):return await self.stream(request,old=True)
        r=await self.exercise(handler,seconds=.2,attempts=2,watchdog=.025)
        for lane in r['lanes'].values():
            self.assertEqual(len(lane['attempts']),2)
            self.assertTrue(all(a['reason']=='freshness_watchdog' for a in lane['attempts']))
    async def test_user_stop_bounds_both_connections(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);self.stop.set();await asyncio.sleep(.02);await ws.close();return ws
        r=await self.exercise(handler,seconds=1)
        self.assertTrue(r['stop_requested']);self.assertLess(r['elapsed_seconds'],.8)
    async def test_bad_json_is_fatal_without_retry(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.send_str('{bad json');await ws.close();return ws
        r=await self.exercise(handler,attempts=3)
        self.assertTrue(all(len(v['attempts'])==1 and v['attempts'][0]['fatal'] for v in r['lanes'].values()))
    async def test_limit_and_clock_validation_before_connection(self):
        for seconds,clock in [(121,CLOCK),(0,CLOCK),(.1,{'offset_ms':float('nan'),'uncertainty_ms':1})]:
            with self.assertRaises(ValueError):await compare(None,seconds,clock,self.stop)
    def test_urls_use_only_selected_scope(self):
        self.assertEqual(endpoint(LANES['small']).count('@bookTicker'),2)
        self.assertEqual(endpoint(LANES['wide']).count('@bookTicker'),10)

    async def test_cli_cooperative_stop_and_no_market_cache_changes(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);local=root/'.local';local.mkdir()
            cache=local/'live-card.json';cache.write_text('retained sentinel')
            async def fake_compare(session,seconds,clock,stop):
                self.assertIsNotNone(request_stop(local))
                await asyncio.wait_for(stop.wait(),1)
                return {'stop_requested':True,'database_connections':0}
            with patch.object(module,'ROOT',root),patch.object(module,'calibrate',AsyncMock(return_value=CLOCK)),patch.object(module,'compare',side_effect=fake_compare):
                self.assertEqual(await module.run_cli(120),2)
            self.assertIsNone(read_runtime(local))
            self.assertEqual(cache.read_text(),'retained sentinel')
            reports=list((root/'var/comparisons').glob('*/result.json'))
            self.assertEqual(len(reports),1)
            report=json.loads(reports[0].read_text())
            self.assertEqual(report['stop_reason'],'user_requested_stop')
            self.assertEqual(report['status'],'stopped')

    async def test_cli_refuses_overlap_before_calibration(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            with CollectorControl(root/'.local'):
                clock=AsyncMock()
                with patch.object(module,'ROOT',root),patch.object(module,'calibrate',clock):
                    with self.assertRaises(BlockingIOError):await module.run_cli(120)
                clock.assert_not_called()
            self.assertFalse((root/'var/comparisons').exists())
