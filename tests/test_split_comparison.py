"""Equal-scope split diagnostics; all network traffic is loopback."""
import asyncio,json,tempfile,time,unittest
from pathlib import Path
from unittest.mock import AsyncMock,patch
import aiohttp
from aiohttp import web
from fundingscanner import scope_comparison as module
from fundingscanner.scope_comparison import compare,comparison_layout,split_scores,SPLIT_LANES
from fundingscanner.scope import BASELINE_SYMBOLS as SYMBOLS
from fundingscanner.collector_control import request_stop
from fundingscanner.ws_transport import ObservedWebSocketResponse

CLOCK={'offset_ms':0,'uncertainty_ms':1}
class SplitScoringTests(unittest.TestCase):
    def test_partition_and_equal_scheme_budget(self):
        lanes,limits=comparison_layout('split',6)
        self.assertEqual(len(lanes['group_a']),5);self.assertEqual(len(lanes['group_b']),5)
        self.assertFalse(set(lanes['group_a']) & set(lanes['group_b']))
        self.assertEqual(set(lanes['group_a']+lanes['group_b']),set(SYMBOLS))
        self.assertEqual(limits['combined'],limits['group_a']+limits['group_b'])
        self.assertEqual(sum(limits.values()),12)
        self.assertIn('BTCUSDT',lanes['group_a']);self.assertIn('ETHUSDT',lanes['group_b'])
    def test_all_ten_symbols_count_once_per_scheme(self):
        def row():return {'lanes':{name:{s:{'reasons':[]} for s in symbols} for name,symbols in SPLIT_LANES.items()}}
        a=row();b=row();a['lanes']['group_a']['BTCUSDT']['reasons']=['source_age_exceeds_6s']
        b['lanes']['combined']['ETHUSDT']['reasons']=['stream_not_initialized_or_disconnected']
        scores=split_scores([a,b])
        self.assertEqual(len(scores['symbols']),10)
        for v in scores['schemes'].values():
            self.assertEqual(v['symbol_points_total'],20);self.assertEqual(v['symbol_points_usable'],19)
            self.assertEqual(v['all_symbols_usable_checkpoints'],1)
        self.assertEqual(scores['symbols']['BTCUSDT']['combined_usable'],2)
        self.assertEqual(scores['symbols']['BTCUSDT']['split_usable'],1)
        self.assertEqual(scores['symbols']['ETHUSDT']['combined_usable'],1)
        self.assertEqual(scores['symbols']['ETHUSDT']['split_usable'],2)
    def test_invalid_profile_or_budget_rejected(self):
        for args in [('invalid',6),('split',1)]:
            with self.assertRaises(ValueError):comparison_layout(*args)

class SplitTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):self.runner=None;self.stop=asyncio.Event()
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
    async def run_local(self,mode,seconds=.15,attempts=6):
        async def handler(request):
            name=request.match_info['name'];ws=web.WebSocketResponse();await ws.prepare(request)
            if mode=='all_close' or (mode=='one_close' and name=='group_a'):
                await ws.close(code=1012);return ws
            try:
                for _ in range(30):
                    now=int(time.time()*1000)-(60000 if mode=='old' and name=='group_b' else 0)
                    for s in SPLIT_LANES[name]:
                        await ws.send_json({'data':{'s':s,'E':now,'b':'23456.78','a':'23456.79'}})
                    if mode=='stop':self.stop.set()
                    await asyncio.sleep(.005)
            except ConnectionResetError:pass
            await ws.close();return ws
        app=web.Application();app.router.add_get('/{name}',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.01);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        base=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
        async with aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse) as session:
            return await compare(session,seconds,CLOCK,self.stop,profile='split',urls={name:base+'/'+name for name in SPLIT_LANES},period=.01,attempt_limit=attempts,backoff_base=0)
    async def test_three_streams_same_scope_and_no_price_retention(self):
        r=await self.run_local('fresh')
        self.assertEqual(set(r['lanes']),set(SPLIT_LANES))
        self.assertEqual(r['version'],2);self.assertEqual(r['profile'],'split')
        self.assertGreater(r['scheme_comparison']['schemes']['split']['all_symbols_usable_checkpoints'],0)
        self.assertGreater(r['scheme_comparison']['schemes']['combined']['all_symbols_usable_checkpoints'],0)
        self.assertNotIn('23456.78',json.dumps(r));self.assertNotIn('23456.79',json.dumps(r))
        self.assertEqual(r['database_connections'],0)
    async def test_one_group_failure_does_not_hide_other_group(self):
        r=await self.run_local('one_close')
        self.assertEqual(r['lanes']['group_a']['failures'],3)
        self.assertEqual(r['lanes']['group_b']['failures'],0)
        self.assertEqual(r['lanes']['combined']['failures'],0)
        points=r['scheme_comparison']['symbols']
        self.assertEqual(points['BTCUSDT']['split_usable'],0)
        self.assertGreater(points['ETHUSDT']['split_usable'],0)
        self.assertGreater(points['BTCUSDT']['combined_usable'],0)
    async def test_total_openings_bounded_and_equal_per_scheme(self):
        r=await self.run_local('all_close',seconds=.25)
        actual={name:len(lane['attempts']) for name,lane in r['lanes'].items()}
        self.assertEqual(actual,{'combined':6,'group_a':3,'group_b':3})
        self.assertEqual(sum(actual.values()),r['limits']['max_total_openings'])
    async def test_old_group_is_never_made_fresh_by_other_group(self):
        r=await self.run_local('old')
        points=r['scheme_comparison']['symbols']
        self.assertGreater(points['BTCUSDT']['split_usable'],0)
        self.assertEqual(points['ETHUSDT']['split_usable'],0)
        self.assertGreater(points['ETHUSDT']['combined_usable'],0)
    async def test_stop_finishes_all_three(self):
        r=await self.run_local('stop',seconds=1)
        self.assertTrue(r['stop_requested']);self.assertLess(r['elapsed_seconds'],.8)
    async def test_cli_passes_split_profile_and_reuses_stop_command(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp)
            async def fake_compare(session,seconds,clock,stop,**kwargs):
                self.assertEqual(kwargs,{'profile':'split'})
                self.assertIsNotNone(request_stop(root/'.local'))
                await asyncio.wait_for(stop.wait(),1)
                return {'profile':'split','stop_requested':True}
            with patch.object(module,'ROOT',root),patch.object(module,'calibrate',AsyncMock(return_value=CLOCK)),patch.object(module,'compare',side_effect=fake_compare):
                self.assertEqual(await module.run_cli(120,'split'),2)
            files=list((root/'var/comparisons').glob('split-*/result.json'))
            self.assertEqual(len(files),1)
            self.assertEqual(json.loads(files[0].read_text())['stop_reason'],'user_requested_stop')
