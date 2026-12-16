"""Grouped production Probe tested with loopback WS and no SQL execution."""
import asyncio,json,tempfile,time,unittest
from pathlib import Path
from unittest.mock import patch
import aiohttp
from aiohttp import web
from fundingscanner.probe import Probe
from fundingscanner.ws_transport import ObservedWebSocketResponse,handshake_trace
from fundingscanner.scope import SYMBOLS
from fundingscanner.close_evidence import CloseEvidence

class GroupPlanTests(unittest.TestCase):
    def test_opt_in_plan_and_reversible_single_default(self):
        with tempfile.TemporaryDirectory() as temp,patch('fundingscanner.probe.ROOT',Path(temp)):
            p=Probe(120,'latest',binance_quotes_mode='grouped');old=Probe(120,'latest')
            try:
                self.assertEqual(set(p.quote_groups['a']+p.quote_groups['b']),set(SYMBOLS))
                self.assertFalse(set(p.quote_groups['a']) & set(p.quote_groups['b']))
                self.assertEqual([len(v) for v in p.quote_groups.values()],[len(SYMBOLS)//2]*2)
                self.assertEqual(len(p.states),4*len(SYMBOLS))
                self.assertEqual(len(p.websocket_plan()),4);self.assertEqual(len(old.websocket_plan()),3)
                self.assertEqual(p.limits['ws_openings_max'],old.limits['ws_openings_max'])
                self.assertEqual(p.limits['ws_connector_limit_per_host'],3)
                self.assertEqual(old.limits['ws_connector_limit_per_host'],2)
                self.assertEqual(p.websocket_plan()[2:],old.websocket_plan()[1:])
                self.assertEqual(p.limits['binance_quotes_mode'],'grouped')
                self.assertEqual(old.limits['binance_quotes_mode'],'single')
            finally:p.journal.close();old.journal.close()
    def test_invalid_modes_do_not_create_runs(self):
        with tempfile.TemporaryDirectory() as temp,patch('fundingscanner.probe.ROOT',Path(temp)):
            for kwargs in ({'binance_quotes_mode':'invalid'}, {'binance_quotes_mode':'grouped','symbols':('BTCUSDT',)}):
                with self.assertRaises(ValueError):Probe(120,'latest',**kwargs)
            with self.assertRaises(ValueError):Probe(120,'compact',binance_quotes_mode='grouped')
            self.assertFalse((Path(temp)/'var').exists())
    def test_group_evidence_is_separate_and_bounded(self):
        e=CloseEvidence(channels=('binance:quotes:a','binance:quotes:b','binance:funding','bybit:all'))
        for group in ('a','b'):
            for _ in range(25):e.capture('binance',{'source':'ws_error','selected_payload':{'kind':'quotes','group':group}})
        rows=e.export()['channels']
        for group in ('a','b'):
            self.assertEqual(rows['binance:quotes:'+group]['observed'],25)
            self.assertEqual(rows['binance:quotes:'+group]['dropped'],5)
            self.assertEqual(len(rows['binance:quotes:'+group]['events']),20)
        self.assertEqual(rows['binance:funding']['observed'],0)

class GroupTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):
            self.p=Probe(1,'latest',binance_quotes_mode='grouped')
        self.p.exchanges={'binance':1,'bybit':2}
        self.p.clock={'binance':{'offset_ms':0,'uncertainty_ms':1},'bybit':{'offset_ms':0,'uncertainty_ms':1}}
        self.p.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.p.journal.close();self.temp.cleanup()
    def deadline(self,seconds):self.p.first_request=time.monotonic();self.p.deadline=self.p.first_request+seconds
    async def serve(self,handler):
        app=web.Application();app.router.add_get('/ws',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.01);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/ws'
    async def send(self,ws,group):
        for s in self.p.quote_groups[group]:
            await ws.send_json({'data':{'s':s,'E':int(time.time()*1000),'b':'100','a':'101'}})
    def session(self):return aiohttp.ClientSession(ws_response_class=ObservedWebSocketResponse,trace_configs=[handshake_trace(self.p)])
    async def test_disconnect_only_invalidates_its_group_and_trace_no_collision(self):
        async def handler(request):
            group=request.query['group'];ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                for i in range(50):
                    await self.send(ws,group)
                    if group=='a' and i==4:break
                    await asyncio.sleep(.005)
            except ConnectionResetError:pass
            await ws.close(code=1012);return ws
        seen=[];original=self.p.observation
        def observe(*args,**kwargs):
            if args[1]=='ws_handshake_trace':seen.append(str(kwargs.get('connection_id')))
            return original(*args,**kwargs)
        self.p.observation=observe
        url=await self.serve(handler);self.deadline(.24)
        async with self.session() as session:
            a=asyncio.create_task(self.p.websocket(session,'binance','quotes',url+'?group=a',group='a'))
            b=asyncio.create_task(self.p.websocket(session,'binance','quotes',url+'?group=b',group='b'))
            await a
            self.assertTrue(all(not self.p.states['binance',s,'quotes'].active for s in self.p.quote_groups['a']))
            self.assertTrue(all(self.p.states['binance',s,'quotes'].active for s in self.p.quote_groups['b']))
            await b
        self.assertEqual(self.p.ws_channels['binance:quotes:a']['failures'],1)
        self.assertEqual(self.p.ws_channels['binance:quotes:b']['failures'],0)
        self.assertFalse(self.p.handshake_context)
        self.assertEqual(self.p.sources['binance:ws_handshake_trace'],2)
        self.assertEqual(len(set(seen)),2)
        self.assertEqual({self.p.ws_connection_scopes[cid]['group'] for cid in seen},{'a','b'})
        rows=self.p.close_evidence.export()['channels']
        self.assertEqual(rows['binance:quotes:a']['events'][0]['details']['group'],'a')
        self.assertTrue(any(e['details'].get('peer_close_code')==1012 for e in rows['binance:quotes:a']['events']))
    async def test_absent_other_group_does_not_trigger_this_group_watchdog(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                for _ in range(40):await self.send(ws,'a');await asyncio.sleep(.004)
            except ConnectionResetError:pass
            await ws.close();return ws
        url=await self.serve(handler);self.deadline(.12)
        self.p.limits['ws_unconfirmed_reconnect_seconds']=.025
        async with self.session() as session:await self.p.websocket(session,'binance','quotes',url,group='a')
        self.assertEqual(self.p.ws_channels['binance:quotes:a']['failures'],0)
        self.assertTrue(all(not self.p.states['binance',s,'quotes'].initialized for s in self.p.quote_groups['b']))
        self.assertNotIn('binance:ws_freshness_watchdog',self.p.sources)
    async def test_foreign_group_payload_cannot_mutate_other_state(self):
        self.p.ws_connection_scopes['test']={'group':'a','symbols':self.p.quote_groups['a']}
        self.p.message('binance','quotes',{'data':{'s':'ETHUSDT','E':int(time.time()*1000),'b':'999','a':'1000'}},'test')
        self.assertFalse(self.p.states['binance','ETHUSDT','quotes'].active)
        self.assertEqual(self.p.errors['ws_out_of_scope_symbol'],1)
        self.assertEqual(set(self.p.ws_health('binance','quotes','test')['market_states']),{s+':quotes' for s in self.p.quote_groups['a']})
    async def test_total_attempts_preserved_with_four_channels(self):
        class Failed:
            async def ws_connect(self,*args,**kwargs):raise TimeoutError('local synthetic failure')
        self.p.limits['ws_attempts_per_channel']=20;self.deadline(1)
        with patch.object(self.p,'ws_recovery_pause',return_value=True):
            await asyncio.gather(self.p.websocket(Failed(),'binance','quotes','wss://unused.invalid/ws?a',group='a'),
                self.p.websocket(Failed(),'binance','quotes','wss://unused.invalid/ws?b',group='b'),
                self.p.websocket(Failed(),'binance','funding','wss://unused.invalid/funding'),
                self.p.websocket(Failed(),'bybit','all','wss://unused.invalid/bybit'))
        self.assertEqual(self.p.ws_openings,60)
        self.assertEqual({k:v['attempts'] for k,v in self.p.ws_channels.items()},
            {'binance:quotes:a':10,'binance:quotes:b':10,'binance:funding':20,'bybit:all':20})
        self.assertFalse(self.p.stop.is_set())
    async def test_user_stop_finishes_both_groups(self):
        connected=set()
        async def handler(request):
            group=request.query['group'];ws=web.WebSocketResponse();await ws.prepare(request);connected.add(group)
            try:
                while len(connected)<2:await asyncio.sleep(.002)
                self.p.finish_early('user_requested_stop');await self.send(ws,group)
                await asyncio.sleep(.01)
            except ConnectionResetError:pass
            await ws.close();return ws
        url=await self.serve(handler);self.deadline(1)
        async with self.session() as session:
            await asyncio.gather(*(self.p.websocket(session,'binance','quotes',url+'?group='+g,group=g) for g in ('a','b')))
        self.assertEqual(self.p.reason,'user_requested_stop')
        self.assertTrue(all(c['status']=='stopped' for c in self.p.ws_channels.values()))
        self.assertTrue(all(not state.active for state in self.p.states.values()))

    async def test_group_shutdown_evidence_survives_finalization(self):
        self.p.ws_connection_scopes['a-close']={'group':'a','symbols':self.p.quote_groups['a']}
        self.p.finalizing=True
        self.p.observation('binance','ws_disconnected',{'kind':'quotes','deadline_reached':True,'reason':'run_stopping'},connection_id='a-close')
        rows=self.p.close_evidence.export()['channels']
        self.assertEqual(rows['binance:quotes:a']['observed'],1)
        self.assertEqual(rows['binance:quotes:b']['observed'],0)
        self.assertTrue(rows['binance:quotes:a']['events'][0]['details']['deadline_reached'])
        self.assertTrue(self.p.queue.empty())
