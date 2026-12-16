"""Fixed-delay opt-in: loopback or fake sessions, no SQL or real exchanges."""
import ast,asyncio,inspect,tempfile,textwrap,time,unittest
from pathlib import Path
from unittest.mock import patch
import aiohttp
from aiohttp import web
from fundingscanner import fixed_retry_probe as fixed,stable_probe as stable
from tests.test_stable_collector import launcher

class DelayAssignmentNormalizer(ast.NodeTransformer):
    def visit_Assign(self,node):
        if any(isinstance(t,ast.Name) and t.id=='delay' for t in node.targets):node.value=ast.Constant('retry delay expression')
        return self.generic_visit(node)

class FixedPolicyTests(unittest.TestCase):
    def test_receive_loop_differs_only_in_retry_delay_expression(self):
        trees=[]
        for cls in (stable.Probe,fixed.Probe):
            tree=ast.parse(textwrap.dedent(inspect.getsource(cls.websocket)))
            trees.append(ast.dump(DelayAssignmentNormalizer().visit(tree)))
        self.assertEqual(*trees)
    def test_funding_and_freshness_implementation_inherited_unchanged(self):
        for name in ('funding_info','controls','set_interval','samples','message','record_fresh_market','ws_confirmation_ages','ws_recovery_pause'):
            self.assertIs(getattr(fixed.Probe,name),getattr(stable.Probe,name),name)
    def test_launcher_mode_is_explicit_and_default_unchanged(self):
        self.assertIn('fundingscanner.stable_probe',launcher.command(120))
        self.assertIn('fundingscanner.fixed_retry_probe',launcher.command(120,'fixed'))
        with self.assertRaises(ValueError):launcher.command(120,'unknown')

class FixedRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch.object(stable,'ROOT',Path(self.temp.name)):self.p=fixed.Probe(600,'latest')
        self.p.exchanges={'binance':1,'bybit':2}
        self.p.clock={'binance':{'offset_ms':0,'uncertainty_ms':1}}
        self.p.first_request=time.monotonic();self.p.deadline=self.p.first_request+600
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.p.journal.close();self.temp.cleanup()
    async def test_fixed_delay_does_not_grow_and_channel_budget_preserved(self):
        class Failed:
            async def ws_connect(self,*args,**kwargs):raise TimeoutError('synthetic')
        seen=[]
        async def pause(delay):seen.append(delay);return True
        with patch.object(self.p,'ws_recovery_pause',side_effect=pause),patch.object(fixed.random,'random',return_value=.25):
            await self.p.websocket(Failed(),'binance','quotes','wss://unused.invalid/quotes')
        self.assertEqual(seen,[5.25]*19)
        self.assertEqual(self.p.ws_openings,20)
        ch=self.p.ws_channels['binance:quotes']
        self.assertEqual(ch['failures'],20);self.assertEqual(ch['retry_delay_seconds'],5.25)
        self.assertEqual(ch['status'],'unavailable');self.assertFalse(self.p.stop.is_set())
        self.assertEqual(self.p.summary('complete')['ws_retry_mode'],'fixed')
    async def test_three_channels_still_share_sixty_openings_limit(self):
        class Failed:
            async def ws_connect(self,*args,**kwargs):raise TimeoutError('synthetic')
        with patch.object(self.p,'ws_recovery_pause',return_value=True):
            await asyncio.gather(*(self.p.websocket(Failed(),v,k,'wss://unused.invalid/'+k) for v,k in [('binance','quotes'),('binance','funding'),('bybit','all')]))
        self.assertEqual(self.p.ws_openings,60)
        self.assertTrue(all(c['attempts']==20 for c in self.p.ws_channels.values()))
        self.assertFalse(self.p.stop.is_set())
    async def test_fixed_wait_obeys_deadline_and_stop(self):
        self.p.deadline=time.monotonic()+.02
        self.assertFalse(await self.p.ws_recovery_pause(5.25))
        self.p.deadline=time.monotonic()+10
        task=asyncio.create_task(self.p.ws_recovery_pause(5.25));await asyncio.sleep(0)
        self.p.finish_early('user_requested_stop')
        self.assertFalse(await asyncio.wait_for(task,.1))
    async def test_failure_does_not_interrupt_live_funding_or_accept_old_quotes(self):
        calls={'quotes':0,'funding':0}
        async def handler(request):
            kind=request.match_info['kind'];calls[kind]+=1
            ws=web.WebSocketResponse();await ws.prepare(request)
            if kind=='quotes':await ws.close(code=1012);return ws
            try:
                for _ in range(50):
                    now=int(time.time()*1000)
                    for s in self.p.symbols:await ws.send_json({'data':{'s':s,'E':now,'r':'0.0001','T':now+3600000}})
                    await asyncio.sleep(.004)
            except ConnectionResetError:pass
            await ws.close();return ws
        app=web.Application();app.router.add_get('/{kind}',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.01);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        base=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
        self.p.deadline=time.monotonic()+.15;self.p.limits['ws_attempts_per_channel']=2
        # Actual deadline rejects the five-second pause, so quotes exhaust their
        # current window without interfering with the continuously live funding.
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(self.p.websocket(session,'binance','quotes',base+'/quotes'),self.p.websocket(session,'binance','funding',base+'/funding'))
        self.assertEqual(calls,{'quotes':1,'funding':1})
        self.assertEqual(self.p.ws_channels['binance:funding']['failures'],0)
        self.assertGreater(self.p.sources['binance:binance_funding'],0)
        self.assertFalse(self.p.stop.is_set())
        # Repeated old input retains source age; a recent receipt cannot refresh it.
        now=int(time.time()*1000)
        for _ in range(2):self.p.message('binance','quotes',{'data':{'s':'BTCUSDT','E':now-20000,'b':'100','a':'101'}},'synthetic')
        self.assertIn('source_age_exceeds_6s',self.p.states['binance','BTCUSDT','quotes'].quality('quotes',now,0,1))

    async def test_funding_and_bybit_retry_delays_remain_exponential(self):
        class Failed:
            async def ws_connect(self,*args,**kwargs):raise TimeoutError('synthetic')
        self.p.limits['ws_attempts_per_channel']=3
        for venue,kind in [('binance','funding'),('bybit','all')]:
            seen=[]
            async def pause(delay):seen.append(delay);return True
            with patch.object(self.p,'ws_recovery_pause',side_effect=pause),patch.object(fixed.random,'random',return_value=.25):
                await self.p.websocket(Failed(),venue,kind,'wss://unused.invalid/'+kind)
            self.assertEqual(seen,[2.25,4.25])
