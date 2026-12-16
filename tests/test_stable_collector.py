"""Pinned stable collector: hashes, preserved funding, loopback recovery only."""
import asyncio,ast,hashlib,importlib.util,inspect,json,tempfile,textwrap,time,unittest
from pathlib import Path
from unittest.mock import patch
import aiohttp
from aiohttp import web
from fundingscanner import stable_probe as stable
from fundingscanner import probe as experimental
from fundingscanner.scope import SYMBOLS

ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('collect_stable_command',ROOT/'scripts/collect_stable.py')
launcher=importlib.util.module_from_spec(spec);spec.loader.exec_module(launcher)

class StableSelectionTests(unittest.TestCase):
    def test_exact_reference_snapshot_and_explicit_launcher(self):
        config=json.loads((ROOT/'config/stable-collector.json').read_text())
        self.assertEqual(hashlib.sha256(Path(stable.__file__).read_bytes()).hexdigest(),config['collector_sha256'])
        self.assertEqual(Path(stable.__file__).read_bytes(),(ROOT/config['original_snapshot']).read_bytes())
        command=launcher.command(120)
        self.assertIn('fundingscanner.stable_probe',command)
        self.assertEqual(command[-3:],['--storage','latest','--publish-card'])
        self.assertNotIn('grouped',command)
        self.assertIn('fundingscanner.stable_probe',(ROOT/'scripts/probe').read_text())
        self.assertIn('-m fundingscanner.probe ',(ROOT/'scripts/probe-current').read_text())
        for seconds in (0,1801,True):
            with self.assertRaises(ValueError):launcher.command(seconds)
    def test_funding_implementation_not_rolled_back(self):
        for name in ('funding_info','set_interval','controls'):
            old=ast.dump(ast.parse(textwrap.dedent(inspect.getsource(getattr(stable.Probe,name)))))
            current=ast.dump(ast.parse(textwrap.dedent(inspect.getsource(getattr(experimental.Probe,name)))))
            self.assertEqual(old,current,name)
    def test_ten_symbols_latest_and_bounded_recovery_preserved(self):
        with tempfile.TemporaryDirectory() as temp,patch.object(stable,'ROOT',Path(temp)):
            p=stable.Probe(120,'latest',publish_card=True)
            try:
                self.assertEqual(p.symbols,SYMBOLS);self.assertEqual(len(p.states),4*len(SYMBOLS))
                self.assertEqual(p.limits['ws_attempts_per_channel'],20)
                self.assertEqual(p.limits['ws_openings_max'],60)
                self.assertEqual(p.limits['ws_unconfirmed_reconnect_seconds'],15)
                self.assertTrue(p.publish_card)
            finally:p.journal.close()

class StableRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch.object(stable,'ROOT',Path(self.temp.name)):self.p=stable.Probe(1,'latest')
        self.p.exchanges={'binance':1,'bybit':2}
        self.p.clock={'binance':{'offset_ms':0,'uncertainty_ms':1},'bybit':{'offset_ms':0,'uncertainty_ms':1}}
        self.p.first_request=time.monotonic();self.p.deadline=self.p.first_request+.2
        self.p.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.p.journal.close();self.temp.cleanup()
    async def test_quote_recovery_does_not_stop_funding(self):
        calls={'quotes':0,'funding':0}
        async def handler(request):
            kind=request.match_info['kind'];calls[kind]+=1
            ws=web.WebSocketResponse();await ws.prepare(request)
            if kind=='quotes' and calls[kind]==1:
                await ws.close(code=1012);return ws
            try:
                for _ in range(50):
                    now=int(time.time()*1000)
                    for symbol in self.p.symbols:
                        data={'s':symbol,'E':now}
                        data.update({'b':'100','a':'101'} if kind=='quotes' else {'r':'-0.0001','T':now+3600000})
                        await ws.send_json({'data':data})
                    await asyncio.sleep(.004)
            except ConnectionResetError:pass
            await ws.close();return ws
        app=web.Application();app.router.add_get('/{kind}',handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.01);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        base=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(self.p.websocket(session,'binance','quotes',base+'/quotes'),self.p.websocket(session,'binance','funding',base+'/funding'))
        self.assertEqual(calls,{'quotes':2,'funding':1})
        self.assertEqual(self.p.ws_channels['binance:quotes']['failures'],1)
        self.assertEqual(self.p.ws_channels['binance:funding']['failures'],0)
        self.assertFalse(self.p.stop.is_set())
        self.assertGreater(self.p.sources['binance:binance_funding'],0)
        self.assertEqual(str(self.p.states['binance','ETHUSDT','funding'].values['funding_rate']),'-0.0001')
