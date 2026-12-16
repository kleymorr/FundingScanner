"""Recovery isolation and freshness tests; all sockets are local or synthetic."""
import asyncio
from datetime import datetime,timezone
import json
from pathlib import Path
import ssl
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe,run_limits
from fundingscanner.ws_recovery import backoff_seconds,recoverable_ws_error


class FailingSession:
    def __init__(self,error=None):self.calls=0;self.error=error or TimeoutError('synthetic handshake timeout')
    async def ws_connect(self,*args,**kwargs):
        self.calls+=1
        raise self.error


class RecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):
            self.probe=Probe(300)
        self.probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.probe.clock={'binance':dict(offset_ms=0,uncertainty_ms=1),'bybit':dict(offset_ms=0,uncertainty_ms=1)}
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.probe.journal.close();self.temp.cleanup()
    def events(self,source):
        return [r['data']['selected_payload'] for r in map(json.loads,(self.probe.directory/'accepted.jsonl').read_text().splitlines()) if r['data'].get('source')==source]
    async def serve(self,routes):
        app=web.Application()
        for path,handler in routes.items():app.router.add_get(path,handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
    def set_deadline(self,seconds):
        self.probe.first_request=__import__('time').monotonic()
        self.probe.deadline=self.probe.first_request+seconds
    async def send_quotes(self,ws,*,old=False):
        now=int(datetime.now(timezone.utc).timestamp()*1000)-(60000 if old else 0)
        for symbol in ('BTCUSDT','ETHUSDT'):
            await ws.send_json({'data':{'s':symbol,'E':now,'T':now,'b':'100','a':'101','st':1}})

    async def test_twenty_failures_make_only_that_channel_unavailable(self):
        self.probe.limits.update(run_limits(1800,'compact'))
        session=FailingSession()
        with patch.object(self.probe,'ws_recovery_pause',return_value=True):
            await self.probe.websocket(session,'binance','quotes','wss://unused.invalid/public/stream')
        self.assertEqual(session.calls,20)
        self.assertFalse(self.probe.stop.is_set());self.assertIsNone(self.probe.reason)
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'unavailable')
        result=self.probe.summary('complete')
        self.assertEqual(result['status'],'complete')
        self.assertEqual(result['ws_recovery_health'],'degraded')
        self.assertEqual(result['unavailable_channels'],['binance:quotes'])
        self.assertEqual(result['channel_failures_total'],20)

    async def test_per_channel_reservations_bound_all_three_channels(self):
        self.probe.limits.update(run_limits(1800,'compact'))
        session=FailingSession()
        with patch.object(self.probe,'ws_recovery_pause',return_value=True):
            await asyncio.gather(*(self.probe.websocket(session,venue,kind,'wss://unused.invalid/'+kind)
                for venue,kind in (('binance','quotes'),('binance','funding'),('bybit','all'))))
        self.assertEqual(session.calls,60);self.assertEqual(self.probe.ws_openings,60)
        self.assertTrue(all(c['attempts']==20 and c['status']=='unavailable' for c in self.probe.ws_channels.values()))
        self.assertFalse(self.probe.stop.is_set())

    async def test_wait_respects_deadline_and_stop_signal(self):
        self.set_deadline(.01)
        self.assertFalse(await self.probe.ws_recovery_pause(2))
        self.set_deadline(30)
        task=asyncio.create_task(self.probe.ws_recovery_pause(10))
        await asyncio.sleep(0)
        self.probe.stop.set()
        self.assertFalse(await asyncio.wait_for(task,.1))

    async def test_no_reopen_when_deadline_reached_during_pause(self):
        self.set_deadline(30);session=FailingSession()
        async def pause(delay):
            self.probe.deadline=__import__('time').monotonic()-1
            return False
        with patch.object(self.probe,'ws_recovery_pause',side_effect=pause):
            await self.probe.websocket(session,'binance','quotes','wss://unused.invalid/quotes')
        self.assertEqual(session.calls,1)
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'stopped')
        self.assertFalse(self.probe.stop.is_set())

    async def test_cancellation_during_pause_is_stopped_without_new_error(self):
        self.set_deadline(30);session=FailingSession();waiting=asyncio.Event()
        async def pause(delay):
            waiting.set();await asyncio.Event().wait()
        with patch.object(self.probe,'ws_recovery_pause',side_effect=pause):
            task=asyncio.create_task(self.probe.websocket(session,'binance','quotes','wss://unused.invalid/quotes'))
            await waiting.wait();task.cancel()
            with self.assertRaises(asyncio.CancelledError):await task
        self.assertEqual(len(self.events('ws_error')),1)
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'stopped')
        self.assertEqual(session.calls,1)

    async def test_third_connection_gets_fresh_data_after_two_failures(self):
        calls=0
        async def handler(request):
            nonlocal calls
            calls+=1;ws=web.WebSocketResponse();await ws.prepare(request)
            if calls<3:
                await ws.close(code=1012);return ws
            try:
                while not ws.closed:
                    await self.send_quotes(ws);await asyncio.sleep(.005)
            except ConnectionError:pass
            return ws
        base=await self.serve({'/quotes':handler})
        self.probe.limits['ws_attempts_per_channel']=3;self.set_deadline(.15)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        self.assertEqual(calls,3);self.assertFalse(self.probe.stop.is_set())
        ready=self.events('ws_channel_data_ready')
        self.assertTrue(any(e['attempt']==3 and e['after_failures']==2 for e in ready))
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'stopped')

    async def test_exhausted_quotes_does_not_stop_funding_or_sampling(self):
        async def quotes(request):
            ws=web.WebSocketResponse();await ws.prepare(request);await ws.close(code=1012);return ws
        async def funding(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                while not ws.closed:
                    now=int(datetime.now(timezone.utc).timestamp()*1000)
                    for symbol in ('BTCUSDT','ETHUSDT'):
                        await ws.send_json({'data':{'s':symbol,'E':now,'r':'0','T':now+28800000,'st':1}})
                    await asyncio.sleep(.005)
            except ConnectionError:pass
            return ws
        base=await self.serve({'/quotes':quotes,'/funding':funding})
        probe=self.probe;self.set_deadline(.18)
        probe.contracts={('binance','BTCUSDT'):1,('binance','ETHUSDT'):2}
        now=int(datetime.now(timezone.utc).timestamp()*1000)
        probe.binance_info={symbol:{'fundingIntervalHours':8} for symbol in ('BTCUSDT','ETHUSDT')}
        probe.binance_info_checked_ms=now
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(probe.websocket(session,'binance','quotes',base+'/quotes'),probe.websocket(session,'binance','funding',base+'/funding'),probe.samples('funding',.02))
        self.assertFalse(probe.stop.is_set())
        self.assertEqual(probe.ws_channels['binance:quotes']['status'],'unavailable')
        ended=datetime.fromisoformat(probe.ws_channels['binance:quotes']['unavailable_at'])
        samples=[r['data'] for r in map(json.loads,(probe.directory/'accepted.jsonl').read_text().splitlines()) if r['table']=='sample']
        self.assertTrue(any(r['usable'] and datetime.fromisoformat(r['sampled_at'])>ended for r in samples))
        self.assertEqual(probe.ws_channels['binance:funding']['status'],'stopped')

    async def test_watchdog_ignores_pong_traffic(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                while not ws.closed:
                    await ws.pong(b'control only');await asyncio.sleep(.003)
            except ConnectionError:pass
            return ws
        base=await self.serve({'/quotes':handler})
        self.probe.limits.update(ws_attempts_per_channel=1,ws_unconfirmed_reconnect_seconds=.025);self.set_deadline(.3)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        self.assertTrue(self.events('ws_freshness_watchdog'))
        self.assertFalse(self.events('ws_channel_data_ready'));self.assertFalse(self.probe.stop.is_set())

    async def test_repeated_stale_source_is_not_a_fresh_confirmation(self):
        async def handler(request):
            ws=web.WebSocketResponse();await ws.prepare(request)
            try:
                while not ws.closed:
                    await self.send_quotes(ws,old=True);await asyncio.sleep(.003)
            except ConnectionError:pass
            return ws
        base=await self.serve({'/quotes':handler})
        self.probe.limits.update(ws_attempts_per_channel=1,ws_unconfirmed_reconnect_seconds=.025);self.set_deadline(.3)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        self.assertFalse(self.probe.fresh_market_confirmations)
        self.assertTrue(self.events('ws_freshness_watchdog'))
        self.assertTrue(self.events('ws_cleanup_timeout'))
        self.assertFalse(self.probe.stop.is_set())

    async def test_backoff_resets_only_after_sustained_fresh_market_data(self):
        calls=0
        async def handler(request):
            nonlocal calls
            calls+=1;ws=web.WebSocketResponse();await ws.prepare(request)
            if calls==3:
                for _ in range(8):
                    await self.send_quotes(ws);await asyncio.sleep(.005)
            await ws.close(code=1012);return ws
        base=await self.serve({'/quotes':handler})
        self.probe.limits.update(ws_attempts_per_channel=3,ws_healthy_reset_seconds=.02)
        self.set_deadline(2)
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        channel=self.probe.ws_channels['binance:quotes']
        self.assertEqual(channel['failures'],3)
        self.assertEqual(channel['consecutive_failures'],1)
        self.assertFalse(self.probe.stop.is_set())

    async def check_healthy_then_watchdog_penalty(self,healthy_seconds,expected):
        calls=0
        async def handler(request):
            nonlocal calls
            calls+=1;ws=web.WebSocketResponse();await ws.prepare(request)
            if calls==2:
                try:
                    for _ in range(12):
                        await self.send_quotes(ws);await asyncio.sleep(.005)
                    for _ in range(20):
                        await self.send_quotes(ws,old=True);await asyncio.sleep(.005)
                except ConnectionResetError:
                    pass
            await ws.close(code=1012);return ws
        base=await self.serve({'/quotes':handler})
        self.probe.limits.update(ws_attempts_per_channel=2,
            ws_healthy_reset_seconds=healthy_seconds,ws_unconfirmed_reconnect_seconds=6)
        self.set_deadline(2)
        original_ages=self.probe.ws_confirmation_ages
        def accelerated_ages(*args):
            return {key:age*200 for key,age in original_ages(*args).items()}
        async with aiohttp.ClientSession() as session:
            with patch.object(self.probe,'ws_confirmation_ages',side_effect=accelerated_ages):
                await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        channel=self.probe.ws_channels['binance:quotes']
        self.assertTrue(self.events('ws_freshness_watchdog'))
        self.assertEqual(channel['consecutive_failures'],expected)
        self.assertEqual(channel['failures'],2)
        self.assertEqual(channel['attempts'],2)
        self.assertEqual(self.probe.ws_openings,2)
        self.assertEqual(channel['status'],'unavailable')
        self.assertFalse(self.probe.stop.is_set())

    async def test_healthy_period_resets_penalty_before_later_watchdog(self):
        await self.check_healthy_then_watchdog_penalty(.02,1)

    async def test_short_recovery_does_not_reset_penalty_before_watchdog(self):
        await self.check_healthy_then_watchdog_penalty(1,2)

    async def test_handshake_block_and_tls_error_stop_without_retry(self):
        async def handler(request):return web.Response(status=403)
        base=await self.serve({'/quotes':handler})
        async with aiohttp.ClientSession() as session:
            await self.probe.websocket(session,'binance','quotes',base+'/quotes')
        self.assertTrue(self.probe.stop.is_set());self.assertEqual(self.probe.ws_openings,1)
        self.assertEqual(self.probe.ws_channels['binance:quotes']['status'],'fatal')
        self.probe.stop.clear();self.probe.reason=None
        session=FailingSession(ssl.SSLError('synthetic certificate error'))
        await self.probe.websocket(session,'bybit','all','wss://unused.invalid/bybit')
        self.assertTrue(self.probe.stop.is_set());self.assertEqual(session.calls,1)

    async def test_initial_binance_partial_message_cannot_reuse_old_prices(self):
        probe=self.probe;now=int(datetime.now(timezone.utc).timestamp()*1000)
        state=probe.states['binance','BTCUSDT','quotes']
        state.update({'bid':100,'ask':101},now,now,1);state.disconnect()
        probe.message('binance','quotes',{'data':{'s':'BTCUSDT','E':now,'a':'102'}},None)
        self.assertFalse(state.initialized);self.assertFalse(state.active)
        self.assertTrue(self.events('ws_initial_message_rejected'))
        self.assertFalse(probe.fresh_market_confirmations)
        probe.message('binance','quotes',{'data':{'s':'BTCUSDT','E':now,'b':'101','a':'102'}},None)
        self.assertTrue(state.initialized);self.assertTrue(state.active)
        self.assertIn(('binance','BTCUSDT','quotes'),probe.fresh_market_confirmations)

    async def test_bybit_delta_after_disconnect_requires_snapshot(self):
        probe=self.probe;now=int(datetime.now(timezone.utc).timestamp()*1000)
        data={'symbol':'BTCUSDT','bid1Price':'100','ask1Price':'101','fundingRate':'0','nextFundingTime':str(now+28800000)}
        probe.message('bybit','all',{'topic':'tickers.BTCUSDT','type':'snapshot','ts':now,'data':data},None,received_monotonic_ns=100)
        for kind in ('quotes','funding'):probe.states['bybit','BTCUSDT',kind].disconnect()
        probe.message('bybit','all',{'topic':'tickers.BTCUSDT','type':'delta','ts':now,'data':{'bid1Price':'102'}},None,received_monotonic_ns=300)
        self.assertFalse(probe.states['bybit','BTCUSDT','quotes'].initialized)
        self.assertEqual(probe.fresh_market_confirmations['bybit','BTCUSDT','quotes'],100)
        probe.message('bybit','all',{'topic':'tickers.BTCUSDT','type':'snapshot','ts':now,'data':data},None,received_monotonic_ns=400)
        self.assertTrue(probe.states['bybit','BTCUSDT','quotes'].initialized)
        self.assertEqual(probe.fresh_market_confirmations['bybit','BTCUSDT','quotes'],400)

    async def test_backoff_grows_and_is_capped_independently_of_attempt_budget(self):
        self.assertEqual([backoff_seconds(n,2,120,0) for n in range(1,10)],[2,4,8,16,32,64,120,120,120])
        self.assertEqual(backoff_seconds(20,2,120,1),120)
        limits=run_limits(1800,'compact')
        self.assertEqual(limits['ws_attempts_per_channel'],20);self.assertEqual(limits['ws_openings_max'],60)
        self.assertEqual(limits['ws_unconfirmed_reconnect_seconds'],15)
        self.assertEqual(limits['http_attempts_max'],213)
        self.assertFalse(recoverable_ws_error(ConnectionError(),'process_text',{}))
        self.assertFalse(recoverable_ws_error(ConnectionError(),'close_event',{'peer_close_code':1008}))
        self.assertTrue(recoverable_ws_error(ConnectionError(),'close_event',{'peer_close_code':1012}))


if __name__=='__main__':unittest.main()
