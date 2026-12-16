"""Transient periodic REST failures must not refresh metadata or kill a healthy run."""
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import ssl
import tempfile
import time
import unittest
from unittest.mock import patch

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe, run_limits
from fundingscanner.rest_policy import retryable_exception, retryable_http


class Response:
    headers = {}
    def __init__(self,status=200,body='{}'):
        self.status,self.body=status,body
    async def __aenter__(self):
        return self
    async def __aexit__(self,*args):
        return False
    async def text(self):
        return self.body


class Session:
    def __init__(self,*outcomes):
        self.outcomes=list(outcomes)
        self.calls=0
    def get(self,*args,**kwargs):
        result=self.outcomes[min(self.calls,len(self.outcomes)-1)]
        self.calls+=1
        if isinstance(result,BaseException):
            raise result
        return result


class RestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):
            self.probe=Probe(300)
        self.pause=patch.object(self.probe,'retry_pause',return_value=True)
        self.pause.start()
    async def asyncTearDown(self):
        self.pause.stop()
        self.probe.journal.close()
        self.temp.cleanup()
    def rows(self,source):
        return [r['data'] for r in map(json.loads,(self.probe.directory/'accepted.jsonl').read_text().splitlines()) if r['data'].get('source')==source]
    async def fetch(self,session):
        return await self.probe.control_get(session,'binance','funding_info','/unused')

    async def test_timeout_then_success_recovers_without_stopping(self):
        session=Session(TimeoutError(),Response(body='[]'))
        self.assertIsNotNone(await self.fetch(session))
        self.assertEqual(session.calls,2)
        self.assertEqual(self.probe.rest_retries,1)
        self.assertFalse(self.probe.stop.is_set())
        self.assertEqual(len(self.rows('control_recovered')),1)

    async def test_repeated_failure_keeps_last_success_and_later_recovers(self):
        await self.fetch(Session(Response()))
        key=next(iter(self.probe.control_health))
        original=self.probe.control_health[key]['last_success_ms']
        self.assertIsNone(await self.fetch(Session(TimeoutError())))
        self.assertEqual(self.probe.control_health[key]['last_success_ms'],original)
        self.assertEqual(self.probe.control_health[key]['status'],'unavailable')
        self.assertFalse(self.probe.stop.is_set())
        await self.fetch(Session(Response()))
        self.assertEqual(self.probe.control_health[key]['status'],'received')
        self.assertEqual(len(self.rows('control_recovered')),1)

    async def test_server_errors_retry_but_blocks_and_api_errors_do_not(self):
        for status in (500,502,503,504):
            session=Session(Response(status),Response())
            self.assertIsNotNone(await self.fetch(session))
            self.assertEqual(session.calls,2)
        for status,body in ((403,'{}'),(418,'{}'),(429,'{}'),(200,'{"retCode":10006}'),(503,'{"code":-1001}')):
            self.probe.stop.clear();self.probe.reason=None
            session=Session(Response(status,body))
            self.assertIsNone(await self.fetch(session))
            self.assertEqual(session.calls,1)
            self.assertTrue(self.probe.stop.is_set())

    async def test_bad_json_and_tls_are_terminal(self):
        for outcome in (Response(200,'not JSON'),ssl.SSLError('synthetic certificate failure')):
            self.probe.stop.clear();self.probe.reason=None
            session=Session(outcome)
            self.assertIsNone(await self.fetch(session))
            self.assertTrue(self.probe.stop.is_set())
            self.assertEqual(session.calls,1)

    async def test_global_retry_budget_leaves_scheduled_refreshes_running(self):
        session=Session(TimeoutError())
        for _ in range(12):
            await self.fetch(session)
        budget=self.probe.limits['control_retries_max']
        self.assertEqual(self.probe.rest_retries,budget)
        self.assertEqual(session.calls,12+budget)
        self.assertFalse(self.probe.stop.is_set())
        self.assertEqual(self.rows('control_refresh_failed')[-1]['selected_payload']['reason'],'retry_budget_exhausted')

    async def test_last_retry_slot_cannot_be_taken_by_two_venues(self):
        budget=self.probe.limits['control_retries_max']
        self.probe.rest_retries=budget-1
        ready=0
        both=asyncio.Event()
        async def pause(delay):
            nonlocal ready
            ready+=1
            if ready==2:both.set()
            await both.wait()
            return True
        session=Session(TimeoutError())
        with patch.object(self.probe,'retry_pause',side_effect=pause):
            await asyncio.gather(self.fetch(session), self.probe.control_get(session,'bybit','ticker','/unused'))
        self.assertEqual(self.probe.rest_retries,budget)
        self.assertEqual(session.calls,3)

    async def test_periodic_deadline_does_not_restart_or_exceed_run(self):
        self.probe.first_request=time.monotonic()
        self.probe.deadline=self.probe.first_request-.1
        session=Session(TimeoutError())
        self.assertIsNone(await self.fetch(session))
        self.assertEqual(session.calls,0)
        self.assertFalse(self.probe.stop.is_set())

    async def test_stop_interrupts_real_backoff(self):
        self.pause.stop()
        session=Session(TimeoutError())
        task=asyncio.create_task(self.fetch(session))
        while session.calls==0:await asyncio.sleep(0)
        self.probe.stop.set()
        await asyncio.wait_for(task,.2)
        self.assertEqual(session.calls,1)
        self.assertEqual(self.probe.rest_retries,0)

    async def test_failed_refresh_does_not_refresh_interval_turnover_or_clock(self):
        probe=self.probe
        now=int(datetime.now(timezone.utc).timestamp()*1000)
        probe.binance_info={'BTCUSDT':{'fundingIntervalHours':8}}
        probe.binance_info_checked_ms=now-100000
        probe.set_interval('BTCUSDT')
        probe.turnover['binance','BTCUSDT']={'value':'2000000','received_ms':now-100000}
        probe.clock['binance']={'offset_ms':0,'uncertainty_ms':1}
        before=(probe.binance_info_checked_ms,dict(probe.turnover),dict(probe.clock))
        await probe.funding_info(Session(TimeoutError()),control=True)
        self.assertEqual(before,(probe.binance_info_checked_ms,probe.turnover,probe.clock))
        probe.contracts['binance','BTCUSDT']=1
        probe.states['binance','BTCUSDT','funding'].update({'funding_rate':0,'next_funding_ms':now+100000},now,now,1)
        probe.first_request=time.monotonic();probe.deadline=probe.first_request+.015
        await probe.samples('funding',.01)
        rows=[json.loads(l)['data'] for l in (probe.directory/'accepted.jsonl').read_text().splitlines() if json.loads(l)['table']=='sample']
        self.assertTrue(rows)
        self.assertFalse(rows[0]['usable'])
        self.assertIn('interval_confirmation_older_than_90s',rows[0]['reasons'])

    async def test_bybit_controls_not_blocked_by_binance_failure(self):
        probe=self.probe;probe.duration=120;probe.first_request=0;probe.deadline=120
        now=[0];bybit=asyncio.Event();seen=[]
        async def sleep(delay):now[0]+=delay
        async def fetch(session,venue,source,*args,**kwargs):
            if venue=='bybit':bybit.set();seen.append('bybit')
            if source=='funding_info':
                await asyncio.wait_for(bybit.wait(),.2)
                seen.append('binance_finished_wait')
            return None
        with patch('fundingscanner.probe.time.monotonic',side_effect=lambda:now[0]),patch('fundingscanner.probe.asyncio.sleep',side_effect=sleep),patch.object(probe,'control_get',side_effect=fetch):
            await probe.controls(None)
        self.assertLess(seen.index('bybit'),seen.index('binance_finished_wait'))

    async def test_30_minute_schedule_with_all_controls_failing_is_bounded(self):
        probe=self.probe;probe.duration=1800;probe.limits=run_limits(1800,'compact')
        probe.first_request=1;probe.deadline=1801;probe.http_count=15
        now=[1]
        async def sleep(delay):now[0]+=delay
        session=Session(TimeoutError())
        with patch('fundingscanner.probe.time.monotonic',side_effect=lambda:now[0]),patch('fundingscanner.probe.asyncio.sleep',side_effect=sleep):
            await probe.controls(session)
        self.assertEqual(probe.http_count,213)
        self.assertEqual(session.calls,198)
        self.assertEqual(probe.rest_retries,10)
        self.assertFalse(probe.stop.is_set())
        self.assertTrue(all(h['status']=='unavailable' for h in probe.control_health.values()))

    async def test_timeout_at_periodic_deadline_is_not_fatal(self):
        class Hanging(Response):
            async def __aenter__(self):
                await asyncio.sleep(20)
        self.probe.duration=.02
        session=Session(Hanging())
        started=time.monotonic()
        self.assertIsNone(await self.fetch(session))
        self.assertLess(time.monotonic()-started,.5)
        self.assertEqual(session.calls,1)
        self.assertFalse(self.probe.stop.is_set())

    async def test_sampling_continues_during_actual_retry_pause(self):
        self.pause.stop()
        probe=self.probe
        probe.first_request=time.monotonic();probe.deadline=probe.first_request+10
        probe.contracts['binance','BTCUSDT']=1
        sampler=asyncio.create_task(probe.samples('quotes',.02))
        try:
            with patch('fundingscanner.probe.random.random',return_value=0):
                result=await self.fetch(Session(TimeoutError(),Response()))
            self.assertIsNotNone(result)
            rows=[r for r in map(json.loads,(probe.directory/'accepted.jsonl').read_text().splitlines()) if r['table']=='sample']
            self.assertGreaterEqual(len(rows),20)
            self.assertFalse(probe.stop.is_set())
        finally:
            sampler.cancel()
            await asyncio.gather(sampler,return_exceptions=True)

    async def test_real_loopback_503_then_success(self):
        count=0
        async def handler(request):
            nonlocal count
            count+=1
            return web.json_response([],status=503 if count==1 else 200)
        app=web.Application();app.router.add_get('/fapi/v1/fundingInfo',handler)
        runner=web.AppRunner(app);await runner.setup()
        site=web.TCPSite(runner,'127.0.0.1',0);await site.start()
        base='http://127.0.0.1:'+str(site._server.sockets[0].getsockname()[1])
        try:
            async with aiohttp.ClientSession() as real:
                class RedirectLocal:
                    def get(self,url,**kwargs):
                        return real.get(base+'/fapi/v1/fundingInfo',**kwargs)
                self.assertIsNotNone(await self.fetch(RedirectLocal()))
            self.assertEqual(count,2)
            self.assertFalse(self.probe.stop.is_set())
        finally:
            await runner.cleanup()

    async def test_transient_classification_is_conservative(self):
        self.assertTrue(retryable_exception(aiohttp.ClientPayloadError('truncated')))
        self.assertFalse(retryable_exception(aiohttp.InvalidURL('bad')))
        self.assertFalse(retryable_exception(PermissionError('denied')))
        self.assertFalse(retryable_http(429,None))
        self.assertFalse(retryable_http(503,10006))


if __name__=='__main__':unittest.main()
