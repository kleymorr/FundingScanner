"""REST phase evidence tested against loopback HTTP; no exchange calls or SQL."""
import asyncio
import json
import os
from pathlib import Path
import socket
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

import aiohttp
from aiohttp import web

from fundingscanner.probe import Probe,run_limits
from fundingscanner.rest_phases import RestPhases,rest_trace,MAX_STEPS
from fundingscanner.rest_policy import RETRYABLE_FAILURE


class PhaseUnitTests(unittest.TestCase):
    def test_constant_step_budget_and_snapshot_copy(self):
        p=RestPhases()
        for _ in range(100):p.mark('dns_start',traced=True)
        p.mark('request_headers_sent');p.mark('request_exception')
        d=p.snapshot();self.assertEqual(len(d['steps']),MAX_STEPS)
        self.assertEqual(d['dropped_steps'],102-MAX_STEPS)
        self.assertEqual(d['last_phase'],'await_response_headers')
        d['steps'][0]['event']='changed';self.assertEqual(p.steps[0]['event'],'dns_start')
    def test_observer_clock_error_becomes_unknown(self):
        p=RestPhases()
        with patch('fundingscanner.rest_phases.time.monotonic_ns',side_effect=RuntimeError('diagnostic failure')):
            p.mark('dns_start')
        d=p.snapshot();self.assertEqual(d['last_phase'],'unknown')
        self.assertEqual(d['observer_error'],'RuntimeError')


class RestPhaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):self.probe=Probe(120)
        self.runner=None
    async def asyncTearDown(self):
        if self.runner:await self.runner.cleanup()
        self.probe.journal.flush()
        target=os.environ.get('FUNDINGSCANNER_REST_PHASE_ARTIFACTS')
        if target:
            p=Path(target);p.mkdir(parents=True,exist_ok=True)
            (p/(self._testMethodName+'.jsonl')).write_bytes((self.probe.directory/'accepted.jsonl').read_bytes())
        self.probe.journal.close();self.temp.cleanup()
    async def serve(self,routes):
        app=web.Application()
        for path,handler in routes.items():app.router.add_get(path,handler)
        self.runner=web.AppRunner(app,shutdown_timeout=.1);await self.runner.setup()
        site=web.TCPSite(self.runner,'127.0.0.1',0);await site.start()
        return f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}'
    def budget(self,seconds=.06):
        self.probe.first_request=time.monotonic();self.probe.deadline=self.probe.first_request+seconds
    def local(self,session,base):
        class RedirectLocal:
            def get(self,url,**kwargs):return session.get(base+urlsplit(url).path,**kwargs)
        return RedirectLocal()
    def evidence(self,source):
        rows=[json.loads(x)['data'] for x in (self.probe.directory/'accepted.jsonl').read_text().splitlines()]
        return next(r['selected_payload']['rest_phases'] for r in reversed(rows) if r.get('source')==source)
    async def fetch(self,session,source='test',path='/test',venue='bybit'):
        return await self.probe.get(session,venue,source,path,transient_ok=True)
    async def test_success_records_body_completion_and_reuse_without_payload(self):
        async def handler(request):return web.json_response({'value':'DO_NOT_LOG_BODY'})
        base=await self.serve({'/test':handler})
        async with aiohttp.ClientSession(trace_configs=[rest_trace()]) as real:
            client=self.local(real,base)
            self.assertIsNotNone(await self.fetch(client));self.assertIsNotNone(await self.fetch(client))
        d=self.evidence('test:receipt')
        self.assertTrue(d['trace_observed']);self.assertEqual(d['last_phase'],'body_complete')
        self.assertEqual(d['http_status'],200);self.assertGreater(d['response_decoded_bytes'],0)
        self.assertIn('connection_reuse',[x['event'] for x in d['steps']])
        self.assertNotIn('DO_NOT_LOG_BODY',(self.probe.directory/'accepted.jsonl').read_text())
        self.assertNotIn('127.0.0.1',json.dumps(d))
    async def test_delayed_headers_timeout_is_not_body_timeout(self):
        async def handler(request):
            await asyncio.sleep(.15);return web.json_response({})
        base=await self.serve({'/test':handler});self.budget()
        async with aiohttp.ClientSession(trace_configs=[rest_trace()]) as real:
            self.assertIs(await self.fetch(self.local(real,base)),RETRYABLE_FAILURE)
        d=self.evidence('test:error')
        self.assertEqual(d['last_phase'],'await_response_headers');self.assertIsNone(d['http_status'])
        self.assertIsNone(d['response_decoded_bytes']);self.assertFalse(self.probe.stop.is_set())
    async def test_delayed_body_preserves_headers_and_partial_byte_count(self):
        async def handler(request):
            response=web.StreamResponse(headers={'Content-Type':'application/json'})
            await response.prepare(request);await response.write(b'{"value":')
            await asyncio.sleep(.15)
            try:await response.write(b'1}')
            except ConnectionError:pass
            return response
        base=await self.serve({'/test':handler});self.budget()
        async with aiohttp.ClientSession(trace_configs=[rest_trace()]) as real:
            self.assertIs(await self.fetch(self.local(real,base)),RETRYABLE_FAILURE)
        d=self.evidence('test:error')
        self.assertEqual(d['last_phase'],'body_read');self.assertEqual(d['http_status'],200)
        self.assertEqual(d['response_decoded_bytes'],9)
        self.assertNotIn('body_complete',[x['event'] for x in d['steps']])
    async def test_delayed_connection_is_distinct_from_headers(self):
        class SlowConnector(aiohttp.TCPConnector):
            async def _create_connection(self,*args,**kwargs):
                await asyncio.sleep(.15);return await super()._create_connection(*args,**kwargs)
        async def handler(request):return web.json_response({})
        base=await self.serve({'/test':handler});self.budget()
        async with aiohttp.ClientSession(connector=SlowConnector(),trace_configs=[rest_trace()]) as real:
            self.assertIs(await self.fetch(self.local(real,base)),RETRYABLE_FAILURE)
        d=self.evidence('test:error');self.assertEqual(d['last_phase'],'connect')
        self.assertNotIn('request_headers_sent',[x['event'] for x in d['steps']])
    async def test_delayed_dns_uses_local_resolver_and_reports_dns(self):
        class Resolver(aiohttp.abc.AbstractResolver):
            async def resolve(self,host,port=0,family=socket.AF_INET):
                await asyncio.sleep(.15)
                return [dict(hostname=host,host='127.0.0.1',port=port,family=socket.AF_INET,proto=0,flags=0)]
            async def close(self):pass
        async def handler(request):return web.json_response({})
        base=await self.serve({'/test':handler});base=base.replace('127.0.0.1','local-rest.invalid');self.budget()
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(resolver=Resolver()),trace_configs=[rest_trace()]) as real:
            self.assertIs(await self.fetch(self.local(real,base)),RETRYABLE_FAILURE)
        self.assertEqual(self.evidence('test:error')['last_phase'],'dns')
    async def test_connector_pool_wait_is_distinct_from_connection_delay(self):
        release=asyncio.Event()
        async def hold(request):
            response=web.StreamResponse();await response.prepare(request);await response.write(b'x')
            await release.wait();return response
        async def handler(request):return web.json_response({})
        base=await self.serve({'/hold':hold,'/test':handler})
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=1),trace_configs=[rest_trace()]) as real:
            first=await real.get(base+'/hold')
            try:
                self.budget();self.assertIs(await self.fetch(self.local(real,base)),RETRYABLE_FAILURE)
            finally:first.close();release.set()
        d=self.evidence('test:error');self.assertEqual(d['last_phase'],'pool_wait')
        self.assertNotIn('connection_create_start',[x['event'] for x in d['steps']])
    async def test_concurrent_attempts_do_not_share_phase_state_or_refresh_metadata(self):
        async def slow(request):await asyncio.sleep(.15);return web.json_response({})
        async def fast(request):return web.json_response({})
        base=await self.serve({'/slow':slow,'/fast':fast});self.budget()
        self.probe.turnover[('bybit','BTCUSDT')]={'received_ms':1,'value':'2000000'}
        async with aiohttp.ClientSession(trace_configs=[rest_trace()]) as real:
            client=self.local(real,base)
            a,b=await asyncio.gather(self.fetch(client,'slow','/slow'),self.fetch(client,'fast','/fast','binance'))
        self.assertIs(a,RETRYABLE_FAILURE);self.assertIsNotNone(b)
        self.assertEqual(self.evidence('slow:error')['last_phase'],'await_response_headers')
        self.assertEqual(self.evidence('fast:receipt')['last_phase'],'body_complete')
        self.assertEqual(self.probe.turnover[('bybit','BTCUSDT')]['received_ms'],1)
        self.assertEqual(run_limits(120,'compact')['control_attempts_max'],2)
        self.assertEqual(self.probe.rest_retries,0)

if __name__=='__main__':unittest.main()
