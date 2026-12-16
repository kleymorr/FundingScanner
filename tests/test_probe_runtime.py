import asyncio
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from fundingscanner.probe import Probe, control_targets, run_limits


class FakeResponse:
    headers = {}
    status = 200

    async def text(self):
        return '{}'

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class FakeSession:
    def __init__(self, status=200, hang=False):
        self.calls = 0
        self.status = status
        self.hang = hang

    def get(self, *args, **kwargs):
        self.calls += 1
        response = FakeResponse()
        response.status = self.status
        if self.hang:
            class HangingResponse(FakeResponse):
                async def __aenter__(self):
                    await asyncio.sleep(20)
            response = HangingResponse()
        return response


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root_patch = patch('fundingscanner.probe.ROOT', Path(self.temp.name))
        self.root_patch.start()
        self.probe = Probe(300)

    async def asyncTearDown(self):
        self.probe.journal.close()
        self.root_patch.stop()
        self.temp.cleanup()

    async def test_no_request_after_deadline(self):
        self.probe.first_request = time.monotonic()-301
        self.probe.deadline = time.monotonic()-1
        session = FakeSession()
        await self.probe.get(session,'binance','test','/unused')
        self.assertEqual(session.calls,0)

    async def test_http_cap_includes_attempts(self):
        self.probe.http_count = 50
        session = FakeSession()
        await self.probe.get(session,'binance','test','/unused')
        self.assertEqual(session.calls,0)
        self.assertEqual(self.probe.reason,'http_request_cap')

    async def test_long_run_bounds_and_budgets(self):
        limits = run_limits(1800, 'compact')
        self.assertEqual(list(control_targets(1800)), list(range(60, 1800, 60)))
        self.assertEqual(limits['planned_http_attempts'], 203)
        self.assertEqual(limits['http_attempts_max'], 213)
        self.assertEqual(run_limits(300, 'full')['http_attempts_max'], 50)
        for seconds, storage in ((1801,'compact'), (0,'compact'), (1800,'full'), (True,'compact')):
            with self.assertRaises(ValueError):
                run_limits(seconds, storage)

    async def test_controls_refresh_through_minute_29_without_network(self):
        probe = self.probe
        probe.duration = 1800
        probe.first_request = 0
        probe.deadline = 1800
        now = [0]
        calls = []
        async def sleep(delay):
            now[0] += delay
        async def funding_info(session, **kwargs):
            calls.append((now[0], 'funding_info'))
        async def get(session, venue, source, *args, **kwargs):
            calls.append((now[0], venue + ':' + source))
            return None
        with patch('fundingscanner.probe.time.monotonic', side_effect=lambda: now[0]), \
             patch('fundingscanner.probe.asyncio.sleep', side_effect=sleep), \
             patch.object(probe, 'funding_info', side_effect=funding_info), \
             patch.object(probe, 'get', side_effect=get):
            await probe.controls(None)
        self.assertEqual(len(calls), 188)  # 29*6 + 7*2, bootstrap is separate.
        self.assertEqual(max(t for t, _ in calls), 1740)
        self.assertEqual([t for t,s in calls if s == 'binance:server_time'], list(range(240, 1800, 240)))
        self.assertTrue(any(t == 1740 and s == 'bybit:bybit_ticker' for t,s in calls))

    async def test_long_run_uses_its_own_http_cap(self):
        self.probe.limits = run_limits(1800, 'compact')
        self.probe.http_count = 212
        session = FakeSession()
        await self.probe.get(session,'binance','test','/unused')
        await self.probe.get(session,'binance','test','/unused')
        self.assertEqual(session.calls, 1)
        self.assertEqual(self.probe.http_count, 213)
        self.assertEqual(self.probe.reason, 'http_request_cap')

    async def test_blocking_response_stops_further_calls(self):
        session = FakeSession(status=403)
        await self.probe.get(session,'bybit','test','/unused')
        await self.probe.get(session,'bybit','test','/unused')
        self.assertEqual(session.calls,1)
        self.assertEqual(self.probe.http_count,1)
        self.assertTrue(self.probe.stop.is_set())

    async def test_inflight_operation_cancelled_at_remaining_deadline(self):
        self.probe.duration = .02
        session = FakeSession(hang=True)
        start = time.monotonic()
        await self.probe.get(session,'binance','test','/unused')
        self.assertLess(time.monotonic()-start,.5)
        self.assertEqual(session.calls,1)
        self.assertTrue(self.probe.stop.is_set())

    async def test_queue_overflow_retained_in_journal(self):
        self.probe.queue = asyncio.Queue(maxsize=1)
        self.probe.observation('binance','test',{'s':'BTCUSDT'})
        self.probe.observation('binance','test',{'s':'ETHUSDT'})
        self.assertEqual(self.probe.seq,2)
        self.assertEqual(len((self.probe.directory/'accepted.jsonl').read_text().splitlines()),2)
        self.assertIn('queue_full',self.probe.reason)


if __name__ == '__main__':
    unittest.main()
