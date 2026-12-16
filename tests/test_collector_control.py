import asyncio
from datetime import datetime,timezone,timedelta
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
import uuid
from fundingscanner.collector_control import CollectorControl,request_stop,read_runtime,atomic
from fundingscanner.reason_stats import ReasonStats

class ControlTests(unittest.IsolatedAsyncioTestCase):
    async def test_cooperative_stop_without_signals_or_network(self):
        with tempfile.TemporaryDirectory() as temp:
            stopped=asyncio.Event();reasons=[]
            def finish(reason):reasons.append(reason);stopped.set()
            probe=SimpleNamespace(run_id=uuid.uuid4(),duration=600,directory=temp,stop=stopped,finish_early=finish)
            with CollectorControl(temp) as c:
                c.publish(probe)
                self.assertEqual(request_stop(temp),str(probe.run_id))
                await asyncio.wait_for(c.watch(probe),1)
                self.assertEqual(reasons,['user_requested_stop'])
            self.assertIsNone(read_runtime(temp));self.assertIsNone(request_stop(temp))
    async def test_stale_runtime_does_not_signal_pid(self):
        with tempfile.TemporaryDirectory() as temp:
            atomic(Path(temp)/'collector-runtime.json',dict(project='fundingscanner-collector',run_id=str(uuid.uuid4()),pid=1))
            self.assertIsNone(request_stop(temp))
            self.assertFalse(list(Path(temp).glob('collector-stop-*.json')))
    async def test_second_controller_refused_and_uuid_scoped(self):
        with tempfile.TemporaryDirectory() as temp:
            with CollectorControl(temp):
                with self.assertRaises(BlockingIOError):
                    with CollectorControl(temp):pass
    async def test_bad_runtime_refused(self):
        with tempfile.TemporaryDirectory() as temp:
            atomic(Path(temp)/'collector-runtime.json',dict(project='other',run_id='../../escape',pid=1))
            self.assertIsNone(request_stop(temp))

class ReasonTests(unittest.TestCase):
    def test_repeated_reason_is_one_row_and_keeps_source_times(self):
        stats=ReasonStats();t=datetime.now(timezone.utc)
        state={'last_received_ms':11,'state_validated_source_ms':7,'values':{'bid':'do not retain'}}
        for i in range(1000):stats.record(1,'quotes',['old','old'],t+timedelta(seconds=i),state,{'offset_ms':3})
        row=stats.export()['items'][0]
        self.assertEqual(row['count'],1000);self.assertEqual(len(stats.export()['items']),1)
        self.assertEqual(row['last_timing_witness']['source_ms'],7);self.assertNotIn('values',str(row))
        self.assertNotEqual(row['first_at'],row['last_at'])
    def test_bounded_keys_overflow_explicit(self):
        stats=ReasonStats();stats.MAX_KEYS=2;t=datetime.now(timezone.utc)
        for i in range(5):stats.record(1,'quotes',[str(i)],t,{}, {})
        self.assertEqual(len(stats.export()['items']),2);self.assertEqual(stats.overflow,3)
    def test_reason_and_side_separate(self):
        stats=ReasonStats();t=datetime.now(timezone.utc)
        for cid,kind,reason in [(1,'quotes','old'),(2,'quotes','old'),(1,'funding','missing')]:stats.record(cid,kind,[reason],t,{}, {})
        self.assertEqual(len(stats.export()['items']),3)

class BootstrapRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_one_transient_retry_before_startup_success(self):
        from unittest.mock import patch,AsyncMock
        from fundingscanner.probe import Probe
        from fundingscanner.rest_policy import RETRYABLE_FAILURE
        from fundingscanner.pilot_bootstrap import initial_get
        with tempfile.TemporaryDirectory() as directory,patch('fundingscanner.probe.ROOT',Path(directory)):
            p=Probe(600,'latest')
            try:
                p.get=AsyncMock(side_effect=[RETRYABLE_FAILURE,({'symbols':[]},datetime.now(timezone.utc),None,1)])
                p.retry_pause=AsyncMock(return_value=True)
                result=await initial_get(p,None,'binance','exchange_info','/fixture')
                self.assertIsNotNone(result);self.assertEqual(p.get.await_count,2)
                self.assertFalse(p.stop.is_set());self.assertEqual(p.rest_retries,1)
            finally:p.journal.close()
    async def test_exhausted_startup_stops_without_third_attempt(self):
        from unittest.mock import patch,AsyncMock
        from fundingscanner.probe import Probe
        from fundingscanner.rest_policy import RETRYABLE_FAILURE
        from fundingscanner.pilot_bootstrap import initial_get
        with tempfile.TemporaryDirectory() as directory,patch('fundingscanner.probe.ROOT',Path(directory)):
            p=Probe(600,'latest')
            try:
                p.get=AsyncMock(return_value=RETRYABLE_FAILURE);p.retry_pause=AsyncMock(return_value=True)
                self.assertIsNone(await initial_get(p,None,'binance','exchange_info','/fixture'))
                self.assertEqual(p.get.await_count,2);self.assertTrue(p.stop.is_set())
                self.assertEqual(p.reason,'binance:bootstrap_unavailable:exchange_info')
            finally:p.journal.close()

if __name__=='__main__':unittest.main()
