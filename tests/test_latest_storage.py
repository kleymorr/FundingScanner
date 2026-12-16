import asyncio
from copy import deepcopy
from datetime import datetime,timezone
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from fundingscanner.probe import Probe
from fundingscanner.scope import SYMBOLS,ASSETS
from fundingscanner.model import State
from fundingscanner.latest_store import read_last_datasets
from fundingscanner.live_card import LivePublisher,read_live_all
from fundingscanner.opportunity_list import list_payload
from tests.test_calculations import market,T

class LatestTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.patch=patch('fundingscanner.probe.ROOT',Path(self.temp.name));self.patch.start()
        self.p=Probe(120,'latest')
    def tearDown(self):self.p.journal.close();self.patch.stop();self.temp.cleanup()
    def test_configured_scope_and_no_raw_tick_history(self):
        self.assertEqual(self.p.symbols,SYMBOLS);self.assertEqual(len(self.p.states),4*len(SYMBOLS))
        for i in range(10000):
            self.assertIsNotNone(self.p.observation('binance','binance_quotes',{'bid':str(i)},symbol='SOLUSDT',transport='ws'))
        self.assertEqual(self.p.seq,0);self.assertEqual(self.p.queue.qsize(),0)
        self.assertFalse((self.p.directory/'accepted.jsonl').exists())
        self.assertFalse((self.p.directory/'write-batches.jsonl').exists())
    def test_snapshot_copies_source_state_and_metadata(self):
        self.p.contracts['binance','SOLUSDT']=7
        state=market('binance').quotes.export()
        self.p.clock['binance']={'offset_ms':0}
        for i in range(2):
            self.p.emit(dict(contract_id=7,kind='quotes',sampled_at=datetime.now(timezone.utc),state=state,usable=True,reasons=[]),'sample')
        a=self.p.queue.get_nowait();b=self.p.queue.get_nowait()
        self.assertEqual(a[:2],b[:2]);self.assertEqual(a[4]['state']['last_received_ms'],T)
        self.assertEqual(self.p.latest_check_counts[7,'quotes','total'],2)
        state['values'].clear();self.assertTrue(a[4]['state']['values'])
    def test_stop_and_overflow_fail_closed(self):
        self.p.finish_early('test')
        self.assertIsNone(self.p.observation('binance','quote',{},symbol='SOLUSDT'))
        self.assertEqual(self.p.seq,0)
    def test_last_database_values_never_fresh(self):
        m=market('binance');rows=[]
        for venue in ('binance','bybit'):
            m=market(venue)
            for kind in ('quotes','funding'):
                rows.append(('SOL',venue,kind,dict(state=getattr(m,kind).export(),clock=m.quote_clock,interval=m.interval,turnover=m.turnover,verified=True),'old-run'))
        connection=SimpleNamespace(execute=lambda *a:SimpleNamespace(fetchall=lambda:rows))
        data=read_last_datasets(connection,now_ms=T)['SOL']
        self.assertEqual(data['collector_status'],'unavailable')
        self.assertFalse(data['historical']);self.assertEqual(data['cache_reason'],'database_last_values')
        from fundingscanner.local_card import card_payload
        card=card_payload(data,{'fees':{'binance':'0','bybit':'0'}})
        self.assertIsNone(card['score']);self.assertFalse(card['live_eligible'])
        self.assertEqual(card['legs'][0]['ask'],100)
    def test_publish_list_and_disconnect_for_configured_scope(self):
        p=self.p;p.deadline=__import__('time').monotonic()+120
        for i,symbol in enumerate(SYMBOLS):
            for venue in ('binance','bybit'):
                m=market(venue)
                p.clock[venue]=m.quote_clock;p.intervals[venue,symbol]=m.interval;p.turnover[venue,symbol]=m.turnover
                p.contracts[venue,symbol]=i*2+(venue=='bybit')+1
                for kind in ('quotes','funding'):p.states[venue,symbol,kind]=getattr(m,kind)
        path=Path(self.temp.name)/'live.json'
        pub=LivePublisher(path,p.run_id,Path(self.temp.name)/'final.json')
        try:
            for kind in ('quotes','funding'):pub.capture(p,kind)
            with patch('fundingscanner.live_card.time.time_ns',return_value=T*1000000):
                pub.publish(p)
                datasets=read_live_all(path)
            result=list_payload(datasets,{'fees':{'binance':'0','bybit':'0'}})
            self.assertEqual(len(result['items']),2*len(SYMBOLS));self.assertEqual(set(datasets),set(ASSETS))
            pub.publish(p,'stopped')
            self.assertEqual(len(list_payload(read_live_all(path),{})['items']),0)
        finally:pub.close()
    def test_latest_cache_failure_stops_writer_owner(self):
        class BrokenPublisher:
            def publish(self,*args):raise OSError('synthetic cache failure')
            def close(self):pass
        self.p.card_publisher=BrokenPublisher()
        self.p.publish_card_state()
        self.assertEqual(self.p.reason,'latest_publisher_unavailable')
        self.assertTrue(self.p.stop.is_set())
    def test_invalid_scope_and_diagnostic_expansion_denied(self):
        with self.assertRaises(ValueError):Probe(120,'latest',symbols=['UNSUPPORTEDUSDT'])
        with self.assertRaises(ValueError):Probe(120,'compact',symbols=SYMBOLS)

class LatestWriterFaultTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp=tempfile.TemporaryDirectory();self.patch=patch('fundingscanner.probe.ROOT',Path(self.temp.name));self.patch.start()
        self.p=Probe(120,'latest');self.p.contracts['binance','SOLUSDT']=7
    async def asyncTearDown(self):self.p.journal.close();self.patch.stop();self.temp.cleanup()
    def sample(self):
        return dict(contract_id=7,kind='quotes',sampled_at=datetime.now(timezone.utc),state=market('binance').quotes.export(),usable=True,reasons=[])
    async def test_full_queue_stops_explicitly_without_tick_journal(self):
        self.p.queue=asyncio.Queue(maxsize=1)
        self.p.emit(self.sample(),'sample')
        self.assertIsNone(self.p.emit(self.sample(),'sample'))
        self.assertEqual(self.p.reason,'latest_database_queue_full');self.assertEqual(self.p.seq,1)
        self.assertFalse((self.p.directory/'accepted.jsonl').exists())
    async def test_database_failure_is_not_success(self):
        from fundingscanner.latest_store import writer
        class Connection:
            def transaction(self):raise ConnectionError('synthetic DB outage')
        self.p.emit(self.sample(),'sample')
        with self.assertRaises(ConnectionError):await writer(self.p,Connection())
        self.assertEqual(self.p.reason,'latest_database_writer_error');self.assertEqual(self.p.persisted,0)
    async def test_batch_controls_are_common_not_per_coin(self):
        from fundingscanner.pilot_bootstrap import batch_values
        seen=[]
        async def get(*args,**kw):seen.append((args,kw));return None
        self.p.control_get=get
        await batch_values(self.p,None,'binance_turnover','/fapi/v1/ticker/24hr',40,control=True)
        self.assertEqual(len(seen),1);self.assertNotIn('symbol',seen[0][1])

if __name__=='__main__':unittest.main()
