from copy import deepcopy
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from fundingscanner.live_card import LivePublisher,read_live,atomic_json
from fundingscanner.local_card import card_payload
from fundingscanner.probe import Probe
from tests.test_calculations import market,T

class LiveCardTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name);self.path=self.root/'live.json'
        self.probe=SimpleNamespace(states={},clock={},intervals={},turnover={},contracts={},deadline=time.monotonic()+120)
        for venue in ('binance','bybit'):
            m=market(venue)
            for kind in ('quotes','funding'):self.probe.states[venue,'BTCUSDT',kind]=getattr(m,kind)
            self.probe.clock[venue]=m.quote_clock;self.probe.intervals[venue,'BTCUSDT']=m.interval
            self.probe.turnover[venue,'BTCUSDT']=m.turnover;self.probe.contracts[venue,'BTCUSDT']=1
        self.pub=LivePublisher(self.path,'fixture-run',self.root/'final.json')
        for kind in ('quotes','funding'):self.pub.capture(self.probe,kind)
    def tearDown(self):self.pub.close();self.temp.cleanup()
    def publish(self,status='running'):
        with patch('fundingscanner.live_card.time.time_ns',return_value=T*1000000):self.pub.publish(self.probe,status)
        import json
        return json.loads(self.path.read_text())
    def read(self,raw,advance=0,wall_advance=None):
        return read_live(self.path,now_ms=T+(advance if wall_advance is None else wall_advance),monotonic_ns=raw['published_monotonic_ns']+advance*1000000)
    def test_fresh_requires_fees_and_uses_actual_calculator(self):
        data=self.read(self.publish());none=card_payload(data,{})
        self.assertFalse(none['historical']);self.assertEqual(none['data_status'],'fresh');self.assertFalse(none['live_eligible'])
        fees={'binance':'0.05','bybit':'0.05'}
        valid=card_payload(data,{'fees':fees})
        self.assertTrue(valid['live_eligible']);self.assertIsNotNone(valid['score'])
        self.assertIsNone(data['markets']['binance'].fees.open_rate)
    def test_invalid_turnover_hides_scenario_in_every_mode(self):
        self.probe.turnover['binance','BTCUSDT']['received_ms']=T-100000
        raw=self.publish()
        for mode in ('convergence','funding','combined'):
            data=card_payload(self.read(raw),{'mode':mode,'fees':{'binance':'0','bybit':'0'}})
            self.assertFalse(data['live_eligible']);self.assertIsNone(data['score'])
            self.assertIsNone(data['percentages']['convergence_after_fees'])
            self.assertIsNotNone(data['percentages']['entry_spread'])

    def test_new_publication_with_old_source_is_stale(self):
        self.probe.states['binance','BTCUSDT','quotes'].source_ms=T-10000
        self.pub.capture(self.probe,'quotes');data=card_payload(self.read(self.publish()),{'fees':{'binance':'0','bybit':'0'}})
        self.assertEqual(data['data_status'],'stale');self.assertFalse(data['live_eligible']);self.assertIsNone(data['score'])
        self.assertEqual(data['legs'][0]['bid'],99)
    def test_heartbeat_expiry_keeps_values_but_disables_scenario(self):
        raw=self.publish();data=card_payload(self.read(raw,4000),{'fees':{'binance':'0','bybit':'0'}})
        self.assertEqual(data['cache_reason'],'publisher_heartbeat_expired');self.assertFalse(data['live_eligible']);self.assertIsNone(data['score'])
        self.assertEqual(data['legs'][0]['ask'],100)
    def test_deadline_and_clock_regression_fail_closed(self):
        raw=self.publish();raw['deadline_monotonic_ns']=raw['published_monotonic_ns'];atomic_json(self.path,raw)
        self.assertEqual(self.read(raw)['cache_reason'],'collector_deadline_reached')
        self.assertEqual(self.read(raw,-1)['cache_reason'],'cache_clock_discontinuity')
        self.assertEqual(self.read(raw,1,2000)['cache_reason'],'cache_clock_discontinuity')
    def test_stop_persists_final_and_does_not_become_archive(self):
        raw=self.publish('stopped');data=card_payload(self.read(raw),{})
        self.assertFalse(data['historical']);self.assertEqual(data['data_status'],'unavailable')
        self.assertTrue((self.root/'final.json').is_file())
    def test_disconnect_is_visible_before_next_quote_cadence(self):
        self.probe.states['binance','BTCUSDT','quotes'].disconnect()
        data=card_payload(self.read(self.publish()),{})
        self.assertEqual(data['legs'][0]['quality']['quotes']['status'],'unavailable');self.assertFalse(data['live_eligible'])
    def test_missing_corrupt_and_large_cache_have_no_archive_fallback(self):
        for content in (None,'{','[]','x'*131073):
            if content is not None:self.path.write_text(content)
            data=read_live(self.path);card=card_payload(data,{})
            self.assertFalse(card['historical']);self.assertIsNone(card['legs'][0]['bid']);self.assertIsNone(card['score'])
    def test_publisher_lock_and_atomic_replacement(self):
        with self.assertRaises(BlockingIOError):LivePublisher(self.path,'other',self.root/'x.json')
        self.publish();before=self.path.read_bytes()
        with patch('fundingscanner.live_card.os.replace',side_effect=OSError('private')):
            with self.assertRaises(OSError):self.publish()
        self.assertEqual(self.path.read_bytes(),before);self.assertEqual(list(self.root.glob('.live-card-*')),[])
    def test_value_cadences_are_separate(self):
        self.probe.states['binance','BTCUSDT','quotes'].values['bid']=98
        self.probe.states['binance','BTCUSDT','funding'].values['funding_rate']=0
        self.pub.capture(self.probe,'funding');data=self.read(self.publish())
        self.assertEqual(data['markets']['binance'].quotes.values['bid'],99)
        self.pub.capture(self.probe,'quotes');data=self.read(self.publish())
        self.assertEqual(data['markets']['binance'].quotes.values['bid'],98)
    def test_cache_failure_isolated_from_collector(self):
        pub=SimpleNamespace(publish=lambda *args:(_ for _ in ()).throw(OSError('PRIVATE')),close=lambda:None)
        probe=SimpleNamespace(card_publisher=pub,card_publish_error=None,storage="compact")
        Probe.publish_card_state(probe)
        self.assertEqual(probe.card_publish_error,'OSError');self.assertIsNone(probe.card_publisher)

    def test_unsampled_initial_state_is_not_falsely_live(self):
        self.pub.readings.clear();data=card_payload(self.read(self.publish()),{})
        self.assertEqual(data['data_status'],'unavailable');self.assertIsNone(data['legs'][0]['bid'])

class ProbeCardIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_sample_and_diagnostics_loops_publish_without_network_or_db(self):
        import asyncio
        import json
        from decimal import Decimal
        import fundingscanner.probe as module
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            with patch.object(module,'ROOT',root):probe=Probe(1,'full')
            probe.exchanges={'binance':1,'bybit':2}
            probe.first_request=time.monotonic();probe.deadline=time.monotonic()+.08
            probe.card_publisher=LivePublisher(root/'live.json',probe.run_id,root/'final.json')
            now=time.time_ns()//1000000
            for index,venue in enumerate(('binance','bybit')):
                for symbol in ('BTCUSDT','ETHUSDT'):
                    probe.contracts[venue,symbol]=index+1
                    probe.clock[venue]={'offset_ms':0,'uncertainty_ms':0}
                    probe.states[venue,symbol,'quotes'].update({'bid':Decimal(99),'ask':Decimal(100)},now,now,1)
                    probe.states[venue,symbol,'funding'].update({'funding_rate':Decimal('.0001'),'next_funding_ms':now+1800000},now,now,2)
                    probe.intervals[venue,symbol]={'minutes':60,'origin':'explicit_api','checked_ms':now}
                    probe.turnover[venue,symbol]={'value':Decimal(2000000),'received_ms':now,'unit_status':'quote_asset_confirmed'}
            try:
                await asyncio.gather(probe.samples('quotes',.01),probe.samples('funding',.02),probe.diagnostics(.015))
                payload=read_live(root/'live.json')
                self.assertEqual(payload['cache_reason'],'collector_deadline_reached')
                self.assertEqual(payload['markets']['binance'].quotes.values['bid'],99)
                probe.publish_card_state('stopped')
                self.assertEqual(read_live(root/'live.json')['cache_reason'],'collector_stopped')
                self.assertTrue((root/'final.json').exists())
            finally:
                probe.card_publisher.close();probe.journal.close()
