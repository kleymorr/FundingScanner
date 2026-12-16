from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import time
from unittest import TestCase
from unittest.mock import patch

from fundingscanner import stable_probe
from fundingscanner.gate_market import ASSET_INSTRUMENTS, contract_units, schedule
from fundingscanner.gate_probe import Probe
from fundingscanner.scope import LATEST_ADDITION
from fundingscanner.live_card import LivePublisher, read_live
from fundingscanner.local_card import pin_request
from fundingscanner.opportunity_list import list_payload
from tests import test_opportunity_list as fixtures

T = fixtures.T


class GateIntegrationTests(TestCase):
    def test_contract_identity_and_funding_schedule(self):
        row = dict(name='PEPE_USDT', type='direct', status='trading', in_delisting=False,
                   is_pre_market=False, quanto_multiplier='10000000',
                   funding_next_apply=T // 1000 + 300, funding_interval=14400)
        self.assertEqual(contract_units(row, '1000PEPE'), Decimal(10000))
        self.assertEqual(schedule(row), (T + 300000, 240))
        with self.assertRaises(ValueError):
            contract_units(row | {'in_delisting':True}, '1000PEPE')
        self.assertEqual(len(ASSET_INSTRUMENTS),39)
        self.assertNotIn('UAI',ASSET_INSTRUMENTS)

    def test_gate_quote_and_funding_in_five_venue_cache(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(stable_probe, 'ROOT', Path(directory)):
            probe = Probe(120)
            path = Path(directory) / 'live.json'
            publisher = LivePublisher(path, 'gate-test', Path(directory) / 'last.json')
            try:
                self.assertEqual(len(probe.states),396)
                for asset in LATEST_ADDITION:
                    for venue in probe.market_venues:
                        for kind in ('quotes', 'funding'):
                            self.assertIn((venue, asset + 'USDT', kind), probe.states)
                sample = fixtures.OpportunityListTests().datasets()['BTC']['markets']['bybit']
                probe.deadline = time.monotonic() + 120
                for i, venue in enumerate(probe.market_venues):
                    probe.contracts[venue,'BTCUSDT'] = i + 1
                    probe.clock[venue] = sample.quote_clock
                    if venue != 'gate':
                        probe.states[venue,'BTCUSDT','quotes'] = sample.quotes
                        probe.states[venue,'BTCUSDT','funding'] = sample.funding
                        probe.intervals[venue,'BTCUSDT'] = sample.interval
                        probe.turnover[venue,'BTCUSDT'] = sample.turnover
                probe.gate.schedules['BTC_USDT'] = T + 30_000, 240, T
                row = dict(s='BTC_USDT',t=T,u=10,b='100',a='101')
                probe.gate.accept_book(row,T,time.monotonic_ns())
                probe.gate.accept_book(row | {'u':9,'b':'90'},T,time.monotonic_ns())
                self.assertEqual(probe.states['gate','BTCUSDT','quotes'].values['bid'],100)
                gate_market = dict(contract='BTC_USDT', funding_rate='-0.001', volume_24h_quote='4000000')
                probe.gate.accept_funding([gate_market], T, T)
                self.assertIsNone(probe.states['gate','BTCUSDT','funding'].source_ms)
                probe.gate.accept_funding([gate_market | {'funding_rate':'0.002'}], T + 7000, T)
                self.assertEqual(probe.states['gate','BTCUSDT','funding'].values['funding_rate'], Decimal('-.001'))
                probe.gate.accept_book(row | {'u':11,'a':''},T,time.monotonic_ns())
                self.assertIsNone(probe.states['gate','BTCUSDT','quotes'].values['ask'])
                probe.gate.accept_book(row | {'u':12},T,time.monotonic_ns())
                for kind in ('quotes','funding'):
                    publisher.capture(probe, kind)
                with patch('fundingscanner.live_card.time.time_ns',return_value=T*1_000_000):
                    publisher.publish(probe)
                live=read_live(path,now_ms=T)
                fees=dict.fromkeys(probe.market_venues,'0.05')
                items=list_payload({'BTC':live},{'fees':fees})['items']
                self.assertEqual(len(items),20)
                card=next(item for item in items if item['direction']=='gate_kucoin')
                self.assertEqual(card['legs'][0]['url'],'https://www.gate.com/futures/USDT/BTC_USDT')
                self.assertEqual(pin_request({'action':'add','asset':'BTC','direction':'gate_kucoin'}).long_exchange,'gate')
            finally:
                publisher.close()
                probe.journal.close()
