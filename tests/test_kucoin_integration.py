from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import time
from unittest import TestCase
from unittest.mock import patch

from fundingscanner import stable_probe
from fundingscanner.calculation_archive import restore_state
from fundingscanner.kucoin_market import ASSET_INSTRUMENTS, contract_units, funding, quote
from fundingscanner.kucoin_probe import Probe
from fundingscanner.scope import NEW_ASSETS
from fundingscanner.live_card import LivePublisher, read_live
from fundingscanner.local_card import card_payload, pin_request
from fundingscanner.model import State, market_quality
from fundingscanner.opportunity_list import list_payload
from fundingscanner.pins import PinKey
from fundingscanner.pin_cards import pinned_payload
from fundingscanner.pins import PinnedPair
from tests import test_opportunity_list as fixtures

T = fixtures.T
CLOCK = {'offset_ms': 0, 'uncertainty_ms': 0}


class KucoinIntegrationTests(TestCase):
    def test_base_units_and_nanosecond_quotes(self):
        self.assertEqual(ASSET_INSTRUMENTS['BTC'], 'XBTUSDTM')
        self.assertEqual(len(ASSET_INSTRUMENTS), 40)
        metadata = dict(symbol='PEPEUSDTM', baseCurrency='PEPE', quoteCurrency='USDT', settleCurrency='USDT',
                        type='FFWCSX', isInverse=False, status='Open', expireDate=None, multiplier=520000)
        self.assertEqual(contract_units(metadata, '1000PEPE'), Decimal(520))
        with self.assertRaises(ValueError):
            contract_units(metadata | {'expireDate': T}, '1000PEPE')
        stamp, prices = quote(dict(ts=T * 1_000_000 + 123,
                                   bestBidPrice='0.000003', bestAskPrice='0.000004'), '1000PEPE')
        self.assertEqual(stamp, T)
        self.assertEqual(prices['ask'], Decimal('0.004'))

    def test_funding_confirmation_survives_round_trip_without_inventing_event_time(self):
        values, interval = funding(dict(fundingTime=T + 60_000, currentGranularity=14_400_000,
                                        nextFundingRate='-0.0001'), T)
        self.assertEqual(interval, 240)
        self.assertEqual(values['funding_rate'], Decimal('-0.0001'))
        state = State()
        self.assertTrue(state.update(values, None, T, 1, 'event', response_ms=T)[0])
        self.assertTrue(state.update(values, None, T + 5000, 2, 'event', response_ms=T)[0])
        self.assertFalse(state.update(values, None, T + 5000, 3, 'event', response_ms=T - 1000)[0])
        state = restore_state(state.export())
        self.assertIsNone(state.source_ms)
        self.assertEqual(state.changed_at['funding_rate'], T)
        self.assertFalse(market_quality('kucoin', state, 'funding', T + 5500, CLOCK))
        self.assertIn('response_age_exceeds_6s', market_quality('kucoin', state, 'funding', T + 6500, CLOCK))
        self.assertIn('missing_source_time', market_quality('bybit', state, 'funding', T, CLOCK))
        with self.assertRaises(ValueError):
            funding(dict(fundingTime=T, currentGranularity=14_400_000, nextFundingRate='0'), T)

    def test_expanded_bootstrap_plan_covers_all_four_venues(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(stable_probe, 'ROOT', Path(temp)):
            probe = Probe(120)
            try:
                self.assertEqual(len(probe.symbols), 40)
                self.assertEqual(len(probe.states), 318)
                for asset in NEW_ASSETS:
                    for venue in probe.market_venues:
                        for kind in ('quotes', 'funding'):
                            self.assertIn((venue, asset + 'USDT', kind), probe.states)
                self.assertEqual(probe.limits['planned_http_attempts'], 53)
            finally:
                probe.journal.close()

    def test_four_venue_cache_card_and_pins(self):
        dataset = fixtures.OpportunityListTests().datasets()['BTC']
        bybit = dataset['markets']['bybit']
        funding_state = State()
        funding_state.update(bybit.funding.values, None, T, 1, 'event', response_ms=T)
        with tempfile.TemporaryDirectory() as temp, patch.object(stable_probe, 'ROOT', Path(temp)):
            path = Path(temp) / 'card.json'
            probe = Probe(120)
            probe.deadline = time.monotonic() + 120
            publisher = LivePublisher(path, 'four', Path(temp) / 'final.json')
            try:
                for venue, market in (dataset['markets'] | {'okx': bybit, 'kucoin': bybit}).items():
                    probe.contracts[venue, 'BTCUSDT'] = 1
                    probe.clock[venue] = market.quote_clock
                    probe.intervals[venue, 'BTCUSDT'] = market.interval
                    probe.turnover[venue, 'BTCUSDT'] = market.turnover
                    probe.states[venue, 'BTCUSDT', 'quotes'] = market.quotes
                    probe.states[venue, 'BTCUSDT', 'funding'] = funding_state if venue == 'kucoin' else market.funding
                for kind in ('quotes', 'funding'):
                    publisher.capture(probe, kind)
                with patch('fundingscanner.live_card.time.time_ns', return_value=T * 1_000_000):
                    publisher.publish(probe)
                live = read_live(path, now_ms=T)
                fees = dict.fromkeys(probe.market_venues, '0.05')
                listing = list_payload({'BTC': live}, {'fees': fees})
                self.assertEqual(len(listing['items']), 12)
                card = card_payload(live, {'direction': 'kucoin_okx', 'fees': fees})
                self.assertEqual(card['legs'][0]['url'], 'https://www.kucoin.com/futures/trade/XBTUSDTM')
                key = pin_request({'action': 'add', 'asset': 'BTC', 'direction': 'kucoin_okx'})
                self.assertEqual(key, PinKey('BTC', 'kucoin', 'okx'))
                pin = PinnedPair(key, datetime.now(timezone.utc))
                rows = pinned_payload([pin], {'BTC': live}, {'fees': fees}, enabled_exchanges={'okx'})
                self.assertFalse(rows['items'][0]['search_enabled'])
                live['markets']['binance'].quotes.disconnect()
                items = list_payload({'BTC': live}, {'fees': fees})['items']
                self.assertIn('kucoin_okx', {row['direction'] for row in items})
            finally:
                publisher.close()
                probe.journal.close()
