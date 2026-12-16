from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import time
from unittest import TestCase
from unittest.mock import patch

from fundingscanner import stable_probe
from fundingscanner.live_card import LivePublisher, read_live
from fundingscanner.local_card import card_payload, pin_request
from fundingscanner.model import State, market_quality
from fundingscanner.okx_catalog import ASSET_INSTRUMENTS
from fundingscanner.okx_market import BAR_MS, contract_units, funding, quote, turnover
from fundingscanner.okx_probe import Probe
from fundingscanner.opportunity_list import list_payload, volume_passes
from fundingscanner.pin_cards import pinned_payload
from fundingscanner.pins import PinKey, PinnedPair
from tests import test_opportunity_list as fixtures

T = fixtures.T

CLOCK = {'offset_ms': 0, 'uncertainty_ms': 0}


class OkxIntegrationTests(TestCase):
    def test_pepe_prices_and_contract_units_share_the_existing_basis(self):
        metadata = dict(instId='PEPE-USDT-SWAP', instType='SWAP', state='live',
                        ctType='linear', settleCcy='USDT', uly='PEPE-USDT',
                        ctValCcy='PEPE', ctVal='10000000', ctMult='1')
        self.assertEqual(contract_units(metadata), 10_000)
        self.assertEqual(quote(dict(instType='SWAP', bidPx='0.000003', askPx='0.000004',
                                    ts=str(T)), '1000PEPE')[1]['ask'], Decimal('.004'))
        with self.assertRaises(ValueError):
            contract_units(metadata | {'settleCcy': 'USDC'})
        self.assertEqual(len(ASSET_INSTRUMENTS), 39)
        self.assertNotIn('UAI', ASSET_INSTRUMENTS)

    def test_settlement_uses_funding_time_and_source_expiry(self):
        row = dict(instType='SWAP', method='current_period', ts=str(T - 30_000),
                   fundingTime=str(T + 60_000), nextFundingTime=str(T + 4 * 3_600_000 + 60_000),
                   fundingRate='-0.0001')
        source, values, interval = funding(row)
        self.assertEqual(values['next_funding_ms'], T + 60_000)
        self.assertEqual(interval, 240)
        self.assertEqual(values['funding_rate'], Decimal('-.0001'))
        state = State()
        state.update(values, source, T, 1, 'snapshot')
        self.assertFalse(market_quality('okx', state, 'funding', T, CLOCK))
        self.assertIn('source_age_exceeds_6s', market_quality('bybit', state, 'funding', T, CLOCK))
        self.assertIn('receipt_age_exceeds_6s', market_quality('okx', state, 'funding', T + 7_000, CLOCK))
        state.update(values, source, T + 61_000, 2, 'snapshot')
        self.assertIn('source_age_exceeds_90s', market_quality('okx', state, 'funding', T + 61_000, CLOCK))
        self.assertIn('next_funding_not_in_future', market_quality('okx', state, 'funding', T + 61_000, CLOCK))

    def test_turnover_requires_complete_closed_window_and_rolling_floor(self):
        end = T // BAR_MS * BAR_MS
        now = end + 1
        rows = [[str(start), '', '', '', '', '', '', '10500', '1']
                for start in range(end - 96 * BAR_MS, end, BAR_MS)]
        rows.append([str(end), '', '', '', '', '', '', '5000000', '0'])
        evidence = turnover(rows, now, CLOCK)
        self.assertEqual(evidence['value'], 1_008_000)
        self.assertEqual(evidence['admission_floor'], 987_000)
        market = fixtures.OpportunityListTests().datasets()['BTC']['markets']['bybit']
        self.assertFalse(volume_passes(replace(market, turnover=evidence), now))
        with self.assertRaises(ValueError):
            turnover(rows[1:], now, CLOCK)

    def test_okx_cache_and_discovery_work_when_binance_is_disconnected(self):
        dataset = fixtures.OpportunityListTests().datasets()['BTC']
        bybit = dataset['markets']['bybit']
        dataset['markets']['binance'].quotes.disconnect()
        with tempfile.TemporaryDirectory() as temp, patch.object(stable_probe, 'ROOT', Path(temp)):
            probe = Probe(120)
            probe.deadline = time.monotonic() + 120
            for venue, market in (dataset['markets'] | {'okx': bybit}).items():
                probe.contracts[venue, 'BTCUSDT'] = 1
                probe.clock[venue] = market.quote_clock
                probe.intervals[venue, 'BTCUSDT'] = market.interval
                probe.turnover[venue, 'BTCUSDT'] = market.turnover
                probe.states[venue, 'BTCUSDT', 'quotes'] = market.quotes
                probe.states[venue, 'BTCUSDT', 'funding'] = market.funding
            path = Path(temp) / 'card.json'
            publisher = LivePublisher(path, 'test', Path(temp) / 'final.json')
            try:
                for kind in ('quotes', 'funding'):
                    publisher.capture(probe, kind)
                with patch('fundingscanner.live_card.time.time_ns', return_value=T * 1_000_000):
                    publisher.publish(probe)
                raw = json.loads(path.read_text())
                live = read_live(path, now_ms=T, monotonic_ns=raw['published_monotonic_ns'])
                self.assertNotIn('okx', raw['assets']['UAI'])
                self.assertEqual(live['markets']['okx'].symbol, 'BTC-USDT-SWAP')
                fees = {'binance': '0.05', 'bybit': '0.05', 'okx': '0.05'}
                listing = list_payload({'BTC': live}, {'fees': fees})
                self.assertEqual({row['direction'] for row in listing['items']}, {'bybit_okx', 'okx_bybit'})
                self.assertEqual(len(listing['diagnostics']), 4)
                row = card_payload(live, {'direction': 'okx_bybit', 'fees': fees})
                self.assertTrue(row['legs'][0]['url'].endswith('/btc-usdt-swap'))
                key = pin_request({'action': 'add', 'asset': 'BTC', 'direction': 'okx_bybit'})
                self.assertEqual(key, PinKey('BTC', 'okx', 'bybit'))
                pinned = pinned_payload([PinnedPair(key, datetime.now(timezone.utc))],
                                        {'BTC': live}, {'fees': fees}, enabled_exchanges={'binance', 'bybit'})
                self.assertTrue(pinned['items'][0]['detail_supported'])
                self.assertFalse(pinned['items'][0]['search_enabled'])
            finally:
                publisher.close()
                probe.journal.close()
