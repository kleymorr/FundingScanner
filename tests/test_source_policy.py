from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fundingscanner.probe import Probe
from fundingscanner.source_policy import turnover_evidence, CONFIRMED_TURNOVER_STATUSES, BYBIT_TURNOVER_FAQ
from fundingscanner.model import turnover_passes
from scripts.bybit_review import compare, canonical


class SourcePolicyTests(unittest.TestCase):
    def test_full_format_snapshot_and_delta_are_not_compact_record_tags(self):
        for typ in ('snapshot','delta'):
            row=dict(seq=1,source='bybit_ticker_ws',selected_payload=dict(type=typ,data={'fundingRate':'0.1'}))
            self.assertEqual(canonical(dict(table='observation',data=row))['source'],'bybit_ticker_ws')

    def test_bybit_unit_confirmed_only_for_verified_usdt_contract(self):
        unknown=turnover_evidence('bybit',Decimal('2000000'),1000,policy_version=2)
        self.assertNotIn(unknown['unit_status'],CONFIRMED_TURNOVER_STATUSES)
        known=turnover_evidence('bybit',Decimal('2000000'),1000,policy_version=2,verified_usdt=True)
        self.assertIn(known['unit_status'],CONFIRMED_TURNOVER_STATUSES)
        self.assertEqual(known['currency'],'USDT')
        self.assertEqual(known['value'],Decimal('2000000'))
        self.assertEqual(known['unit_evidence'],BYBIT_TURNOVER_FAQ)

    def test_unit_confirmation_does_not_relax_strict_turnover_threshold(self):
        for value in (None,Decimal('999999'),Decimal('1000000')):
            evidence=turnover_evidence('bybit',value,1000,policy_version=2,verified_usdt=True)
            self.assertFalse(turnover_passes(evidence['value'],evidence['unit_status'] in CONFIRMED_TURNOVER_STATUSES))

    def test_legacy_evidence_shape_and_status_are_unchanged(self):
        self.assertEqual(turnover_evidence('bybit',Decimal('5'),1000,policy_version=1),
            dict(value=Decimal('5'),received_ms=1000,unit_status='inferred_USDT_needs_crosscheck'))

    def test_unchecked_exchange_is_not_confirmed(self):
        evidence=turnover_evidence('another',Decimal('2'),1000,policy_version=2,verified_usdt=True)
        self.assertNotIn(evidence['unit_status'],CONFIRMED_TURNOVER_STATUSES)
        with self.assertRaises(ValueError):
            turnover_evidence('bybit',Decimal('2'),1000,policy_version=3,verified_usdt=True)

    def test_comparison_uses_existing_state_not_future_nearest_packet(self):
        updates=[dict(rate='0.0001',received_ms=1000,next_funding_ms=900000),
                 dict(rate='0.0002',received_ms=3100,next_funding_ms=900000)]
        rest=dict(rate='0.0001',received_ms=3000,request_started_ms=2800,next_funding_ms=900000)
        result=compare(rest,updates)
        self.assertTrue(result['rates_equal'])
        self.assertTrue(result['nearest_is_future'])
        self.assertFalse(result['nearest_rates_equal'])

    def test_equal_numeric_rate_with_different_precision_is_equal(self):
        rest=dict(rate='0.1',received_ms=3000,request_started_ms=2800,next_funding_ms=900000)
        result=compare(rest,[dict(rate='0.10000',received_ms=2000,next_funding_ms=900000)])
        self.assertTrue(result['rates_equal'])
        self.assertTrue(result['nearest_rates_equal'])

    def test_no_ws_snapshot_is_not_counted_as_disagreement(self):
        rest=dict(rate='0.0001',received_ms=3000,request_started_ms=2800,next_funding_ms=900000)
        result=compare(rest,[dict(rate='0.0002',received_ms=3100,next_funding_ms=900000)])
        self.assertFalse(result['comparable'])
        self.assertIsNone(result['rates_equal'])

    def test_different_funding_schedule_is_not_comparable(self):
        rest=dict(rate='0.0001',received_ms=3000,request_started_ms=2800,next_funding_ms=900000)
        result=compare(rest,[dict(rate='0.0001',received_ms=2000,next_funding_ms=800000)])
        self.assertFalse(result['comparable'])

    def test_rest_control_never_overwrites_ws_funding_or_freshness(self):
        with tempfile.TemporaryDirectory() as temporary:
            with patch('fundingscanner.probe.ROOT',Path(temporary)):
                probe=Probe(1,'compact')
            try:
                probe.exchanges={'binance':1,'bybit':2}
                probe.contracts={('bybit','BTCUSDT'):1}
                now=datetime.now(timezone.utc); now_ms=int(now.timestamp()*1000)
                probe.message('bybit','all',dict(topic='tickers.BTCUSDT',type='snapshot',ts=now_ms,
                    data=dict(symbol='BTCUSDT',fundingRate='-0.0001',nextFundingTime=str(now_ms+28800000),
                              turnover24h='2000000')),None)
                state=probe.states['bybit','BTCUSDT','funding']
                original=(state.values.copy(),state.evidence.copy(),state.source_ms,state.received_ms)
                probe.rest_values('bybit','bybit_ticker',(
                    {'result':{'list':[dict(symbol='BTCUSDT',fundingRate='0.0009',
                        nextFundingTime=str(now_ms+28800000),turnover24h='3000000')]}},now,now,1))
                self.assertEqual((state.values,state.evidence,state.source_ms,state.received_ms),original)
                self.assertIn(probe.turnover['bybit','BTCUSDT']['unit_status'],CONFIRMED_TURNOVER_STATUSES)
            finally:
                probe.journal.close()
                if probe.batch_journal:
                    probe.batch_journal.close()


if __name__=='__main__':
    unittest.main()
