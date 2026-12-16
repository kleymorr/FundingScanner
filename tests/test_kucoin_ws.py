from decimal import Decimal
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from fundingscanner.kucoin_ws import KucoinQuotes
from fundingscanner.model import State, market_quality

T = 1_796_970_000_000


class KucoinQuoteTests(TestCase):
    def setUp(self):
        self.state = State()
        self.probe = SimpleNamespace(
            observation=Mock(return_value=1),
            contracts={('kucoin', '1000PEPEUSDT'): 1},
            states={('kucoin', '1000PEPEUSDT', 'quotes'): self.state})
        self.stream = KucoinQuotes(self.probe)

    def event(self, sequence, stamp, ask='0.000004'):
        return {'topic':'/contractMarket/tickerV2:PEPEUSDTM', 'data':{
            'symbol':'PEPEUSDTM', 'ts':stamp, 'sequence':sequence,
            'bestBidPrice':'0.000003', 'bestAskPrice':ask}}

    def test_sequence_timestamp_and_base_units(self):
        ns = T * 1_000_000
        self.stream.accept(self.event(10,ns + 100),ns + 200)
        self.stream.accept(self.event(14,ns + 200,'0.000005'),ns + 300)
        self.assertEqual(self.state.source_ms,T)
        self.assertEqual(self.state.values['ask'],Decimal('0.005'))
        self.stream.accept(self.event(10,ns + 100,'0.000008'),ns + 400)
        self.stream.accept(self.event(16,ns + 99,'0.000008'),ns + 400)
        self.assertEqual(self.stream.counts['out_of_order_or_duplicate'],2)
        self.assertEqual(self.probe.observation.call_count,2)
        self.assertEqual(self.probe.observation.call_args.kwargs['transport'],'ws')

    def test_reconnected_quote_cannot_replace_newer_source_time(self):
        ns = T * 1_000_000
        self.stream.accept(self.event(10,ns),ns)
        self.state.disconnect()
        self.stream.latest.clear()
        self.stream.accept(self.event(5,ns - 1_000_000),ns + 100)
        self.assertFalse(self.state.active)
        self.assertEqual(self.stream.counts['older_than_current_state'],1)
        self.stream.accept(self.event(6,ns + 1_000_000),ns + 1_000_000)
        self.assertTrue(self.state.active)
        reason = market_quality('kucoin', self.state, 'quotes', T + 7_000,
                                {'offset_ms':0,'uncertainty_ms':0})
        self.assertIn('source_age_exceeds_6s',reason)
