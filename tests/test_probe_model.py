import unittest
from decimal import Decimal
from fundingscanner.model import State, normalize, turnover_passes, binance_interval


class ModelTests(unittest.TestCase):
    def test_delta_preserves_unmodified_fields_and_their_evidence(self):
        state = State()
        state.update({'bid': Decimal('100'), 'ask': Decimal('101'), 'funding_rate': Decimal('0.0001')},
                     10000, 10005, 1)
        state.update({'ask': Decimal('102')}, 11000, 11005, 2, 'delta')
        self.assertEqual(state.values['bid'], Decimal('100'))
        self.assertEqual(state.evidence['bid']['source_message_ms'], 10000)
        self.assertEqual(state.changed_at['bid'], 10005)
        self.assertEqual(state.source_ms, 11000)

    def test_reconnect_requires_new_snapshot(self):
        state = State()
        state.update({'bid': Decimal('100')}, 10000, 10005, 1)
        state.disconnect()
        self.assertFalse(state.update({'ask': Decimal('101')}, 11000, 11005, 2, 'delta')[0])
        state.update({'ask': Decimal('102')}, 12000, 12005, 3)
        self.assertNotIn('bid', state.values)

    def test_old_response_with_new_receipt_is_not_fresh(self):
        state = State()
        state.update({'bid': Decimal('100'), 'ask': Decimal('101')}, 10000, 10005, 1)
        self.assertFalse(state.update({'bid': Decimal('99')}, 9000, 12000, 2, 'delta')[0])
        self.assertIn('source_age_exceeds_6s', state.quality('quotes', 20000, 0, 1))

    def test_zero_and_missing_are_distinct(self):
        values = normalize('bybit_ticker', {'fundingRate': '0', 'bid1Price': ''})
        self.assertEqual(values['funding_rate'], Decimal(0))
        self.assertIsNone(values['bid'])
        self.assertNotIn('ask', values)

    def test_nonfinite_rejected(self):
        with self.assertRaises(ValueError):
            normalize('bybit_ticker', {'fundingRate': 'NaN'})

    def test_strict_turnover_filter(self):
        for value in (None, Decimal('0'), Decimal('999999'), Decimal('1000000')):
            self.assertFalse(turnover_passes(value, True))
        self.assertFalse(turnover_passes(Decimal('1000001'), False))
        self.assertTrue(turnover_passes(Decimal('1000001'), True))

    def test_intervals_not_inferred_from_time_remaining(self):
        history = [{'fundingTime': 1000}, {'fundingTime': 28801000}]
        self.assertEqual(binance_interval(None, history, 57601000), (480, 'documented_default_crosschecked'))
        self.assertEqual(binance_interval(None, history, 32401000), (None, 'unconfirmed'))
        self.assertEqual(binance_interval(None, history, 57601000, False), (None, 'unconfirmed'))
        self.assertEqual(binance_interval({'fundingIntervalHours': 1}, history, 0), (60, 'explicit_api'))

    def test_positive_funding_not_fresh_after_settlement(self):
        state = State()
        state.update({'funding_rate': Decimal('0.1'), 'next_funding_ms': 9000}, 10000, 10000, 1)
        self.assertIn('next_funding_not_in_future', state.quality('funding', 11000, 0, 1))

    def test_unchanged_value_does_not_change_observed_change_time(self):
        state = State()
        state.update({'funding_rate': Decimal('0.1')}, 10000, 10000, 1)
        state.update({'funding_rate': Decimal('0.100')}, 11000, 11000, 2, 'delta')
        self.assertEqual(state.changed_at['funding_rate'], 10000)
        self.assertEqual(state.evidence['funding_rate']['field_observed_ms'], 11000)


if __name__ == '__main__':
    unittest.main()
