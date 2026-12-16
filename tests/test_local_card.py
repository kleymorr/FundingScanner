from dataclasses import replace
from decimal import Decimal
import unittest

from fundingscanner.local_card import card_payload,fee_input
from tests.test_calculations import market,T


class LocalCardTests(unittest.TestCase):
    def setUp(self):
        self.dataset=dict(run_id='saved-run',as_of_ms=T,markets={
            'binance':replace(market('binance',fee=None),historical=True),
            'bybit':replace(market('bybit',bid='102',ask='103',rate='-.0004',fee=None),historical=True)})

    def test_archive_unknown_fees_and_no_live_recommendation(self):
        data=card_payload(self.dataset,{})
        self.assertTrue(data['historical']);self.assertFalse(data['live_eligible'])
        self.assertIsNone(data['score'])
        self.assertEqual(data['fee_inputs'],{'binance':'','bybit':''})
        self.assertEqual(data['legs'][1]['funding'],'−0.04%')
        self.assertEqual(data['as_of_ms'],T)

    def test_view_fees_do_not_change_dataset(self):
        data=card_payload(self.dataset,{'fees':{'binance':'0,05','bybit':'0.05'}})
        self.assertEqual(data['percentages']['convergence_after_fees'],'0.890099%')
        self.assertEqual(data['fee_scope'],'view')
        self.assertFalse(data['live_eligible'])
        self.assertIsNone(self.dataset['markets']['binance'].fees.open_rate)
        self.assertIsNone(card_payload(self.dataset,{})['score'])

    def test_direction_and_horizon_recompute_via_calculation_module(self):
        fees={'binance':'0.05','bybit':'0.05'}
        data=card_payload(self.dataset,{'direction':'bybit_binance','hours':8,'mode':'funding','fees':fees})
        self.assertEqual(data['legs'][0]['exchange'],'bybit')
        self.assertEqual(data['percentages']['convergence_after_fees'],'−2.080198%')
        self.assertEqual(len(data['events']['long']),8)
        self.assertEqual(data['score'],data['percentages']['funding_contribution'])

    def test_fee_units_zero_unknown_and_malformed(self):
        self.assertEqual(fee_input('0,05'),Decimal('.0005'))
        self.assertEqual(fee_input('0'),Decimal(0))
        self.assertIsNone(fee_input(''))
        for value in ('NaN','Infinity','-1','100','1e-3','0.123456789',True,0.05):
            with self.assertRaises(ValueError):
                fee_input(value)

    def test_invalid_parameters_do_not_reach_calculator(self):
        for request in ({'hours':True},{'hours':2},{'direction':'binance_binance'},
                        {'mode':'profit'},{'fees':{'binance':'0'}},{'unexpected':1}):
            with self.assertRaises(ValueError):
                card_payload(self.dataset,request)


if __name__=='__main__':
    unittest.main()
