from copy import deepcopy
from dataclasses import replace
from decimal import Decimal, localcontext
import unittest

from fundingscanner.calculations import (Market, Fees, calculate, evaluate_pairs, rank_scenarios,
    funding_events, format_percent, HOUR_MS, METRICS)
from fundingscanner.model import State

D=Decimal
T=1767225600000


def market(exchange,bid='99',ask='100',rate='0.0001',next_delta=HOUR_MS//2,interval=60,fee='0.0005'):
    quotes=State(); funding=State()
    quotes.update({'bid':D(bid),'ask':D(ask)},T,T,1)
    funding.update({'funding_rate':D(rate),'next_funding_ms':T+next_delta},T,T,2)
    return Market(exchange,'BTC','BTCUSDT',True,quotes,funding,
        {'offset_ms':0,'uncertainty_ms':0},{'offset_ms':0,'uncertainty_ms':0},
        {'minutes':interval,'origin':'explicit_api','checked_ms':T},
        {'value':D('2000000'),'received_ms':T,'unit_status':'quote_asset_confirmed'},
        Fees.uniform(None if fee is None else D(fee)))


class CalculationTests(unittest.TestCase):
    def setUp(self):
        self.long=market('binance')
        self.short=market('bybit',bid='102',ask='103',rate='0.0004')

    def test_documented_price_and_market_spreads(self):
        row=calculate(self.long,self.short,T,1)
        self.assertTrue(row.eligible_at_as_of)
        self.assertEqual(row.entry_spread,D('.02'))
        self.assertEqual(row.exit_spread_now,D('.04'))
        self.assertEqual(row.fee_fraction,D('.001'))
        self.assertEqual(row.common_exit_price,D('101'))
        self.assertEqual(row.percentages()['convergence_after_fees'],'0.890099%')
        self.assertEqual(row.percentages()['immediate_close_before_fees'],'−0.990099%')

    def test_reverse_direction_is_recomputed(self):
        rows=evaluate_pairs([self.long,self.short],T,1)
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[1].percentages()['entry_spread'],'−3.883495%')
        self.assertEqual(rows[1].percentages()['convergence_after_fees'],'−2.080198%')
        self.assertNotEqual(rows[0].convergence_after_fees,-rows[1].convergence_after_fees)

    def test_no_price_difference_still_pays_four_fees(self):
        row=calculate(market('a',bid='100'),market('b',bid='100'),T,1)
        self.assertEqual(row.convergence_after_fees,D('-.001'))

    def test_four_distinct_execution_fees(self):
        a=replace(self.long,fees=Fees(D('.0001'),D('.0003')))
        b=replace(self.short,fees=Fees(D('.0002'),D('.0004')))
        row=calculate(a,b,T,1)
        with localcontext() as context:
            context.prec=40
            self.assertEqual(row.fee_fraction,D('.1011')/202)

    def test_zero_fee_is_explicitly_valid(self):
        row=calculate(replace(self.long,fees=Fees.uniform(D(0))),replace(self.short,fees=Fees.uniform(D(0))),T,1)
        self.assertTrue(row.eligible_at_as_of)
        self.assertEqual(row.fee_fraction,0)

    def test_unknown_fee_not_replaced_with_zero(self):
        row=calculate(replace(self.long,fees=Fees()),self.short,T,1)
        self.assertIsNone(row.convergence_after_fees)
        self.assertIsNone(row.combined)
        self.assertIsNotNone(row.funding_contribution)
        for mode in METRICS:
            self.assertEqual(rank_scenarios([row],mode,1),[])

    def test_invalid_fees_are_blocked(self):
        for rate in (D('-.001'),D('1'),D('NaN'),0.0005):
            row=calculate(replace(self.long,fees=Fees.uniform(rate)),self.short,T,1)
            self.assertFalse(row.eligible_at_as_of)
            self.assertIsNone(row.convergence_after_fees)

    def test_independent_schedules_no_eightfold_shortcut(self):
        a=market('a',rate='.0001',next_delta=HOUR_MS//2,interval=60)
        b=market('b',bid='102',ask='103',rate='.0004',next_delta=4*HOUR_MS,interval=480)
        one=calculate(a,b,T,1); eight=calculate(a,b,T,8)
        self.assertEqual((len(one.long_events_ms),len(one.short_events_ms)),(1,0))
        self.assertEqual((len(eight.long_events_ms),len(eight.short_events_ms)),(8,1))
        self.assertEqual(one.funding_contribution,D('-.00005'))
        self.assertEqual(eight.funding_contribution,D('-.0002'))
        self.assertNotEqual(eight.funding_contribution,one.funding_contribution*8)

    def test_negative_funding_signs(self):
        a=market('a',rate='-.0003'); b=market('b',bid='102',ask='103',rate='-.0001')
        row=calculate(a,b,T,1)
        self.assertEqual(row.funding_rate_difference,D('.0002'))
        self.assertEqual(row.funding_contribution,D('.0001'))

    def test_funding_can_compensate_negative_entry(self):
        a=market('a',bid='100',ask='101',rate='-.008')
        b=market('b',bid='100',ask='101',rate='.008')
        row=calculate(a,b,T,1)
        self.assertLess(row.entry_spread,0)
        self.assertEqual(row.percentages()['convergence_after_fees'],'−0.597512%')
        self.assertEqual(row.percentages()['funding_contribution'],'0.8%')
        self.assertEqual(row.percentages()['combined'],'0.202488%')

    def test_zero_events_return_zero_not_missing(self):
        row=calculate(market('a',next_delta=2*HOUR_MS),market('b',next_delta=3*HOUR_MS),T,1)
        self.assertEqual(row.long_events_ms,())
        self.assertEqual(row.funding_contribution,D(0))

    def test_exact_period_boundaries(self):
        self.assertEqual(funding_events(T,60,T,1),(T+HOUR_MS,))
        self.assertEqual(funding_events(T+HOUR_MS,60,T,1),(T+HOUR_MS,))
        self.assertEqual(funding_events(T+HOUR_MS+1,60,T,1),())
        with self.assertRaises(ValueError):
            funding_events(T-1,60,T,8)

    def test_published_schedule_at_or_before_now_is_unavailable(self):
        for delta in (0,-1):
            row=calculate(market('a',next_delta=delta),self.short,T,1)
            self.assertIsNone(row.funding_contribution)
            self.assertFalse(row.eligible_at_as_of)

    def test_clock_offsets_apply_per_exchange_funding_window(self):
        # A payout 100ms after the nominal endpoint is inside a +200ms source-clock window.
        a=market('a',next_delta=HOUR_MS+100)
        a=replace(a,funding_clock={'offset_ms':200,'uncertainty_ms':20})
        row=calculate(a,self.short,T,1)
        self.assertEqual(row.long_events_ms,(T+HOUR_MS+100,))

    def test_repeated_stale_source_is_not_fresh_by_new_receipt(self):
        a=deepcopy(self.long)
        a.quotes.source_ms=T-10000
        row=calculate(a,self.short,T,1)
        self.assertIsNotNone(row.entry_spread)
        self.assertIsNone(row.convergence_after_fees)
        self.assertFalse(row.eligible_at_as_of)

    def test_stale_funding_cannot_create_joint_result(self):
        a=deepcopy(self.long); a.funding.source_ms=T-10000
        row=calculate(a,self.short,T,1)
        self.assertIsNotNone(row.convergence_after_fees)
        self.assertIsNone(row.funding_contribution)
        self.assertIsNone(row.combined)

    def test_cross_exchange_quote_gap_is_checked(self):
        a=deepcopy(self.long); a.quotes.source_ms=T-4000
        row=calculate(a,self.short,T,1)
        self.assertIn('cross_exchange_quote_time_gap_exceeds_3s',row.reasons)
        self.assertIsNone(row.convergence_after_fees)

    def test_missing_clock_and_disconnect_block_recommendations(self):
        a=replace(self.long,quote_clock={})
        self.assertFalse(calculate(a,self.short,T,1).eligible_at_as_of)
        b=deepcopy(self.short); b.funding.disconnect()
        self.assertFalse(calculate(self.long,b,T,1).eligible_at_as_of)

    def test_no_future_received_evidence(self):
        a=deepcopy(self.long); a.quotes.received_ms=T+1
        row=calculate(a,self.short,T,1)
        self.assertFalse(row.eligible_at_as_of)
        self.assertIsNone(row.convergence_after_fees)

    def test_strict_turnover_threshold(self):
        for value in (None,D('999999'),D('1000000'),D('NaN')):
            a=replace(self.long,turnover=self.long.turnover|{'value':value})
            self.assertFalse(calculate(a,self.short,T,1).eligible_at_as_of)
        a=replace(self.long,turnover=self.long.turnover|{'value':D('1000000.01')})
        self.assertTrue(calculate(a,self.short,T,1).eligible_at_as_of)

    def test_turnover_missing_units_stale_or_future_is_excluded(self):
        for update in ({'unit_status':'inferred_USDT_needs_crosscheck'},{'received_ms':T-90001},{'received_ms':T+1}):
            a=replace(self.long,turnover=self.long.turnover|update)
            self.assertFalse(calculate(a,self.short,T,1).eligible_at_as_of)

    def test_invalid_or_stale_interval_is_not_inferred(self):
        for update in ({'minutes':0},{'minutes':1.5},{'origin':'unconfirmed'},{'checked_ms':T-90001}):
            a=replace(self.long,interval=self.long.interval|update)
            row=calculate(a,self.short,T,8)
            self.assertIsNone(row.funding_contribution)

    def test_missing_or_invalid_quotes_never_divide_or_rank(self):
        for update in ({'ask':None},{'ask':D(0)},{'bid':D('101')},{'ask':D('Infinity')},{'ask':100.0}):
            a=deepcopy(self.long); a.quotes.values.update(update)
            row=calculate(a,self.short,T,1)
            self.assertFalse(row.eligible_at_as_of)
            self.assertIsNone(row.convergence_after_fees)

    def test_contract_identity_and_same_asset_required(self):
        row=calculate(replace(self.long,verified_usdt_perpetual=False),self.short,T,1)
        self.assertIsNone(row.entry_spread)
        with self.assertRaises(ValueError):
            calculate(self.long,replace(self.short,asset='ETH'),T,1)
        with self.assertRaises(ValueError):
            calculate(self.long,self.long,T,1)

    def test_mode_sorts_its_visible_metric_including_negatives(self):
        rows=evaluate_pairs([self.long,self.short],T,1)
        for mode,field in METRICS.items():
            ranked=rank_scenarios(rows,mode,1)
            self.assertEqual(len(ranked),2)
            self.assertGreaterEqual(getattr(ranked[0],field),getattr(ranked[1],field))
        self.assertLess(rank_scenarios(rows,'convergence',1)[1].convergence_after_fees,0)

    def test_periods_are_not_mixed_in_sort(self):
        rows=evaluate_pairs([self.long,self.short],T,1)+evaluate_pairs([self.long,self.short],T,8)
        self.assertEqual(len(rank_scenarios(rows,'combined',1)),2)
        self.assertTrue(all(r.horizon_hours==8 for r in rank_scenarios(rows,'combined',8)))

    def test_sort_modes_can_choose_opposite_directions(self):
        a=market('a',rate='.03'); b=market('b',bid='102',ask='103',rate='-.03')
        rows=evaluate_pairs([a,b],T,1)
        self.assertEqual(rank_scenarios(rows,'convergence',1)[0].long_exchange,'a')
        self.assertEqual(rank_scenarios(rows,'funding',1)[0].long_exchange,'b')
        self.assertEqual(rank_scenarios(rows,'combined',1)[0].long_exchange,'b')

    def test_multi_asset_pairs_do_not_mix_coins(self):
        rows=evaluate_pairs([self.long,self.short,replace(self.long,asset='ETH',symbol='ETHUSDT'),
                             replace(self.short,asset='ETH',symbol='ETHUSDT')],T,8)
        self.assertEqual(len(rows),4)
        self.assertEqual([row.asset for row in rows],['BTC','BTC','ETH','ETH'])

    def test_historical_results_never_enter_live_ranking(self):
        rows=evaluate_pairs([replace(self.long,historical=True),replace(self.short,historical=True)],T,1)
        self.assertEqual(rank_scenarios(rows,'combined',1),[])
        self.assertEqual(len(rank_scenarios(rows,'combined',1,allow_historical=True)),2)

    def test_percent_formatting_sign_precision_and_zero(self):
        self.assertEqual(format_percent(D('-.0001')),'−0.01%')
        self.assertEqual(format_percent(D('.0001')),'0.01%')
        self.assertEqual(format_percent(D('-.0000000001')),'0%')
        self.assertEqual(format_percent(D('1')),'100%')
        self.assertIsNone(format_percent(None))

    def test_decimal_context_and_inputs_are_not_mutated(self):
        before=deepcopy(self.long)
        with localcontext() as context:
            context.prec=6
            self.assertEqual(calculate(self.long,self.short,T,1).percentages()['convergence_after_fees'],'0.890099%')
            self.assertEqual(context.prec,6)
        self.assertEqual(self.long,before)

    def test_unsupported_horizon_and_duplicate_contracts_rejected(self):
        for hours in (0,2,24,True):
            with self.assertRaises(ValueError):
                calculate(self.long,self.short,T,hours)
        with self.assertRaises(ValueError):
            evaluate_pairs([self.long,self.long,self.short],T,1)


if __name__=='__main__':
    unittest.main()
