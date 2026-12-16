from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import json,tempfile,time,unittest
from types import SimpleNamespace
from unittest.mock import patch
from fundingscanner.opportunity_list import list_payload
from fundingscanner.local_card import card_payload,response_payload
from fundingscanner.live_card import LivePublisher,read_live,read_live_all,atomic_json
from fundingscanner.calculations import Fees
from tests.test_calculations import market,T

class OpportunityListTests(unittest.TestCase):
    def datasets(self,historical=False):
        result={}
        for asset in ('BTC','ETH'):
            markets={venue:replace(market(venue,bid='102' if venue=='bybit' else '99',ask='103' if venue=='bybit' else '100',rate='0.0004' if venue=='bybit' else '0.0001'),asset=asset,symbol=asset+'USDT',historical=historical) for venue in ('binance','bybit')}
            result[asset]=dict(run_id='fixture',asset=asset,as_of_ms=T,historical=historical,collector_status='running',markets=markets)
        return result
    def test_four_orientations_rank_negative_results_and_exact_metric(self):
        data=self.datasets()
        for mode in ('convergence','funding','combined'):
            result=list_payload(data,{'mode':mode,'hours':1})
            self.assertEqual(len(result['items']),4);self.assertEqual(result['diagnostics'],[])
            values=[r['sort_value_percent'] for r in result['items']]
            self.assertEqual(values,sorted(values,reverse=True));self.assertTrue(any(v<0 for v in values))
            self.assertEqual(len({r['id'] for r in result['items']}),4)
            self.assertEqual(result['items'][0]['score'],result['items'][0]['percentages'][{'convergence':'convergence_after_fees','funding':'funding_contribution','combined':'combined'}[mode]])
    def test_turnover_equal_below_unknown_stale_future_and_unit_all_excluded(self):
        for changes in ({'value':Decimal(1000000)},{'value':Decimal(999999)},{'value':None},{'received_ms':T-90001},{'received_ms':T+1},{'unit_status':'unconfirmed'}):
            data=self.datasets();m=data['BTC']['markets']['bybit'];data['BTC']['markets']['bybit']=replace(m,turnover=m.turnover|changes)
            result=list_payload(data,{})
            self.assertEqual({r['asset'] for r in result['items']},{'ETH'})
            self.assertEqual(result['excluded'][0]['asset'],'BTC');self.assertEqual(result['diagnostics'],[])
    def test_small_decimal_excess_over_turnover_threshold_passes(self):
        data=self.datasets();m=data['BTC']['markets']['bybit']
        data['BTC']['markets']['bybit']=replace(m,turnover=m.turnover|{'value':Decimal('1000000.000001')})
        self.assertEqual(len(list_payload(data,{})['items']),4)

    def test_stale_quotes_cannot_rank_and_stay_diagnostic_with_null_score(self):
        data=self.datasets();data['BTC']['markets']['binance'].quotes.source_ms=T-10000
        result=list_payload(data,{})
        self.assertEqual(len(result['items']),2);self.assertEqual(len(result['diagnostics']),2)
        self.assertTrue(all(r['score'] is None and not r['live_eligible'] for r in result['diagnostics']))
    def test_unknown_fees_in_funding_mode_are_not_recommendations(self):
        data=self.datasets()
        for d in data.values():
            d['markets']={k:replace(m,fees=Fees()) for k,m in d['markets'].items()}
        result=list_payload(data,{'mode':'funding'})
        self.assertEqual(result['items'],[]);self.assertEqual(len(result['diagnostics']),4)
        self.assertTrue(all(not r['live_eligible'] for r in result['diagnostics']))
    def test_horizons_enumerate_distinct_schedules(self):
        data=self.datasets()
        for d in data.values():
            m=d['markets']['bybit'];d['markets']['bybit']=replace(m,interval=m.interval|{'minutes':480})
        one=list_payload(data,{'hours':1,'mode':'funding'})
        eight=list_payload(data,{'hours':8,'mode':'funding'})
        same=lambda rows:next(r for r in rows if r['id']=='BTC:binance_bybit')
        a=same(one['items']);b=same(eight['items'])
        self.assertEqual(len(b['events']['short']),1);self.assertEqual(len(b['events']['long']),8)
        self.assertNotEqual(b['sort_value_percent'],8*a['sort_value_percent'])
    def test_archive_is_never_live_and_eth_links_are_actual_eth(self):
        result=list_payload(self.datasets(True),{})
        self.assertTrue(result['historical']);self.assertEqual(len(result['items']),4)
        self.assertTrue(all(not r['live_eligible'] for r in result['items']))
        eth=next(r for r in result['items'] if r['asset']=='ETH')
        self.assertTrue(all('ETHUSDT' in leg['url'] and 'BTCUSDT' not in leg['url'] for leg in eth['legs']))
    def test_manual_view_fees_do_not_mutate_any_asset(self):
        data=self.datasets()
        for d in data.values():d['markets']={k:replace(m,fees=Fees()) for k,m in d['markets'].items()}
        result=list_payload(data,{'fees':{'binance':'0.05','bybit':'0.05'}})
        self.assertEqual(len(result['items']),4)
        self.assertTrue(all(m.fees.open_rate is None for d in data.values() for m in d['markets'].values()))
    def test_selected_asset_and_direction_do_not_depend_on_rank(self):
        data=self.datasets(True);server=SimpleNamespace(dataset=data['BTC'],datasets=data)
        payload=response_payload(server,{'asset':'ETH','direction':'bybit_binance','hours':8,'mode':'combined'})
        self.assertEqual(payload['asset'],'ETH');self.assertEqual(payload['legs'][0]['exchange'],'bybit')
        self.assertEqual(len(payload['listing']['items']),4)
        with self.assertRaises(ValueError):response_payload(server,{'asset':'DOGE'})

class MultiAssetCacheTests(unittest.TestCase):
    def test_both_assets_publish_and_old_btc_cache_does_not_invent_eth(self):
        data=OpportunityListTests().datasets();probe=SimpleNamespace(states={},clock={},intervals={},turnover={},contracts={},deadline=time.monotonic()+120)
        for asset,d in data.items():
            for venue,m in d['markets'].items():
                for kind in ('quotes','funding'):probe.states[venue,asset+'USDT',kind]=getattr(m,kind)
                probe.clock[venue]=m.quote_clock;probe.intervals[venue,asset+'USDT']=m.interval
                probe.turnover[venue,asset+'USDT']=m.turnover;probe.contracts[venue,asset+'USDT']=1
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'cache.json';pub=LivePublisher(path,'test',Path(tmp)/'final.json')
            try:
                for kind in ('quotes','funding'):pub.capture(probe,kind)
                with patch('fundingscanner.live_card.time.time_ns',return_value=T*1000000):pub.publish(probe)
                raw=json.loads(path.read_text());mono=raw['published_monotonic_ns']
                for asset in ('BTC','ETH'):
                    result=read_live(path,asset=asset,now_ms=T,monotonic_ns=mono)
                    self.assertEqual(result['markets']['binance'].asset,asset);self.assertEqual(result['collector_status'],'running')
                old={k:v for k,v in raw.items() if k!='assets'}|{'version':1,'legs':raw['assets']['BTC']};atomic_json(path,old)
                self.assertEqual(read_live(path,now_ms=T,monotonic_ns=mono)['markets']['binance'].quotes.values['bid'],99)
                missing=read_live(path,asset='ETH',now_ms=T,monotonic_ns=mono)
                self.assertEqual(missing['cache_reason'],'asset_not_published');self.assertEqual(missing['markets']['binance'].quotes.values,{})
            finally:pub.close()

    def test_shared_reader_reads_only_one_file_image(self):
        import io
        with patch('fundingscanner.live_card.Path.open',return_value=io.BytesIO(b'{}')) as opened:
            result=read_live_all('unused')
        self.assertEqual(opened.call_count,1)
        self.assertTrue(all(d['collector_status']=='unavailable' for d in result.values()))
        with patch('fundingscanner.live_card.Path.open',side_effect=FileNotFoundError) as opened:
            result=read_live_all('unused')
        self.assertEqual(opened.call_count,1)
        self.assertTrue(all(d['collector_status']=='unavailable' for d in result.values()))
