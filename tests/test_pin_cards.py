from copy import deepcopy
from dataclasses import replace
from datetime import datetime,timezone
from decimal import Decimal
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json,threading,unittest
from unittest.mock import patch
from types import SimpleNamespace
from fundingscanner.pins import PinKey,PinnedPair
from fundingscanner.pin_cards import pinned_payload
from fundingscanner.local_card import Handler,pin_request,response_payload
from fundingscanner.opportunity_list import list_payload
from tests import test_opportunity_list as fixtures
from tests.test_calculations import T

class PinCardTests(unittest.TestCase):
    def setUp(self):
        self.datasets=fixtures.OpportunityListTests().datasets()
        self.pins=[PinnedPair(PinKey('BTC','binance','bybit'),datetime.now(timezone.utc)),PinnedPair(PinKey('ETH','bybit','binance'),datetime.now(timezone.utc))]
    def test_turnover_unknown_equal_low_stale_never_hides_pins(self):
        for changes in ({'value':None},{'value':Decimal('1000000')},{'value':Decimal('10')},{'received_ms':T-90001}):
            data=deepcopy(self.datasets);m=data['BTC']['markets']['bybit'];data['BTC']['markets']['bybit']=replace(m,turnover=m.turnover|changes)
            self.assertNotIn('BTC',{r['asset'] for r in list_payload(data,{})['items']})
            rows=pinned_payload(self.pins,data,{})['items'];self.assertEqual(len(rows),2)
            self.assertFalse(rows[0]['search_filter_pass']);self.assertTrue(any('фильтру' in n for n in rows[0]['notices']))
    def test_negative_modes_hours_keep_exact_direction_and_membership(self):
        for mode in ('convergence','funding','combined'):
            for hours in (1,8):
                rows=pinned_payload(self.pins,self.datasets,{'mode':mode,'hours':hours})['items']
                self.assertEqual([(r['asset'],r['direction']) for r in rows],[('BTC','binance_bybit'),('ETH','bybit_binance')])
                self.assertEqual(rows[1]['legs'][0]['exchange'],'bybit')
        self.assertTrue(rows[1]['score'].startswith('−'))
    def test_stopped_or_stale_retains_quotes_and_original_timestamps_hides_scores(self):
        data=deepcopy(self.datasets);data['BTC']['collector_status']='unavailable';data['BTC']['markets']['binance'].quotes.disconnect()
        before=data['BTC']['markets']['binance'].quotes.received_ms
        row=pinned_payload(self.pins,data,{})['items'][0]
        self.assertEqual(row['data_status'],'unavailable');self.assertEqual(row['legs'][0]['quote_received_ms'],before)
        self.assertIsNotNone(row['legs'][0]['bid']);self.assertIsNone(row['score']);self.assertIsNone(row['percentages']['combined'])
    def test_missing_ipc_archive_fallback_cannot_become_live_eligible(self):
        archives=deepcopy(self.datasets);data=deepcopy(self.datasets)
        for m in data['BTC']['markets'].values():m.quotes.values.clear();m.funding.values.clear()
        data['BTC']['as_of_ms']=T+1000000
        row=pinned_payload(self.pins,data,{},archives)['items'][0]
        self.assertEqual(row['data_origin'],'archive_fallback');self.assertEqual(row['data_status'],'unavailable')
        self.assertFalse(row['live_eligible']);self.assertIsNone(row['score'])
        self.assertEqual(row['legs'][0]['quote_received_ms'],archives['BTC']['markets']['binance'].quotes.received_ms)
        self.assertTrue(archives['BTC']['markets']['binance'].quotes.active)
    def test_unsupported_future_pin_stays_visible_and_removable(self):
        pin=PinnedPair(PinKey('SOL','binance','bybit'),datetime.now(timezone.utc))
        row=pinned_payload([pin],self.datasets,{})['items'][0]
        self.assertEqual(row['asset'],'SOL');self.assertFalse(row['detail_supported']);self.assertIsNone(row['score'])
        key=pin_request({'action':'remove','asset':'SOL','direction':'okx_bybit'})
        self.assertEqual(key,PinKey('SOL','okx','bybit'))
    def test_invalid_requests_and_empty_list_options_are_validated(self):
        for request in ({'hours':2},{'fees':{'binance':'0'}},{'source':'archive'}):
            with self.assertRaises(ValueError):pinned_payload([],self.datasets,request)
        for request in ({'action':'toggle','asset':'BTC','direction':'binance_bybit'},{'action':'add','asset':'BTC','direction':'bybit_bybit'},{'action':'remove','asset':'BTC','direction':'binance_bybit','amount':10}):
            with self.assertRaises(ValueError):pin_request(request)
    def test_live_cache_updates_existing_pin_without_changing_membership(self):
        import tempfile
        from pathlib import Path
        from fundingscanner.live_card import atomic_json,read_live_all
        raw={'version':2,'run_id':'synthetic-cache','status':'running','published_ms':T,
             'published_monotonic_ns':10**9,'deadline_monotonic_ns':100*10**9,'assets':{}}
        for asset,dataset in self.datasets.items():
            raw['assets'][asset]={venue:dict(states={'quotes':m.quotes.export(),'funding':m.funding.export()},
                clock=m.quote_clock,verified=True,interval=m.interval,turnover=m.turnover) for venue,m in dataset['markets'].items()}
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'cache.json';atomic_json(path,raw)
            with patch('fundingscanner.live_card.time.time_ns',return_value=T*10**6),patch('fundingscanner.live_card.time.monotonic_ns',return_value=2*10**9):
                first=pinned_payload(self.pins,read_live_all(path),{})['items'][0]
                raw['assets']['BTC']['binance']['states']['quotes']['values']['bid']='98.5'
                raw['assets']['BTC']['binance']['states']['quotes']['values']['ask']='99.5'
                atomic_json(path,raw)
                second=pinned_payload(self.pins,read_live_all(path),{})['items'][0]
        self.assertEqual(first['id'],second['id']);self.assertEqual(first['pinned_at'],second['pinned_at'])
        self.assertNotEqual(first['legs'][0]['bid'],second['legs'][0]['bid'])
        self.assertNotEqual(first['percentages']['entry_spread'],second['percentages']['entry_spread'])
    def test_pinned_details_uses_same_fallback_as_pinned_card(self):
        data=deepcopy(self.datasets);archives=deepcopy(self.datasets)
        for m in data['BTC']['markets'].values():m.quotes.values.clear();m.funding.values.clear()
        server=SimpleNamespace(dataset=archives['BTC'],datasets=archives)
        with patch('fundingscanner.local_card.read_current_datasets',return_value=data),patch('fundingscanner.local_card.read_pin_memberships',return_value=self.pins):
            row=response_payload(server,{'source':'pinned','asset':'BTC','direction':'binance_bybit'})
        self.assertEqual(row['source'],'pinned');self.assertEqual(row['data_origin'],'archive_fallback');self.assertIsNone(row['score'])
        self.assertIsNotNone(row['legs'][0]['bid'])

class PinHTTPTests(unittest.TestCase):
    def setUp(self):
        self.server=ThreadingHTTPServer(('127.0.0.1',0),Handler);self.server.token='test-only';self.server.instance='fixture'
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start();self.port=self.server.server_port
    def tearDown(self):self.server.shutdown();self.server.server_close();self.thread.join()
    def request(self,path,body,origin=None):
        connection=HTTPConnection('127.0.0.1',self.port,timeout=2);headers={'Content-Type':'application/json'}
        if origin:headers['Origin']=origin
        connection.request('POST',path,body=json.dumps(body),headers=headers);r=connection.getresponse();result=(r.status,json.loads(r.read()));connection.close();return result
    def test_mutation_requires_same_origin_and_invalid_request_cannot_write(self):
        request={'action':'add','asset':'BTC','direction':'binance_bybit'}
        with patch('fundingscanner.local_card.pin_mutation') as mutation:
            self.assertEqual(self.request('/api/pins',request)[0],403)
            self.assertEqual(self.request('/api/pins',request,'https://foreign.invalid')[0],403);mutation.assert_not_called()
        with patch('fundingscanner.local_card.dbtool.verify_identity') as access:
            status,_=self.request('/api/pins',request|{'action':'toggle'},f'http://127.0.0.1:{self.port}')
            self.assertEqual(status,400);access.assert_not_called()
    def test_explicit_action_response_and_failed_save_is_not_acknowledged(self):
        request={'action':'add','asset':'BTC','direction':'binance_bybit'};origin=f'http://127.0.0.1:{self.port}'
        with patch('fundingscanner.local_card.pin_mutation',return_value={'pinned':True}):self.assertEqual(self.request('/api/pins',request,origin),(200,{'pinned':True}))
        with patch('fundingscanner.local_card.pin_mutation',side_effect=RuntimeError('synthetic failure')):self.assertEqual(self.request('/api/pins',request,origin)[0],500)

if __name__=='__main__':unittest.main()
