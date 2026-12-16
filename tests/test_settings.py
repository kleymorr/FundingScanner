from copy import deepcopy
from dataclasses import replace
from datetime import datetime,timezone
from decimal import Decimal
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from fundingscanner.settings import serialize,validate_settings,apply_settings,enabled_venues,SettingsConflict
from fundingscanner.local_card import response_payload
from fundingscanner.opportunity_list import list_payload
from fundingscanner.pin_cards import pinned_payload
from fundingscanner.pins import PinKey,PinnedPair
from tests import test_opportunity_list as fixtures

class SettingsTests(unittest.TestCase):
    def setUp(self):
        self.original=serialize([('binance',True,None),('bybit',True,None)])
    def request(self):
        return dict(exchanges={'binance':{'enabled':True,'fee_percent':'0,05'},'bybit':{'enabled':False,'fee_percent':''}},expected_revision=self.original['revision'])
    def test_percent_precision_blank_and_zero_are_distinct(self):
        values,_=validate_settings(self.request());self.assertEqual(values['binance'],(True,Decimal('.0005')));self.assertEqual(values['bybit'],(False,None))
        request=self.request();request['exchanges']['bybit']['fee_percent']='0';self.assertEqual(validate_settings(request)[0]['bybit'][1],Decimal(0))
        request['exchanges']['binance']['fee_percent']='0.00000001';self.assertEqual(validate_settings(request)[0]['binance'][1],Decimal('.0000000001'))
    def test_invalid_settings_rejected_before_write(self):
        for value in ('NaN','1e-3','100','-1',0.05):
            r=self.request();r['exchanges']['binance']['fee_percent']=value
            with self.assertRaises(ValueError):validate_settings(r)
        r=self.request();r['exchanges']['bybit']['enabled']=1
        with self.assertRaises(ValueError):validate_settings(r)
        r=self.request();r['exchanges']['okx']={}
        with self.assertRaises(ValueError):validate_settings(r)
    def test_revision_normalizes_numeric_equivalence_but_not_null(self):
        a=serialize([('binance',True,Decimal('.0005')),('bybit',False,None)])
        b=serialize([('bybit',False,None),('binance',True,Decimal('.0005000000'))])
        self.assertEqual(a['revision'],b['revision']);self.assertEqual(a['exchanges']['binance']['fee_percent'],'0.05')
        self.assertNotEqual(a['revision'],serialize([('binance',True,Decimal('.0005')),('bybit',False,Decimal(0))])['revision'])
    def test_disabled_venue_removes_search_but_not_pin_or_detail(self):
        data=fixtures.OpportunityListTests().datasets();s=serialize([('binance',False,Decimal('.0005')),('bybit',True,Decimal('.0004'))]);projected=apply_settings(data,s)
        self.assertEqual(list_payload(projected,{},enabled_venues(s))['items'],[]);self.assertEqual(list_payload(projected,{},enabled_venues(s))['diagnostics'],[])
        pin=PinnedPair(PinKey('BTC','binance','bybit'),datetime.now(timezone.utc))
        row=pinned_payload([pin],projected,{},enabled_exchanges=enabled_venues(s))['items'][0]
        self.assertFalse(row['search_enabled']);self.assertEqual(row['fees_for_view']['binance'],'0.05%');self.assertIsNotNone(row['legs'][0]['bid'])
    def test_current_fees_apply_to_cached_archive_without_mutating_it(self):
        data=fixtures.OpportunityListTests().datasets(historical=True);before=data['BTC']['markets']['binance'].fees
        s=serialize([('binance',True,Decimal('.0005')),('bybit',True,None)]);server=SimpleNamespace(dataset=data['BTC'],datasets=data,settings_reader=lambda:s)
        row=response_payload(server,{})
        self.assertEqual(Decimal(row['fee_inputs']['binance']),Decimal('0.05'));self.assertEqual(row['fee_inputs']['bybit'],'');self.assertEqual(row['fee_scope'],'settings');self.assertIsNone(row['score'])
        self.assertEqual(data['BTC']['markets']['binance'].fees,before)
    def test_live_cache_saved_fees_apply_to_both_orientations(self):
        data=fixtures.OpportunityListTests().datasets();s=serialize([('binance',True,Decimal('.0005')),('bybit',True,Decimal('.0004'))]);server=SimpleNamespace(dataset=data['BTC'],datasets=data,settings_reader=lambda:s)
        with patch('fundingscanner.local_card.read_live_all',return_value=data):row=response_payload(server,{'source':'live'})
        self.assertEqual(len(row['listing']['items']),4)
        self.assertTrue(all(Decimal(r['fee_inputs']['binance'])==Decimal('0.05') and Decimal(r['fee_inputs']['bybit'])==Decimal('0.04') for r in row['listing']['items']))
    def test_both_disabled_valid_and_empty_search_keeps_pins(self):
        s=serialize([('binance',False,None),('bybit',False,None)]);self.assertEqual(enabled_venues(s),set())
        data=fixtures.OpportunityListTests().datasets();self.assertFalse(list_payload(data,{},set())['items'])

class SettingsRouteTests(unittest.TestCase):
    def test_origin_conflict_and_save_failure_have_correct_status(self):
        from http.server import ThreadingHTTPServer
        from http.client import HTTPConnection
        import threading,json
        from fundingscanner.local_card import Handler
        server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
        def request(origin=None):
            c=HTTPConnection('127.0.0.1',server.server_port);headers={'Content-Type':'application/json'}
            if origin:headers['Origin']=origin
            c.request('POST','/api/settings','{}',headers);r=c.getresponse();result=r.status,json.loads(r.read());c.close();return result
        try:
            with patch('fundingscanner.local_card.settings_mutation') as mutation:
                self.assertEqual(request()[0],403);mutation.assert_not_called()
            origin=f'http://127.0.0.1:{server.server_port}'
            with patch('fundingscanner.local_card.settings_mutation',side_effect=SettingsConflict('Reload settings')):
                self.assertEqual(request(origin)[0],409)
            with patch('fundingscanner.local_card.settings_mutation',side_effect=RuntimeError('synthetic write failure')):
                status,body=request(origin);self.assertEqual(status,500);self.assertIn('настроек',body['error']);self.assertNotIn('закрепление',body['error'])
        finally:server.shutdown();server.server_close();thread.join()

if __name__=='__main__':unittest.main()
