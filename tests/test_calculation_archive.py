from dataclasses import asdict
from datetime import datetime,timezone
from decimal import Decimal
import unittest

from fundingscanner.calculation_archive import identity_confirmed,archive_frames,epoch_ms
from tests.test_calculations import market,T


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        self.contract=dict(id=1,exchange_id=2,exchange='bybit',symbol='BTCUSDT',asset='BTC',
            market_type='perpetual',settlement_currency='USDT',base_units_per_contract=Decimal(1),execution_fee_rate=None)
        self.instrument=dict(symbol='BTCUSDT',baseCoin='BTC',quoteCoin='USDT',settleCoin='USDT',
            contractType='LinearPerpetual',status='Trading',isPreListing=False)

    def test_wrong_settlement_or_multiplier_does_not_confirm_identity(self):
        self.assertTrue(identity_confirmed(self.contract,self.instrument))
        self.assertFalse(identity_confirmed(self.contract,self.instrument|{'settleCoin':'USDC'}))
        self.assertFalse(identity_confirmed(self.contract|{'base_units_per_contract':Decimal(1000)},self.instrument))
        self.assertFalse(identity_confirmed(self.contract,self.instrument|{'baseCoin':'ETH'}))

    def test_interpretation_changes_copy_without_looking_ahead(self):
        current=market('bybit')
        wrappers=[dict(table='observation',data=dict(seq=1,source='instrument',exchange_id=2,contract_id=1,
                         selected_payload=self.instrument)),
                  dict(table='observation',data=dict(seq=2,source='clock_calibration',exchange_id=2,
                         selected_payload={'offset_ms':0,'uncertainty_ms':0}))]
        quote=current.quotes.export()|{'turnover':current.turnover|{'unit_status':'inferred_USDT_needs_crosscheck'}}
        funding=current.funding.export()|{'interval':current.interval}
        for seq,kind,when,payload in ((3,'quotes',T,quote),(4,'funding',T+1000,funding),
                                     (5,'quotes',T+2000,quote|{'values':{'bid':Decimal('200'),'ask':Decimal('201')}})):
            wrappers.append(dict(table='sample',data=dict(seq=seq,contract_id=1,storage_format=1,
                kind=kind,sampled_at=datetime.fromtimestamp(when/1000,timezone.utc),state=payload)))
        frames=list(archive_frames(wrappers,{1:self.contract}))
        self.assertEqual(len(frames),2)
        self.assertEqual(frames[0][1][0].quotes.values['ask'],Decimal('100'))
        self.assertEqual(frames[1][1][0].quotes.values['ask'],Decimal('201'))
        evidence=frames[0][1][0].turnover
        self.assertEqual(evidence['unit_status'],'quote_asset_confirmed_bybit_faq')
        self.assertEqual(evidence['captured_unit_status'],'inferred_USDT_needs_crosscheck')
        self.assertEqual(quote['turnover']['unit_status'],'inferred_USDT_needs_crosscheck')
        self.assertTrue(frames[0][1][0].historical)
        self.assertIsNone(frames[0][1][0].fees.open_rate)

    def test_timezone_and_millisecond_precision(self):
        self.assertEqual(epoch_ms('2026-01-01T03:00:00.000999+03:00'),T)
        with self.assertRaises(ValueError):
            epoch_ms(datetime(2026,1,1))


if __name__=='__main__':
    unittest.main()
