from datetime import datetime, timezone
import json
import unittest

from fundingscanner.compact import Encoder, Decoder, Window, dumps


def at(value):
    return datetime.fromtimestamp(value/1000,timezone.utc).isoformat()


class CompactTests(unittest.TestCase):
    def setUp(self):
        self.rows=[]
        self.encoder=Encoder(lambda row:self.rows.append(json.loads(dumps(row))),
                             {1:('binance','BTCUSDT'),2:('bybit','BTCUSDT')},{1:'binance',2:'bybit'})
        self.encoder.clocks={venue:{'offset_ms':0,'uncertainty_ms':1} for venue in ('binance','bybit')}

    def observation(self,seq,source,received,payload,venue=1,typ='event'):
        self.encoder.consume({'table':'observation','data':dict(run_id='test',seq=seq,exchange_id=venue,
            contract_id=venue,symbol='BTCUSDT',source=source,transport='ws',received_at=at(received),
            message_type=typ,selected_payload=payload)})

    def checkpoint(self,seq,received,venue=1,kind='quotes'):
        # Deliberately provide no original state, usable flag, or failure reasons.
        self.encoder.checkpoint(dict(run_id='test',seq=seq,contract_id=venue,sampled_at=at(received),kind=kind))
        decoder=Decoder(); result=None
        for row in self.rows:
            result=decoder.consume(row) or result
        return result

    def test_duplicate_prices_keep_source_staleness(self):
        self.observation(1,'binance_quotes',1000,{'E':1000,'b':'100','a':'101'})
        self.observation(2,'binance_quotes',10000,{'E':1000,'b':'100','a':'101'})
        result=self.checkpoint(3,11000)
        versions=[r for r in self.rows if r['type']=='value_version' and r['version']>0]
        self.assertEqual(len(versions),1)
        self.assertIn('source_age_exceeds_6s',result['reasons'])
        self.assertNotIn('receipt_age_exceeds_6s',result['reasons'])
        self.assertEqual(result['state']['observed_changed_ms']['bid'],1000)
        self.assertEqual(result['state']['evidence']['bid']['field_observed_ms'],10000)
        self.assertEqual(result['state']['state_validated_source_ms'],1000)

    def test_intra_checkpoint_price_round_trip_is_not_lost(self):
        for seq,price in enumerate(('100','101','100'),1):
            self.observation(seq,'binance_quotes',seq*1000,{'E':seq*1000,'b':price,'a':'105'})
        result=self.checkpoint(4,3500)
        prices=[r['values']['bid'] for r in self.rows if r['type']=='value_version' and r['version']>0]
        self.assertEqual(prices,['100','101','100'])
        self.assertEqual(result['state']['values']['bid'],'100')

    def test_decimal_format_preserved_without_false_value_change_time(self):
        self.observation(1,'binance_funding',1000,{'E':1000,'r':'0.1','T':999999})
        self.observation(2,'binance_funding',2000,{'E':2000,'r':'0.100','T':999999})
        result=self.checkpoint(3,2500,kind='funding')
        self.assertEqual(result['state']['values']['funding_rate'],'0.100')
        self.assertEqual(result['state']['observed_changed_ms']['funding_rate'],1000)

    def test_bybit_omitted_field_keeps_original_evidence(self):
        self.observation(1,'bybit_ticker_ws',1000,{'ts':1000,'data':
            {'bid1Price':'100','ask1Price':'101','fundingRate':'0.0001','nextFundingTime':'999999','fundingIntervalHour':'8'}},2,'snapshot')
        self.observation(2,'bybit_ticker_ws',2000,{'ts':2000,'data':{'ask1Price':'102'}},2,'delta')
        result=self.checkpoint(3,2500,2,'funding')
        self.assertEqual(result['state']['values']['funding_rate'],'0.0001')
        self.assertEqual(result['state']['evidence']['funding_rate']['source_message_ms'],1000)
        self.assertEqual(result['state']['state_validated_source_ms'],2000)

    def test_disconnect_and_delta_do_not_restore_validity(self):
        self.observation(1,'bybit_ticker_ws',1000,{'ts':1000,'data':
            {'bid1Price':'100','ask1Price':'101','fundingRate':'0.0001','nextFundingTime':'999999'}},2,'snapshot')
        self.observation(2,'ws_error',1500,{'kind':'all'},2)
        self.observation(3,'bybit_ticker_ws',2000,{'ts':2000,'data':{'bid1Price':'200'}},2,'delta')
        result=self.checkpoint(4,2500,2,'funding')
        self.assertIn('stream_not_initialized_or_disconnected',result['reasons'])
        self.assertEqual(result['state']['values']['bid'],'100')
        self.assertTrue(any(row['type']=='rejected_source_event' for row in self.rows))
        self.observation(5,'bybit_ticker_ws',3000,{'ts':3000,'data':{'ask1Price':'201'}},2,'snapshot')
        result=self.checkpoint(6,3500,2,'funding')
        self.assertIn('required_field_missing',result['reasons'])
        self.assertNotIn('funding_rate',result['state']['values'])

    def test_window_retains_gap_across_checkpoint_boundaries(self):
        window=Window()
        window.add(1000,900,1)
        window.take()
        window.add(10000,1000,2)
        witness=window.take()
        self.assertEqual(witness['max_receipt_gap_ms'],9000)
        self.assertEqual(witness['max_raw_age_witness']['origin_seq'],2)
        self.assertEqual(witness['max_raw_age_ms'],9000)
        self.assertEqual(window.take()['count'],0)

    def test_older_event_is_retained_but_does_not_refresh_state(self):
        self.observation(1,'binance_quotes',1000,{'E':1000,'b':'100','a':'101'})
        self.observation(2,'binance_quotes',2000,{'E':900,'b':'1','a':'2'})
        result=self.checkpoint(3,2500)
        self.assertEqual(result['state']['values']['bid'],'100')
        self.assertEqual(result['state']['last_received_ms'],1000)
        self.assertTrue(any(r['type']=='rejected_source_event' for r in self.rows))

    def test_missing_version_fails_closed(self):
        self.observation(1,'binance_quotes',1000,{'E':1000,'b':'100','a':'101'})
        self.checkpoint(2,1500)
        confirmation=[r for r in self.rows if r['type']=='confirmation'][-1]
        with self.assertRaises(KeyError):
            Decoder().consume(confirmation)

    def test_missing_clock_confirmation_is_not_invented(self):
        self.encoder.clocks={}
        self.observation(1,'binance_quotes',1000,{'E':1000,'b':'100','a':'101'})
        result=self.checkpoint(2,1500)
        self.assertIn('clock_offset_unconfirmed',result['reasons'])
        self.assertFalse(result['usable'])

    def test_same_price_after_reconnect_gets_new_epoch_version(self):
        self.observation(1,'binance_quotes',1000,{'E':1000,'b':'100','a':'101'})
        self.observation(2,'ws_error',1500,{'kind':'quotes'})
        self.observation(3,'binance_quotes',2000,{'E':2000,'b':'100','a':'101'})
        result=self.checkpoint(4,2500)
        versions=[r for r in self.rows if r['type']=='value_version' and r['version']>0]
        self.assertEqual(len(versions),2)
        self.assertEqual(result['state']['observed_changed_ms']['bid'],1000)


if __name__=='__main__':
    unittest.main()
