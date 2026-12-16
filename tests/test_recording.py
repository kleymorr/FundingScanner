import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
from types import SimpleNamespace

import aiohttp

from fundingscanner.compact import Decoder
from fundingscanner.recording import decode_stored
from fundingscanner.probe import Probe


class RecordingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):
            self.probe = Probe(1,'compact')
        self.probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        self.probe.exchanges={'binance':1,'bybit':2}
        self.probe.contracts={('binance','BTCUSDT'):1,('bybit','BTCUSDT'):2}
        self.expected=[]

    async def asyncTearDown(self):
        self.probe.journal.close()
        if self.probe.batch_journal:
            self.probe.batch_journal.close()
        self.temp.cleanup()

    def message(self,seq,price,source=1000,received=1000):
        self.probe.emit(dict(exchange_id=1,contract_id=1,symbol='BTCUSDT',source='binance_quotes',
            transport='ws',received_at=datetime.fromtimestamp(received/1000,timezone.utc),
            received_monotonic_ns=received*1000000,selected_payload={'E':source,'b':price,'a':'105'}))

    def sample(self,received=12000):
        encoder=self.probe.compact.encoder
        emitted=[]
        callback=encoder.emit
        encoder.emit=emitted.append
        row=dict(run_id=str(self.probe.run_id),seq=self.probe.input_seq+1,contract_id=1,
                 sampled_at=datetime.fromtimestamp(received/1000,timezone.utc).isoformat(),kind='quotes')
        encoder.checkpoint(row)
        encoder.emit=callback
        # Empty counterpart version was emitted during the dry checkpoint.
        for event in emitted:
            if event['type']=='value_version':
                callback(event)
        decoder=Decoder()
        decoder.versions=dict(self.probe.compact.decoder.versions)
        expected=decoder.consume(emitted[-1])
        self.expected.append(expected)
        self.probe.emit(expected,'sample')

    def rows(self):
        self.probe.journal.flush()
        return [json.loads(line) for line in (self.probe.directory/'accepted.jsonl').read_text().splitlines()]

    async def test_round_trip_versions_staleness_and_tail(self):
        self.message(1,'100')
        self.message(2,'101',2000,2000)
        self.message(3,'100',3000,3000)
        self.message(4,'100',3000,11000)
        self.probe.compact.encoder.clocks['binance']={'offset_ms':0,'uncertainty_ms':1}
        self.sample()
        self.probe.compact.finish()
        rows=self.rows()
        rebuilt=list(decode_stored(rows))
        self.assertEqual(rebuilt,self.expected)
        self.assertIn('source_age_exceeds_6s',rebuilt[0]['reasons'])
        sample=next(row['data'] for row in rows if row['table']=='sample')
        self.assertNotIn('values',sample['state'])
        self.assertEqual(sample['received_monotonic_ns'],11000000000)
        self.assertIn('source_receive_seq',sample['state']['witness']['evidence']['bid'])
        versions=[r['data'] for r in rows if r['data'].get('source')=='compact_value_version']
        self.assertEqual(len([r for r in versions if r.get('bid')]),3)
        self.assertTrue(any(r['data'].get('source')=='compact_tail_confirmation' for r in rows))

    async def test_reconnect_rejects_partial_initial_frame_in_compact_checkpoint(self):
        probe=self.probe
        now=datetime.now(timezone.utc);stamp=int(now.timestamp()*1000)
        probe.clock={'binance':{'offset_ms':0,'uncertainty_ms':1}}
        probe.observation('binance','clock_calibration',probe.clock['binance'],received_at=now)
        probe.message('binance','quotes',{'s':'BTCUSDT','E':stamp,'b':'100','a':'101'},None)
        probe.observation('binance','ws_disconnected',{'kind':'quotes'},transport='internal')
        probe.states['binance','BTCUSDT','quotes'].disconnect()
        probe.message('binance','quotes',{'s':'BTCUSDT','E':stamp,'a':'102'},None)
        probe.first_request=time.monotonic();probe.deadline=probe.first_request+.02
        await probe.samples('quotes',.005)
        self.assertFalse(probe.stop.is_set())  # Strict live/compact equality is checked at every sample.
        samples=[row['data'] for row in self.rows() if row['table']=='sample' and row['data']['contract_id']==1]
        self.assertTrue(samples)
        self.assertTrue(all(not row['usable'] for row in samples))
        self.assertFalse(probe.states['binance','BTCUSDT','quotes'].initialized)
        probe.message('binance','quotes',{'s':'BTCUSDT','E':stamp,'b':'101','a':'102'},None)
        probe.deadline=time.monotonic()+.02
        await probe.samples('quotes',.005)
        self.assertFalse(probe.stop.is_set())
        self.assertTrue(probe.states['binance','BTCUSDT','quotes'].initialized)

    async def test_queue_failure_keeps_compact_spool(self):
        self.probe.queue=asyncio.Queue(maxsize=1)
        self.message(1,'100')
        self.assertIn('queue_full',self.probe.reason)
        self.assertEqual(len(self.rows()),2)

    async def test_writer_failure_keeps_journal(self):
        self.message(1,'100')
        class Broken:
            def transaction(self):
                raise ConnectionError('synthetic unavailable DB')
        with self.assertRaises(ConnectionError):
            await self.probe.writer(Broken())
        self.assertIn('database_writer_error',self.probe.reason)
        self.assertEqual(len(self.rows()),2)
        self.assertTrue((self.probe.directory/'writer-error.txt').exists())

    async def test_checkpoint_mismatch_fails_explicitly(self):
        self.message(1,'100')
        with self.assertRaises(ValueError):
            self.probe.emit(dict(contract_id=1,sampled_at=datetime.now(timezone.utc),kind='quotes',
                usable=True,reasons=[],state={}), 'sample')

    async def test_loop_lag_detects_local_stall(self):
        self.probe.first_request=time.monotonic()
        self.probe.deadline=self.probe.first_request+1
        task=asyncio.create_task(self.probe.diagnostics(period=.01,window_ticks=1))
        await asyncio.sleep(.002)
        time.sleep(.04)  # Deliberate local loop stall, no I/O or market capture.
        await asyncio.sleep(.002)
        self.probe.stop.set()
        await task
        self.assertGreater(self.probe.loop_lag_max_ms,20)
        records=self.rows()
        self.assertTrue(any(r['data']['selected_payload'].get('data',{}).get('selected_payload',{}).get(
            'event_loop_lag_max_ms',0)>20 for r in records))

    async def test_protocol_ping_pong_are_logged_without_market_refresh(self):
        probe=self.probe
        class Socket:
            close_code=1000
            closed=False
            pong_count=0
            def __init__(self):
                self.messages=iter((aiohttp.WSMsgType.PING,aiohttp.WSMsgType.PONG,aiohttp.WSMsgType.CLOSE))
            async def __aenter__(self):
                return self
            async def __aexit__(self,*args):
                return False
            async def receive(self,**kwargs):
                return SimpleNamespace(type=next(self.messages),data=b'probe')
            async def pong(self,data):
                self.pong_count+=1
        sockets=[]
        class Session:
            async def ws_connect(self,url,**kwargs):
                self.autoping=kwargs['autoping']
                socket=Socket()
                sockets.append(socket)
                return socket
        session=Session()
        await probe.websocket(session,'binance','quotes','wss://unused.invalid')
        self.assertFalse(session.autoping)
        self.assertEqual(sum(s.pong_count for s in sockets),2)
        sources=[r['data']['source'] for r in self.rows()]
        self.assertIn('ws_ping_received',sources)
        self.assertIn('ws_pong_sent',sources)
        self.assertIn('ws_pong_received',sources)
        self.assertIn('ws_disconnected',sources)
        self.assertIsNone(probe.states['binance','BTCUSDT','quotes'].source_ms)

    async def test_live_message_and_sampling_paths_agree_with_compactor(self):
        now=int(datetime.now(timezone.utc).timestamp()*1000)
        self.probe.message('binance','funding',{'data':{'s':'BTCUSDT','E':now,
            'r':'-0.0001','T':now+28800000}},None,received_monotonic_ns=123456789)
        self.probe.message('bybit','all',{'topic':'tickers.BTCUSDT','type':'snapshot','ts':now,
            'data':{'symbol':'BTCUSDT','fundingRate':'0.0002','nextFundingTime':str(now+28800000),
                    'fundingIntervalHour':'8','bid1Price':'100','ask1Price':'101','turnover24h':'2000000'}},None,
                    received_monotonic_ns=234567890)
        self.probe.message('bybit','all',{'topic':'tickers.BTCUSDT','type':'delta','ts':now+1,
            'data':{'ask1Price':'102'}},None,received_monotonic_ns=345678901)
        self.probe.first_request=time.monotonic()
        self.probe.deadline=self.probe.first_request+.018
        await self.probe.samples('funding',.01)
        samples=[r['data'] for r in self.rows() if r['table']=='sample']
        self.assertEqual(len(samples),2)
        restored=list(decode_stored(self.rows()))
        self.assertEqual(restored[1]['state']['values']['funding_rate'],'0.0002')
        self.assertEqual(samples[0]['received_monotonic_ns'],123456789)
        self.assertEqual(samples[1]['received_monotonic_ns'],345678901)
        # Inherited funding evidence remains tied to the snapshot, even as the delta validates the stream.
        self.assertEqual(restored[1]['state']['evidence']['funding_rate']['source_message_ms'],now)
        self.probe.deadline=time.monotonic()+.018
        await self.probe.samples('quotes',.01)
        quote_samples=[r['data'] for r in self.rows() if r['table']=='sample' and r['data']['kind']=='quotes']
        self.assertEqual(quote_samples[1]['state']['context']['turnover']['unit_status'],
                         'quote_asset_confirmed_bybit_faq')


    async def test_derived_historical_receipt_does_not_invent_monotonic_clock(self):
        self.probe.observation('binance','derived_metadata',{},
            received_at=datetime.fromtimestamp(1000,timezone.utc))
        self.probe.observation('binance','local_status',{},transport='internal')
        records=self.rows()
        self.assertIsNone(records[0]['data']['received_monotonic_ns'])
        self.assertGreater(records[1]['data']['received_monotonic_ns'],0)


if __name__=='__main__':
    unittest.main()

