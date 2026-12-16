import asyncio,json,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
from fundingscanner.probe import Probe,run_limits
from fundingscanner.accounting import validate_accounting
from fundingscanner.recording import decode_stored

class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):self.p=Probe(120,'compact')
        self.p.exchanges={'binance':1,'bybit':2};self.p.contracts={('binance','BTCUSDT'):1,('bybit','BTCUSDT'):2}
    def tearDown(self):self.p.journal.close();self.temp.cleanup()
    def quote(self,i=1):self.p.message('binance','quotes',{'s':'BTCUSDT','E':1000+i,'b':'100','a':'101'},None)
    def rows(self):
        self.p.journal.flush();return [json.loads(l) for l in (self.p.directory/'accepted.jsonl').read_text().splitlines()]
    def test_exact_input_bound_counts_only_admitted_market_and_preserves_tail(self):
        self.p.limits['input_events_max']=3
        for i in range(3):self.quote(i)
        source=self.p.states['binance','BTCUSDT','quotes'].source_ms
        self.assertEqual(self.p.reason,'incoming_record_limit');self.assertEqual(self.p.normal_inputs,3)
        self.quote(4);self.assertEqual(self.p.states['binance','BTCUSDT','quotes'].source_ms,source)
        self.assertEqual(self.p.sources['binance:binance_quotes'],3);self.assertEqual(self.p.source_attempts['binance:binance_quotes'],4)
        self.p.observation('binance','ws_disconnected',{'kind':'quotes'},transport='internal')
        self.p.compact.finish();summary=self.p.summary('incomplete');validate_accounting(summary)
        tail=next(r['data']['selected_payload'] for r in self.rows() if r['data'].get('source')=='compact_tail_confirmation')
        self.assertEqual(tail['windows']['quotes']['count'],3);self.assertFalse(tail['witness']['active'])
        self.assertEqual(summary['shutdown_inputs'],1);self.assertEqual(summary['shutdown_records'],2)
    def test_shutdown_reserve_rejects_market_periodic_and_bounds_cleanup(self):
        self.p.finalizing=True;self.p.limits['shutdown_inputs_max']=2
        self.quote();self.p.observation('binance','ws_buffer_sample',{'phase':'periodic'},transport='internal')
        for i in range(3):self.p.observation('binance','ws_disconnected',{'kind':'quotes'},transport='internal')
        self.assertEqual(self.p.input_seq,2);self.assertEqual(self.p.shutdown_inputs,2);self.assertEqual(self.p.normal_inputs,0)
        validate_accounting(self.p.summary('incomplete'))
    def test_storage_reserve_prevents_partial_initial_version(self):
        self.p.limits.update(persisted_records_max=10,shutdown_records_reserve=8)
        self.quote()
        self.assertEqual(self.p.reason,'record_limit');self.assertEqual(self.rows(),[])
        self.assertEqual(self.p.input_seq,0);validate_accounting(self.p.summary('incomplete'))
    def test_normal_row_budget_and_tail_stay_inside_total_cap(self):
        self.p.limits.update(persisted_records_max=12,shutdown_records_reserve=8)
        self.quote();self.quote(2);self.quote(3)
        # Constant values do not consume extra DB rows until a checkpoint.
        self.assertEqual(len(self.rows()),2)
        self.p.observation('binance','test',{},transport='internal')
        self.assertEqual(self.p.reason,'record_limit')
        self.p.observation('binance','test',{},transport='internal')
        self.assertEqual(self.p.reason,'record_limit')
        self.p.finalizing=True;self.p.observation('binance','ws_disconnected',{'kind':'quotes'},transport='internal');self.p.compact.finish()
        self.assertLessEqual(len(self.rows()),12);validate_accounting(self.p.summary('incomplete'))
    def test_failed_output_never_creates_null_foreign_reference(self):
        self.p.limits['selected_bytes_max']=1
        with self.assertRaises(RuntimeError):self.quote()
        self.assertEqual(self.p.encoding_failures,1);self.assertEqual(self.rows(),[])
        with self.assertRaises(RuntimeError):self.p.compact.finish()
        self.assertEqual(self.rows(),[])
        with self.assertRaises(ValueError):validate_accounting(self.p.summary('failed'))
    def test_validator_detects_counter_tampering_and_requires_version(self):
        self.quote();self.p.compact.finish();s=self.p.summary('incomplete');validate_accounting(s)
        s['source_counts']['binance:binance_quotes']+=1
        with self.assertRaises(ValueError):validate_accounting(s)
        with self.assertRaises(ValueError):validate_accounting({})
    def test_independent_default_budgets_keep_storage_bytes_and_queue_bounds(self):
        c=run_limits(120,'compact');f=run_limits(120,'full')
        self.assertEqual(c['input_events_max'],300000);self.assertEqual(c['persisted_records_max'],100000)
        self.assertEqual(f['input_events_max'],100000);self.assertEqual(f['persisted_records_max'],100000)
        self.assertEqual(c['selected_bytes_max'],100*1024*1024);self.assertEqual(c['queue_max'],2048)
        self.assertEqual(run_limits(1800,'compact')['input_events_max'],2000000)
    def test_full_storage_boundary_has_same_admission_identities(self):
        self.p.journal.close()
        with patch('fundingscanner.probe.ROOT',Path(self.temp.name)):self.p=Probe(120,'full')
        self.p.exchanges={'binance':1};self.p.limits.update(input_events_max=2)
        for i in range(3):self.p.observation('binance','test',{})
        self.assertEqual(len(self.rows()),2);self.assertEqual(self.p.sources['binance:test'],2)
        validate_accounting(self.p.summary('incomplete'))
