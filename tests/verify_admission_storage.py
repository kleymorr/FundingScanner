"""Admission boundaries against real PostgreSQL in rolled-back transactions."""
import asyncio,json,tempfile,time
from pathlib import Path
from unittest.mock import patch
import psycopg
from psycopg.types.json import Jsonb
from fundingscanner.probe import Probe,connection_kwargs,dbtool,utcnow
from fundingscanner.recording import decode_stored
from fundingscanner.accounting import validate_accounting

async def one(mode):
    connection=await psycopg.AsyncConnection.connect(**connection_kwargs());probe=None
    try:
        cursor=await connection.execute("SELECT e.code,e.id,c.exchange_symbol,c.id FROM exchanges e JOIN contracts c ON c.exchange_id=e.id WHERE e.code IN ('binance','bybit') AND c.exchange_symbol='BTCUSDT'")
        catalog=await cursor.fetchall()
        with tempfile.TemporaryDirectory() as temporary:
            with patch('fundingscanner.probe.ROOT',Path(temporary)):probe=Probe(120,'compact')
            probe.exchanges={r[0]:r[1] for r in catalog};probe.contracts={(r[0],r[2]):r[3] for r in catalog}
            for venue in ('binance','bybit'):
                probe.clock[venue]={'offset_ms':0,'uncertainty_ms':0};probe.observation(venue,'clock_calibration',probe.clock[venue])
            if mode=='input':probe.limits['input_events_max']=8
            else:probe.limits.update(persisted_records_max=20,shutdown_records_reserve=8)
            await connection.execute('INSERT INTO probe_runs(id,started_at,status,limits,storage_format) VALUES (%s,%s,%s,%s,2)',(probe.run_id,utcnow(),'preparing',Jsonb(probe.limits|{'synthetic_test':True})))
            for i in range(30):
                now=utcnow();stamp=int(now.timestamp()*1000)
                probe.message('binance','quotes',{'s':'BTCUSDT','E':stamp,'b':str(100+i/10),'a':'105'},None,received_at=now)
                if i==0:
                    state=probe.states['binance','BTCUSDT','quotes'];reasons=state.quality('quotes',stamp,0,0)+['other_quote_unavailable']
                    probe.emit(dict(contract_id=probe.contracts['binance','BTCUSDT'],sampled_at=now,kind='quotes',usable=False,reasons=reasons,state=state.export()|{'turnover':{}}),'sample')
                if probe.stop.is_set():break
            assert probe.reason==('incoming_record_limit' if mode=='input' else 'record_limit')
            probe.finalizing=True;probe.observation('binance','ws_disconnected',{'kind':'quotes'},transport='internal');probe.compact.finish()
            writer=asyncio.create_task(probe.writer(connection));await asyncio.wait_for(probe.queue.join(),5);probe.queue.put_nowait(None);await writer
            wrappers=[json.loads(l) for l in (probe.directory/'accepted.jsonl').read_text().splitlines()]
            stored=[]
            from fundingscanner.probe import dumps
            from psycopg.rows import dict_row
            async with connection.cursor(row_factory=dict_row) as cursor:
                for table,kind in (('market_observations','observation'),('probe_samples','sample')):
                    await cursor.execute(f'SELECT * FROM {table} WHERE run_id=%s ORDER BY seq',(probe.run_id,))
                    stored.extend(dict(table=kind,data=json.loads(dumps(row))) for row in await cursor.fetchall())
            stored.sort(key=lambda row:row['data']['seq']);assert len(stored)==len(wrappers)==probe.persisted
            for expected,actual in zip(wrappers,stored):
                assert expected['table']==actual['table']
                for k,v in expected['data'].items():assert actual['data'][k]==v,(k,v,actual['data'][k])
            decoded=list(decode_stored(stored));assert len(decoded)==1 and not decoded[0]['usable']
            validate_accounting(probe.summary('incomplete'))
            windows=sum(row['data']['state']['window']['count'] for row in stored if row['table']=='sample')
            windows+=sum(row['data']['selected_payload']['windows'].get('quotes',{}).get('count',0) for row in stored if row['data'].get('source')=='compact_tail_confirmation' and row['data']['selected_payload']['stream'].startswith('binance:'))
            assert windows==probe.sources['binance:binance_quotes']
            run_id=probe.run_id;report=dict(mode=mode,result='PASS',rows=len(stored),checkpoints=len(decoded),accepted_quotes=windows,shutdown_records=probe.shutdown_records)
            await connection.rollback();cursor=await connection.execute('SELECT count(*) FROM probe_runs WHERE id=%s',(run_id,));assert (await cursor.fetchone())[0]==0;await connection.rollback()
            probe.journal.close()
            if probe.batch_journal:probe.batch_journal.close()
            return report
    finally:
        await connection.rollback();await connection.close()
        if probe and not probe.journal.closed:probe.journal.close()
async def main():
    dbtool.verify_identity();result=dict(result='PASS',cases=[await one(mode) for mode in ('input','storage')],all_synthetic_rows_rolled_back=True,market_requests=0)
    print(json.dumps(result,indent=2))
    Path('var/checks/accounting-local-20261104/postgres-rollback.json').write_text(json.dumps(result,indent=2)+'\n')
if __name__=='__main__':asyncio.run(main())
