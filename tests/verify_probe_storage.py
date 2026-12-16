"""Use the real async batch writer, then roll back all synthetic rows."""
import asyncio
from decimal import Decimal
from pathlib import Path
import tempfile
from unittest.mock import patch

import psycopg
from fundingscanner.probe import Probe, connection_kwargs, utcnow
from psycopg.types.json import Jsonb


async def main():
    with tempfile.TemporaryDirectory() as temporary:
        with patch('fundingscanner.probe.ROOT',Path(temporary)):
            probe=Probe(1)
        connection=await psycopg.AsyncConnection.connect(**connection_kwargs())
        try:
            await connection.execute('INSERT INTO public.probe_runs(id,started_at,status,limits) VALUES (%s,%s,%s,%s)',
                                     (probe.run_id,utcnow(),'preparing',Jsonb({'test':True})))
            cursor=await connection.execute('INSERT INTO public.contracts(exchange_id,asset_id,exchange_symbol,base_units_per_contract,verified_at) '
                "SELECT e.id,a.id,'STAGE3_STORAGE_TEST',1,now() FROM public.exchanges e CROSS JOIN public.assets a "
                "WHERE e.code='binance' AND a.code='BTC' RETURNING id,exchange_id")
            contract,exchange=await cursor.fetchone()
            probe.contracts['binance','STAGE3_STORAGE_TEST']=contract
            probe.exchanges['binance']=exchange
            seq=probe.observation('binance','storage_test',{'fundingRate':'-0.000123450000'},symbol='STAGE3_STORAGE_TEST',
                                  values={'funding_rate':Decimal('-0.000123450000')})
            probe.emit(dict(contract_id=contract,sampled_at=utcnow(),kind='funding',usable=False,
                            reasons=['synthetic_test'],state={'evidence_seq':seq}),'sample')
            writer=asyncio.create_task(probe.writer(connection))
            await asyncio.wait_for(probe.queue.join(),5)
            probe.queue.put_nowait(None)
            await writer
            cursor=await connection.execute('SELECT funding_rate,selected_payload FROM public.market_observations WHERE run_id=%s',(probe.run_id,))
            rate,payload=await cursor.fetchone()
            assert rate==Decimal('-0.000123450000')
            assert payload['fundingRate']=='-0.000123450000'
            assert probe.persisted==2
            await connection.rollback()
            cursor=await connection.execute('SELECT count(*) FROM public.probe_runs WHERE id=%s',(probe.run_id,))
            assert (await cursor.fetchone())[0]==0
            await connection.rollback()
            print('PASS: actual async batch writer, numeric precision, JSON source evidence, sample FK, rollback; no market calls.')
        finally:
            probe.journal.close()
            await connection.close()


if __name__=='__main__':
    asyncio.run(main())
