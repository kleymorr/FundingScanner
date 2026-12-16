"""Compact REST failure/recovery events in a rolled-back PostgreSQL transaction."""
import asyncio
import json
from pathlib import Path
import tempfile
from unittest.mock import patch

import psycopg
from psycopg.types.json import Jsonb
from fundingscanner.probe import Probe, connection_kwargs, dbtool, utcnow


async def main():
    dbtool.verify_identity()
    with tempfile.TemporaryDirectory() as temporary:
        with patch('fundingscanner.probe.ROOT',Path(temporary)):
            probe=Probe(10,'compact')
        class Response:
            status=200
            headers={}
            async def __aenter__(self):return self
            async def __aexit__(self,*args):return False
            async def text(self):return '[]'
        class Session:
            failing=True
            def get(self,*args,**kwargs):
                if self.failing:raise TimeoutError('synthetic timeout')
                return Response()
        session=Session()
        connection=await psycopg.AsyncConnection.connect(**connection_kwargs())
        try:
            await connection.execute('INSERT INTO probe_runs(id,started_at,status,limits,storage_format) VALUES (%s,%s,%s,%s,2)',
                (probe.run_id,utcnow(),'preparing',Jsonb(probe.limits|{'synthetic_test':True})))
            with patch.object(probe,'retry_pause',return_value=True):
                assert await probe.control_get(session,'binance','funding_info','/unused') is None
            assert not probe.stop.is_set()
            session.failing=False
            assert await probe.control_get(session,'binance','funding_info','/unused') is not None
            probe.compact.finish()
            writer=asyncio.create_task(probe.writer(connection))
            await asyncio.wait_for(probe.queue.join(),5)
            probe.queue.put_nowait(None)
            await writer
            cursor=await connection.execute('SELECT seq,selected_payload FROM market_observations WHERE run_id=%s ORDER BY seq',(probe.run_id,))
            actual=await cursor.fetchall()
            expected=[json.loads(line)['data'] for line in (probe.directory/'accepted.jsonl').read_text().splitlines()]
            assert len(actual)==len(expected)==probe.persisted
            for (seq,payload),record in zip(actual,expected):
                assert seq==record['seq'] and payload==record['selected_payload']
            sources=[payload['data']['source'] for _,payload in actual]
            assert all(source in sources for source in ('control_retry','control_refresh_failed','control_recovered'))
            await connection.rollback()
            cursor=await connection.execute('SELECT count(*) FROM probe_runs WHERE id=%s',(probe.run_id,))
            assert (await cursor.fetchone())[0]==0
            await connection.rollback()
            print('PASS: compact retry/failure/recovery journal equals PostgreSQL; repeated temporary errors do not set stop; synthetic rows rolled back; no market calls.')
        finally:
            probe.journal.close()
            if probe.batch_journal:probe.batch_journal.close()
            await connection.close()


if __name__=='__main__':asyncio.run(main())
