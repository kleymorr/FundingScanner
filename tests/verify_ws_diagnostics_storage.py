"""Actual compact diagnostic writer in a rolled-back transaction; no network calls."""
import asyncio
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
from unittest.mock import patch

import aiohttp
import psycopg
from psycopg.types.json import Jsonb
from fundingscanner.probe import Probe, connection_kwargs, dbtool, utcnow


async def main():
    dbtool.verify_identity()
    with tempfile.TemporaryDirectory() as temporary:
        with patch('fundingscanner.probe.ROOT',Path(temporary)):
            probe=Probe(1,'compact')
        probe.limits.update(ws_attempts_per_channel=2,ws_backoff_base_seconds=0,ws_backoff_cap_seconds=0,ws_backoff_jitter_seconds=0)
        class Socket:
            close_code=1006
            def exception(self):
                return ConnectionResetError(54,'synthetic transport reset')
            async def __aenter__(self):
                return self
            async def __aexit__(self,*args):
                self.close_code=1000
            async def receive(self,**kwargs):
                return SimpleNamespace(type=aiohttp.WSMsgType.ERROR,data=self.exception(),extra=None)
        class Session:
            async def ws_connect(self,*args,**kwargs):
                return Socket()
        connection=await psycopg.AsyncConnection.connect(**connection_kwargs())
        try:
            await connection.execute('INSERT INTO probe_runs(id,started_at,status,limits,storage_format) VALUES (%s,%s,%s,%s,2)',
                (probe.run_id,utcnow(),'preparing',Jsonb(probe.limits|{'synthetic_test':True})))
            await probe.websocket(Session(),'binance','quotes','wss://unused.invalid')
            assert not probe.stop.is_set() and probe.reason is None
            assert probe.ws_channels['binance:quotes']['status']=='unavailable'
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
            ended=[payload['data']['selected_payload'] for _,payload in actual if payload['data']['source']=='ws_disconnected']
            assert len(ended)==2
            assert all(e['close_code']==1006 and e['transport_exception']['errno']==54 for e in ended)
            sources=[payload['data']['source'] for _,payload in actual]
            assert sources.count('ws_channel_retry_scheduled')==1
            assert sources.count('ws_channel_unavailable')==1
            await connection.rollback()
            cursor=await connection.execute('SELECT count(*) FROM probe_runs WHERE id=%s',(probe.run_id,))
            assert (await cursor.fetchone())[0]==0
            await connection.rollback()
            print('PASS: compact diagnostic JSON journal equals PostgreSQL, original error and pre-cleanup code preserved; synthetic rows rolled back; no market calls.')
        finally:
            probe.journal.close()
            if probe.batch_journal:
                probe.batch_journal.close()
            await connection.close()


if __name__=='__main__':
    asyncio.run(main())
