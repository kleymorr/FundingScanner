"""Persist a labelled historical replay; never makes market/network API calls.

Uses the actual bounded async writer and reads checkpoints back from PostgreSQL.
The replay remains available for SQL study; all original history is retained.
"""
import asyncio
from collections import Counter
import hashlib
import json
import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from fundingscanner.probe import Probe, ROOT, connection_kwargs, utcnow, dumps, dbtool
from fundingscanner.recording import decode_stored

CAPTURE = ROOT/'var/probes/20261031T104556_961030Z_0ad29be1'


def sha256(path):
    digest=hashlib.sha256()
    with path.open('rb') as file:
        for chunk in iter(lambda:file.read(1024*1024),b''):
            digest.update(chunk)
    return digest.hexdigest()


async def main():
    os.umask(0o077)
    dbtool.verify_identity()
    original=json.loads((CAPTURE/'summary.json').read_text())
    original_id=original['run_id']
    source=CAPTURE/'accepted.jsonl'
    original_hash=sha256(source)
    probe=Probe(300,'compact')
    probe.limits['source_policy_version']=original.get('source_policy_version',1)
    connection=await psycopg.AsyncConnection.connect(**connection_kwargs(),autocommit=True)
    writer=None
    try:
        cursor=await connection.execute('SELECT code,id FROM public.exchanges')
        probe.exchanges=dict(await cursor.fetchall())
        probe.contracts={(row['exchange'],row['symbol']):row['id'] for row in original['verified_contracts']}
        await connection.execute('INSERT INTO public.probe_runs '
            '(id,started_at,status,limits,storage_format,purpose,source_run_id) VALUES (%s,%s,%s,%s,2,%s,%s)',
            (probe.run_id,utcnow(),'running',Jsonb({'test':'historical replay; no market requests'}),'replay',original_id))
        # Compare the original DB rows before/after replay, independently of the file hash.
        async def fingerprint():
            result={}
            for table in ('market_observations','probe_samples'):
                cursor=await connection.execute(f'SELECT count(*),md5(string_agg(to_jsonb(t)::text,\'\' ORDER BY seq)) '
                                                f'FROM public.{table} t WHERE run_id=%s',(original_id,))
                result[table]=await cursor.fetchone()
            return result
        before=await fingerprint()
        writer=asyncio.create_task(probe.writer(connection))
        expected=[]
        with source.open() as file:
            for index,line in enumerate(file,1):
                wrapper=json.loads(line)
                row=wrapper['data']
                row['run_id']=str(probe.run_id)
                if wrapper['table']=='sample':
                    expected.append(dict(row))
                # No invented historical monotonic clock.
                probe.emit(row,wrapper['table'])
                if probe.stop.is_set():
                    raise RuntimeError(probe.reason)
                if index%100==0:
                    await asyncio.sleep(0)
        probe.compact.finish()
        await asyncio.wait_for(probe.queue.join(),30)
        probe.queue.put_nowait(None)
        await writer
        assert probe.persisted==probe.seq
        wrappers=[]
        for table,name in (('market_observations','observation'),('probe_samples','sample')):
            async with connection.cursor(row_factory=dict_row) as cursor:
                await cursor.execute(f'SELECT * FROM public.{table} WHERE run_id=%s ORDER BY seq',(probe.run_id,))
                wrappers.extend(dict(table=name,data=row) for row in await cursor.fetchall())
        wrappers.sort(key=lambda row:row['data']['seq'])
        reconstructed=list(decode_stored(wrappers))
        assert reconstructed==expected, 'DB checkpoint replay differs from original samples'
        assert len(reconstructed)==980
        assert sum(not row['usable'] for row in reconstructed)==18
        assert all(row['data']['received_monotonic_ns'] is None for row in wrappers)
        assert await fingerprint()==before, 'Original database rows changed'
        assert sha256(source)==original_hash, 'Original journal changed'
        sample=next(row['data'] for row in wrappers if row['table']=='sample')
        # Same run and contract are enforced by a composite FK; NULL is forbidden in format 2.
        rejected=0
        for value,contract in ((None,sample['contract_id']),
                              (sample['value_observation_seq'],next(c for c in probe.contracts.values() if c!=sample['contract_id']))):
            try:
                async with connection.transaction():
                    await connection.execute('UPDATE public.probe_samples SET value_observation_seq=%s,contract_id=%s '
                                             'WHERE run_id=%s AND seq=%s',(value,contract,probe.run_id,sample['seq']))
            except psycopg.IntegrityError:
                rejected+=1
        assert rejected==2
        cursor=await connection.execute('SELECT '
            '(SELECT coalesce(sum(pg_column_size(o)),0) FROM public.market_observations o WHERE run_id=%s)+'
            '(SELECT coalesce(sum(pg_column_size(s)),0) FROM public.probe_samples s WHERE run_id=%s)',
            (probe.run_id,probe.run_id))
        compact_logical=(await cursor.fetchone())[0]
        cursor=await connection.execute('SELECT '
            '(SELECT coalesce(sum(pg_column_size(o)),0) FROM public.market_observations o WHERE run_id=%s)+'
            '(SELECT coalesce(sum(pg_column_size(s)),0) FROM public.probe_samples s WHERE run_id=%s)',
            (original_id,original_id))
        full_logical=(await cursor.fetchone())[0]
        probe.journal.flush()
        report=dict(run_id=str(probe.run_id),purpose='replay',source_run_id=original_id,
                    status='complete',market_requests=0,incoming_records=probe.input_seq,
                    persisted_records=probe.persisted,checkpoints_exact=len(reconstructed),
                    unavailable_preserved=18,invalid_reference_checks=rejected,
                    journal_bytes=(probe.directory/'accepted.jsonl').stat().st_size,
                    original_journal_bytes=source.stat().st_size,
                    logical_row_bytes=compact_logical,original_logical_row_bytes=full_logical,
                    original_journal_sha256=original_hash,original_database_unchanged=True,
                    record_types=dict(Counter(r['data'].get('source','sample') for r in wrappers)),
                    monotonic_receipts='unknown in historical source; NULL, not simulated',
                    limitations='Logical row size excludes indexes/WAL/TOAST; replay is not live throughput validation.')
        await connection.execute('UPDATE public.probe_runs SET status=%s,finished_at=%s,summary=%s WHERE id=%s',
                                 ('complete',utcnow(),Jsonb(report),probe.run_id))
        (probe.directory/'verification.json').write_text(json.dumps(report,indent=2)+'\n')
        print(json.dumps(report,indent=2))
    except BaseException as error:
        await connection.execute('UPDATE public.probe_runs SET status=%s,finished_at=%s,summary=%s WHERE id=%s',
            ('failed',utcnow(),Jsonb({'error':str(error)[:500],'purpose':'replay'}),probe.run_id))
        raise
    finally:
        if writer and not writer.done():
            writer.cancel()
            await asyncio.gather(writer,return_exceptions=True)
        probe.journal.flush()
        os.fsync(probe.journal.fileno())
        probe.journal.close()
        if probe.batch_journal:
            probe.batch_journal.flush()
            os.fsync(probe.batch_journal.fileno())
            probe.batch_journal.close()
        await connection.close()


if __name__=='__main__':
    asyncio.run(main())
