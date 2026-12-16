"""Overwrite-only market snapshots. Source clocks are never replaced by DB clocks."""
from copy import deepcopy
import asyncio
import time
from psycopg.types.json import Jsonb

SQL='''INSERT INTO public.latest_market_state(contract_id,kind,run_id,sampled_at,payload)
VALUES (%s,%s,%s,%s,%s) ON CONFLICT(contract_id,kind) DO UPDATE SET
run_id=EXCLUDED.run_id,sampled_at=EXCLUDED.sampled_at,payload=EXCLUDED.payload'''


def admit(probe,record,table,*,source_key=None):
    if table not in ('observation','sample'):raise ValueError('unknown_record_table')
    if table=='observation':
        venue=next((v for v,i in probe.exchanges.items() if i==record.get('exchange_id')),'local')
        probe.close_evidence.capture(venue,record,probe.reason)
    probe.accounting_attempts[table]+=1
    if probe.finalizing or probe.stop.is_set():
        probe.accounting_rejected[table]+=1
        probe.rejection_reasons['run_stopping']+=1
        return None
    if probe.normal_inputs>=probe.limits['input_events_max']:
        probe.finish_early('incoming_record_limit')
        probe.accounting_rejected[table]+=1
        return None
    probe.input_seq+=1;probe.normal_inputs+=1;probe.accounting_admitted[table]+=1
    if source_key:probe.sources[source_key]+=1
    if table=='sample':
        if probe.seq>=probe.limits['persisted_records_max']:
            probe.finish_early('record_limit');return None
        contract=record['contract_id']
        venue,symbol=next(key for key,value in probe.contracts.items() if value==contract)
        payload=dict(state=deepcopy(record['state']),clock=deepcopy(probe.clock.get(venue,{})),
            interval=deepcopy(probe.intervals.get((venue,symbol),{})),
            turnover=deepcopy(probe.turnover.get((venue,symbol),{})),verified=True,
            usable=record['usable'],reasons=list(record['reasons']))
        item=(contract,record['kind'],probe.run_id,record['sampled_at'],payload,time.monotonic_ns())
        try:probe.queue.put_nowait(item)
        except asyncio.QueueFull:
            probe.finish_early('latest_database_queue_full');return None
        other='bybit' if venue=='binance' else 'binance'
        opposite = (None if hasattr(probe, 'market_venues') else
                    probe.states.get((other,symbol,record['kind'])))
        probe.latest_reasons.record(contract,record['kind'],record['reasons'],record['sampled_at'],
            record['state'],probe.clock.get(venue,{}),opposite.export() if opposite else None,probe.clock.get(other,{}))
        probe.latest_check_counts[contract,record['kind'],'total']+=1
        if record['usable']:probe.latest_check_counts[contract,record['kind'],'usable']+=1
        probe.seq+=1;probe.highwater=max(probe.highwater,probe.queue.qsize())
    if probe.normal_inputs==probe.limits['input_events_max']:probe.finish_early('incoming_record_limit')
    return probe.input_seq


async def writer(probe,connection):
    try:
        while True:
            first=await probe.queue.get()
            if first is None:
                probe.queue.task_done();return
            batch=[first]
            while len(batch)<100 and not probe.queue.empty():
                batch.append(probe.queue.get_nowait())
            started=time.monotonic_ns()
            async with connection.transaction():
                async with connection.cursor() as cursor:
                    from .compact import dumps
                    await cursor.executemany(SQL,[(c,k,r,t,Jsonb(p,dumps=dumps)) for c,k,r,t,p,_ in batch])
            finished=time.monotonic_ns()
            probe.commits.append((finished-started)/1e6)
            probe.waits.extend((started-item[-1])/1e6 for item in batch)
            probe.persisted+=len(batch)
            for _ in batch:probe.queue.task_done()
    except Exception:
        probe.finish_early('latest_database_writer_error')
        raise


def read_last_datasets(connection,now_ms=None):
    """DB fallback is ALWAYS unavailable, even if stored values were usable."""
    import json
    from .live_card import read_live,ASSETS,MARKET_VENUES
    now_ms=time.time_ns()//1000000 if now_ms is None else now_ms
    rows=connection.execute('''SELECT a.code,e.code,s.kind,s.payload,s.run_id
        FROM public.latest_market_state s JOIN public.contracts c ON c.id=s.contract_id
        JOIN public.assets a ON a.id=c.asset_id JOIN public.exchanges e ON e.id=c.exchange_id ORDER BY s.sampled_at''').fetchall()
    grouped={};runs={}
    for asset,venue,kind,payload,run in rows:
        if asset not in ASSETS or venue not in MARKET_VENUES:continue
        leg=grouped.setdefault(asset,{}).setdefault(venue,dict(states={},clock={},interval={},turnover={},verified=False))
        leg['states'][kind]=payload['state']
        leg['clock'] = payload.get('clock', {})
        leg['verified'] = payload.get('verified', False)
        field = 'interval' if kind == 'funding' else 'turnover'
        leg[field] = payload.get(field, {})
        runs[asset]=str(run)
    from .model import State
    result={}
    for asset,legs in grouped.items():
        for venue in ('binance','bybit'):
            leg=legs.setdefault(venue,dict(states={},clock={},interval={},turnover={},verified=False))
            for kind in ('quotes','funding'):leg['states'].setdefault(kind,State().export())
        raw=json.dumps(dict(version=2,run_id=runs[asset],status='stopped',published_ms=now_ms,
            published_monotonic_ns=time.monotonic_ns(),deadline_monotonic_ns=None,assets={asset:legs}),default=str).encode()
        result[asset]=read_live('',asset=asset,now_ms=now_ms,_raw=raw)
        result[asset]['cache_reason']='database_last_values'
    return result
