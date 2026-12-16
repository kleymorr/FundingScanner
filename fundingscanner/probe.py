"""One finite public-data run: latest snapshots by default in CLI; explicit diagnostics retain history."""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from contextlib import suppress, asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
import importlib.util
import io
import json
import os
from pathlib import Path
import random
import resource
import sys
import shutil
import signal
import ssl
import time
import uuid
from urllib.parse import urlsplit

import aiohttp
import certifi
import psycopg
from psycopg.types.json import Jsonb

from .model import SYMBOLS, State, normalize, binance_interval
from .source_policy import SOURCE_POLICY_VERSION, turnover_evidence
from .ws_diagnostics import exception_info, socket_details
from .rest_policy import RETRYABLE_FAILURE, retryable_http, retryable_exception
from .rest_phases import RestPhases, rest_trace
from .ws_transport import ObservedWebSocketResponse, handshake_trace
from .ws_recovery import backoff_seconds, recoverable_ws_error
from .ws_buffers import BufferDiagnostics, BufferPersistenceError

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('project_database', ROOT / 'scripts/database.py')
dbtool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(dbtool)
CFG = dbtool.CFG


def utcnow():
    return datetime.now(timezone.utc)


def ms(value):
    if value is None:
        return None
    return datetime.fromtimestamp(int(value) / 1000, timezone.utc)


def encode(value):
    if isinstance(value, (Decimal, uuid.UUID)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(type(value).__name__)


def dumps(value):
    return json.dumps(value, default=encode, ensure_ascii=False, separators=(',', ':'))


def select(payload, keys):
    return {key: payload[key] for key in keys if key in payload}


def connection_kwargs():
    return dict(host=CFG['host'], port=CFG['port'], dbname=CFG['database'],
                user=CFG['owner_user'], passfile=str(dbtool.PASSFILE), connect_timeout=4,
                options='-c timezone=UTC -c statement_timeout=10000 -c lock_timeout=3000',
                application_name='fundingscanner_bounded_probe')


OBS_COLUMNS = ('run_id', 'seq', 'exchange_id', 'contract_id', 'symbol', 'source', 'transport',
               'received_at', 'request_started_at', 'source_event_at', 'source_transaction_at',
               'source_generated_at', 'connection_id', 'message_type', 'bid', 'ask', 'funding_rate',
               'next_funding_at', 'funding_interval_minutes', 'turnover_usdt', 'http_status',
               'response_code', 'rtt_ms', 'error', 'storage_format', 'source_receive_seq', 'received_monotonic_ns', 'selected_payload')
OBS_SQL = 'INSERT INTO public.market_observations (' + ','.join(OBS_COLUMNS) + ') VALUES (' + ','.join(['%s'] * len(OBS_COLUMNS)) + ')'
SAMPLE_COLUMNS = ('run_id','seq','contract_id','sampled_at','kind','usable','reasons','state',
                  'storage_format','value_observation_seq','source_receive_seq','last_received_at',
                  'source_event_at','source_transaction_at','source_generated_at','received_monotonic_ns')
SAMPLE_SQL = ('INSERT INTO public.probe_samples (' + ','.join(SAMPLE_COLUMNS) + ') VALUES ('
              + ','.join(['%s']*len(SAMPLE_COLUMNS)) + ')')


def control_targets(duration):
    """Minute refreshes, with five seconds reserved before the run deadline."""
    return range(60, duration - 4, 60)


def run_limits(duration, storage):
    if isinstance(duration, bool) or not isinstance(duration, int) or not 1 <= duration <= 1800:
        raise ValueError('duration must be an integer from 1 to 1800 seconds')
    if storage not in ('full', 'compact', 'latest'):
        raise ValueError(storage)
    if duration > 300 and storage not in ('compact','latest'):
        raise ValueError('runs longer than 300 seconds require compact storage')
    targets = control_targets(duration)
    planned_http = 15 + 6 * len(targets) + 2 * sum(t % 240 == 0 for t in targets)
    return dict(source_policy_version=SOURCE_POLICY_VERSION, ws_diagnostics_version=2, rest_resilience_version=1, control_attempts_max=2,
                control_retries_max=min(10,(50 if duration <= 300 else planned_http+10)-planned_http),
                duration_seconds=duration,
                planned_http_attempts=planned_http, http_attempts_max=50 if duration <= 300 else planned_http + 10,
                ws_recovery_version=1, ws_attempts_per_channel=20, ws_openings_max=60,
                ws_backoff_base_seconds=2, ws_backoff_cap_seconds=120, ws_backoff_jitter_seconds=1,
                ws_healthy_reset_seconds=60, ws_unconfirmed_reconnect_seconds=15,
                ws_buffer_diagnostics_version=1, ws_buffer_period_seconds=1,
                accounting_version=2,
                input_events_max=(min(2000000,max(100000,duration*2500)) if duration<=300 else 2000000) if storage in ('compact','latest') else 100000,
                persisted_records_max=2000000 if duration > 300 else 100000,
                shutdown_inputs_max=64,shutdown_records_reserve=128,compact_rows_per_input_max=3,
                selected_bytes_max=(256 if duration > 300 else 100)*1024*1024,
                queue_max=2048, min_free_bytes=2*1024**3)


class Probe:
    def __init__(self, duration=300, storage='full', *, comparison_ready_path=None, publish_card=False, symbols=None, binance_quotes_mode='single'):
        self.limits = run_limits(duration, storage)
        from .scope import SYMBOLS as PILOT_SYMBOLS
        self.symbols=tuple(symbols or (PILOT_SYMBOLS if storage=='latest' else SYMBOLS))
        if not self.symbols or len(set(self.symbols))!=len(self.symbols) or not set(self.symbols).issubset(PILOT_SYMBOLS):
            raise ValueError('unsupported_or_duplicate_scope')
        if symbols is not None and not symbols:raise ValueError('empty_scope')
        if storage!='latest' and not set(self.symbols).issubset(SYMBOLS):
            raise ValueError('expanded scope requires latest storage; diagnostic scope remains BTC/ETH')
        if binance_quotes_mode not in ('single','grouped'):raise ValueError('unsupported_quote_mode')
        if binance_quotes_mode=='grouped' and (storage!='latest' or len(self.symbols)<2):
            raise ValueError('grouped quotes require latest storage and at least two symbols')
        self.binance_quotes_mode=binance_quotes_mode
        self.quote_groups={'a':self.symbols[::2],'b':self.symbols[1::2]} if binance_quotes_mode=='grouped' else {}
        self.ws_connection_scopes={}
        self.limits.update(binance_quotes_mode=binance_quotes_mode,
            binance_quote_groups={name:list(symbols) for name,symbols in self.quote_groups.items()},
            ws_connector_limit=6,ws_connector_limit_per_host=3 if self.quote_groups else 2)
        self.limits['symbols']=list(self.symbols)
        if storage=='latest':
            self.limits.update(accounting_version=3,input_events_max=2000000,planned_http_attempts=19+4*len(control_targets(duration))+2*sum(t%240==0 for t in control_targets(duration)),
                http_attempts_max=40+4*len(control_targets(duration))+2*sum(t%240==0 for t in control_targets(duration)),control_retries_max=10)
        
        self.card_publisher=None
        self.card_publish_error=None
        self.publish_card=publish_card or storage=='latest'
        self.comparison_ready_path = Path(comparison_ready_path).resolve() if comparison_ready_path else None
        if self.comparison_ready_path:
            if duration != 120 or storage != 'compact':
                raise ValueError('comparison requires 120 seconds and compact storage')
            self.comparison_ready_path.relative_to((ROOT/'var/comparisons').resolve())
            if not self.comparison_ready_path.parent.is_dir() or self.comparison_ready_path.exists():
                raise ValueError('comparison snapshot parent must exist and target must be new')
            self.limits['source_comparison_version']=1
        self.storage = storage
        self.cpu_started = time.process_time()
        self.input_seq = 0
        self.normal_inputs=0
        self.shutdown_inputs=0
        self.shutdown_records=0
        self.finalizing=False
        self.writing_shutdown=False
        self.latest_check_counts=Counter()
        from .reason_stats import ReasonStats
        self.latest_reasons=ReasonStats()
        from .close_evidence import CloseEvidence
        self.close_evidence=CloseEvidence(channels=('binance:quotes:a','binance:quotes:b','binance:funding','bybit:all')) if self.quote_groups else CloseEvidence()
        self.accounting_attempts=Counter()
        self.accounting_admitted=Counter()
        self.accounting_rejected=Counter()
        self.source_attempts=Counter()
        self.source_rejected=Counter()
        self.rejection_reasons=Counter()
        self.encoding_failures=0
        self.finalization_error=None
        self.compact = None
        self.loop_lag_max_ms = 0
        self.connection_metrics = {}
        self.handshake_context = {}
        self.ws_channels = {}
        self.fresh_market_confirmations = {}
        self.active_buffer_probes = {}
        self.buffer_metrics = {}
        self.duration = duration
        self.run_id = uuid.uuid4()
        self.directory = ROOT / 'var/probes' / (dbtool.stamp() + '_' + str(self.run_id)[:8])
        self.directory.mkdir(parents=True, mode=0o700)
        self.journal = io.StringIO() if storage=='latest' else (self.directory / 'accepted.jsonl').open('a', buffering=1)
        self.batch_journal = None
        self.stop = asyncio.Event()
        self.reason = None
        self.seq = 0
        self.http_count = 0
        self.rest_retries = 0
        self.control_health = {}
        self.ws_openings = 0
        self.special_quota = 0
        self.known_weight = 0
        self.weight_unknown = 0
        self.byte_count = 0
        self.queue = asyncio.Queue(maxsize=2048)
        self.highwater = 0
        self.commits = []
        self.waits = []
        self.persisted = 0
        self.sources = Counter()
        self.errors = Counter()
        self.states = {(venue, symbol, kind): State() for venue in ('binance', 'bybit')
                       for symbol in self.symbols for kind in ('quotes', 'funding')}
        self.contracts = {}
        self.exchanges = {}
        self.clock = {}
        self.metadata_intervals = {}
        self.binance_info = None
        self.binance_info_checked_ms = 0
        self.binance_history = {}
        self.binance_next = {}
        self.intervals = {}
        self.turnover = {}
        self.first_request = None
        self.deadline = None
        self.semaphores = {venue: asyncio.Semaphore(2) for venue in ('binance', 'bybit')}

    def publish_card_state(self,status='running'):
        if self.card_publisher:
            try:self.card_publisher.publish(self,status)
            except Exception as exc:
                self.card_publish_error=type(exc).__name__[:80]
                self.card_publisher.close()
                self.card_publisher=None
                print('Local card cache unavailable: '+self.card_publish_error,flush=True)
                if self.storage=='latest':self.finish_early('latest_publisher_unavailable')

    def finish_early(self, reason):
        if not self.stop.is_set():
            self.reason = reason
            print('Stopping market requests: ' + reason, flush=True)
        self.stop.set()

    def left(self):
        return max(0.0, self.deadline - time.monotonic()) if self.deadline else self.duration

    def emit(self, record, table='observation', *, source_key=None):
        if self.storage=='latest':
            from .latest_store import admit
            return admit(self,record,table,source_key=source_key)
        if table not in ('observation','sample'):raise ValueError('unknown_record_table')
        self.accounting_attempts[table]+=1
        if table=='observation':
            if source_key is None:
                venue=next((v for v,i in self.exchanges.items() if i==record.get('exchange_id')),'local')
                source_key=venue+':'+record['source']
            self.source_attempts[source_key]+=1
        def reject(reason):
            self.accounting_rejected[table]+=1
            self.rejection_reasons[reason]+=1
            if source_key is not None:self.source_rejected[source_key]+=1
            return None
        closing=self.finalizing or self.stop.is_set()
        source=record.get('source');payload=record.get('selected_payload',{})
        cleanup=(table=='observation' and record.get('transport')=='internal' and
            (source in ('ws_disconnected','ws_cleanup_timeout','ws_error') or
             source=='ws_buffer_sample' and payload.get('phase')=='before_cleanup'))
        shutdown=closing and cleanup
        if closing and not shutdown:return reject('run_stopping')
        if shutdown:
            if self.shutdown_inputs>=self.limits['shutdown_inputs_max']:
                self.finish_early('shutdown_input_limit');return reject('shutdown_input_limit')
        else:
            if self.normal_inputs>=self.limits['input_events_max']:
                self.finish_early('incoming_record_limit');return reject('incoming_record_limit')
            # A compact checkpoint may create two initial value versions + one
            # confirmation. Reserve their capacity before mutating the encoder.
            needed=self.limits['compact_rows_per_input_max'] if self.storage=='compact' else 1
            normal_cap=self.limits['persisted_records_max']-self.limits['shutdown_records_reserve']
            if self.seq+needed>normal_cap:
                self.finish_early('record_limit');return reject('record_limit')
        self.input_seq+=1
        self.accounting_admitted[table]+=1
        if shutdown:self.shutdown_inputs+=1
        else:self.normal_inputs+=1
        if source_key is not None:self.sources[source_key]+=1
        record=dict(record,run_id=self.run_id,seq=self.input_seq)
        previous=self.writing_shutdown;self.writing_shutdown=shutdown
        try:
            if self.storage=='compact':
                if self.compact is None:
                    from .recording import CompactRecorder
                    self.compact=CompactRecorder(self)
                self.compact.consume(dict(table=table,data=record))
            elif self.persist(record,table) is None:
                self.encoding_failures+=1
                return None
        except Exception as error:
            self.encoding_failures+=1
            self.finish_early('compact_encoding_error:'+type(error).__name__)
            raise
        finally:self.writing_shutdown=previous
        if not shutdown and self.normal_inputs==self.limits['input_events_max']:
            self.finish_early('incoming_record_limit')
        return self.input_seq

    def persist(self, record, table='observation'):
        cap=self.limits['persisted_records_max']
        if not self.writing_shutdown:cap-=self.limits['shutdown_records_reserve']
        if self.seq>=cap or self.writing_shutdown and self.shutdown_records>=self.limits['shutdown_records_reserve']:
            self.finish_early('record_limit')
            return None
        self.seq += 1
        record['run_id'] = self.run_id
        record['seq'] = self.seq
        record.setdefault('storage_format', 2 if self.storage == 'compact' else 1)
        wrapper = dict(table=table, data=record)
        line = dumps(wrapper)
        if self.byte_count + len(line.encode()) > self.limits['selected_bytes_max']:
            self.seq -= 1
            self.finish_early('selected_payload_byte_limit')
            return None
        self.journal.write(line + '\n')
        self.byte_count += len(line.encode())
        if self.writing_shutdown:self.shutdown_records+=1
        try:
            self.queue.put_nowait((table, record, time.monotonic_ns()))
            self.highwater = max(self.highwater, self.queue.qsize())
        except asyncio.QueueFull:
            # This record still exists in accepted.jsonl; never silently discard it.
            self.finish_early('database_queue_full_spooled_to_journal')
        return self.seq

    def observation(self, venue, source, payload, *, symbol=None, values=None, **extra):
        supplied_received_at = extra.pop('received_at',None)
        received_monotonic_ns = extra.pop('received_monotonic_ns',None)
        if supplied_received_at is None:
            received_monotonic_ns = received_monotonic_ns or time.monotonic_ns()
        scope=self.ws_connection_scopes.get(str(extra.get('connection_id')))
        if scope and scope['group'] and isinstance(payload,dict):
            payload={**payload,'group':scope['group']}
        record = dict(exchange_id=self.exchanges.get(venue), contract_id=self.contracts.get((venue, symbol)),
                      symbol=symbol, source=source, transport=extra.pop('transport', 'rest'),
                      received_at=supplied_received_at or utcnow(), selected_payload=payload,
                      received_monotonic_ns=received_monotonic_ns)
        record.update(extra)
        values = values or {}
        for field in ('bid', 'ask', 'funding_rate', 'funding_interval_minutes', 'turnover_usdt'):
            record[field] = values.get(field)
        record['next_funding_at'] = ms(values.get('next_funding_ms'))
        if record.get('error'):
            self.errors[str(record['error'])[:200]] += 1
        return self.emit(record,source_key=venue+':'+source)

    async def writer(self, connection):
        if self.storage=='latest':
            from .latest_store import writer
            return await writer(self,connection)
        try:
            while True:
                first = await self.queue.get()
                if first is None:
                    self.queue.task_done()
                    break
                batch = [first]
                while len(batch) < 100:
                    try:
                        batch.append(self.queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                started_ns = time.monotonic_ns()
                obs, samples = [], []
                for table, record, entered in batch:
                    self.waits.append((started_ns-entered)/1e6)
                    if table == 'observation':
                        row = [record.get(key) for key in OBS_COLUMNS]
                        row[-1] = Jsonb(record['selected_payload'], dumps=dumps)
                        obs.append(row)
                    else:
                        row = [record.get(key) for key in SAMPLE_COLUMNS]
                        row[SAMPLE_COLUMNS.index('state')] = Jsonb(record['state'], dumps=dumps)
                        samples.append(row)
                async with connection.transaction():
                    async with connection.cursor() as cursor:
                        if obs:
                            await cursor.executemany(OBS_SQL, obs)
                        if samples:
                            await cursor.executemany(SAMPLE_SQL, samples)
                self.persisted += len(batch)
                committed_ns = time.monotonic_ns()
                self.commits.append((committed_ns-started_ns)/1e6)
                if self.batch_journal is None:
                    self.batch_journal = (self.directory/'write-batches.jsonl').open('a',buffering=1)
                self.batch_journal.write(dumps(dict(
                    first_seq=batch[0][1]['seq'],last_seq=batch[-1][1]['seq'],count=len(batch),
                    enqueue_first_ns=min(item[2] for item in batch),enqueue_last_ns=max(item[2] for item in batch),
                    write_started_ns=started_ns,committed_ns=committed_ns,
                    queue_highwater=self.highwater))+'\n')
                for _ in batch:
                    self.queue.task_done()
        except Exception as error:
            self.finish_early('database_writer_error:' + type(error).__name__)
            (self.directory/'writer-error.txt').write_text(str(error))
            raise

    async def get(self, session, venue, source, path, params=None, weight=0, special=False, *, transient_ok=False):
        if self.stop.is_set():
            return None
        if self.first_request is None:
            self.first_request = time.monotonic()
            self.deadline = self.first_request + self.duration
        async with self.semaphores[venue]:
            if self.stop.is_set() or self.left() <= 0:
                return None
            if self.http_count >= self.limits['http_attempts_max']:
                self.finish_early('http_request_cap')
                return None
            self.http_count += 1
            if venue == 'binance':
                if weight is None:
                    self.weight_unknown += 1
                else:
                    self.known_weight += weight
                if special:
                    self.special_quota += 1
            base = 'https://fapi.binance.com' if venue == 'binance' else 'https://api.bybit.com'
            started_wall = utcnow()
            started = time.monotonic()
            phases=RestPhases()
            try:
                async with asyncio.timeout(min(5.0, self.left())):
                    async with session.get(base+path, params=params, allow_redirects=False,trace_request_ctx=phases) as response:
                        phases.headers(response.status)
                        phases.mark('body_read_started')
                        try:
                            text = await response.text()
                        finally:
                            phases.body_progress(response)
                        phases.mark('body_complete')
                        received = utcnow()
                        received_monotonic_ns = time.monotonic_ns()
                        rtt = (time.monotonic()-started)*1000
                        json_ok = True
                        try:
                            body = json.loads(text)
                        except ValueError:
                            json_ok = False
                            body = {'unparsed_response_excerpt': text[:400]}
                        code = body.get('retCode', body.get('code')) if isinstance(body, dict) else None
                        safe_headers = {key: value for key, value in response.headers.items()
                                        if key.lower().startswith(('x-mbx-used-weight', 'x-bapi-limit'))
                                        or key.lower() in ('retry-after', 'date')}
                        failure = response.status != 200 or code not in (None, 0) or not json_ok
                        selected = {'path': path, 'params': params or {}, 'headers': safe_headers,
                                    'body_size_bytes': len(text.encode()),
                                    'response_time_ms': body.get('time') if isinstance(body, dict) else None,
                                    'rest_phases':phases.snapshot()}
                        if failure:
                            selected['error_response'] = body if isinstance(body, dict) else str(body)[:400]
                        self.observation(venue, source+':receipt', selected,
                                         request_started_at=started_wall, received_at=received,received_monotonic_ns=received_monotonic_ns,
                                         http_status=response.status, response_code=code, rtt_ms=rtt,
                                         error='http_or_api_error' if failure else None)
                        if failure:
                            if transient_ok and retryable_http(response.status, code):
                                return RETRYABLE_FAILURE
                            self.finish_early(f'{venue}:HTTP_{response.status}:code_{code}'+(':invalid_json' if not json_ok else ''))
                            return None
                        return body, received, started_wall, rtt
            except (aiohttp.ClientError, TimeoutError, OSError) as error:
                self.observation(venue, source+':error', {'path': path, 'params': params or {},
                    'exception':exception_info(error),'rest_phases':phases.snapshot(),
                    'transient_control_failure':transient_ok and retryable_exception(error)},
                                 request_started_at=started_wall, rtt_ms=(time.monotonic()-started)*1000,
                                 error=type(error).__name__ + ':' + exception_info(error)['message'][:250])
                if transient_ok and retryable_exception(error):
                    return RETRYABLE_FAILURE
                self.finish_early(f'{venue}:{source}:{type(error).__name__}')
                return None

    async def retry_pause(self, delay):
        if self.stop.is_set() or self.left() <= delay + 5:
            return False
        try:
            await asyncio.wait_for(self.stop.wait(), delay)
        except TimeoutError:
            return not self.stop.is_set() and self.left() > 0
        return False

    async def control_get(self, session, venue, source, path, params=None, weight=0, special=False):
        """One scheduled refresh, at most one retry; never touch market/metadata timestamps here."""
        key = venue+':'+source+':'+dumps(params or {})
        previous = self.control_health.get(key, {})
        attempts = 0
        exhausted = 'no_result'
        for attempt in range(self.limits['control_attempts_max']):
            if self.stop.is_set() or self.left() <= 0:
                exhausted = 'stopping_or_deadline'
                break
            if attempt:
                if self.rest_retries >= self.limits['control_retries_max']:
                    exhausted = 'retry_budget_exhausted'
                    break
                if not await self.retry_pause(1+random.random()):
                    exhausted = 'retry_not_started'
                    break
                # Recheck after awaiting: another venue may have taken the last retry slot.
                if self.rest_retries >= self.limits['control_retries_max']:
                    exhausted = 'retry_budget_exhausted'
                    break
                self.rest_retries += 1
                self.observation(venue,'control_retry',dict(source=source,path=path,params=params or {},attempt=attempt+1,
                    retry_number=self.rest_retries),transport='internal')
            attempts += 1
            result = await self.get(session,venue,source,path,params,weight,special,transient_ok=True)
            if result is not RETRYABLE_FAILURE:
                if result is not None:
                    checked_ms = int(result[1].timestamp()*1000)
                    self.control_health[key] = dict(status='received',last_success_ms=checked_ms,
                        last_attempt_ms=checked_ms,consecutive_failed_refreshes=0)
                    if attempts > 1 or previous.get('status') == 'unavailable':
                        self.observation(venue,'control_recovered',dict(source=source,path=path,params=params or {},
                            attempts=attempts,received_ms=checked_ms),transport='internal')
                    return result
                exhausted = 'terminal_or_no_result'
                break
            exhausted = 'attempts_exhausted'
        self.control_health[key] = dict(status='unavailable',last_success_ms=previous.get('last_success_ms'),
            last_attempt_ms=int(utcnow().timestamp()*1000),
            consecutive_failed_refreshes=previous.get('consecutive_failed_refreshes',0)+1)
        self.observation(venue,'control_refresh_failed',dict(source=source,path=path,params=params or {},
            attempts=attempts,reason=exhausted,**self.control_health[key]),transport='internal')
        return None

    async def register(self, connection, venue, payload, received):
        symbol = payload['symbol']
        if symbol not in self.symbols:
            return
        base = symbol[:-4]
        if venue == 'binance':
            valid = (payload.get('baseAsset') == base and payload.get('quoteAsset') == 'USDT'
                     and payload.get('marginAsset') == 'USDT' and payload.get('contractType') == 'PERPETUAL'
                     and payload.get('status') == 'TRADING')
        else:
            valid = (payload.get('baseCoin') == base and payload.get('quoteCoin') == 'USDT'
                     and payload.get('settleCoin') == 'USDT' and payload.get('contractType') == 'LinearPerpetual'
                     and payload.get('status') == 'Trading' and payload.get('isPreListing') is False)
        if not valid:
            self.observation(venue, 'instrument_rejected', payload, symbol=symbol, error='instrument_identity_not_confirmed')
            self.finish_early(venue + ':instrument_identity_not_confirmed')
            return
        async with connection.transaction():
            cursor = await connection.execute(
                'INSERT INTO public.contracts(exchange_id,asset_id,exchange_symbol,base_units_per_contract,verified_at) '
                'SELECT %s,id,%s,1,%s FROM public.assets WHERE code=%s '
                'ON CONFLICT(exchange_id,exchange_symbol) DO UPDATE SET verified_at=EXCLUDED.verified_at '
                'RETURNING id', (self.exchanges[venue], symbol, received, base))
            row = await cursor.fetchone()
        self.contracts[venue, symbol] = row[0]
        self.observation(venue, 'instrument', payload, symbol=symbol, received_at=received)
        if venue == 'bybit':
            interval = payload.get('fundingInterval')
            if isinstance(interval, int) and interval > 0:
                self.metadata_intervals[venue, symbol] = interval

    def clock_result(self, venue, result):
        if not result:
            return
        body, received, sent, rtt = result
        server_ms = body.get('serverTime') if venue == 'binance' else body.get('time')
        if server_ms is None:
            self.finish_early(venue + ':server_time_missing')
            return
        offset = float(server_ms) - (sent.timestamp()+received.timestamp())*500
        self.clock[venue] = dict(offset_ms=offset, uncertainty_ms=rtt/2+1, rtt_ms=rtt)
        self.observation(venue, 'clock_calibration', self.clock[venue] | {'server_time_ms': server_ms},
                         received_at=received, request_started_at=sent, rtt_ms=rtt)

    def set_interval(self, symbol):
        if self.binance_info is None:
            return
        interval, origin = binance_interval(self.binance_info.get(symbol), self.binance_history.get(symbol, []),
                                             self.binance_next.get(symbol))
        self.intervals['binance', symbol] = dict(minutes=interval, origin=origin, checked_ms=self.binance_info_checked_ms)

    def rest_values(self, venue, source, result, symbol=None):
        if not result:
            return
        body, received, sent, rtt = result
        rows = body.get('result', {}).get('list', []) if venue == 'bybit' else body
        if isinstance(rows, dict):
            rows = [rows]
        if not isinstance(rows, list):
            self.finish_early(venue+':unexpected_payload_shape')
            return
        allowed = {
            'binance_book': ('symbol','bidPrice','askPrice','time'),
            'binance_premium': ('symbol','lastFundingRate','nextFundingTime','time'),
            'binance_turnover': ('symbol','quoteVolume','openTime','closeTime'),
            'bybit_ticker': ('symbol','bid1Price','ask1Price','fundingRate','nextFundingTime','turnover24h','fundingIntervalHour'),
        }[source]
        for item in rows:
            symbol = item.get('symbol')
            if symbol not in self.symbols:
                continue
            chosen = select(item, allowed)
            values = normalize(source, chosen)
            self.observation(venue, source, chosen, symbol=symbol, values=values,
                             received_at=received, request_started_at=sent, rtt_ms=rtt,
                             source_transaction_at=ms(chosen.get('time')) if source == 'binance_book' else None)
            if 'turnover_usdt' in values:
                self.turnover[venue, symbol] = turnover_evidence(venue,values['turnover_usdt'],int(received.timestamp()*1000),
                    policy_version=self.limits['source_policy_version'],verified_usdt=(venue,symbol) in self.contracts)
            if source == 'binance_premium':
                self.binance_next[symbol] = values.get('next_funding_ms')
                self.set_interval(symbol)

    async def bootstrap(self, session, connection):
        if self.storage=='latest':
            from .pilot_bootstrap import bootstrap
            return await bootstrap(self,session,connection)
        initial_binance, initial_bybit = await asyncio.gather(
            self.get(session,'binance','exchange_info','/fapi/v1/exchangeInfo',weight=1),
            self.get(session,'bybit','instruments','/v5/market/instruments-info',{'category':'linear','symbol':'BTCUSDT'}))
        async def binance():
            result = initial_binance
            if result:
                body, received, *_ = result
                self.observation('binance','rate_limits', {'rateLimits':body.get('rateLimits')}, received_at=received)
                for item in body.get('symbols', []):
                    if item.get('symbol') in self.symbols:
                        await self.register(connection, 'binance', select(item, ('symbol','baseAsset','quoteAsset','marginAsset','contractType','status','quantityPrecision')), received)
            self.clock_result('binance', await self.get(session,'binance','server_time','/fapi/v1/time',weight=1))
            await self.funding_info(session)
            for symbol in self.symbols:
                for source,path,weight in [('binance_book','/fapi/v1/ticker/bookTicker',2),
                                           ('binance_premium','/fapi/v1/premiumIndex',1),
                                           ('binance_turnover','/fapi/v1/ticker/24hr',1)]:
                    self.rest_values('binance',source,await self.get(session,'binance',source,path,{'symbol':symbol},weight))
                result = await self.get(session,'binance','funding_history','/fapi/v1/fundingRate', {'symbol':symbol,'limit':3},None,True)
                if result:
                    rows = [select(row,('symbol','fundingTime','fundingRate','rateType')) for row in result[0] if row.get('symbol')==symbol]
                    self.binance_history[symbol] = rows
                    self.observation('binance','funding_history',{'events':rows},symbol=symbol,received_at=result[1])
                    self.set_interval(symbol)
        async def bybit():
            for symbol in self.symbols:
                result = initial_bybit if symbol=='BTCUSDT' else await self.get(session,'bybit','instruments','/v5/market/instruments-info', {'category':'linear','symbol':symbol})
                if result:
                    for item in result[0].get('result',{}).get('list',[]):
                        if item.get('symbol') == symbol:
                            await self.register(connection, 'bybit', select(item,('symbol','baseCoin','quoteCoin','settleCoin','contractType','status','isPreListing','fundingInterval')),result[1])
            self.clock_result('bybit',await self.get(session,'bybit','server_time','/v5/market/time'))
            self.rest_values('bybit','bybit_ticker',await self.get(session,'bybit','bybit_ticker','/v5/market/tickers',{'category':'linear'}))
        # Role/catalog writes use this single admin connection sequentially across venues.
        await binance()
        await bybit()
        if len(self.contracts) != 4:
            self.finish_early('not_all_four_contracts_verified' if self.reason is None else self.reason)

    async def funding_info(self,session, *, control=False):
        fetch = self.control_get if control else self.get
        result=await fetch(session,'binance','funding_info','/fapi/v1/fundingInfo',special=True)
        if result:
            body=result[0]
            if not isinstance(body,list):
                self.finish_early('binance:funding_info_not_array')
                return
            self.binance_info={row['symbol']:select(row,('symbol','fundingIntervalHours')) for row in body if row.get('symbol') in self.symbols}
            self.binance_info_checked_ms=int(result[1].timestamp()*1000)
            self.observation('binance','funding_info',{'selected_symbols':self.binance_info,'complete_response_count':len(body)},received_at=result[1])
            for symbol in self.symbols:
                self.set_interval(symbol)

    async def controls(self,session):
        async def binance_controls(target):
            await self.funding_info(session, control=True)
            if self.storage=='latest':
                from .pilot_bootstrap import batch_values
                await batch_values(self,session,'binance_premium','/fapi/v1/premiumIndex',10,control=True)
                await batch_values(self,session,'binance_turnover','/fapi/v1/ticker/24hr',40,control=True)
            else:
                for symbol in self.symbols:
                    self.rest_values('binance','binance_premium',await self.control_get(session,'binance','binance_premium','/fapi/v1/premiumIndex',{'symbol':symbol},1))
                    self.rest_values('binance','binance_turnover',await self.control_get(session,'binance','binance_turnover','/fapi/v1/ticker/24hr',{'symbol':symbol},1))
            if target % 240 == 0:
                self.clock_result('binance',await self.control_get(session,'binance','server_time','/fapi/v1/time',weight=1))
        async def bybit_controls(target):
            self.rest_values('bybit','bybit_ticker',await self.control_get(session,'bybit','bybit_ticker','/v5/market/tickers',{'category':'linear'}))
            if target % 240 == 0:
                self.clock_result('bybit',await self.control_get(session,'bybit','server_time','/v5/market/time'))
        for target in control_targets(self.duration):
            await asyncio.sleep(max(0,self.first_request+target-time.monotonic()))
            if self.stop.is_set() or self.left()<5:
                return
            # Skip whole missed minutes. There is no task backlog or unbounded request fanout.
            if time.monotonic() - (self.first_request + target) >= 60:
                continue
            await asyncio.gather(binance_controls(target),bybit_controls(target))

    def ws_health(self, venue, kind, connection_id):
        """Last confirmation ages, not a claim that reconnect restored market data."""
        now_ms = int(utcnow().timestamp()*1000)
        clock = self.clock.get(venue, {})
        offset = clock.get('offset_ms')
        metrics = self.connection_metrics.get(str(connection_id), {})
        last_text = metrics.get('last_received_ns')
        states = {}
        for symbol in self.ws_connection_scopes.get(str(connection_id),{}).get('symbols',self.symbols):
            for channel in ('quotes', 'funding') if venue == 'bybit' else (kind,):
                state = self.states[venue,symbol,channel]
                states[symbol+':'+channel] = dict(
                    last_confirmed_receipt_at=ms(state.received_ms),
                    receipt_age_ms=now_ms-state.received_ms if state.received_ms is not None else None,
                    estimated_source_age_ms=now_ms+offset-state.source_ms if offset is not None and state.source_ms is not None else None,
                    quality_reasons=state.quality(channel,now_ms,offset,clock.get('uncertainty_ms')),
                    active=state.active,initialized=state.initialized)
        return dict(last_processed_text_gap_ms=(time.monotonic_ns()-last_text)/1e6 if last_text is not None else None,
                    clock=clock.copy(),market_states=states)

    @asynccontextmanager
    async def bounded_ws_context(self, ws, venue, kind, connection_id):
        # A peer can keep sending frames while ignoring CLOSE. Bound the whole
        # cleanup, not just each individual read inside aiohttp.close().
        await ws.__aenter__()
        try:
            yield ws
        finally:
            try:
                async with asyncio.timeout(1):
                    await ws.__aexit__(None,None,None)
            except TimeoutError:
                self.observation(venue,'ws_cleanup_timeout',{'kind':kind,'limit_seconds':1},
                    transport='internal',connection_id=connection_id)

    async def ws_recovery_pause(self, delay):
        if self.stop.is_set() or self.left() <= delay:
            return False
        try:
            await asyncio.wait_for(self.stop.wait(),delay)
        except TimeoutError:
            return not self.stop.is_set() and self.left()>0
        return False

    def record_fresh_market(self, venue, symbol, kind, received_ms, received_ns):
        state=self.states[venue,symbol,kind]
        clock=self.clock.get(venue,{})
        if not state.quality(kind,received_ms,clock.get('offset_ms'),clock.get('uncertainty_ms')):
            self.fresh_market_confirmations[venue,symbol,kind]=received_ns

    def ws_confirmation_ages(self, venue, kind, connected_ns, now_ns, symbols=None):
        result={}
        for symbol in self.symbols if symbols is None else symbols:
            for channel in ('quotes','funding') if venue=='bybit' else (kind,):
                last=self.fresh_market_confirmations.get((venue,symbol,channel),connected_ns)
                result[symbol+':'+channel]=(now_ns-max(last,connected_ns))/1e9
        return result

    def channel_unavailable(self, venue, kind, channel, reason):
        channel.update(status='unavailable',unavailable_reason=reason,unavailable_at=utcnow().isoformat())
        self.observation(venue,'ws_channel_unavailable',dict(kind=kind,group=channel.get('group'),reason=reason,attempts=channel['attempts'],
            failures=channel['failures']),transport='internal')

    def start_ws_buffer(self,venue,kind,ws,connection_id):
        key=str(connection_id)
        self.active_buffer_probes[key]=(venue,kind,ws,BufferDiagnostics())
        self.record_ws_buffer(key,'connected')

    def record_ws_buffer(self,key,phase):
        venue,kind,ws,diagnostic=self.active_buffer_probes[key]
        payload=diagnostic.sample(ws,phase)
        self.buffer_metrics[key]=dict(venue=venue,kind=kind,**({'group':self.ws_connection_scopes[key]['group']} if key in self.ws_connection_scopes and self.ws_connection_scopes[key]['group'] else {}),**diagnostic.summary())
        # Persistence errors retain the normal stop/failure semantics.
        try:
            self.observation(venue,'ws_buffer_sample',dict(kind=kind,**payload),transport='internal',
                             connection_id=key,received_monotonic_ns=payload['snapshot']['observed_monotonic_ns'])
        except Exception as error:
            raise BufferPersistenceError('buffer_diagnostic_persistence_failed') from error

    def finish_ws_buffer(self,connection_id):
        key=str(connection_id)
        if key not in self.active_buffer_probes:return
        try:
            self.record_ws_buffer(key,'before_cleanup')
        finally:
            self.active_buffer_probes.pop(key,None)

    async def websocket(self,session,venue,kind,url,*,group=None):
        last_disconnect_ns = None
        if group is not None and (venue!='binance' or kind!='quotes' or group not in self.quote_groups):
            raise ValueError('unsupported_ws_group')
        symbols=self.quote_groups[group] if group else self.symbols
        channel_key=venue+':'+kind+(':'+group if group else '')
        attempt_cap=max(1,self.limits['ws_attempts_per_channel']//2) if group else self.limits['ws_attempts_per_channel']
        channel=self.ws_channels.setdefault(channel_key,dict(status='not_started',attempts=0,failures=0,consecutive_failures=0))
        if group:channel.update(group=group,symbols=list(symbols),attempt_limit=attempt_cap)
        while channel['attempts'] < attempt_cap:
            if self.stop.is_set() or self.left()<=0:
                return
            if self.ws_openings>=self.limits['ws_openings_max']:
                self.channel_unavailable(venue,kind,channel,'global_opening_budget_exhausted')
                return
            attempt=channel['attempts']
            channel.update(status='connecting',attempts=attempt+1,last_attempt_at=utcnow().isoformat())
            self.ws_openings+=1
            connection_id=uuid.uuid4()
            self.ws_connection_scopes[str(connection_id)]=dict(group=group,symbols=symbols)
            ws = None  # A failed handshake must not inherit the previous socket.
            closure = {}
            cancelled = False
            phase = 'handshake'
            connected_ns = None
            healthy_since_ns = None
            this_connection_ready = False
            address = urlsplit(url)
            handshake_key = (address.hostname,address.path,address.query)
            self.handshake_context[handshake_key] = dict(venue=venue,kind=kind,attempt=attempt+1,connection_id=connection_id)
            try:
                async with asyncio.timeout(min(5,self.left())):
                    ws=await session.ws_connect(url,autoping=False,timeout=aiohttp.ClientWSTimeout(ws_close=1),max_msg_size=2**20)
                connected_ns = time.monotonic_ns()
                phase = 'subscribe'
                channel.update(status='awaiting_fresh_data',last_connected_at=utcnow().isoformat())
                self.observation(venue,'ws_connected',{'url':url,'kind':kind,'attempt':attempt+1,
                    'since_previous_disconnect_ms': (connected_ns-last_disconnect_ns)/1e6 if last_disconnect_ns is not None else None},transport='internal',connection_id=connection_id)
                async with self.bounded_ws_context(ws,venue,kind,connection_id):
                    try:
                        self.start_ws_buffer(venue,kind,ws,connection_id)
                        ping_task=None
                        if venue=='bybit':
                            await ws.send_json({'op':'subscribe','args':['tickers.'+symbol for symbol in symbols]})
                            async def ping():
                                while not self.stop.is_set():
                                    await asyncio.sleep(20)
                                    if self.left()>0 and not ws.closed:
                                        await ws.send_json({'op':'ping'})
                                        self.observation(venue,'ws_ping_sent',{'kind':kind},transport='internal',connection_id=connection_id)
                            ping_task=asyncio.create_task(ping())
                        try:
                            while not self.stop.is_set() and self.left()>0:
                                phase = 'receive'
                                now_ns=time.monotonic_ns()
                                ages=self.ws_confirmation_ages(venue,kind,connected_ns,now_ns,symbols)
                                if any(age>6 for age in ages.values()):
                                    healthy_since_ns=None
                                    channel['status']='awaiting_fresh_data'
                                if any(age>=self.limits['ws_unconfirmed_reconnect_seconds'] for age in ages.values()):
                                    self.observation(venue,'ws_freshness_watchdog',dict(kind=kind,ages_seconds=ages),transport='internal',connection_id=connection_id)
                                    raise ConnectionError('market_confirmation_watchdog')
                                if ping_task is not None and ping_task.done():
                                    phase='send_ping'
                                    if ping_task.cancelled():
                                        raise RuntimeError('ping_task_cancelled_unexpectedly')
                                    raise ping_task.exception() or RuntimeError('ping_task_ended_unexpectedly')
                                try:
                                    message=await ws.receive(timeout=min(5,self.left()))
                                except TimeoutError:
                                    # A quiet or wrong-routed channel is not evidence of unchanged state.
                                    self.observation(venue,'ws_receive_timeout',{'kind':kind, **self.ws_health(venue,kind,connection_id)},transport='internal',connection_id=connection_id)
                                    continue
                                received_monotonic_ns=time.monotonic_ns()
                                received_wall=utcnow()
                                if message.type==aiohttp.WSMsgType.TEXT:
                                    phase = 'process_text'
                                    self.message(venue,kind,json.loads(message.data),connection_id,
                                                 received_monotonic_ns=received_monotonic_ns,received_at=received_wall)
                                    ages=self.ws_confirmation_ages(venue,kind,connected_ns,time.monotonic_ns(),symbols)
                                    # Missing streams have no confirmation; TCP/PING/PONG are never data readiness.
                                    ready=all((venue,symbol,channel_kind) in self.fresh_market_confirmations and
                                        self.fresh_market_confirmations[venue,symbol,channel_kind]>=connected_ns
                                        for symbol in symbols for channel_kind in (('quotes','funding') if venue=='bybit' else (kind,))) and all(age<=6 for age in ages.values())
                                    if ready:
                                        healthy_since_ns=healthy_since_ns or time.monotonic_ns()
                                        channel['status']='receiving'
                                        # Reset the retry penalty while healthy, before a later
                                        # stale-data watchdog can invalidate this healthy period.
                                        if channel['consecutive_failures'] and (time.monotonic_ns()-healthy_since_ns)/1e9>=self.limits['ws_healthy_reset_seconds']:
                                            channel['consecutive_failures']=0
                                        if not this_connection_ready:
                                            self.observation(venue,'ws_channel_data_ready',dict(kind=kind,attempt=attempt+1,
                                                after_failures=channel['failures'],ready_delay_ms=(time.monotonic_ns()-connected_ns)/1e6),transport='internal',connection_id=connection_id)
                                            this_connection_ready=True
                                    else:
                                        healthy_since_ns=None
                                        channel['status']='awaiting_fresh_data'
                                elif message.type==aiohttp.WSMsgType.PING:
                                    self.observation(venue,'ws_ping_received',{'kind':kind},transport='internal',
                                        connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                    phase = 'send_pong'
                                    await ws.pong(message.data)
                                    self.observation(venue,'ws_pong_sent',{'kind':kind},transport='internal',connection_id=connection_id)
                                elif message.type==aiohttp.WSMsgType.PONG:
                                    self.observation(venue,'ws_pong_received',{'kind':kind},transport='internal',
                                        connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                elif message.type in (aiohttp.WSMsgType.CLOSED,aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.ERROR):
                                    phase = 'close_event'
                                    closure = socket_details(ws, message)
                                    self.observation(venue,'ws_close_event',{'kind':kind,'attempt':attempt+1,
                                        **closure, **self.ws_health(venue,kind,connection_id)}, transport='internal',
                                        connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                    raise ConnectionError('WebSocket '+closure['message_type'])
                        finally:
                            # Capture before __aexit__ sends a local close or changes socket state.
                            if not closure:
                                closure = socket_details(ws)
                            if ping_task:
                                ping_task.cancel()
                                await asyncio.gather(ping_task,return_exceptions=True)
                    finally:
                        self.finish_ws_buffer(connection_id)
                return
            except asyncio.CancelledError:
                cancelled = True
                raise
            except Exception as error:
                recoverable=not isinstance(error,BufferPersistenceError) and recoverable_ws_error(error,phase,closure)
                channel['failures']+=1
                channel['consecutive_failures']+=1
                channel['last_failure_at']=utcnow().isoformat()
                self.observation(venue,'ws_error',{'kind':kind,'attempt':attempt+1,'phase':phase,'recoverable':recoverable,
                    'exception':exception_info(error),**(closure or socket_details(ws))},transport='internal',connection_id=connection_id,
                                 error=type(error).__name__+':'+exception_info(error)['message'][:250])
                if not recoverable:
                    channel['status']='fatal'
                    self.finish_early(venue+':'+kind+':ws_fatal:'+type(error).__name__)
            finally:
                self.handshake_context.pop(handshake_key,None)
                if cancelled or self.stop.is_set() or self.left()<=0:
                    if channel['status']!='fatal':channel['status']='stopped'
                last_disconnect_ns = time.monotonic_ns()
                self.observation(venue,'ws_disconnected',{'kind':kind,'attempt':attempt+1,'phase':phase,
                    **(closure or socket_details(ws)), **self.ws_health(venue,kind,connection_id),
                    'connected_duration_ms':(last_disconnect_ns-connected_ns)/1e6 if connected_ns is not None else None,
                    'local_task_cancelled':cancelled,'stop_requested':self.stop.is_set(),'deadline_reached':self.left()<=0,
                    'reason':'run_stopping' if cancelled or self.left()<=0 or self.stop.is_set() else 'connection_failed'},
                    transport='internal',connection_id=connection_id)
                for symbol in symbols:
                    for state_kind in ('quotes','funding') if venue=='bybit' else (kind,):
                        self.states[venue,symbol,state_kind].disconnect()
            if cancelled or self.stop.is_set() or self.left()<=0:
                if channel['status']!='fatal':channel['status']='stopped'
                return
            if channel['attempts']>=attempt_cap:
                break
            delay=backoff_seconds(channel['consecutive_failures'],self.limits['ws_backoff_base_seconds'],
                self.limits['ws_backoff_cap_seconds'],random.random()*self.limits['ws_backoff_jitter_seconds'])
            channel.update(status='backoff',retry_delay_seconds=delay)
            self.observation(venue,'ws_channel_retry_scheduled',dict(kind=kind,group=group,next_attempt=channel['attempts']+1,
                delay_seconds=delay),transport='internal')
            try:
                retry=await self.ws_recovery_pause(delay)
            except asyncio.CancelledError:
                channel['status']='stopped'
                raise
            if not retry:
                if self.stop.is_set() or self.left()<=0:channel['status']='stopped'
                else:self.channel_unavailable(venue,kind,channel,'deadline_before_next_retry')
                return
        self.channel_unavailable(venue,kind,channel,'channel_opening_budget_exhausted')

    def message(self,venue,kind,body,connection_id,received_monotonic_ns=None,received_at=None):
        received_monotonic_ns = received_monotonic_ns or time.monotonic_ns()
        metrics = self.connection_metrics.setdefault(str(connection_id),dict(messages=0,last_received_ns=None,max_receipt_gap_ms=0))
        metrics['messages'] += 1
        if metrics['last_received_ns'] is not None:
            metrics['max_receipt_gap_ms'] = max(metrics['max_receipt_gap_ms'],(received_monotonic_ns-metrics['last_received_ns'])/1e6)
        metrics['last_received_ns'] = received_monotonic_ns
        received=received_at or utcnow()
        received_ms=int(received.timestamp()*1000)
        if venue=='binance':
            payload=body.get('data',body)
            symbol=payload.get('s')
            if symbol not in self.ws_connection_scopes.get(str(connection_id),{}).get('symbols',self.symbols):
                if self.ws_connection_scopes.get(str(connection_id),{}).get('group'):
                    self.errors['ws_out_of_scope_symbol']+=1
                return
            source='binance_quotes' if kind=='quotes' else 'binance_funding'
            chosen=select(payload,('e','s','E','T','u','b','a','st') if kind=='quotes' else ('e','s','E','T','r','st'))
            if payload.get('st',1)!=1:
                self.observation(venue,source,chosen,symbol=symbol,transport='ws',error='non_UM_payload',connection_id=connection_id)
                return
            values=normalize(source,chosen)
            state=self.states[venue,symbol,kind]
            required=('bid','ask') if kind=='quotes' else ('funding_rate','next_funding_ms')
            if not state.initialized and any(values.get(field) is None for field in required):
                self.observation(venue,'ws_initial_message_rejected',dict(kind=kind,required_fields=list(required),selected=chosen),
                    symbol=symbol,transport='ws',received_at=received,received_monotonic_ns=received_monotonic_ns,
                    connection_id=connection_id,error='initial_message_missing_required_fields')
                return
            seq=self.observation(venue,source,chosen,symbol=symbol,values=values,transport='ws',received_at=received,received_monotonic_ns=received_monotonic_ns,
                                 source_event_at=ms(chosen.get('E')),source_transaction_at=ms(chosen.get('T')) if kind=='quotes' else None,
                                 connection_id=connection_id,message_type='event')
            if seq is None:
                return
            accepted,reason=self.states[venue,symbol,kind].update(values,chosen.get('E'),received_ms,seq,'event')
            if reason:
                self.errors[reason]+=1
            if accepted:
                self.record_fresh_market(venue,symbol,kind,received_ms,received_monotonic_ns)
            if kind=='funding' and accepted:
                self.binance_next[symbol]=values.get('next_funding_ms')
                self.set_interval(symbol)
        else:
            if 'topic' not in body:
                self.observation(venue,'ws_control',select(body,('op','success','ret_msg','req_id','conn_id')),transport='internal',connection_id=connection_id,
                                 received_at=received,received_monotonic_ns=received_monotonic_ns)
                if body.get('success') is False:
                    self.finish_early('bybit:subscription_rejected')
                return
            data=body.get('data')
            if isinstance(data,list) and len(data)==1:
                data=data[0]
            if not isinstance(data,dict):
                self.finish_early('bybit:unexpected_ticker_data_shape')
                return
            symbol=data.get('symbol') or str(body['topic']).removeprefix('tickers.')
            if symbol not in self.symbols:
                return
            chosen=select(data,('symbol','bid1Price','ask1Price','fundingRate','nextFundingTime','fundingIntervalHour','turnover24h'))
            values=normalize('bybit_ticker',chosen)
            typ=body.get('type')
            if typ not in ('snapshot','delta'):
                self.finish_early('bybit:unknown_message_type')
                return
            raw={'data':chosen,'ts':body.get('ts'),'cs':body.get('cs'),'topic':body.get('topic'),'type':typ}
            seq=self.observation(venue,'bybit_ticker_ws',raw,symbol=symbol,values=values,transport='ws',received_at=received,received_monotonic_ns=received_monotonic_ns,
                                 source_generated_at=ms(body.get('ts')),connection_id=connection_id,message_type=typ)
            if seq is None:
                return
            accepted=False
            for state_kind in ('quotes','funding'):
                accepted,reason=self.states[venue,symbol,state_kind].update(values,body.get('ts'),received_ms,seq,typ)
                if reason:
                    self.errors[reason]+=1
                if accepted:
                    self.record_fresh_market(venue,symbol,state_kind,received_ms,received_monotonic_ns)
            if accepted:
                state=self.states[venue,symbol,'funding']
                interval=state.values.get('funding_interval_minutes')
                metadata=self.metadata_intervals.get((venue,symbol))
                self.intervals[venue,symbol]=dict(minutes=interval,origin='ticker_and_metadata' if interval==metadata else 'conflict_or_missing',checked_ms=received_ms)
                if 'turnover_usdt' in values:
                    self.turnover[venue,symbol]=turnover_evidence(venue,values['turnover_usdt'],received_ms,
                        policy_version=self.limits['source_policy_version'],verified_usdt=(venue,symbol) in self.contracts)

    async def samples(self,kind,period):
        target=time.monotonic()+period
        while not self.stop.is_set() and self.left()>0:
            await asyncio.sleep(max(0,target-time.monotonic()))
            if self.stop.is_set() or self.left()<=0:
                return
            now=utcnow()
            now_ms=int(now.timestamp()*1000)
            for (venue,symbol),contract in self.contracts.items():
                state=self.states[venue,symbol,kind]
                clock=self.clock.get(venue,{})
                reasons=state.quality(kind,now_ms,clock.get('offset_ms'),clock.get('uncertainty_ms'))
                extra={}
                if kind=='funding':
                    interval=self.intervals.get((venue,symbol),{})
                    if not interval.get('minutes') or interval.get('origin') in ('unconfirmed','conflict_or_missing'):
                        reasons.append('funding_interval_unconfirmed')
                    if now_ms-interval.get('checked_ms',0)>90000:
                        reasons.append('interval_confirmation_older_than_90s')
                    extra['interval']=interval
                else:
                    other='bybit' if venue=='binance' else 'binance'
                    opposite=self.states[other,symbol,'quotes']
                    own_source=state.source_ms
                    other_source=opposite.source_ms
                    if own_source is None or other_source is None:
                        reasons.append('other_quote_unavailable')
                    elif abs((own_source-self.clock.get(venue,{}).get('offset_ms',0))-
                             (other_source-self.clock.get(other,{}).get('offset_ms',0)))>3000:
                        reasons.append('cross_exchange_quote_time_gap_exceeds_3s')
                    extra['turnover']=self.turnover.get((venue,symbol),{})
                self.emit(dict(contract_id=contract,sampled_at=now,kind=kind,usable=not reasons,
                               reasons=reasons,state=state.export()|extra),'sample')
            if self.card_publisher:self.card_publisher.capture(self,kind)
            # No backlog of catch-up samples after a slow DB or scheduling stall.
            target=max(target+period,time.monotonic()+0.01)

    async def diagnostics(self, period=1, window_ticks=5):
        target = time.monotonic()+period
        window_max = 0
        ticks = 0
        while not self.stop.is_set() and self.left()>0:
            await asyncio.sleep(max(0,target-time.monotonic()))
            measured = time.monotonic()
            if self.stop.is_set() or self.left()<=0:return
            self.publish_card_state()
            for key in list(self.active_buffer_probes):
                self.record_ws_buffer(key,'periodic')
            lag = max(0,(measured-target)*1000)
            window_max = max(window_max,lag)
            self.loop_lag_max_ms = max(self.loop_lag_max_ms,lag)
            ticks += 1
            if ticks >= window_ticks:
                self.observation('local','diagnostic_window',dict(event_loop_lag_max_ms=window_max,
                    interval_ticks=ticks,queue_size=self.queue.qsize(),queue_highwater=self.highwater,
                    connections=self.connection_metrics),transport='internal')
                ticks=0
                window_max=0
            target = time.monotonic()+period

    async def monitor(self):
        while not self.stop.is_set() and self.left()>0:
            if shutil.disk_usage(ROOT).free<self.limits['min_free_bytes']:
                self.finish_early('free_disk_below_2GiB')
                return
            await asyncio.sleep(min(30,self.left()))
            print(f'Progress: elapsed={time.monotonic()-self.first_request:.1f}s HTTP={self.http_count} '
                  f'WS-openings={self.ws_openings} accepted={self.seq} persisted={self.persisted} queue={self.queue.qsize()}',flush=True)

    def websocket_plan(self):
        groups=self.quote_groups.items() if self.quote_groups else [(None,self.symbols)]
        quotes=[('binance','quotes','wss://fstream.binance.com/public/stream?streams='+'/'.join(s.lower()+'@bookTicker' for s in symbols),name) for name,symbols in groups]
        return quotes+[('binance','funding','wss://fstream.binance.com/market/stream?streams='+'/'.join(s.lower()+'@markPrice@1s' for s in self.symbols),None),
                       ('bybit','all','wss://stream.bybit.com/v5/public/linear',None)]

    async def execute(self):
        writer_task=None
        network=[]
        status='failed'
        connection=await psycopg.AsyncConnection.connect(**connection_kwargs(),autocommit=True)
        writer_connection=await psycopg.AsyncConnection.connect(**connection_kwargs(),autocommit=True)
        try:
            if self.storage=='latest':
                await connection.execute('SELECT contract_id FROM public.latest_market_state LIMIT 0')
                lock=await connection.execute('SELECT pg_try_advisory_lock(6720261066)')
                if not (await lock.fetchone())[0]:raise RuntimeError('another_latest_collector_is_active')
            if self.publish_card:
                from .live_card import LivePublisher
                self.card_publisher=LivePublisher(ROOT/'.local/live-card.json',self.run_id,self.directory/'live-card-final.json')
                self.publish_card_state('preparing')
            if shutil.disk_usage(ROOT).free<self.limits['min_free_bytes']:
                raise RuntimeError('Insufficient disk space')
            async with connection.cursor() as cursor:
                await cursor.execute('SELECT code,id FROM public.exchanges WHERE code IN (%s,%s)',('binance','bybit'))
                self.exchanges=dict(await cursor.fetchall())
            await connection.execute('INSERT INTO public.probe_runs(id,started_at,status,limits,storage_format) VALUES (%s,%s,%s,%s,%s)',
                                     (self.run_id,utcnow(),'preparing',Jsonb(self.limits),2 if self.storage=='compact' else 1))
            writer_task=asyncio.create_task(self.writer(writer_connection))
            ssl_context=ssl.create_default_context(cafile=certifi.where())
            connector=aiohttp.TCPConnector(ssl=ssl_context,limit=self.limits['ws_connector_limit'],limit_per_host=self.limits['ws_connector_limit_per_host'])
            async with aiohttp.ClientSession(connector=connector,timeout=aiohttp.ClientTimeout(total=5),
                                             headers={'User-Agent':'FundingScanner/0.1 bounded-public-probe'},trust_env=False,
                                             ws_response_class=ObservedWebSocketResponse,trace_configs=[handshake_trace(self),rest_trace()]) as session:
                await connection.execute('UPDATE public.probe_runs SET status=%s WHERE id=%s',('running',self.run_id))
                await self.bootstrap(session,connection)
                if not self.stop.is_set():
                    if self.comparison_ready_path:
                        from .source_comparison import write_snapshot
                        write_snapshot(self.comparison_ready_path,run_id=self.run_id,capture_directory=self.directory,
                                       clock=self.clock['binance'],deadline=self.deadline)
                    network=[asyncio.create_task(self.websocket(session,venue,kind,url,group=group))
                             for venue,kind,url,group in self.websocket_plan()]
                    network += [asyncio.create_task(self.controls(session)),asyncio.create_task(self.samples('quotes',3)),
                                asyncio.create_task(self.samples('funding',2)),asyncio.create_task(self.monitor()),asyncio.create_task(self.diagnostics())]
                    stopper=asyncio.create_task(self.stop.wait())
                    timer=asyncio.create_task(asyncio.sleep(self.left()))
                    try:
                        done,_=await asyncio.wait([stopper,timer,*network,writer_task],return_when=asyncio.FIRST_COMPLETED)
                        # Controls finish before the deadline. Other tasks keep running until then.
                        while timer not in done and stopper not in done:
                            for task in done:
                                if task is writer_task or (task.exception() is not None):
                                    self.finish_early('background_task_failure')
                            active=[task for task in network if not task.done()]
                            done,_=await asyncio.wait([stopper,timer,*active,writer_task],return_when=asyncio.FIRST_COMPLETED)
                    finally:
                        self.finalizing=True
                        stopper.cancel()
                        timer.cancel()
                        await asyncio.gather(stopper,timer,return_exceptions=True)
                        for task in network:
                            task.cancel()
                        await asyncio.gather(*network,return_exceptions=True)
            status='incomplete' if self.reason else 'complete'
        except asyncio.CancelledError:
            self.finish_early('interrupted')
            status='interrupted'
        except Exception as error:
            self.finish_early(type(error).__name__+':'+str(error)[:300])
            status='failed'
        finally:
            self.finalizing=True
            for task in network:
                task.cancel()
            if network:
                await asyncio.gather(*network,return_exceptions=True)
            if self.card_publisher:
                self.publish_card_state('stopped')
                if self.card_publisher:self.card_publisher.close()
            if self.compact:
                try:self.compact.finish()
                except Exception as error:
                    self.finalization_error=type(error).__name__
                    self.reason=self.reason or 'compact_finish_failed:'+type(error).__name__
                    status='failed'
            if self.encoding_failures:status='failed' 
            if writer_task and not writer_task.done():
                try:
                    await asyncio.wait_for(self.queue.join(),15)
                    self.queue.put_nowait(None)
                    await writer_task
                except Exception as error:
                    self.reason=self.reason or 'writer_drain_failed:'+str(error)
                    status='failed'
                    writer_task.cancel()
                    await asyncio.gather(writer_task,return_exceptions=True)
            elif writer_task and writer_task.done() and writer_task.exception():
                status='failed'
            self.journal.flush()
            if self.storage!='latest':os.fsync(self.journal.fileno())
            self.journal.close()
            if self.batch_journal:
                self.batch_journal.flush()
                os.fsync(self.batch_journal.fileno())
                self.batch_journal.close()
            if self.persisted!=self.seq:
                status='failed'
            summary=self.summary(status)
            try:
                coverage_table='public.latest_market_state' if self.storage=='latest' else 'public.probe_samples'
                usable="(s.payload->>'usable')::boolean" if self.storage=='latest' else 's.usable'
                cursor=await connection.execute(
                    f'SELECT e.code,c.exchange_symbol,s.kind,count(*),count(*) FILTER(WHERE {usable}) '
                    f'FROM {coverage_table} s JOIN public.contracts c ON c.id=s.contract_id '
                    'JOIN public.exchanges e ON e.id=c.exchange_id WHERE s.run_id=%s '
                    'GROUP BY e.code,c.exchange_symbol,s.kind ORDER BY 1,2,3',(self.run_id,))
                summary['latest_state_coverage' if self.storage=='latest' else 'sample_coverage']=[dict(zip(('exchange','symbol','kind','total','usable'),row)) for row in await cursor.fetchall()]
                cursor=await connection.execute('SELECT pg_database_size(current_database()),pg_size_pretty(pg_database_size(current_database()))')
                summary['database_size_bytes'],summary['database_size_pretty']=await cursor.fetchone()
                await connection.execute('UPDATE public.probe_runs SET status=%s,finished_at=%s,summary=%s WHERE id=%s',
                                         (status,utcnow(),Jsonb(summary,dumps=dumps),self.run_id))
            except Exception as error:
                summary['final_database_error']=str(error)
                summary['status']='failed'
            (self.directory/'summary.json').write_text(json.dumps(summary,default=encode,ensure_ascii=False,indent=2)+'\n')
            print(json.dumps(summary,default=encode,ensure_ascii=False,indent=2),flush=True)
            await connection.close()
            await writer_connection.close()
        return summary

    def summary(self,status):
        def percentiles(values):
            if not values:
                return None
            ordered=sorted(values)
            return dict(p50=ordered[len(ordered)//2],p95=ordered[min(len(ordered)-1,int(len(ordered)*.95))],max=max(ordered))
        return dict(run_id=self.run_id,status=status,stop_reason=self.reason,storage=self.storage,
                    symbols=list(self.symbols),history_recorded=self.storage!='latest',
                    binance_quotes_mode=self.binance_quotes_mode,binance_quote_groups={name:list(symbols) for name,symbols in self.quote_groups.items()},
                    latest_reason_stats=self.latest_reasons.export() if self.storage=='latest' else None,
                    ws_close_evidence=self.close_evidence.export() if self.storage=='latest' else None,
                    latest_checkpoint_counts=[dict(contract_id=cid,kind=kind,total=self.latest_check_counts[cid,kind,'total'],usable=self.latest_check_counts[cid,kind,'usable']) for cid in sorted(self.contracts.values()) for kind in ('quotes','funding')] if self.storage=='latest' else [],card_cache_enabled=self.publish_card,card_cache_error=self.card_publish_error,
                    process_cpu_seconds=time.process_time()-self.cpu_started,peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024),
                    source_policy_version=self.limits['source_policy_version'],incoming_records=self.input_seq,event_loop_lag_max_ms=self.loop_lag_max_ms,
                    connection_metrics=self.connection_metrics,
                    ws_buffer_diagnostics_version=1,ws_buffer_metrics=self.buffer_metrics,
                    ws_recovery_version=1,ws_channels=self.ws_channels,
                    channel_failures_total=sum(c['failures'] for c in self.ws_channels.values()),
                    unavailable_channels=[name for name,c in self.ws_channels.items() if c['status']=='unavailable'],
                    ws_recovery_health='degraded' if any(c['failures'] for c in self.ws_channels.values()) else 'no_channel_failures_recorded',
                    rest_resilience_version=1,rest_phase_diagnostics_version=1,rest_retries=self.rest_retries,control_health=self.control_health,
                    elapsed_seconds=time.monotonic()-self.first_request if self.first_request else 0,
                    planned_seconds=self.duration,http_attempts=self.http_count,ws_openings=self.ws_openings,
                    binance_known_weight=self.known_weight,binance_unknown_weight_requests=self.weight_unknown,
                    binance_funding_special_quota=self.special_quota,accepted_records=self.seq,
                    persisted_records=self.persisted,selected_payload_bytes=self.byte_count,
                    queue_highwater=self.highwater,queue_wait_ms=percentiles(self.waits),commit_ms=percentiles(self.commits),
                    source_counts=dict(self.sources),accounting_version=self.limits['accounting_version'],
                    event_limits={k:self.limits[k] for k in ('input_events_max','persisted_records_max','shutdown_inputs_max','shutdown_records_reserve')},
                    input_attempt_counts=dict(self.accounting_attempts),input_admitted_counts=dict(self.accounting_admitted),
                    input_rejected_counts=dict(self.accounting_rejected),source_attempt_counts=dict(self.source_attempts),
                    source_rejected_counts=dict(self.source_rejected),rejection_reasons=dict(self.rejection_reasons),
                    normal_inputs=self.normal_inputs,shutdown_inputs=self.shutdown_inputs,shutdown_records=self.shutdown_records,
                    encoding_failures=self.encoding_failures,finalization_error=self.finalization_error,
                    errors=dict(self.errors),clock_estimates=self.clock,
                    verified_contracts=[dict(exchange=k[0],symbol=k[1],id=v) for k,v in self.contracts.items()],
                    intervals={':'.join(k):v for k,v in self.intervals.items()},
                    turnover={':'.join(k):v for k,v in self.turnover.items()},
                    directory=str(self.directory),finished_at_utc=utcnow(),
                    limitations=['No trade recommendations or positions','Turnover unit requires verified USDT contract identity and recorded policy evidence',
                                 'A bounded run cannot establish long-term reliability or observe all funding settlements'])


async def main_async(duration, storage='full', comparison_ready_path=None, publish_card=False, binance_quotes_mode='single'):
    # Verify cluster identity before any market requests.
    dbtool.verify_identity()
    from .collector_control import CollectorControl
    with CollectorControl(ROOT/'.local') as control:
        probe=Probe(duration,storage,comparison_ready_path=comparison_ready_path,publish_card=publish_card,binance_quotes_mode=binance_quotes_mode)
        control.publish(probe)
        task=asyncio.current_task()
        loop=asyncio.get_running_loop()
        for sig in (signal.SIGINT,signal.SIGTERM):
            loop.add_signal_handler(sig,task.cancel)
        watcher=asyncio.create_task(control.watch(probe))
        try:return await probe.execute()
        finally:
            watcher.cancel()
            await asyncio.gather(watcher,return_exceptions=True)


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,default=300,choices=range(1,1801),metavar='1..1800')
    parser.add_argument('--storage',choices=('latest','full','compact'),default='latest')
    parser.add_argument('--publish-card',action='store_true',help='Publish local card state; does not extend duration')
    parser.add_argument('--comparison-ready-path',type=Path,help='Internal: exclusive clock snapshot for one 120s compact comparison')
    parser.add_argument('--binance-quotes-mode',choices=('single','grouped'),default='single',help='grouped: two independent quote streams, latest only; single restores the previous layout')
    args=parser.parse_args()
    try:
        run_limits(args.seconds, args.storage)
        if args.binance_quotes_mode=='grouped' and args.storage!='latest':raise ValueError('grouped quotes require latest storage')
        if args.comparison_ready_path and (args.seconds!=120 or args.storage!='compact'):
            raise ValueError('comparison requires 120 seconds and compact storage')
    except ValueError as error:
        parser.error(str(error))
    summary=asyncio.run(main_async(args.seconds,args.storage,args.comparison_ready_path,args.publish_card,args.binance_quotes_mode))
    return 0 if summary['status']=='complete' else 2


if __name__=='__main__':
    raise SystemExit(main())
