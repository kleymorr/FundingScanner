"""Compact streaming format: selected-value versions + timed confirmation witnesses.

Exact replay is promised only at emitted checkpoints;
every intermediate duplicate message timestamp is deliberately not retained.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
from datetime import datetime
from decimal import Decimal
import json

from .model import State, normalize, binance_interval
from .source_policy import turnover_evidence


def dumps(value):
    return json.dumps(value, default=lambda x: str(x) if isinstance(x, Decimal) else unsupported(x),
                      ensure_ascii=False, separators=(',', ':'))


def unsupported(value):
    raise TypeError(type(value).__name__)


def milliseconds(value):
    return int(datetime.fromisoformat(value).timestamp()*1000)


def decode_values(values):
    integers = ('next_funding_ms', 'funding_interval_minutes')
    return {key: None if value is None else int(value) if key in integers else Decimal(str(value))
            for key, value in values.items()}


def key_for(venue, symbol, kind):
    return ':'.join((venue, symbol, 'all' if venue == 'bybit' else kind))


class Window:
    def __init__(self):
        self.previous_received_ms = None
        self.reset()

    def reset(self):
        self.count = 0
        self.first_received_ms = self.last_received_ms = None
        self.min_source_ms = self.max_source_ms = None
        self.max_receipt_gap_ms = self.max_raw_age_ms = None
        self.max_raw_age_witness = None

    def add(self, received, source, seq=None):
        self.count += 1
        if self.first_received_ms is None:
            self.first_received_ms = received
        self.last_received_ms = received
        if self.previous_received_ms is not None:
            gap = received-self.previous_received_ms
            self.max_receipt_gap_ms = max(self.max_receipt_gap_ms or 0, gap)
        self.previous_received_ms = received
        if source is not None:
            self.min_source_ms = source if self.min_source_ms is None else min(self.min_source_ms, source)
            self.max_source_ms = source if self.max_source_ms is None else max(self.max_source_ms, source)
            age = received-source
            if self.max_raw_age_ms is None or age > self.max_raw_age_ms:
                self.max_raw_age_ms = age
                self.max_raw_age_witness = {'origin_seq': seq, 'received_ms': received, 'source_ms': source}

    def take(self):
        result = {name: value for name, value in vars(self).items() if name != 'previous_received_ms'}
        self.reset()
        return result


class Encoder:
    def __init__(self, emit, contract_map, exchange_map, policy_version=1):
        self.policy_version = policy_version
        self.emit = emit
        self.contract_map = contract_map
        self.exchange_map = exchange_map
        self.states = {}
        self.versions = Counter()
        self.last_payload = {}
        self.last_received_at = {}
        self.last_connection_id = {}
        self.last_received_monotonic = {}
        self.windows = {}
        self.clocks = {}
        self.metadata_intervals = {}
        self.binance_info = None
        self.binance_info_ms = 0
        self.histories = {}
        self.next_funding = {}
        self.intervals = {}
        self.turnover = {}
        self.input_count = 0
        self.stream_messages = 0
        self.value_changes = Counter()

    def state(self, key):
        if key not in self.states:
            self.states[key] = State()
            self.emit({'type': 'value_version', 'stream': key, 'version': 0,
                       'values': {}, 'observed_changed_ms': {}, 'origin_seq': None, 'payload': {}})
        return self.states[key]

    def _binance_interval(self, symbol):
        if self.binance_info is not None:
            minutes, origin = binance_interval(self.binance_info.get(symbol), self.histories.get(symbol, []),
                                               self.next_funding.get(symbol))
            self.intervals['binance', symbol] = dict(minutes=minutes, origin=origin, checked_ms=self.binance_info_ms)

    def _controls(self, row, venue):
        payload, source = row['selected_payload'], row['source']
        received = milliseconds(row['received_at'])
        symbol = row.get('symbol')
        if source == 'clock_calibration':
            self.clocks[venue] = deepcopy(payload)
        elif source == 'instrument' and venue == 'bybit':
            self.metadata_intervals[venue, symbol] = payload.get('fundingInterval')
        elif source == 'funding_info':
            self.binance_info = payload['selected_symbols']
            self.binance_info_ms = received
            for symbol in ('BTCUSDT', 'ETHUSDT'):
                self._binance_interval(symbol)
        elif source == 'funding_history':
            self.histories[symbol] = payload['events']
            self._binance_interval(symbol)
        elif source in ('binance_premium', 'binance_turnover', 'bybit_ticker'):
            values = normalize(source, payload)
            if source == 'binance_premium':
                self.next_funding[symbol] = values.get('next_funding_ms')
                self._binance_interval(symbol)
            if 'turnover_usdt' in values:
                self.turnover[venue, symbol] = turnover_evidence(venue,values['turnover_usdt'],received,
                    policy_version=self.policy_version,verified_usdt=(venue,symbol) in self.contract_map.values())
        elif source in ('ws_error', 'ws_disconnected'):
            kind = payload['kind']
            for key, state in self.states.items():
                if key.startswith(venue+':') and key.endswith(':'+kind):
                    state.disconnect()

    def consume(self, wrapper):
        self.input_count += 1
        row = wrapper['data']
        if wrapper['table'] == 'sample':
            self.checkpoint(row)
            return
        venue = self.exchange_map.get(row.get('exchange_id'))
        source = row['source']
        if source not in ('binance_quotes', 'binance_funding', 'bybit_ticker_ws') or row.get('error'):
            self._controls(row, venue)
            self.emit({'type': 'source_observation', 'data': row})
            return
        self.stream_messages += 1
        symbol = row['symbol']
        if source == 'bybit_ticker_ws':
            kind, source_name, typ = 'all', 'bybit_ticker', row['message_type']
            payload = row['selected_payload']['data']
            source_ms = row['selected_payload']['ts']
        else:
            kind = 'quotes' if source == 'binance_quotes' else 'funding'
            source_name, typ, payload = source, 'event', row['selected_payload']
            source_ms = payload.get('E')
        key = key_for(venue, symbol, kind)
        state = self.state(key)
        before = dumps(state.values)
        was_initialized = state.initialized
        values = normalize(source_name, payload)
        received = milliseconds(row['received_at'])
        accepted, reason = state.update(values, source_ms, received, row['seq'], typ)
        for cadence in ('quotes', 'funding') if kind == 'all' else (kind,):
            self.windows.setdefault((key, cadence), Window()).add(received, source_ms, row['seq'])
        if not accepted:
            self.emit({'type': 'rejected_source_event', 'reason': reason, 'data': row})
            return
        self.last_payload[key] = deepcopy(row['selected_payload'])
        self.last_received_at[key] = row['received_at']
        self.last_connection_id[key] = row.get('connection_id')
        self.last_received_monotonic[key] = row.get('received_monotonic_ns')
        # Preserve lexical decimal precision, resets and empty/full snapshots too.
        if before != dumps(state.values) or typ == 'snapshot' or not was_initialized:
            self.versions[key] += 1
            self.value_changes[source] += 1
            self.emit({'type': 'value_version', 'stream': key, 'version': self.versions[key],
                       'values': deepcopy(state.values), 'observed_changed_ms': deepcopy(state.changed_at),
                       'origin_seq': row['seq'], 'received_at': row['received_at'],
                       'connection_id': row.get('connection_id'), 'payload': deepcopy(row['selected_payload'])})
        if venue == 'binance' and kind == 'funding':
            self.next_funding[symbol] = values.get('next_funding_ms')
            self._binance_interval(symbol)
        elif venue == 'bybit':
            interval = state.values.get('funding_interval_minutes')
            metadata = self.metadata_intervals.get((venue, symbol))
            self.intervals[venue, symbol] = dict(minutes=interval,
                origin='ticker_and_metadata' if interval == metadata else 'conflict_or_missing', checked_ms=received)
            if 'turnover_usdt' in values:
                self.turnover[venue, symbol] = turnover_evidence(venue,values['turnover_usdt'],received,
                    policy_version=self.policy_version,verified_usdt=(venue,symbol) in self.contract_map.values())

    def checkpoint(self, row):
        venue, symbol = self.contract_map[row['contract_id']]
        kind = row['kind']
        key = key_for(venue, symbol, kind)
        state = self.state(key)
        other = 'bybit' if venue == 'binance' else 'binance'
        counterpart = self.state(key_for(other, symbol, 'quotes')) if kind == 'quotes' else None
        context = {'clock': deepcopy(self.clocks.get(venue, {}))}
        if kind == 'quotes':
            context.update(other_quote_source_ms=counterpart.source_ms,
                           other_clock_offset_ms=self.clocks.get(other, {}).get('offset_ms', 0),
                           turnover=deepcopy(self.turnover.get((venue, symbol), {})))
        else:
            context['interval'] = deepcopy(self.intervals.get((venue, symbol), {}))
        self.emit({'type': 'confirmation', 'stream': key, 'value_version': self.versions[key],
                   'run_id': row['run_id'], 'seq': row['seq'], 'contract_id': row['contract_id'],
                   'kind': kind, 'sampled_at': row['sampled_at'],
                   'witness': self.witness(key, state), 'context': context,
                   'window': self.windows.setdefault((key, kind), Window()).take()})

    def witness(self, key, state):
        payload = self.last_payload.get(key, {})
        source_metadata = {key: value for key, value in payload.items() if key != 'data'} if 'data' in payload else {
            key: value for key, value in payload.items() if key in ('e', 's', 'E', 'T', 'u', 'st')}
        return dict(evidence=deepcopy(state.evidence), source_ms=state.source_ms,
                    received_ms=state.received_ms, received_monotonic_ns=self.last_received_monotonic.get(key), active=state.active, initialized=state.initialized,
                    last_received_at=self.last_received_at.get(key), connection_id=self.last_connection_id.get(key),
                    source_metadata=source_metadata)

    def finish(self):
        for key, state in self.states.items():
            self.emit({'type': 'tail_confirmation', 'stream': key, 'value_version': self.versions[key],
                       'witness': self.witness(key, state),
                       'windows': {kind: window.take() for (stream, kind), window in self.windows.items() if stream == key}})


class Decoder:
    """Rebuild checkpoints from the compact file, without the original samples."""
    def __init__(self):
        self.versions = {}

    def consume(self, row):
        if row['type'] == 'value_version':
            self.versions[row['stream'], row['version']] = row
            return None
        if row['type'] != 'confirmation':
            return None
        version = self.versions[row['stream'], row['value_version']]
        witness, context = row['witness'], row['context']
        state = State(values=decode_values(version['values']), evidence=deepcopy(witness['evidence']),
                      changed_at=deepcopy(version['observed_changed_ms']), source_ms=witness['source_ms'],
                      received_ms=witness['received_ms'], active=witness['active'], initialized=witness['initialized'])
        now_ms = milliseconds(row['sampled_at'])
        clock = context['clock']
        reasons = state.quality(row['kind'], now_ms, clock.get('offset_ms'), clock.get('uncertainty_ms'))
        if row['kind'] == 'funding':
            interval = context['interval']
            if not interval.get('minutes') or interval.get('origin') in ('unconfirmed', 'conflict_or_missing'):
                reasons.append('funding_interval_unconfirmed')
            if now_ms-interval.get('checked_ms', 0)>90000:
                reasons.append('interval_confirmation_older_than_90s')
            extra = {'interval': interval}
        else:
            counterpart = context.get('other_quote_source_ms')
            if state.source_ms is None or counterpart is None:
                reasons.append('other_quote_unavailable')
            elif abs((state.source_ms-clock.get('offset_ms',0))-
                     (counterpart-context['other_clock_offset_ms']))>3000:
                reasons.append('cross_exchange_quote_time_gap_exceeds_3s')
            extra = {'turnover': context['turnover']}
        result = {key: row[key] for key in ('run_id', 'seq', 'contract_id', 'sampled_at', 'kind')}
        result.update(usable=not reasons, reasons=reasons, state=state.export()|extra)
        return json.loads(dumps(result))
