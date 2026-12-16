"""Streaming adapter: compact evidence -> the existing observation/sample tables.

Only the latest version per stream is held in memory. The compact journal and DB
contain identical records. Incoming sequence numbers are never database FKs.
"""
from copy import deepcopy
from datetime import datetime, timezone
import json

from .compact import Encoder, Decoder, decode_values


def rename_evidence(value, reverse=False):
    names = {'observation_seq': 'source_receive_seq', 'origin_seq': 'source_receive_seq'}
    if reverse:
        # Only field evidence needs the old model spelling on reconstruction.
        names = {'source_receive_seq': 'observation_seq'}
    if isinstance(value, dict):
        return {names.get(k,k): rename_evidence(v,reverse) for k,v in value.items()}
    if isinstance(value, list):
        return [rename_evidence(v,reverse) for v in value]
    return value


def timestamp(value):
    return datetime.fromtimestamp(value/1000, timezone.utc) if value is not None else None


class CompactRecorder:
    def __init__(self, probe):
        self.probe = probe
        self.contract_map = {}
        self.exchange_map = {}
        self.encoder = Encoder(self.output, self.contract_map, self.exchange_map,
                               policy_version=probe.limits['source_policy_version'])
        self.decoder = Decoder()
        self.references = {}
        self.current_input = {}
        self.current_sample = None
        self.finished = False
        self.failed = False

    def consume(self, wrapper):
        from .probe import dumps
        self.contract_map.update({v:k for k,v in self.probe.contracts.items()})
        self.exchange_map.update({v:k for k,v in self.probe.exchanges.items()})
        self.current_input = json.loads(dumps(wrapper['data']))
        self.current_sample = self.current_input if wrapper['table'] == 'sample' else None
        try:self.encoder.consume({'table':wrapper['table'], 'data':self.current_input})
        except Exception:
            self.failed=True
            raise

    def output(self, event):
        from .probe import dumps
        event = json.loads(dumps(event))
        typ = event['type']
        if typ == 'value_version':
            # Decoder only needs the current version in a live stream.
            stream = event['stream']
            for key in list(self.decoder.versions):
                if key[0] == stream:
                    del self.decoder.versions[key]
            self.decoder.consume(event)
        elif typ == 'confirmation':
            reconstructed = self.decoder.consume(event)
            expected = {k:self.current_sample[k] for k in reconstructed}
            if reconstructed != expected:
                raise ValueError('Compact checkpoint differs from live state')
            self.sample(event, reconstructed)
            return

        if typ in ('source_observation', 'rejected_source_event'):
            record = deepcopy(event['data'])
            record['selected_payload'] = rename_evidence(event)
            record['selected_payload']['data']['source_receive_seq'] = record['selected_payload']['data'].pop('seq')
        else:
            venue, symbol, _ = event['stream'].split(':')
            current = self.current_input
            raw = event.get('payload', {})
            record = dict(exchange_id=self.probe.exchanges[venue],
                          contract_id=self.probe.contracts[venue,symbol],symbol=symbol,
                          source='compact_'+typ, transport='internal',
                          received_at=event.get('received_at') or current.get('received_at') or current.get('sampled_at'),
                          connection_id=event.get('connection_id'),
                          selected_payload=rename_evidence(event))
            if typ == 'value_version':
                values = decode_values(event['values'])
                record.update({k:values.get(k) for k in ('bid','ask','funding_rate','funding_interval_minutes','turnover_usdt')})
                record['next_funding_at'] = timestamp(values.get('next_funding_ms'))
                record['source_event_at'] = timestamp(raw.get('E'))
                record['source_transaction_at'] = timestamp(raw.get('T')) if event['stream'].endswith(':quotes') else None
                record['source_generated_at'] = timestamp(raw.get('ts'))
                if event.get('version'):
                    record['received_monotonic_ns'] = current.get('received_monotonic_ns')
            else:
                record['received_at'] = self.finished_at
                record['selected_payload']['value_observation_seq'] = self.references[event['stream']]
        record['storage_format'] = 2
        record['source_receive_seq'] = event.get('origin_seq', self.current_input.get('seq'))
        persisted = self.probe.persist(record)
        if persisted is None:raise RuntimeError('compact_output_not_persisted')
        if typ == 'value_version':
            self.references[event['stream']] = persisted

    def sample(self, event, reconstructed):
        witness = event['witness']
        metadata = witness['source_metadata']
        payload = rename_evidence(event)
        # Sample IDs belong to the incoming sequence, not the new DB sequence.
        payload['source_receive_seq'] = payload.pop('seq')
        record = {k:reconstructed[k] for k in ('contract_id','sampled_at','kind','usable','reasons')}
        _, _, kind = event['stream'].split(':')
        record.update(storage_format=2,state=payload,value_observation_seq=self.references[event['stream']],
                      source_receive_seq=self.current_input['seq'],
                      last_received_at=witness['last_received_at'],
                      source_event_at=timestamp(metadata.get('E')),
                      source_transaction_at=timestamp(metadata.get('T')) if kind == 'quotes' else None,
                      source_generated_at=timestamp(metadata.get('ts')),
                      received_monotonic_ns=self.encoder.last_received_monotonic.get(event['stream']))
        if self.probe.persist(record, 'sample') is None:raise RuntimeError('compact_sample_not_persisted')

    def finish(self):
        from .probe import utcnow
        if not self.finished:
            self.finished = True
            if self.failed:raise RuntimeError('compact_finish_after_failed_input')
            self.finished_at = utcnow()
            previous=self.probe.writing_shutdown
            self.probe.writing_shutdown=True
            try:self.encoder.finish()
            finally:self.probe.writing_shutdown=previous


def decode_stored(rows):
    """Stream DB rows/journal wrappers in persisted seq order; reconstruct checkpoints.

    Return the original incoming sample IDs/evidence for comparison with format 1.
    """
    decoder = Decoder()
    for wrapper in rows:
        record = wrapper['data']
        event = deepcopy(record['state'] if wrapper['table']=='sample' else record['selected_payload'])
        typ = event.get('type')
        if typ == 'value_version':
            decoder.consume(event)
        elif typ == 'confirmation':
            event['seq'] = event.pop('source_receive_seq')
            event['witness']['evidence'] = rename_evidence(event['witness']['evidence'], True)
            result = decoder.consume(event)
            yield result
