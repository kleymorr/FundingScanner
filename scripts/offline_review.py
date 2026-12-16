"""Read saved files only: pause audit, candidate compaction and checkpoint replay."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from fundingscanner.compact import Encoder, Decoder, dumps, milliseconds

ROOT = Path(__file__).resolve().parent.parent
CAPTURE = ROOT/'var/probes/20261031T104556_961030Z_0ad29be1'


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as file:
        for chunk in iter(lambda: file.read(1024*1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def records(path):
    with path.open() as file:
        for line in file:
            yield json.loads(line)


class PauseAudit:
    def __init__(self, exchange_map, output):
        self.exchange_map = exchange_map
        self.offsets = {}
        self.by_stream = defaultdict(list)
        self.sample_times = defaultdict(list)
        self.counts_per_second = defaultdict(Counter)
        self.bad_samples = []
        self.output = output
        self.timeline = output.open('w')

    def consume(self, wrapper):
        row = wrapper['data']
        if wrapper['table'] == 'sample':
            self.sample_times[row['contract_id'], row['kind']].append(milliseconds(row['sampled_at']))
            if not row['usable']:
                self.bad_samples.append({key: row[key] for key in ('contract_id', 'kind', 'sampled_at', 'reasons')})
            return
        source, received = row['source'], milliseconds(row['received_at'])
        venue = self.exchange_map.get(row.get('exchange_id'))
        if source == 'clock_calibration':
            self.offsets[venue] = row['selected_payload']
        if source not in ('binance_quotes', 'binance_funding', 'bybit_ticker_ws'):
            return
        raw = row['selected_payload']
        event = raw.get('E', raw.get('ts'))
        second = datetime.fromisoformat(row['received_at']).strftime('%H:%M:%S')
        self.counts_per_second[second][source] += 1
        offset = self.offsets.get(venue, {}).get('offset_ms', 0)
        item = dict(origin_seq=row['seq'], source=source, symbol=row['symbol'],
                    received_at=row['received_at'], source_ms=event,
                    estimated_age_ms=received+offset-event)
        # Keep only aggregate-relevant timestamps in memory; no market values are copied.
        self.by_stream[source, row['symbol']].append((received, event, item['estimated_age_ms']))
        if source == 'binance_funding' and '10:48:25' <= second <= '10:49:00':
            self.timeline.write(dumps(item)+'\n')

    def finish(self):
        self.timeline.close()
        stream_metrics = []
        for (source, symbol), values in self.by_stream.items():
            receipt_gaps = [b[0]-a[0] for a,b in zip(values,values[1:])]
            event_gaps = [b[1]-a[1] for a,b in zip(values,values[1:])]
            maximum = max(values, key=lambda row: row[2])
            metric = dict(source=source, symbol=symbol, messages=len(values),
                          largest_receive_gap_ms=max(receipt_gaps),
                          largest_estimated_source_age_ms=maximum[2],
                          at_received_ms=maximum[0], at_source_ms=maximum[1])
            if source == 'binance_funding':
                seconds = [source_ms//1000 for _,source_ms,_ in values]
                metric.update(min_source_step_ms=min(event_gaps), max_source_step_ms=max(event_gaps),
                              unique_source_seconds=len(set(seconds)),
                              missing_source_seconds=len(set(range(min(seconds),max(seconds)+1))-set(seconds)))
            stream_metrics.append(metric)
        return dict(stream_metrics=stream_metrics,
                    sample_max_gap_ms={f'{contract}:{kind}': max(b-a for a,b in zip(values,values[1:]))
                                       for (contract,kind),values in self.sample_times.items()},
                    bad_samples=self.bad_samples,
                    counts_during_pause={second:dict(counts) for second,counts in sorted(self.counts_per_second.items())
                                         if '10:48:25' <= second <= '10:49:00'},
                    note='Delivery-path anomaly is supported; exact network/upstream cause is not established.')


def verify(compact_path, oracle_path):
    decoder = Decoder()
    expected = (wrapper['data'] for wrapper in records(oracle_path) if wrapper['table']=='sample')
    checked = 0
    matched_bad = Counter()
    for row in records(compact_path):
        decoded = decoder.consume(row)
        if decoded is None:
            continue
        original = next(expected)
        if decoded != original:
            differing = [key for key in original if decoded.get(key) != original[key]]
            raise AssertionError(f"Checkpoint {original['seq']} mismatch in {differing}")
        checked += 1
        if not decoded['usable']:
            for reason in decoded['reasons']:
                matched_bad[reason] += 1
    if next(expected, None) is not None:
        raise AssertionError('Missing compact checkpoints')
    return dict(checkpoints_compared=checked, full_checkpoint_matches=checked,
                reproduced_failure_reasons=dict(matched_bad), mismatches=0)


def main():
    source = CAPTURE/'accepted.jsonl'
    source_summary = json.loads((CAPTURE/'summary.json').read_text())
    before = sha256(source)
    contracts = {row['id']:(row['exchange'],row['symbol']) for row in source_summary['verified_contracts']}
    exchanges = {}
    for wrapper in records(source):
        row = wrapper['data']
        if row.get('contract_id') in contracts and row.get('exchange_id') is not None:
            exchanges[row['exchange_id']] = contracts[row['contract_id']][0]
        if len(exchanges)==2:
            break
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    output = ROOT/'var/analyses'/f'{stamp}_pause_compaction'
    output.mkdir(parents=True,exist_ok=False)
    compact_path = output/'compact-candidate.jsonl'
    counts = Counter()
    audit = PauseAudit(exchanges,output/'funding-pause-timeline.jsonl')
    with compact_path.open('w') as compact:
        def emit(row):
            compact.write(dumps(row)+'\n')
            counts[row['type']] += 1
        encoder = Encoder(emit,contracts,exchanges)
        for wrapper in records(source):
            encoder.consume(wrapper)
            audit.consume(wrapper)
        encoder.finish()
    pause = audit.finish()
    proof = verify(compact_path,source)
    after = sha256(source)
    if before != after:
        raise RuntimeError('Original capture changed during analysis')
    result = dict(status='PASS',run_id=source_summary['run_id'],market_requests=0,database_writes=0,
                  original_sha256_before=before,original_sha256_after=after,
                  original_records=encoder.input_count,original_bytes=source.stat().st_size,
                  compact_records=sum(counts.values()),compact_bytes=compact_path.stat().st_size,
                  record_counts=dict(counts),selected_value_changes=dict(encoder.value_changes),
                  processed_stream_messages=encoder.stream_messages,
                  byte_reduction_percent=100*(1-compact_path.stat().st_size/source.stat().st_size),
                  replay=proof,pause=pause,
                  limits=['Candidate JSONL bytes, not measured PostgreSQL/WAL savings',
                          'Every selected value change retained; duplicate packet timestamps coalesced',
                          'Exact state/evidence/quality reproduction is checked at original 2s/3s checkpoints only',
                          'No live collector mode or retention policy changed'],output_directory=str(output))
    (output/'results.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({key:value for key,value in result.items() if key!='pause'},ensure_ascii=False,indent=2))


if __name__=='__main__':
    main()
