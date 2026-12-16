"""Audit one completed compact capture; read-only DB and no market calls."""
import hashlib
import json
from collections import Counter,defaultdict
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import psycopg
from psycopg.rows import dict_row
from fundingscanner.probe import connection_kwargs,dumps,dbtool
from fundingscanner.recording import decode_stored
root=Path(__file__).resolve().parent.parent
if len(sys.argv)!=2:
    raise SystemExit('Usage: python scripts/audit_compact_capture.py CAPTURE_DIRECTORY')
directory=Path(sys.argv[1]).resolve()
if directory.parent!=root/'var/probes':
    raise SystemExit('Expected this project var/probes capture directory')
summary=json.loads((directory/'summary.json').read_text())
run_id=summary['run_id']
accounting_validation=None
if summary.get('accounting_version') is not None:
    from fundingscanner.accounting import validate_accounting
    accounting_validation=validate_accounting(summary)
journal=[json.loads(line) for line in (directory/'accepted.jsonl').open()]
dbtool.verify_identity()
with psycopg.connect(**connection_kwargs(),row_factory=dict_row) as connection:
    connection.execute('SET TRANSACTION READ ONLY')
    database=[]
    for table,kind in (('market_observations','observation'),('probe_samples','sample')):
        for row in connection.execute(f'SELECT * FROM public.{table} WHERE run_id=%s ORDER BY seq',(run_id,)):
            database.append(dict(table=kind,data=json.loads(dumps(row))))
    database.sort(key=lambda row:row['data']['seq'])
    assert len(database)==len(journal)==summary['persisted_records']==summary['accepted_records']
    assert [row['data']['seq'] for row in database]==list(range(1,len(database)+1))
    for expected,actual in zip(journal,database):
        assert expected['table']==actual['table']
        for key,value in expected['data'].items():
            assert actual['data'][key]==value,(expected['data']['seq'],key)
    reconstructed=list(decode_stored(database))
    samples=[row['data'] for row in database if row['table']=='sample']
    assert len(samples)==len(reconstructed)
    for actual,rebuilt in zip(samples,reconstructed):
        assert actual['usable']==rebuilt['usable'] and actual['reasons']==rebuilt['reasons']
        assert actual['received_monotonic_ns']==actual['state']['witness']['received_monotonic_ns']
    logical=connection.execute('SELECT '
        '(SELECT sum(pg_column_size(o)) FROM public.market_observations o WHERE run_id=%s)+'
        '(SELECT sum(pg_column_size(s)) FROM public.probe_samples s WHERE run_id=%s) AS bytes',(run_id,run_id)).fetchone()['bytes']
    captures=list(connection.execute("SELECT id,status,storage_format,purpose FROM public.probe_runs WHERE purpose='capture' ORDER BY started_at"))
windows=defaultdict(lambda:dict(messages=0,max_receipt_gap_ms=0,max_estimated_age_ms=None))
for row in samples:
    state=row['state']; key=state['stream']+':'+row['kind']; window=state['window']; result=windows[key]
    result['messages']+=window['count']
    result['max_receipt_gap_ms']=max(result['max_receipt_gap_ms'],window.get('max_receipt_gap_ms') or 0)
    age=window.get('max_raw_age_ms'); offset=state['context']['clock'].get('offset_ms')
    if age is not None and offset is not None:
        result['max_estimated_age_ms']=max(result['max_estimated_age_ms'] or float('-inf'),age+offset)
# Add final unflushed windows and verify every selected stream message is accounted for.
tail_messages={}
for row in journal:
    event=row['data'].get('selected_payload',{})
    if event.get('type')=='tail_confirmation':
        tail_messages[event['stream']]={kind:window['count'] for kind,window in event['windows'].items()}
        for kind,window in event['windows'].items():
            metric=windows[event['stream']+':'+kind]
            metric['messages']+=window['count']
            metric['max_receipt_gap_ms']=max(metric['max_receipt_gap_ms'],window.get('max_receipt_gap_ms') or 0)
            age=window.get('max_raw_age_ms')
            if age is not None:
                estimate=age+summary['clock_estimates'][event['stream'].split(':')[0]]['offset_ms']
                metric['max_estimated_age_ms']=max(metric['max_estimated_age_ms'] or float('-inf'),estimate)
for venue,source,kind in (('binance','binance_quotes','quotes'),('binance','binance_funding','funding'),
                          ('bybit','bybit_ticker_ws','quotes'),('bybit','bybit_ticker_ws','funding')):
    count=sum(value['messages'] for key,value in windows.items() if key.startswith(venue+':') and key.endswith(':'+kind))
    assert count==summary['source_counts'][venue+':'+source],(venue,kind,count)
batches=[json.loads(line) for line in (directory/'write-batches.jsonl').open()]
assert sum(row['count'] for row in batches)==len(database)
for row in batches:
    assert row['enqueue_first_ns']<=row['enqueue_last_ns']<=row['write_started_ns']<=row['committed_ns']
diag=[]
for row in journal:
    data=row['data']
    if data.get('source')=='diagnostic_window':
        diag.append(data['selected_payload']['data']['selected_payload'])
reason_counts=Counter(reason for row in samples for reason in row['reasons'])
quality_groups=defaultdict(list)
for row in samples:
    quality_groups[row['state']['stream']+':'+row['kind']].append(row)
episodes=[]
sample_gap_ms={}
for key,group in quality_groups.items():
    previous=None
    active=None
    max_gap=0
    for row in group:
        at=row['sampled_at']
        parsed=__import__('datetime').datetime.fromisoformat(at)
        if previous is not None:
            max_gap=max(max_gap,(parsed-previous).total_seconds()*1000)
        previous=parsed
        if not row['usable']:
            if active is None:
                active=dict(stream=key,first_bad_sample=at,last_bad_sample=at,bad_samples=0,reasons=[])
                episodes.append(active)
            active['last_bad_sample']=at
            active['bad_samples']+=1
            active['reasons']=sorted(set(active['reasons'])|set(row['reasons']))
        else:
            active=None
    sample_gap_ms[key]=max_gap
calibrations=[]
control_receipts=Counter()
for row in journal:
    event=row['data'].get('selected_payload',{})
    if event.get('type')=='source_observation':
        data=event.get('data',{})
        source=data.get('source','')
        if source.endswith(':receipt'):
            control_receipts[source]+=1
        if source=='clock_calibration':
            calibrations.append(dict(exchange_id=data.get('exchange_id'),received_at=data['received_at'],**data['selected_payload']))

report=dict(run_id=run_id,result='PASS',accounting_validation=accounting_validation,market_requests_in_audit=0,
    journal_and_database_identical_records=len(database),sample_reconstruction_quality_matches=len(samples),
    source_records=summary['incoming_records'],unusable_samples=sum(not r['usable'] for r in samples),
    quality_reasons=dict(reason_counts),bad_sample_episodes=episodes,max_sample_gap_ms=sample_gap_ms,calibrations=calibrations,rest_receipt_counts=dict(control_receipts),sample_coverage=summary['sample_coverage'],
    observation_types=dict(Counter(r['data'].get('source','sample') for r in journal)),
    window_metrics=dict(windows),tail_message_conservation=True,tail_messages=tail_messages,diagnostic_windows=len(diag),write_batches=len(batches),
    journal_bytes=(directory/'accepted.jsonl').stat().st_size,
    batch_journal_bytes=(directory/'write-batches.jsonl').stat().st_size,
    logical_row_bytes=logical,remaining_capture_runs=captures,
    journal_sha256=hashlib.sha256((directory/'accepted.jsonl').read_bytes()).hexdigest(),
    limitations=['Window extrema include UTC receipt gaps; per-connection text gaps use monotonic clocks.',
        'A bounded run does not prove long-term reliability; no simultaneous full-storage baseline.',
        'No depth/slippage verification, fees unknown; source unit policy is recorded in this run.'])
(directory/'audit.json').write_text(json.dumps(report,default=str,indent=2)+'\n')
print(json.dumps(report,default=str,indent=2))
