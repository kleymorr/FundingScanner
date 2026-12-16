"""Offline analysis of retained compact confirmations; never opens network or DB."""
from collections import Counter,defaultdict
from datetime import datetime,timezone
import argparse,hashlib,json
from pathlib import Path
ROOT=Path(__file__).resolve().parent.parent

def millis(value):return int(datetime.fromisoformat(value).timestamp()*1000)

def analyze(directory):
    summary=json.loads((directory/'summary.json').read_text())
    audit=json.loads((directory/'audit.json').read_text())
    raw=(directory/'accepted.jsonl').read_bytes()
    digest=hashlib.sha256(raw).hexdigest()
    assert digest==audit['journal_sha256']
    rows=[json.loads(line)['data'] for line in raw.splitlines()]
    assert len(rows)==summary['accepted_records']==summary['persisted_records']
    samples=[row for row in rows if 'sampled_at' in row]
    events=[row['selected_payload']['data'] for row in rows if row.get('selected_payload',{}).get('type')=='source_observation']
    details=[];groups=defaultdict(list)
    for row in samples:
        state=row['state'];w=state['witness'];clock=state['context']['clock']
        now=millis(row['sampled_at']);received=w['received_ms'];source=w['source_ms'];metadata=w['source_metadata']
        offset=clock.get('offset_ms');uncertainty=clock.get('uncertainty_ms')
        age=now+offset-source if source is not None and offset is not None else None
        receipt=now-received if received is not None else None
        transport_age=received+offset-source if received is not None and source is not None and offset is not None else None
        raw_age=now-source if source is not None else None
        gap=metadata.get('E',0)-metadata['T'] if state['stream'].startswith('binance:') and row['kind']=='quotes' and metadata.get('T') is not None else None
        d=dict(stream=state['stream'],kind=row['kind'],sampled_at=row['sampled_at'],connection_id=w['connection_id'],active=w['active'],initialized=w['initialized'],usable=row['usable'],reasons=row['reasons'],source_ms=source,received_ms=received,received_monotonic_ns=w['received_monotonic_ns'],offset_ms=offset,uncertainty_ms=uncertainty,source_age_ms=age,receipt_age_ms=receipt,source_age_at_receipt_ms=transport_age,event_minus_transaction_ms=gap,source_update_id=metadata.get('u'),window_count=state['window']['count'],window_max_raw_age_ms=state['window'].get('max_raw_age_ms'),window_max_receipt_gap_ms=state['window'].get('max_receipt_gap_ms'))
        if state['stream'].startswith('binance:') and row['kind']=='quotes' and source is not None:
            assert source==metadata['E']
            assert metadata.get('T') is not None
        if age is not None:
            assert ('source_age_exceeds_6s' in row['reasons'])==(age>6000+uncertainty)
        d['would_exceed_6s_even_with_zero_offset']=raw_age is not None and uncertainty is not None and raw_age>6000+uncertainty
        details.append(d);groups[(state['stream'],row['kind'])].append(d)
    connections=[]
    for e in events:
        if e['source']!='ws_connected':continue
        cid=e['connection_id'];connected=millis(e['received_at']);kind=e['selected_payload']['kind'];exchange=e['exchange_id']
        disconnected=next(x for x in events if x['source']=='ws_disconnected' and x.get('connection_id')==cid)
        metrics=summary['connection_metrics'].get(cid,{})
        connections.append(dict(connection_id=cid,exchange_id=exchange,kind=kind,attempt=e['selected_payload']['attempt'],connected_at=e['received_at'],disconnected_at=disconnected['received_at'],text_messages=metrics.get('messages',0),max_text_gap_ms=metrics.get('max_receipt_gap_ms'),disconnect=disconnected['selected_payload']))
    slow=[]
    for key,group in groups.items():
        for previous,current in zip(group,group[1:]):
            if current['connection_id']!=previous['connection_id'] or not current['active'] or not previous['active']:continue
            if any(r['source_ms'] is None or r['received_monotonic_ns'] is None for r in (previous,current)):continue
            elapsed=millis(current['sampled_at'])-millis(previous['sampled_at'])
            advancement=current['source_ms']-previous['source_ms']
            if current['stream'].startswith('binance:') and current['kind']=='quotes' and advancement>=0 and elapsed-advancement>1500 and current['window_count']>=10:
                slow.append(dict(stream=current['stream'],start=previous['sampled_at'],end=current['sampled_at'],sample_elapsed_ms=elapsed,source_advanced_ms=advancement,messages_in_window=current['window_count'],source_age_ms=current['source_age_ms'],receipt_age_ms=current['receipt_age_ms'],update_id_advanced=(current['source_update_id']-previous['source_update_id']) if current['source_update_id'] is not None and previous['source_update_id'] is not None else None))
    wall_checks=[]
    for key,group in groups.items():
        distinct=[];seen=set()
        for row in group:
            marker=(row['connection_id'],row['received_monotonic_ns'])
            if row['received_ms'] is not None and row['received_monotonic_ns'] is not None and marker not in seen:distinct.append(row);seen.add(marker)
        for prev,cur in zip(distinct,distinct[1:]):
            elapsedwall=cur['received_ms']-prev['received_ms'];elapsedmono=(cur['received_monotonic_ns']-prev['received_monotonic_ns'])/1e6
            wall_checks.append(abs(elapsedwall-elapsedmono))
    calibrations=[dict(at=e['received_at'],exchange_id=e['exchange_id'],**e['selected_payload']) for e in events if e['source']=='clock_calibration']
    quotes=[d for d in details if d['stream'].startswith('binance:') and d['kind']=='quotes']
    delayed=[d for d in quotes if 'source_age_exceeds_6s' in d['reasons']]
    bad_windows=[]
    target=groups['binance:BTCUSDT:quotes','quotes']
    active=None
    for d in target:
        if not d['usable']:
            if active is None:active=dict(first_bad_sample=d['sampled_at'],samples=[]);bad_windows.append(active)
            active['samples'].append(d)
        elif active is not None:
            active['next_good_sample']=d['sampled_at'];active=None
    for episode in bad_windows:
        start=millis(episode['first_bad_sample']);end=millis(episode['next_good_sample'])
        episode['nearby_rest_failures']=[dict(source=e['source'],received_at=e['received_at'],request_started_at=e.get('request_started_at')) for e in events if e.get('transport')=='rest' and e.get('error') and millis(e['received_at'])>=start-15000 and millis(e.get('request_started_at') or e['received_at'])<=end]
        episode['max_source_age_ms']=max(d['source_age_ms'] or 0 for d in episode['samples'])
        episode['first_bad_to_good_seconds']=(end-start)/1000
    ev=[dict(source=e['source'],received_at=e['received_at'],exchange_id=e['exchange_id'],details=e['selected_payload']) for e in events if e['source'] in ('ws_freshness_watchdog','ws_error','control_retry','control_recovered','clock_calibration')]
    return dict(result='PASS',run_id=summary['run_id'],journal_sha256=digest,records=len(rows),samples_checked=len(samples),market_calls=0,database_connections=0,calibrations=calibrations,connections=connections,timeline=ev,diagnostics=[dict(received_at=e['received_at'],**e['selected_payload']) for e in events if e['source']=='diagnostic_window'],bad_quote_episodes=bad_windows,source_progress_slow_despite_many_messages=slow,sample_details=details,checks=dict(source_age_recomputed_matches_stored_quality=True,active_binance_quote_source_age_failures=sum(d['active'] for d in delayed),active_failures_remaining_with_zero_clock_offset=sum(d['active'] and d['would_exceed_6s_even_with_zero_offset'] for d in delayed),btc_bad_samples_active=sum(not d['usable'] and d['active'] for d in quotes if d['stream']=='binance:BTCUSDT:quotes'),btc_bad_samples_disconnected=sum(not d['usable'] and not d['active'] for d in quotes if d['stream']=='binance:BTCUSDT:quotes'),binance_quote_source_age_failures=len(delayed),failures_remaining_with_zero_clock_offset=sum(d['would_exceed_6s_even_with_zero_offset'] for d in delayed),max_wall_minus_monotonic_delta_ms=max(wall_checks),max_event_minus_transaction_ms=max(d['event_minus_transaction_ms'] for d in quotes if d['event_minus_transaction_ms'] is not None),min_event_minus_transaction_ms=min(d['event_minus_transaction_ms'] for d in quotes if d['event_minus_transaction_ms'] is not None)),limitations=['Compact retains exact checkpoints, selected price changes and window witnesses, not every intermediate source timestamp.','Clock interval is an RTT-based estimate, not a guaranteed physical bound on asymmetric network delay.','Application receipt is after aiohttp frame delivery; earlier OS/TLS/aiohttp buffering and exchange-side delay cannot be separated from retained data.','Small measured DB queue and loop lag do not rule out every transient stall or internal receive buffer backlog.'])

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('capture',type=Path);parser.add_argument('--output',type=Path,required=True);args=parser.parse_args()
    directory=args.capture.resolve()
    assert directory.parent==ROOT/'var/probes','Expected this project capture'
    result=analyze(directory)
    args.output.parent.mkdir(parents=True,exist_ok=True);args.output.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({k:result[k] for k in ['result','run_id','records','samples_checked','market_calls','database_connections','checks']},indent=2))
