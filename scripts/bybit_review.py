"""Review immutable saved captures. No database connections or market requests."""
from __future__ import annotations

import bisect
from collections import Counter, defaultdict
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from fundingscanner.model import State, normalize

ROOT=Path(__file__).resolve().parent.parent
CAPTURES=('20261031T104556_961030Z_0ad29be1','20261101T094015_493226Z_6c6a880c')


def epoch_ms(value):
    return int(datetime.fromisoformat(value).timestamp()*1000)


def digest(path):
    result=hashlib.sha256()
    with path.open('rb') as file:
        for chunk in iter(lambda:file.read(1024*1024),b''):
            result.update(chunk)
    return result.hexdigest()


def canonical(wrapper):
    if wrapper['table']!='observation':
        return None
    row=wrapper['data']
    event=row['selected_payload']
    if event.get('type') in ('source_observation','rejected_source_event'):
        result=dict(event['data'])
        result['stored_seq']=row['seq']
        return result
    if event.get('type')=='value_version':
        if not event['stream'].startswith('bybit:') or not event.get('payload'):
            return None
        raw=event['payload']
        return dict(row,source='bybit_ticker_ws',selected_payload=raw,
                    message_type=raw.get('type'),stored_seq=row['seq'])
    if event.get('type') in ('confirmation','tail_confirmation'):
        return None
    return dict(row,stored_seq=row['seq'])


def compare(rest, changes):
    """Compare the rate already observed at REST receipt; never choose a future update."""
    times=[row['received_ms'] for row in changes]
    index=bisect.bisect_right(times,rest['received_ms'])-1
    previous=changes[index] if index>=0 else None
    following=changes[index+1] if index+1<len(changes) else None
    result=dict(rest)
    result['ws_as_observed_at_receipt']=previous
    result['ws_next_explicit_update']=following
    result['comparable']=bool(previous and previous['next_funding_ms']==rest['next_funding_ms'])
    result['rates_equal']=Decimal(previous['rate'])==Decimal(rest['rate']) if result['comparable'] else None
    result['difference_percentage_points']=str((Decimal(rest['rate'])-Decimal(previous['rate']))*100) if result['comparable'] else None
    result['update_received_during_request']=any(rest['request_started_ms']<=row['received_ms']<=rest['received_ms']
                                                for row in changes)
    # Reproduce the original nearest-explicit-packet comparison, including future packets.
    nearest=min(changes,key=lambda row:abs(row['received_ms']-rest['received_ms']),default=None)
    near=nearest if nearest and abs(nearest['received_ms']-rest['received_ms'])<=2000 else None
    result['nearest_within_2s']=near
    result['nearest_is_future']=near['received_ms']>rest['received_ms'] if near else None
    result['nearest_rates_equal']=Decimal(near['rate'])==Decimal(rest['rate']) if near else None
    return result


def review(path):
    before=digest(path)
    state=defaultdict(State)
    changes=defaultdict(list)
    rests=[]
    metadata={}
    controls={}
    accepted=Counter()
    for line in path.open():
        row=canonical(json.loads(line))
        if not row or row.get('exchange_id')!=2:
            continue
        source=row['source']; raw=row['selected_payload']; symbol=row.get('symbol')
        if source=='instrument':
            metadata[symbol]={key:raw.get(key) for key in
                ('symbol','baseCoin','quoteCoin','settleCoin','contractType','status','isPreListing','fundingInterval')}
        elif source=='bybit_ticker:receipt':
            controls[row['received_at']]=dict(response_time_ms=raw.get('response_time_ms'),
                                           date_header=raw.get('headers',{}).get('Date'))
        elif source=='bybit_ticker':
            rests.append(dict(symbol=symbol,stored_seq=row['stored_seq'],received_at=row['received_at'],
                received_ms=epoch_ms(row['received_at']),request_started_at=row['request_started_at'],
                request_started_ms=epoch_ms(row['request_started_at']),rate=raw['fundingRate'],
                next_funding_ms=int(raw['nextFundingTime']),turnover24h=raw['turnover24h'],
                **controls.get(row['received_at'],{})))
        elif source=='bybit_ticker_ws' and not row.get('error'):
            data=raw['data']; values=normalize('bybit_ticker',data)
            current=state[symbol]
            good,_=current.update(values,raw.get('ts'),epoch_ms(row['received_at']),row['stored_seq'],row['message_type'])
            if not good:
                continue
            accepted[symbol]+=1
            if 'fundingRate' in data:
                changes[symbol].append(dict(rate=data['fundingRate'],received_at=row['received_at'],
                    received_ms=epoch_ms(row['received_at']),source_ms=raw['ts'],stored_seq=row['stored_seq'],
                    message_type=row['message_type'],next_funding_ms=current.values.get('next_funding_ms')))
        elif source in ('ws_error','ws_disconnected') and raw.get('kind')=='all':
            for current in state.values():
                current.disconnect()
    if rests and not changes:
        raise ValueError('No saved Bybit WS funding evidence recognized')
    comparisons=[compare(rest,changes[rest['symbol']]) for rest in rests]
    comparable=[row for row in comparisons if row['comparable']]
    nearest=[row for row in comparisons if row['nearest_within_2s']]
    after=digest(path)
    if before!=after:
        raise RuntimeError('Original capture changed')
    return dict(capture=path.parent.name,sha256_before=before,sha256_after=after,metadata=metadata,
        comparison_counts=dict(rest=len(rests),as_observed_comparable=len(comparable),
            as_observed_equal=sum(row['rates_equal'] for row in comparable),
            as_observed_different=sum(not row['rates_equal'] for row in comparable),
            not_yet_initialized=sum(row['ws_as_observed_at_receipt'] is None for row in comparisons),
            nearest_within_2s=len(nearest),nearest_equal=sum(row['nearest_rates_equal'] for row in nearest),
            nearest_future=sum(row['nearest_is_future'] for row in nearest)),
        explicit_funding_updates=dict(changes),comparisons=comparisons,
        replay_scope='Full original: all selected WS events. Compact: preserved value versions; duplicate receipt evidence is not expanded.',
        interpretation='Comparison is between observations, not a guarantee that REST and WS share one exchange snapshot.')


def main():
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    directory=ROOT/'var/analyses'/f'{stamp}_bybit_semantics'
    directory.mkdir(parents=True,exist_ok=False)
    result=dict(result='PASS',market_requests=0,database_writes=0,
                captures=[review(ROOT/'var/probes'/name/'accepted.jsonl') for name in CAPTURES])
    (directory/'results.json').write_text(json.dumps(result,indent=2,ensure_ascii=False)+'\n')
    print(json.dumps(dict(directory=str(directory),result=result['result'],
        captures=[dict(capture=row['capture'],counts=row['comparison_counts']) for row in result['captures']]),indent=2))


if __name__=='__main__':
    main()
