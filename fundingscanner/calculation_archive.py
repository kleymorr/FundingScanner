"""Historical PostgreSQL input adapter. SELECT only; never changes source records.

The adapter explicitly applies interpretation v2 to a COPY of archived turnover
evidence after verifying the saved instrument identity. Old evidence is retained.
"""
from copy import deepcopy
from datetime import datetime, timezone
from itertools import groupby

from .calculations import Market, Fees
from .compact import decode_values
from .model import State
from .recording import decode_stored
from .source_policy import turnover_evidence


def epoch_ms(value):
    if isinstance(value,str):
        value=datetime.fromisoformat(value)
    if value.tzinfo is None:
        raise ValueError('UTC-aware timestamp required')
    delta=value-datetime(1970,1,1,tzinfo=timezone.utc)
    return (delta.days*86400+delta.seconds)*1000+delta.microseconds//1000


def identity_confirmed(contract,payload):
    if contract['base_units_per_contract']!=1 or contract['settlement_currency']!='USDT' or contract['market_type']!='perpetual':
        return False
    if contract['exchange']=='binance':
        return (payload.get('symbol')==contract['symbol'] and payload.get('baseAsset')==contract['asset'] and
                payload.get('quoteAsset')==payload.get('marginAsset')=='USDT' and
                payload.get('contractType')=='PERPETUAL' and payload.get('status')=='TRADING')
    if contract['exchange']=='bybit':
        return (payload.get('symbol')==contract['symbol'] and payload.get('baseCoin')==contract['asset'] and
                payload.get('quoteCoin')==payload.get('settleCoin')=='USDT' and
                payload.get('contractType')=='LinearPerpetual' and payload.get('status')=='Trading' and
                payload.get('isPreListing') is False)
    return False


def restore_state(payload):
    return State(values=decode_values(payload['values']),evidence=deepcopy(payload['evidence']),
                 changed_at=deepcopy(payload['observed_changed_ms']),
                 source_ms=payload['state_validated_source_ms'],received_ms=payload['last_received_ms'],
                 active=payload['active'],initialized=payload['initialized'],
                 response_ms=payload.get('http_response_ms'))


def archive_frames(wrappers, contracts):
    """Yield only completed historical frames at saved sample times, with no lookahead.

    quotes/funding have separate cadences: the latest already sampled reading of
    each kind is used and must be revalidated at the frame time by calculate().
    """
    wrappers=sorted(wrappers,key=lambda wrapper:wrapper['data']['seq'])
    decoded=iter(decode_stored(wrappers))
    clocks={}; instruments={}; readings=[]
    for wrapper in wrappers:
        row=wrapper['data']
        if wrapper['table']=='observation':
            raw=row['selected_payload']
            if raw.get('type')=='source_observation':
                row=raw['data']; raw=row['selected_payload']
            if row['source']=='clock_calibration':
                # Historical records include exchange_id, contracts identify its venue.
                venues={c['exchange'] for c in contracts.values() if c['exchange_id']==row['exchange_id']}
                for venue in venues:
                    clocks[venue]=deepcopy(raw)
            elif row['source']=='instrument':
                instruments[row['contract_id']]=deepcopy(raw)
            continue
        if row['contract_id'] not in contracts:
            raise ValueError('Sample contract is absent from verified catalog')
        if row['storage_format']==2:
            restored=next(decoded)
            clock=deepcopy(row['state']['context']['clock'])
        elif row['storage_format']==1:
            restored=row
            clock=deepcopy(clocks.get(contracts[row['contract_id']]['exchange'],{}))
        else:
            raise ValueError('Unsupported storage format')
        readings.append(dict(time_ms=epoch_ms(row['sampled_at']),contract_id=row['contract_id'],kind=row['kind'],
                             payload=deepcopy(restored['state']),clock=clock,
                             instrument=deepcopy(instruments.get(row['contract_id'],{}))))
    latest={}
    for now,group in groupby(sorted(readings,key=lambda item:item['time_ms']),key=lambda item:item['time_ms']):
        for reading in group:
            latest[reading['contract_id'],reading['kind']]=reading
        markets=[]
        for contract_id,contract in contracts.items():
            quotes=latest.get((contract_id,'quotes')); funding=latest.get((contract_id,'funding'))
            if quotes is None or funding is None:
                continue
            valid=identity_confirmed(contract,quotes['instrument']) and identity_confirmed(contract,funding['instrument'])
            old=deepcopy(quotes['payload'].get('turnover',{}))
            value=old.get('value')
            typed=decode_values({'turnover_usdt':value})['turnover_usdt'] if value is not None else None
            turnover=turnover_evidence(contract['exchange'],typed,old.get('received_ms'),
                                       policy_version=2,verified_usdt=valid)
            turnover['captured_unit_status']=old.get('unit_status')
            turnover['interpretation_version']=2
            markets.append(Market(contract['exchange'],contract['asset'],contract['symbol'],valid,
                restore_state(quotes['payload']),restore_state(funding['payload']),quotes['clock'],funding['clock'],
                deepcopy(funding['payload'].get('interval',{})),turnover,
                Fees.uniform(contract['execution_fee_rate']),historical=True))
        if markets:
            yield now,markets
