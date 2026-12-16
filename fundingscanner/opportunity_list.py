"""Strict contract-turnover admission, separate diagnostics, exact percentage ranking."""
from decimal import Decimal
from itertools import permutations
from .calculations import METADATA_MAX_AGE_MS,number,turnover_admission_value
from .source_policy import CONFIRMED_TURNOVER_STATUSES

def volume_passes(market,now):
    item=market.turnover;value=item.get('value');received=item.get('received_ms')
    return (number(value) and turnover_admission_value(item,now)>Decimal('1000000') and item.get('unit_status') in CONFIRMED_TURNOVER_STATUSES
            and type(received) is int and 0<=now-received<=METADATA_MAX_AGE_MS)

def list_payload(datasets,request,enabled_exchanges=None):
    from .local_card import card_payload
    items=[];diagnostics=[];excluded=[]
    for asset, dataset in datasets.items():
        if dataset is None:
            excluded.append(dict(asset=asset, reason='Нет полного архива этой монеты.'))
            continue
        markets = dataset['markets']
        enabled = [venue for venue in markets if enabled_exchanges is None or venue in enabled_exchanges]
        if len(enabled) < 2:
            excluded.append(dict(asset=asset, reason='Для поиска нужны минимум две включённые биржи.'))
            continue
        eligible = [venue for venue in enabled if volume_passes(markets[venue], dataset['as_of_ms'])]
        if len(eligible) < 2:
            excluded.append(dict(asset=asset, reason='Оборот каждой стороны должен быть подтверждён, актуален и превышать 1 000 000 USDT.'))
            continue
        for long, short in permutations(eligible, 2):
            direction = f'{long}_{short}'
            row = card_payload(dataset, request | {'direction': direction})
            row['id'] = asset + ':' + direction
            usable = row['snapshot_eligible'] and (row['historical'] or row['live_eligible']) and row['sort_value_percent'] is not None
            (items if usable else diagnostics).append(row)
    # Percentages are Decimal, not rounded display strings or browser floats.
    items.sort(key=lambda row:(-row['sort_value_percent'],row['asset'],row['direction']))
    diagnostics.sort(key=lambda row:(row['asset'],row['direction']))
    return dict(items=items,diagnostics=diagnostics,excluded=excluded,
        mode=request.get('mode','combined'),hours=request.get('hours',1),
        historical=all(d.get('historical',True) for d in datasets.values()),
        negative_results_included=True,turnover_min_exclusive='1000000')
