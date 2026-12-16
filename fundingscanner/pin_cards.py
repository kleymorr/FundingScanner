"""Watchlist projection independent of discovery admission. No market requests."""
from copy import deepcopy
from .opportunity_list import volume_passes
from .live_card import VENUES


def pinned_payload(pins,datasets,request,archives=None,enabled_exchanges=None):
    from .local_card import card_payload, supports_direction
    if not isinstance(request,dict) or set(request)-{'hours','mode','fees'}:
        raise ValueError('Unknown watchlist view parameters')
    # Validate options even when the watchlist is empty.
    card_payload(next(iter(datasets.values())),request)
    rows=[]
    for pin in pins:
        key=pin.key;direction=key.long_exchange+'_'+key.short_exchange
        identity=dict(id=key.asset+':'+direction,asset=key.asset,direction=direction,
                      long_exchange=key.long_exchange,short_exchange=key.short_exchange,
                      pinned_at=pin.pinned_at.isoformat(),pinned=True)
        if key.asset not in datasets or not supports_direction(key.asset, direction):
            rows.append(identity|dict(detail_supported=False,legs=[],data_status='unavailable',score=None,
                notices=['Это сочетание сохранено, но ещё не поддерживается текущим интерфейсом.'],search_filter_pass=False))
            continue
        dataset=datasets[key.asset];origin='live_cache'
        # Missing IPC must not erase last known values or turn an archive fresh.
        if {key.long_exchange, key.short_exchange} <= set(VENUES) and not any(m.quotes.values for m in dataset['markets'].values()) and archives and key.asset in archives:
            saved=deepcopy(archives[key.asset]);origin='archive_fallback'
            saved.update(as_of_ms=dataset['as_of_ms'],historical=False,
                         collector_status='unavailable',cache_reason='archive_fallback',published_ms=None)
            for m in saved['markets'].values():m.quotes.disconnect();m.funding.disconnect()
            dataset=saved
        row=card_payload(dataset,request|{'direction':direction})
        row.update(identity,detail_supported=True,data_origin=origin,
                   search_filter_pass=all(venue in dataset['markets'] and volume_passes(dataset['markets'][venue], dataset['as_of_ms'])
                                          for venue in (key.long_exchange, key.short_exchange)))
        if not row['search_filter_pass']:
            row['notices'].append('Не соответствует фильтру оборота общего списка.')
        if origin=='archive_fallback':row['notices'].insert(0,'Последние доступные значения из завершённого архива. Обновления недоступны.')
        row['search_enabled']=enabled_exchanges is None or {key.long_exchange,key.short_exchange}.issubset(enabled_exchanges)
        if not row['search_enabled']:row['notices'].append('Биржа выключена для общего поиска. Закрепление сохранено.')
        rows.append(row)
    return dict(items=rows,scope='personal_watchlist',hours=request.get('hours',1),mode=request.get('mode','combined'))
