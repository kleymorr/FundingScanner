"""Batched public bootstrap for the configured perpetual contracts; no independent runner."""
from .probe import select

async def initial_get(probe,session,venue,source,path,params=None,weight=0,special=False):
    """Same bounded transient policy as refreshes; mandatory startup data stays mandatory."""
    result=await probe.control_get(session,venue,source,path,params,weight,special)
    if result is None and not probe.stop.is_set():
        probe.finish_early(venue+':bootstrap_unavailable:'+source)
    return result

async def batch_values(probe,session,source,path,weight,*,control=False):
    fetch=probe.control_get if control else lambda *args,**kwargs: initial_get(probe,*args,**kwargs)
    result=await fetch(session,'binance',source,path,weight=weight)
    if result:
        if not isinstance(result[0],list):
            probe.finish_early('batch_response_not_array');return
        probe.rest_values('binance',source,result)

async def bootstrap(p,session,connection):
    result=await initial_get(p,session,'binance','exchange_info','/fapi/v1/exchangeInfo',weight=1)
    if result:
        for item in result[0].get('symbols',[]):
            if item.get('symbol') in p.symbols:
                await p.register(connection,'binance',select(item,('symbol','baseAsset','quoteAsset','marginAsset','contractType','status','quantityPrecision')),result[1])
    cursor='';seen=set()
    for _ in range(3):
        result=await initial_get(p,session,'bybit','instruments','/v5/market/instruments-info',dict(category='linear',limit=1000,**({'cursor':cursor} if cursor else {})))
        if not result:break
        body=result[0].get('result',{})
        for item in body.get('list',[]):
            if item.get('symbol') in p.symbols:
                await p.register(connection,'bybit',select(item,('symbol','baseCoin','quoteCoin','settleCoin','contractType','status','isPreListing','fundingInterval')),result[1])
        cursor=body.get('nextPageCursor','')
        if not cursor:break
        if cursor in seen:p.finish_early('repeated_instrument_cursor');return
        seen.add(cursor)
    if cursor:p.finish_early('instrument_pagination_limit');return
    if len(p.contracts)!=2*len(p.symbols):
        p.finish_early('not_all_selected_contracts_verified');return
    for venue,path in [('binance','/fapi/v1/time'),('bybit','/v5/market/time')]:
        p.clock_result(venue,await initial_get(p,session,venue,'server_time',path,weight=1 if venue=='binance' else 0))
    await p.funding_info(session,control=True)
    if p.binance_info is None and not p.stop.is_set():
        p.finish_early('binance:bootstrap_unavailable:funding_info')
    if p.stop.is_set():return
    for source,path,weight in [('binance_book','/fapi/v1/ticker/bookTicker',5),('binance_premium','/fapi/v1/premiumIndex',10),('binance_turnover','/fapi/v1/ticker/24hr',40)]:
        await batch_values(p,session,source,path,weight)
    for symbol in p.symbols:
        if p.intervals.get(('binance',symbol), {}).get('origin') == 'explicit_api':
            continue
        result=await initial_get(p,session,'binance','funding_history','/fapi/v1/fundingRate',{'symbol':symbol,'limit':3},None,True)
        if result:
            p.binance_history[symbol]=[select(row,('symbol','fundingTime','fundingRate','rateType')) for row in result[0] if row.get('symbol')==symbol]
            p.set_interval(symbol)
    p.rest_values('bybit','bybit_ticker',await initial_get(p,session,'bybit','bybit_ticker','/v5/market/tickers',{'category':'linear'}))
