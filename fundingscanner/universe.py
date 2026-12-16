"""Offline, deterministic candidate selection; does not change active contracts."""
from decimal import Decimal, InvalidOperation


def amount(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result > 1000000 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def rank_candidates(binance_info, bybit_info, binance_tickers, bybit_tickers, count=10):
    """Rank common USDT perpetuals by their weaker venue's 24h USDT turnover.

    Exact symbol AND base asset matching is required. Multiplier symbols are
    retained literally, never silently mapped to an unscaled token.
    """
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError('count must be a positive integer')
    def index(rows):
        result = {}
        for row in rows:
            symbol = row.get('symbol')
            if symbol in result:
                raise ValueError('duplicate symbol: '+str(symbol))
            if symbol:
                result[symbol] = row
        return result
    bi = index(binance_info)
    yi = index(bybit_info)
    bt = index(binance_tickers)
    yt = index(bybit_tickers)
    candidates = []
    for symbol in sorted(bi.keys() & yi.keys() & bt.keys() & yt.keys()):
        b, y = bi[symbol], yi[symbol]
        if not (b.get('contractType') == 'PERPETUAL' and b.get('status') == 'TRADING'
                and b.get('quoteAsset') == b.get('marginAsset') == 'USDT'
                and y.get('contractType') == 'LinearPerpetual' and y.get('status') == 'Trading'
                and y.get('quoteCoin') == y.get('settleCoin') == 'USDT'
                and b.get('baseAsset') == y.get('baseCoin') and b.get('baseAsset')
                and symbol == b['baseAsset']+'USDT'):
            continue
        bv, yv = amount(bt[symbol].get('quoteVolume')), amount(yt[symbol].get('turnover24h'))
        if bv is None or yv is None:
            continue
        candidates.append({'symbol':symbol, 'base_asset':b['baseAsset'],
            'binance_turnover_usdt':str(bv), 'bybit_turnover_usdt':str(yv),
            'ranking_turnover_usdt':str(min(bv,yv)),
            'binance_ticker_close_ms':bt[symbol].get('closeTime'),
            'bybit_funding_interval_minutes':y.get('fundingInterval')})
    candidates.sort(key=lambda r:(-Decimal(r['ranking_turnover_usdt']),r['symbol']))
    return candidates[:count]
