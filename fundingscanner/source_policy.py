"""Versioned source interpretation; old captures retain their original evidence."""

SOURCE_POLICY_VERSION = 2
BYBIT_TURNOVER_FAQ = 'https://bybit-exchange.github.io/docs/faq#what-is-the-difference-between-turnover-and-volume'
CONFIRMED_TURNOVER_STATUSES = frozenset(('quote_asset_confirmed','quote_asset_confirmed_bybit_faq'))


def turnover_evidence(venue, value, received_ms, *, policy_version=1, verified_usdt=False):
    if type(policy_version) is not int or policy_version not in (1,2):
        raise ValueError('Unsupported source policy version')
    result = dict(value=value,received_ms=received_ms)
    if policy_version==1:
        result['unit_status']='quote_asset_confirmed' if venue=='binance' else 'inferred_USDT_needs_crosscheck'
    elif not verified_usdt:
        result['unit_status']='contract_unit_unconfirmed'
    elif venue=='binance':
        result['unit_status']='quote_asset_confirmed'
    elif venue=='bybit':
        result.update(unit_status='quote_asset_confirmed_bybit_faq',currency='USDT',unit_evidence=BYBIT_TURNOVER_FAQ)
    else:
        result['unit_status']='exchange_unit_unconfirmed'
    return result
