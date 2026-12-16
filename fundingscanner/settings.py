"""Personal settings in existing exchanges rows. No market requests."""
from dataclasses import replace
from decimal import Decimal
import hashlib,json,re
from psycopg.rows import tuple_row
from .calculations import Fees

from .live_card import MARKET_VENUES, VENUES
class SettingsConflict(ValueError):pass

def serialize(rows):
    exchanges={code:dict(enabled=enabled,fee_percent='' if rate is None else format((rate*100).normalize(),'f')) for code,enabled,rate in rows}
    if not set(VENUES) <= set(exchanges) <= set(MARKET_VENUES):raise ValueError('Required exchanges absent')
    revision=hashlib.sha256(json.dumps(exchanges,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    return dict(exchanges=exchanges,revision=revision)

def read_settings(connection,*,lock=False):
    with connection.cursor(row_factory=tuple_row) as c:
        c.execute('SELECT code,enabled_for_search,execution_fee_rate FROM public.exchanges WHERE code=ANY(%s) ORDER BY code'+(' FOR UPDATE' if lock else ''),(list(MARKET_VENUES),))
        return serialize(c.fetchall())

def validate_settings(request):
    from .local_card import fee_input
    if not isinstance(request,dict) or set(request)!={'exchanges','expected_revision'}:raise ValueError('Invalid settings')
    revision=request['expected_revision']
    if not isinstance(revision,str) or not re.fullmatch('[0-9a-f]{64}',revision):raise ValueError('Reload settings first')
    exchanges=request['exchanges']
    if not isinstance(exchanges,dict) or not set(VENUES) <= set(exchanges) <= set(MARKET_VENUES):raise ValueError('Invalid exchange list')
    result={}
    for venue in exchanges:
        row=exchanges[venue]
        if not isinstance(row,dict) or set(row)!={'enabled','fee_percent'} or type(row['enabled']) is not bool:raise ValueError('Invalid exchange settings')
        # Existing decimal parser: UI percent -> stored fraction, blank -> NULL.
        result[venue]=(row['enabled'],fee_input(row['fee_percent']))
    return result,revision

def save_settings(connection,request):
    values,revision=validate_settings(request)
    # Caller commits; row locks protect against two stale browser windows.
    current=read_settings(connection,lock=True)
    if current['revision']!=revision:raise SettingsConflict('Настройки изменены в другом окне. Загрузи сохранённые и повтори изменение.')
    if set(values) != set(current['exchanges']):
        raise SettingsConflict('Список бирж изменился. Загрузи настройки заново.')
    with connection.cursor() as c:
        for venue, (enabled, rate) in values.items():
            c.execute('UPDATE public.exchanges SET enabled_for_search=%s,execution_fee_rate=%s WHERE code=%s',(enabled,rate,venue))
    return read_settings(connection)

def apply_settings(datasets,settings):
    if settings is None:return datasets
    exchanges = settings['exchanges']
    def apply(venue, market):
        if venue not in exchanges:
            return market
        fee = exchanges[venue]['fee_percent']
        return replace(market, fees=Fees.uniform(Decimal(fee) / 100 if fee else None))
    return {asset: dataset | {'markets': {venue: apply(venue, market)
                                          for venue, market in dataset['markets'].items()}}
            for asset, dataset in datasets.items()}

def enabled_venues(settings):
    return set(MARKET_VENUES) if settings is None else {venue for venue,row in settings['exchanges'].items() if row['enabled']}
