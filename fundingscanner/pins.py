"""Personal watchlist storage. Caller owns transactions; no market requests."""
from dataclasses import dataclass
from datetime import datetime
import re

from psycopg.rows import tuple_row

@dataclass(frozen=True)
class PinKey:
    asset: str
    long_exchange: str
    short_exchange: str

    def __post_init__(self):
        if not isinstance(self.asset,str) or not re.fullmatch(r'[A-Z0-9]+',self.asset):
            raise ValueError('Asset must be a normalized catalog code, for example BTC')
        for value in (self.long_exchange,self.short_exchange):
            if not isinstance(value,str) or not re.fullmatch(r'[a-z][a-z0-9_]*',value):
                raise ValueError('Exchange must be a catalog code, for example binance')
        if self.long_exchange==self.short_exchange:
            raise ValueError('Long and short exchanges must differ')

    def values(self):return self.asset,self.long_exchange,self.short_exchange

@dataclass(frozen=True)
class PinnedPair:
    key: PinKey
    pinned_at: datetime


def pin(connection,key:PinKey)->PinnedPair:
    """Pin known USDT perpetual venues; duplicate keeps the original timestamp.

    Search enabled flags, turnover, fees and live freshness are deliberately not
    requirements for personal watchlist membership. A known contract is enough;
    membership is not a statement that it is currently tradable or recommended.
    """
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute('''
            INSERT INTO public.pinned_pairs(asset_id,long_exchange_id,short_exchange_id)
            SELECT a.id,l.id,s.id
            FROM public.assets a
            CROSS JOIN public.exchanges l CROSS JOIN public.exchanges s
            WHERE a.code=%s AND l.code=%s AND s.code=%s
              AND EXISTS(SELECT 1 FROM public.contracts c WHERE c.asset_id=a.id
                  AND c.exchange_id=l.id AND c.market_type='perpetual' AND c.settlement_currency='USDT')
              AND EXISTS(SELECT 1 FROM public.contracts c WHERE c.asset_id=a.id
                  AND c.exchange_id=s.id AND c.market_type='perpetual' AND c.settlement_currency='USDT')
            ON CONFLICT(asset_id,long_exchange_id,short_exchange_id)
            DO UPDATE SET pinned_at=public.pinned_pairs.pinned_at
            RETURNING pinned_at
        ''',key.values())
        row=cursor.fetchone()
    if row is None:raise ValueError('Both USDT perpetual contracts must already exist in the verified catalog')
    return PinnedPair(key,row[0])


def unpin(connection,key:PinKey)->bool:
    """Remove only this directed watchlist membership; never delete market history."""
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute('''
            DELETE FROM public.pinned_pairs p
            USING public.assets a,public.exchanges l,public.exchanges s
            WHERE p.asset_id=a.id AND p.long_exchange_id=l.id AND p.short_exchange_id=s.id
              AND a.code=%s AND l.code=%s AND s.code=%s
            RETURNING 1
        ''',key.values())
        return cursor.fetchone() is not None


def list_pins(connection)->list[PinnedPair]:
    """Return all memberships even when venues are disabled or data is missing."""
    with connection.cursor(row_factory=tuple_row) as cursor:
        cursor.execute('''
            SELECT a.code,l.code,s.code,p.pinned_at
            FROM public.pinned_pairs p
            JOIN public.assets a ON a.id=p.asset_id
            JOIN public.exchanges l ON l.id=p.long_exchange_id
            JOIN public.exchanges s ON s.id=p.short_exchange_id
            ORDER BY p.pinned_at,a.code,l.code,s.code
        ''')
        return [PinnedPair(PinKey(*row[:3]),row[3]) for row in cursor.fetchall()]
