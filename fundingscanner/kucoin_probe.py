"""Finite four-exchange collector using the stable Binance/Bybit and OKX paths."""
import argparse
import asyncio
from functools import partial
import os

from . import okx_probe
from .kucoin_market import ASSET_INSTRUMENTS, KucoinMarket, session
from .kucoin_ws import KucoinQuotes
from .model import State


class Probe(okx_probe.Probe):
    market_venues = (*okx_probe.Probe.market_venues, 'kucoin')

    def __init__(self, duration, *, kucoin_quotes='websocket'):
        super().__init__(duration)
        self.kucoin_quote_transport = kucoin_quotes
        self.limits['kucoin_quote_transport'] = kucoin_quotes
        self.kucoin = KucoinMarket(self)
        self.kucoin_ws = KucoinQuotes(self)
        for asset in ASSET_INSTRUMENTS:
            for kind in ('quotes', 'funding'):
                self.states['kucoin', asset + 'USDT', kind] = State()

    async def bootstrap(self, http, connection):
        cursor = await connection.execute("SELECT id FROM public.exchanges WHERE code='kucoin'")
        row = await cursor.fetchone()
        if row is None:
            self.finish_early('kucoin_catalog_migration_required')
            return
        self.exchanges['kucoin'] = row[0]
        await super().bootstrap(http, connection)
        if self.stop.is_set():
            return
        async with session() as kucoin_http:
            await self.kucoin.refresh_contracts(kucoin_http, connection)
            await self.kucoin.refresh_clock(kucoin_http)

    async def controls(self, http):
        async with session() as kucoin_http, asyncio.TaskGroup() as group:
            group.create_task(super().controls(http))
            if any(venue == 'kucoin' for venue, _ in self.contracts):
                rest_quotes = self.kucoin_quote_transport == 'rest'
                group.create_task(self.kucoin.run(kucoin_http, rest_quotes=rest_quotes))
                if not rest_quotes:
                    group.create_task(self.kucoin_ws.run(kucoin_http))

    def summary(self, status):
        result = super().summary(status)
        result['kucoin'] = dict(
            contracts=sorted(ASSET_INSTRUMENTS[symbol[:-4]] for venue, symbol in self.contracts if venue == 'kucoin'),
            http_attempts=dict(self.kucoin.attempts), errors=dict(self.kucoin.errors),
            blocked_sources=sorted(self.kucoin.blocked),
            quote_transport=self.kucoin_quote_transport,
            websocket=self.kucoin_ws.summary())
        return result


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=int, required=True, choices=range(1, 1801), metavar='1..1800')
    parser.add_argument('--kucoin-quotes', choices=('websocket', 'rest'), default='websocket',
                        help='KuCoin quote transport (default: websocket)')
    args = parser.parse_args()
    factory = partial(Probe, kucoin_quotes=args.kucoin_quotes)
    return 0 if asyncio.run(okx_probe.run(args.seconds, factory))['status'] == 'complete' else 2


if __name__ == '__main__':
    raise SystemExit(main())
