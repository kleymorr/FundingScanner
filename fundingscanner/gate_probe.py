"""Finite five-exchange collector with the existing four-exchange profile."""
import argparse
import asyncio
import os

from . import kucoin_probe, okx_probe
from .gate_market import ASSET_INSTRUMENTS, GateMarket
from .kucoin_market import session as market_session
from .model import State


class Probe(kucoin_probe.Probe):
    market_venues = (*kucoin_probe.Probe.market_venues, 'gate')

    def __init__(self, duration):
        super().__init__(duration)
        self.gate = GateMarket(self)
        for asset in ASSET_INSTRUMENTS:
            for kind in ('quotes', 'funding'):
                self.states['gate', asset + 'USDT', kind] = State()

    async def bootstrap(self, http, connection):
        cursor = await connection.execute("SELECT id FROM public.exchanges WHERE code='gate'")
        row = await cursor.fetchone()
        if row is None:
            self.finish_early('gate_catalog_migration_required')
            return
        self.exchanges['gate'] = row[0]
        await super().bootstrap(http, connection)
        if self.stop.is_set():
            return
        async with market_session() as gate_http:
            await asyncio.gather(self.gate.refresh_catalog(gate_http, connection),
                                 self.gate.refresh_clock(gate_http))

    async def controls(self, http):
        async with market_session() as gate_http, asyncio.TaskGroup() as tasks:
            tasks.create_task(super().controls(http))
            if self.gate.instruments:
                tasks.create_task(self.gate.stream(gate_http))
                tasks.create_task(self.gate.funding_and_turnover(gate_http))
                tasks.create_task(self.gate.metadata(gate_http))

    def summary(self, status):
        result = super().summary(status)
        result['gate'] = self.gate.summary()
        return result


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=int, required=True, choices=range(1, 1801), metavar='1..1800')
    args = parser.parse_args()
    return 0 if asyncio.run(okx_probe.run(args.seconds, Probe))['status'] == 'complete' else 2


if __name__ == '__main__':
    raise SystemExit(main())
