"""Finite three-exchange collector based on the preserved stable profile."""
import argparse
import asyncio
from datetime import datetime, timezone
import os
import signal
import time

from . import stable_probe as stable
from .collector_control import CollectorControl
from .model import State, market_quality
from .okx_catalog import INSTRUMENTS
from .okx_market import OkxMarket, contract_units
from .scope import BASELINE_SYMBOLS


async def register_contract(connection, exchange_id, instrument, asset, units, received):
    cursor = await connection.execute(
        'INSERT INTO public.contracts(exchange_id,asset_id,exchange_symbol,base_units_per_contract,verified_at) '
        'SELECT %s,id,%s,%s,%s FROM public.assets WHERE code=%s '
        'ON CONFLICT(exchange_id,exchange_symbol) DO UPDATE SET verified_at=EXCLUDED.verified_at, '
        'base_units_per_contract=EXCLUDED.base_units_per_contract WHERE contracts.asset_id=EXCLUDED.asset_id RETURNING id',
        (exchange_id, instrument, units, received, asset))
    row = await cursor.fetchone()
    return row[0] if row else None


class Probe(stable.Probe):
    market_venues = ('binance', 'bybit', 'okx')

    def __init__(self, duration):
        super().__init__(duration, 'latest')
        extra_history_requests = len(self.symbols) - len(BASELINE_SYMBOLS)
        self.limits['planned_http_attempts'] += extra_history_requests
        self.limits['http_attempts_max'] += extra_history_requests
        self.okx = OkxMarket(self)
        self.limits['market_venues'] = list(self.market_venues)
        self.limits['quote_checkpoint_scope'] = 'per_venue'
        for asset in INSTRUMENTS.values():
            for kind in ('quotes', 'funding'):
                self.states['okx', asset + 'USDT', kind] = State()

    async def bootstrap(self, session, connection):
        exchange = await connection.execute("SELECT id FROM public.exchanges WHERE code='okx'")
        row = await exchange.fetchone()
        if row is None:
            self.finish_early('okx_catalog_migration_required')
            return
        self.exchanges['okx'] = row[0]
        await super().bootstrap(session, connection)
        result = await self.okx.get(session, 'instruments', '/public/instruments', {'instType': 'SWAP'})
        if result is None:
            return
        rows, received_ms, _, _ = result
        received = datetime.fromtimestamp(received_ms / 1000, timezone.utc)
        for item in rows:
            if not isinstance(item, dict) or not isinstance(item.get('instId'), str) or item['instId'] not in INSTRUMENTS:
                continue
            instrument = item['instId']
            asset = INSTRUMENTS[instrument]
            try:
                units = contract_units(item)
            except (ValueError, TypeError, KeyError, ArithmeticError):
                self.okx.errors['instruments:invalid_contract'] += 1
                continue
            contract_id = await register_contract(connection, self.exchanges['okx'], instrument, asset,
                                                  units, received)
            if contract_id is not None:
                self.contracts['okx', asset + 'USDT'] = contract_id
            else:
                self.okx.errors['instruments:catalog_mismatch'] += 1

    async def controls(self, session):
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(super().controls(session))
            if self.okx.instruments:
                tasks.create_task(self.okx.run(session))

    async def samples(self, kind, period):
        target = time.monotonic() + period
        while not self.stop.is_set() and self.left() > 0:
            await asyncio.sleep(max(0, target - time.monotonic()))
            if self.stop.is_set() or self.left() <= 0:
                return
            now = stable.utcnow()
            now_ms = int(now.timestamp() * 1000)
            for (venue, symbol), contract in self.contracts.items():
                state = self.states[venue, symbol, kind]
                reasons = market_quality(venue, state, kind, now_ms, self.clock.get(venue, {}))
                if kind == 'funding':
                    interval = self.intervals.get((venue, symbol), {})
                    if not interval.get('minutes') or interval.get('origin') in ('unconfirmed', 'conflict_or_missing'):
                        reasons.append('funding_interval_unconfirmed')
                    if now_ms - interval.get('checked_ms', 0) > 90_000:
                        reasons.append('interval_confirmation_older_than_90s')
                # These counts are per source. The 3s gap is checked for each
                # actual pair by calculate(), where the other venue is known.
                self.emit(dict(contract_id=contract, sampled_at=now, kind=kind, usable=not reasons,
                               reasons=reasons, state=state.export()), 'sample')
            if self.card_publisher:
                self.card_publisher.capture(self, kind)
            target = max(target + period, time.monotonic() + 0.01)

    def summary(self, status):
        result = super().summary(status)
        result['quote_checkpoint_scope'] = 'per_venue'
        result['okx'] = dict(contracts=list(self.okx.instruments),
                             http_attempts=dict(self.okx.attempts), errors=dict(self.okx.errors))
        return result


async def run(seconds, probe_type=Probe):
    stable.dbtool.verify_identity()
    with CollectorControl(stable.ROOT / '.local') as control:
        probe = probe_type(seconds)
        control.publish(probe)
        task = asyncio.current_task()
        loop = asyncio.get_running_loop()
        signals = (signal.SIGINT, signal.SIGTERM)
        for sig in signals:
            loop.add_signal_handler(sig, task.cancel)
        watcher = asyncio.create_task(control.watch(probe))
        try:
            return await probe.execute()
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)
            for sig in signals:
                loop.remove_signal_handler(sig)


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=int, required=True, choices=range(1, 1801), metavar='1..1800')
    args = parser.parse_args()
    return 0 if asyncio.run(run(args.seconds))['status'] == 'complete' else 2


if __name__ == '__main__':
    raise SystemExit(main())
