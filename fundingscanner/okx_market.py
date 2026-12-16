"""Public OKX data for the reviewed USDT perpetual scope."""
import asyncio
from collections import Counter
from decimal import Decimal
import json
import time

import aiohttp

from .okx_catalog import INSTRUMENTS

BASE_URL = 'https://www.okx.com/api/v5'
BAR_MS = 15 * 60_000
TURNOVER_DOC = 'https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks'


def decimal(value):
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError('Invalid decimal')
    return number


def timestamp(value):
    if type(value) not in (str, int) or not str(value).isascii() or not str(value).isdigit():
        raise ValueError('Invalid timestamp')
    result = int(value)
    if not 0 < result < 10**15:
        raise ValueError('Invalid timestamp')
    return result


def contract_units(row):
    instrument = row['instId']
    asset = INSTRUMENTS[instrument]
    base = 'PEPE' if asset == '1000PEPE' else asset
    if (row.get('instType'), row.get('state'), row.get('ctType'), row.get('settleCcy'),
        row.get('uly'), row.get('ctValCcy')) != ('SWAP', 'live', 'linear', 'USDT', base + '-USDT', base):
        raise ValueError('Contract identity is not confirmed')
    units = decimal(row['ctVal']) * decimal(row['ctMult'])
    if units <= 0:
        raise ValueError('Invalid contract size')
    return units / price_factor(asset)


def price_factor(asset):
    return 1000 if asset == '1000PEPE' else 1


def quote(row, asset):
    if row['instType'] != 'SWAP':
        raise ValueError('Unexpected instrument type')
    values = {'bid': decimal(row['bidPx']) * price_factor(asset),
              'ask': decimal(row['askPx']) * price_factor(asset)}
    if not 0 < values['bid'] <= values['ask']:
        raise ValueError('Invalid bid and ask')
    return timestamp(row['ts']), values


def funding(row):
    if row['instType'] != 'SWAP' or row['method'] != 'current_period':
        raise ValueError('Unexpected funding method')
    source = timestamp(row['ts'])
    settlement = timestamp(row['fundingTime'])
    interval, remainder = divmod(timestamp(row['nextFundingTime']) - settlement, 60_000)
    if not 0 < interval <= 1440 or remainder or settlement <= source:
        raise ValueError('Invalid funding schedule')
    return source, {'funding_rate': decimal(row['fundingRate']), 'next_funding_ms': settlement}, interval


def turnover(rows, received_ms, clock):
    """96 closed bars for display, and a conservative in-window amount for the filter."""
    bars = {}
    for row in rows:
        if len(row) != 9 or row[8] != '1':
            continue
        start = timestamp(row[0])
        value = decimal(row[7])
        if start % BAR_MS or start in bars or value < 0:
            raise ValueError('Invalid quote volume bars')
        bars[start] = value
    end = max(bars) + BAR_MS if bars else 0
    starts = range(end - 96 * BAR_MS, end, BAR_MS)
    if not all(start in bars for start in starts):
        raise ValueError('Incomplete 24-hour quote volume window')
    earliest_now = received_ms + clock['offset_ms'] - clock['uncertainty_ms']
    latest_now = received_ms + clock['offset_ms'] + clock['uncertainty_ms']
    if end > earliest_now or latest_now - end >= 2 * BAR_MS:
        raise ValueError('Unconfirmed turnover window')
    # Subtract up to two leading bars so all retained volume is within the last
    # 24 hours. The reader also checks when that lower bound expires.
    first = end - 94 * BAR_MS
    return dict(value=sum(bars[start] for start in starts), received_ms=received_ms,
                unit_status='quote_asset_confirmed', currency='USDT', unit_evidence=TURNOVER_DOC,
                window_start_ms=end - 96 * BAR_MS, window_end_ms=end,
                admission_floor=sum(bars[start] for start in range(first, end, BAR_MS)),
                admission_expires_ms=int(first + 96 * BAR_MS - clock['offset_ms'] - clock['uncertainty_ms']))


class OkxMarket:
    def __init__(self, probe):
        self.probe = probe
        self.attempts = Counter()
        self.errors = Counter()
        self.blocked = False

    async def get(self, session, source, path, params=None):
        if self.blocked or self.probe.stop.is_set() or self.probe.left() <= 0:
            return None
        sent = time.time_ns() / 1e6
        started = time.monotonic()
        self.attempts[source] += 1
        try:
            timeout = aiohttp.ClientTimeout(total=min(4, self.probe.left()))
            async with session.get(BASE_URL + path, params=params, timeout=timeout, allow_redirects=False) as response:
                if response.status in (403, 429, 451):
                    self.blocked = True
                if response.status != 200:
                    self.errors[f'{source}:http_{response.status}'] += 1
                    return None
                raw = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    raw.extend(chunk)
                    if len(raw) > 2**21:
                        raise ValueError('Response too large')
                body = json.loads(raw)
                if body['code'] in ('50011', '50040'):
                    self.blocked = True
                if body['code'] != '0' or not isinstance(body['data'], list):
                    self.errors[f'{source}:api_error'] += 1
                    return None
                received = time.time_ns() / 1e6
                return body['data'], int(received), (sent + received) / 2, (time.monotonic() - started) * 1000
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, TypeError) as exc:
            self.errors[f'{source}:{type(exc).__name__}'] += 1
            return None

    async def refresh_clock(self, session):
        result = await self.get(session, 'clock', '/public/time')
        if result is None:
            self.probe.clock.pop('okx', None)
            return
        rows, _, midpoint, rtt = result
        try:
            offset = timestamp(rows[0]['ts']) - midpoint
            self.probe.clock['okx'] = dict(offset_ms=offset, uncertainty_ms=rtt / 2 + 1, rtt_ms=rtt)
        except (ValueError, IndexError, KeyError, TypeError):
            self.probe.clock.pop('okx', None)
            self.errors['clock:invalid'] += 1

    @property
    def instruments(self):
        return {instrument: asset + 'USDT' for instrument, asset in INSTRUMENTS.items()
                if ('okx', asset + 'USDT') in self.probe.contracts}

    async def refresh_market(self, session, kind):
        path, params = ('/market/tickers', {'instType': 'SWAP'}) if kind == 'quotes' else (
            '/public/funding-rate', {'instId': 'ANY'})
        result = await self.get(session, kind, path, params)
        if result is None:
            return
        rows, received, _, _ = result
        instruments = self.instruments
        for row in rows:
            if not isinstance(row, dict) or type(row.get('instId')) is not str:
                continue
            symbol = instruments.get(row['instId'])
            if symbol is None:
                continue
            try:
                if kind == 'quotes':
                    source, values = quote(row, symbol[:-4])
                else:
                    source, values, interval = funding(row)
                state = self.probe.states['okx', symbol, kind]
                if state.source_ms == source and state.values != values:
                    raise ValueError('Conflicting data for the same source time')
                seq = self.probe.observation('okx', 'okx_' + kind, {'ts': source}, symbol=symbol, values=values)
                if seq is None:
                    return
                accepted, _ = state.update(values, source, received, seq, 'event')
                if accepted and kind == 'funding':
                    self.probe.intervals['okx', symbol] = dict(minutes=interval, checked_ms=received, origin='explicit_api')
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.errors[kind + ':invalid_row'] += 1

    async def refresh_turnover(self, session):
        await self.refresh_clock(session)
        clock = self.probe.clock.get('okx')
        if not clock:
            return
        async def refresh(instrument, symbol):
            result = await self.get(session, 'turnover', '/market/candles',
                                    {'instId': instrument, 'bar': '15m', 'limit': '100'})
            if result:
                rows, received, _, _ = result
                try:
                    self.probe.turnover['okx', symbol] = turnover(rows, received, clock)
                except (ValueError, KeyError, TypeError, ArithmeticError):
                    self.errors['turnover:invalid_window'] += 1
        # Leave a connection slot for the more frequent quote and funding queries.
        for instrument, symbol in self.instruments.items():
            await refresh(instrument, symbol)

    async def run(self, session):
        async def loop(refresh, period):
            while not self.blocked and not self.probe.stop.is_set() and self.probe.left() > 0:
                started = time.monotonic()
                await refresh()
                await asyncio.sleep(max(0, started + period - time.monotonic()))
        async with asyncio.TaskGroup() as group:
            group.create_task(loop(lambda: self.refresh_market(session, 'quotes'), 2))
            group.create_task(loop(lambda: self.refresh_market(session, 'funding'), 2))
            group.create_task(loop(lambda: self.refresh_turnover(session), 60))
