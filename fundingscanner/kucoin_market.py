"""Bounded, batched public market data for KuCoin USDT perpetual futures."""
import asyncio
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
import json
import ssl
import time

import aiohttp
import certifi

from .okx_market import decimal, timestamp
from .scope import ASSETS

FUTURES = 'https://api-futures.kucoin.com'
FUNDING = 'https://api.kucoin.com/api/ua/v2/market/funding-rate'
TURNOVER_DOC = 'https://www.kucoin.com/docs-new/rest/futures-trading/market-data/get-all-symbols'
BASES = {'BTC': 'XBT', '1000PEPE': 'PEPE'}
ASSET_INSTRUMENTS = {asset: BASES.get(asset, asset) + 'USDTM' for asset in ASSETS}
INSTRUMENTS = {symbol: asset for asset, symbol in ASSET_INSTRUMENTS.items()}


def price_factor(asset):
    return 1000 if asset == '1000PEPE' else 1


def contract_units(row, asset):
    if (row['symbol'] != ASSET_INSTRUMENTS[asset]
        or row['baseCurrency'] != BASES.get(asset, asset)
        or row['quoteCurrency'] != 'USDT' or row['settleCurrency'] != 'USDT'
        or row['type'] != 'FFWCSX' or row['isInverse'] is not False
        or row['status'] != 'Open' or row['expireDate'] is not None):
        raise ValueError('Contract identity is not confirmed')
    units = decimal(row['multiplier'])
    if units <= 0:
        raise ValueError('Invalid contract size')
    return units / price_factor(asset)


def quote(row, asset):
    ns = row['ts']
    if type(ns) is not int or not 10**18 <= ns < 10**19:
        raise ValueError('Invalid nanosecond exchange time')
    bid = decimal(row['bestBidPrice']) * price_factor(asset)
    ask = decimal(row['bestAskPrice']) * price_factor(asset)
    if not 0 < bid <= ask:
        raise ValueError('Invalid bid or ask')
    return ns // 1_000_000, {'bid': bid, 'ask': ask}


def funding(row, response_ms):
    settlement = timestamp(row['fundingTime'])
    interval, remainder = divmod(timestamp(row['currentGranularity']), 60_000)
    if not 0 < interval <= 1440 or remainder or not 0 < settlement - response_ms <= interval * 60_000 + 1000:
        raise ValueError('Invalid funding schedule')
    return {'funding_rate': decimal(row['nextFundingRate']), 'next_funding_ms': settlement}, interval


def session():
    connector = aiohttp.TCPConnector(ssl=ssl.create_default_context(cafile=certifi.where()),
                                     limit=4, limit_per_host=2)
    return aiohttp.ClientSession(connector=connector, trust_env=False,
                                 headers={'User-Agent': 'FundingScanner/0.1', 'Cache-Control': 'no-cache'})


class KucoinMarket:
    def __init__(self, probe):
        self.probe = probe
        self.attempts = Counter()
        self.errors = Counter()
        self.blocked = set()

    async def get(self, http, source, url, params=None):
        if source in self.blocked or self.probe.stop.is_set() or self.probe.left() <= 0:
            return None
        start = time.monotonic()
        sent = time.time_ns() / 1e6
        self.attempts[source] += 1
        try:
            timeout = aiohttp.ClientTimeout(total=min(4, self.probe.left()))
            async with http.get(url, params=params, timeout=timeout, allow_redirects=False) as response:
                if response.status in (403, 429, 451):
                    self.blocked.add(source)
                response.raise_for_status()
                raw = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    raw.extend(chunk)
                    if len(raw) > 2**22:
                        raise ValueError('Response too large')
                received = time.time_ns() / 1e6
                body = json.loads(raw, parse_float=Decimal)
                if body['code'] == '429000':
                    self.blocked.add(source)
                if body['code'] != '200000':
                    self.errors[source + ':api_error'] += 1
                    return None
                date = response.headers.get('Date')
                # HTTP Date validates when the API response was served. It is
                # kept separate from exchange event and local receipt times.
                response_ms = None
                if date and response.headers.get('Age', '0') == '0':
                    response_ms = int(parsedate_to_datetime(date).timestamp() * 1000)
                return body['data'], int(received), response_ms, (sent + received) / 2, (time.monotonic() - start) * 1000
        except aiohttp.ClientResponseError as error:
            self.errors[f'{source}:http_{error.status}'] += 1
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, TypeError, ArithmeticError) as error:
            self.errors[f'{source}:{type(error).__name__}'] += 1
        return None

    def rows(self, data, source):
        if not isinstance(data, list):
            self.errors[source + ':invalid_data'] += 1
            return
        for row in data:
            if isinstance(row, dict) and isinstance(row.get('symbol'), str):
                if row['symbol'] in INSTRUMENTS:
                    yield row, INSTRUMENTS[row['symbol']]

    async def refresh_clock(self, http):
        result = await self.get(http, 'clock', FUTURES + '/api/v1/timestamp')
        if result:
            value, _, _, midpoint, rtt = result
            try:
                server = timestamp(value)
                if abs(server - midpoint) <= 5000 and rtt <= 3000:
                    self.probe.clock['kucoin'] = dict(offset_ms=server - midpoint, uncertainty_ms=rtt / 2 + 1,
                                                      rtt_ms=rtt)
                    return
            except (ValueError, TypeError):
                pass
        self.probe.clock.pop('kucoin', None)

    async def refresh_contracts(self, http, connection=None):
        result = await self.get(http, 'contracts', FUTURES + '/api/v1/contracts/active')
        if result is None:
            return
        data, received, _, _, _ = result
        for row, asset in self.rows(data, 'contracts'):
            instrument = row['symbol']
            symbol = asset + 'USDT'
            key = ('kucoin', symbol)
            try:
                units = contract_units(row, asset)
                value = decimal(row['turnoverOf24h'])
                if value < 0:
                    raise ValueError('Negative turnover')
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.errors['contracts:invalid_row'] += 1
                continue
            if connection is not None:
                from .okx_probe import register_contract
                contract_id = await register_contract(connection, self.probe.exchanges['kucoin'], instrument, asset,
                    units, datetime.fromtimestamp(received / 1000, timezone.utc))
                if contract_id is None:
                    self.errors['contracts:catalog_mismatch'] += 1
                    continue
                self.probe.contracts[key] = contract_id
            if key in self.probe.contracts:
                self.probe.turnover[key] = dict(value=value, received_ms=received, currency='USDT',
                    unit_status='quote_asset_confirmed', unit_evidence=TURNOVER_DOC)

    async def refresh_market(self, http, kind):
        url, params = (FUTURES + '/api/v1/allTickers', None) if kind == 'quotes' else (
            FUNDING, {'productType': 'USDT-FUTURES'})
        result = await self.get(http, kind, url, params)
        if result is None:
            return
        data, received, response_ms, _, _ = result
        for row, asset in self.rows(data, kind):
            symbol = asset + 'USDT'
            key = ('kucoin', symbol)
            if key not in self.probe.contracts:
                continue
            try:
                if kind == 'quotes':
                    source, values = quote(row, asset)
                    times = {'ts_ns': row['ts']}
                else:
                    clock = self.probe.clock.get('kucoin')
                    if not clock or response_ms is None or not -1000 <= received + clock['offset_ms'] - response_ms <= 6000:
                        raise ValueError('Unconfirmed funding response time')
                    values, interval = funding(row, response_ms)
                    source = None
                    times = {'http_response_ms': response_ms}
                state = self.probe.states['kucoin', symbol, kind]
                previous = state.source_ms if kind == 'quotes' else state.response_ms
                if previous == (source if kind == 'quotes' else response_ms) and state.values != values:
                    raise ValueError('Conflicting values for the same timestamp')
                seq = self.probe.observation('kucoin', 'kucoin_' + kind, times, symbol=symbol, values=values)
                if seq is None:
                    return
                accepted, _ = state.update(values, source, received, seq, 'event',
                                           response_ms=response_ms if kind == 'funding' else None)
                if accepted and kind == 'funding':
                    self.probe.intervals[key] = dict(minutes=interval, checked_ms=received, origin='explicit_api')
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.errors[kind + ':invalid_row'] += 1

    async def run(self, http, *, rest_quotes):
        async def loop(source, refresh, period):
            while source not in self.blocked and not self.probe.stop.is_set() and self.probe.left() > 0:
                started = time.monotonic()
                await refresh()
                await asyncio.sleep(max(0, started + period - time.monotonic()))

        async def metadata():
            await self.refresh_clock(http)
            await self.refresh_contracts(http)

        async with asyncio.TaskGroup() as group:
            if rest_quotes:
                group.create_task(loop('quotes', lambda: self.refresh_market(http, 'quotes'), 2))
            group.create_task(loop('funding', lambda: self.refresh_market(http, 'funding'), 2))
            group.create_task(loop('contracts', metadata, 60))
