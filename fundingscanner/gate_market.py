"""Public Gate USDT perpetual BBO, funding and quote turnover."""
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
import time

import aiohttp

from .okx_market import decimal, timestamp
from .scope import ASSETS

ASSET_INSTRUMENTS = {asset: ('PEPE' if asset == '1000PEPE' else asset) + '_USDT'
                     for asset in ASSETS if asset != 'UAI'}
INSTRUMENTS = {symbol: asset for asset, symbol in ASSET_INSTRUMENTS.items()}
API = 'https://api.gateio.ws/api/v4'
WS = 'wss://fx-ws.gateio.ws/v4/ws/usdt'
BOOK = 'futures.book_ticker'
TURNOVER_DOC = 'https://www.gate.com/docs/developers/apiv4/en/futures/'


def price_factor(asset):
    return 1000 if asset == '1000PEPE' else 1


def contract_units(row, asset):
    if (row['name'] != ASSET_INSTRUMENTS[asset] or row['type'] != 'direct'
        or row['status'] != 'trading' or row['in_delisting'] is not False
        or row['is_pre_market'] is not False):
        raise ValueError('Unverified Gate contract')
    units = decimal(row['quanto_multiplier'])
    if units <= 0:
        raise ValueError('Invalid Gate contract size')
    return units / price_factor(asset)


def schedule(row):
    # Gate returns the upcoming settlement epoch and interval in seconds.
    seconds = timestamp(row['funding_next_apply'])
    interval, remainder = divmod(timestamp(row['funding_interval']), 60)
    if not 10**9 <= seconds < 10**10 or remainder or not 0 < interval <= 1440:
        raise ValueError('Invalid Gate funding schedule')
    return seconds * 1000, interval


def book_values(row, asset):
    prices = {}
    for name, field in (('bid', 'b'), ('ask', 'a')):
        prices[name] = None if row[field] == '' else decimal(row[field]) * price_factor(asset)
        if prices[name] is not None and prices[name] <= 0:
            raise ValueError('Invalid Gate price')
    if all(value is not None for value in prices.values()) and prices['bid'] > prices['ask']:
        raise ValueError('Crossed Gate quote')
    return prices


class GateMarket:
    def __init__(self, probe):
        self.probe = probe
        self.attempts = Counter()
        self.errors = Counter()
        self.messages = Counter()
        self.subscriptions = set()
        self.schedules = {}
        self.book_sequences = {}
        self.blocked = set()

    @property
    def instruments(self):
        return {instrument: asset for instrument, asset in INSTRUMENTS.items()
                if ('gate', asset + 'USDT') in self.probe.contracts}

    async def get(self, http, kind, path):
        if kind in self.blocked or self.probe.stop.is_set() or self.probe.left() <= 0:
            return None
        sent = time.time_ns() / 1e6
        self.attempts[kind] += 1
        try:
            budget = 6 if kind == 'contracts' else 4
            async with http.get(API + path, timeout=aiohttp.ClientTimeout(total=min(budget, self.probe.left())),
                                allow_redirects=False) as response:
                if response.status in (403, 429, 451):
                    self.blocked.add(kind)
                response.raise_for_status()
                raw = bytearray()
                async for chunk in response.content.iter_chunked(65536):
                    raw.extend(chunk)
                    if len(raw) > 2**22:
                        raise ValueError('Gate response too large')
                received = time.time_ns() / 1e6
                if response.headers.get('Age', '0') != '0':
                    raise ValueError('Cached Gate metadata')
                gateway_us = response.headers.get('X-Out-Time', '')
                response_ms = int(gateway_us) // 1000 if gateway_us.isdigit() else None
                return json.loads(raw), received, (sent + received) / 2, received - sent, response_ms
        except aiohttp.ClientResponseError as error:
            self.errors[f'{kind}:http_{error.status}'] += 1
        except (aiohttp.ClientError, TimeoutError, ValueError) as error:
            self.errors[f'{kind}:{type(error).__name__}'] += 1
        return None

    async def refresh_clock(self, http):
        result = await self.get(http, 'clock', '/spot/time')
        if result is not None:
            body, _, midpoint, rtt, _ = result
            try:
                offset = timestamp(body['server_time']) - midpoint
                if abs(offset) <= 5000 and 0 <= rtt <= 3000:
                    self.probe.clock['gate'] = dict(offset_ms=offset, uncertainty_ms=rtt / 2 + 1, rtt_ms=rtt)
                    return
            except (ValueError, KeyError, TypeError):
                pass
        self.probe.clock.pop('gate', None)

    async def refresh_contracts(self, http, connection=None):
        result = await self.get(http, 'contracts', '/futures/usdt/contracts')
        if result is None:
            return
        rows, received, _, _, _ = result
        if not isinstance(rows, list):
            self.errors['contracts:invalid_data'] += 1
            return
        schedules = {}
        for row in rows:
            instrument = row.get('name') if isinstance(row, dict) else None
            if not isinstance(instrument, str) or instrument not in INSTRUMENTS:
                continue
            asset = INSTRUMENTS[instrument]
            key = ('gate', asset + 'USDT')
            try:
                units = contract_units(row, asset)
                next_ms, interval = schedule(row)
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.errors['contracts:invalid_row'] += 1
                continue
            if connection is not None:
                from .okx_probe import register_contract
                contract_id = await register_contract(connection, self.probe.exchanges['gate'],
                                                      instrument, asset, units,
                                                      datetime.fromtimestamp(received / 1000, timezone.utc))
                if contract_id is None:
                    self.errors['contracts:catalog_mismatch'] += 1
                    continue
                self.probe.contracts[key] = contract_id
            if key in self.probe.contracts:
                schedules[instrument] = next_ms, interval, int(received)
        for instrument in self.schedules.keys() - schedules.keys():
            key = ('gate', INSTRUMENTS[instrument] + 'USDT')
            self.probe.intervals.pop(key, None)
            self.probe.turnover.pop(key, None)
            for kind in ('quotes', 'funding'):
                self.probe.states[*key, kind].disconnect()
        self.schedules = schedules
        return bool(schedules)

    async def refresh_catalog(self, http, connection=None):
        updated = await self.refresh_contracts(http, connection)
        if (not updated and 'contracts' not in self.blocked
            and not self.probe.stop.is_set() and self.probe.left() > 7):
            await asyncio.sleep(0.5)
            await self.refresh_contracts(http, connection)

    def accept_book(self, row, received_ms, received_ns):
        instrument = row.get('s') if isinstance(row, dict) else None
        if not isinstance(instrument, str) or instrument not in self.schedules:
            return
        asset = INSTRUMENTS[instrument]
        symbol = asset + 'USDT'
        state = self.probe.states['gate', symbol, 'quotes']
        try:
            source_ms = timestamp(row['t'])
            if not 10**12 <= source_ms < 10**14 or (state.source_ms is not None and source_ms < state.source_ms):
                raise ValueError('Invalid or out-of-order Gate time')
            update_id = timestamp(row['u'])
            if update_id <= self.book_sequences.get(instrument, 0):
                return
            values = book_values(row, asset)
        except (ValueError, KeyError, TypeError, ArithmeticError):
            self.errors['quotes:invalid_row'] += 1
            return
        seq = self.probe.observation('gate', 'gate_quotes_ws', {'ts': source_ms},
                                     symbol=symbol, values=values, transport='ws',
                                     received_at=datetime.fromtimestamp(received_ms / 1000, timezone.utc),
                                     received_monotonic_ns=received_ns)
        if seq is not None and state.update(values, source_ms, received_ms, seq, 'event')[0]:
            self.book_sequences[instrument] = update_id
            self.messages['quotes'] += 1

    def accept_funding(self, rows, received_ms, response_ms):
        clock = self.probe.clock.get('gate')
        if not isinstance(rows, list) or response_ms is None or not clock:
            self.errors['funding:unconfirmed_response'] += 1
            return
        response_age = received_ms + clock['offset_ms'] - response_ms
        if not -1000 <= response_age <= 6000:
            self.errors['funding:unconfirmed_response'] += 1
            return
        for row in rows:
            instrument = row.get('contract') if isinstance(row, dict) else None
            if not isinstance(instrument, str) or instrument not in self.schedules:
                continue
            symbol = INSTRUMENTS[instrument] + 'USDT'
            key = ('gate', symbol)
            next_ms, interval, checked_ms = self.schedules[instrument]
            state = self.probe.states[*key, 'funding']
            try:
                turnover = decimal(row['volume_24h_quote'])
                if turnover < 0 or next_ms <= response_ms:
                    raise ValueError('Invalid turnover or expired schedule')
                values = dict(funding_rate=decimal(row['funding_rate']), next_funding_ms=next_ms)
                if response_ms == state.response_ms and values != state.values:
                    raise ValueError('Conflicting funding response')
            except (ValueError, KeyError, TypeError, ArithmeticError):
                self.errors['funding:invalid_row'] += 1
                continue
            seq = self.probe.observation('gate', 'gate_funding_rest', {'http_response_ms': response_ms},
                                         symbol=symbol, values=values)
            if seq is None or not state.update(values, None, received_ms, seq, 'event', response_ms=response_ms)[0]:
                continue
            self.messages['funding'] += 1
            self.probe.intervals[key] = dict(minutes=interval, checked_ms=checked_ms, origin='explicit_api')
            self.probe.turnover[key] = dict(value=turnover, received_ms=received_ms, currency='USDT',
                                          unit_status='quote_asset_confirmed', unit_evidence=TURNOVER_DOC)

    async def funding_and_turnover(self, http):
        while 'tickers' not in self.blocked and not self.probe.stop.is_set() and self.probe.left() > 0:
            started = time.monotonic()
            response = await self.get(http, 'tickers', '/futures/usdt/tickers')
            if response is not None:
                rows, received, _, _, response_ms = response
                self.accept_funding(rows, int(received), response_ms)
            await asyncio.sleep(max(0, started + 2 - time.monotonic()))

    async def consume(self, http):
        async with asyncio.timeout(min(6, self.probe.left())):
            ws = await http.ws_connect(WS, heartbeat=10, max_msg_size=2**18,
                                       timeout=aiohttp.ClientWSTimeout(ws_close=2))
        try:
            instruments = list(self.instruments)
            await ws.send_json(dict(time=int(time.time()), channel=BOOK, event='subscribe',
                                    payload=instruments))
            self.attempts['ws_connected'] += 1
            while not self.probe.stop.is_set() and self.probe.left() > 0:
                event = await ws.receive(timeout=min(20, self.probe.left()))
                if event.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    self.errors['ws:closed'] += 1
                    return
                if event.type != aiohttp.WSMsgType.TEXT:
                    continue
                received_ns = time.monotonic_ns()
                received_ms = time.time_ns() // 1_000_000
                try:
                    message = json.loads(event.data)
                except ValueError:
                    self.errors['ws:invalid_message'] += 1
                    continue
                if not isinstance(message, dict):
                    self.errors['ws:invalid_message'] += 1
                    continue
                channel = message.get('channel')
                if channel != BOOK:
                    continue
                if message.get('error'):
                    self.errors['ws:subscription_error'] += 1
                    self.blocked.add('ws')
                    return
                result = message.get('result')
                if message.get('event') == 'subscribe' and isinstance(result, dict) and result.get('status') == 'success':
                    self.subscriptions.add(channel)
                elif message.get('event') == 'update':
                    self.accept_book(result, received_ms, received_ns)
        finally:
            await ws.close()

    async def stream(self, http):
        for attempt in range(5):
            if 'ws' in self.blocked or self.probe.stop.is_set() or self.probe.left() <= 0:
                return
            self.attempts['ws_attempts'] += 1
            try:
                await self.consume(http)
            except aiohttp.ClientResponseError as error:
                self.errors[f'ws:http_{error.status}'] += 1
                if error.status in (403, 429, 451):
                    self.blocked.add('ws')
            except (aiohttp.ClientError, TimeoutError) as error:
                if self.probe.left() > 0:
                    self.errors[f'ws:{type(error).__name__}'] += 1
            finally:
                self.book_sequences.clear()
                for asset in self.instruments.values():
                    self.probe.states['gate', asset + 'USDT', 'quotes'].disconnect()
            delay = 2 ** (attempt + 1)
            if attempt == 4 or 'ws' in self.blocked or self.probe.left() <= delay:
                return
            await asyncio.sleep(delay)

    async def metadata(self, http):
        while not self.probe.stop.is_set() and self.probe.left() > 0:
            await asyncio.sleep(min(60, self.probe.left()))
            if self.probe.left() > 0:
                await self.refresh_clock(http)
                await self.refresh_catalog(http)

    def summary(self):
        return dict(contracts=sorted(self.instruments), attempts=dict(self.attempts),
                    errors=dict(self.errors), messages=dict(self.messages),
                    subscriptions=sorted(self.subscriptions), blocked_sources=sorted(self.blocked))
