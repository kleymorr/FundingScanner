"""Independent public KuCoin Futures best-bid/ask stream."""
import asyncio
from collections import Counter
from datetime import datetime, timezone
import json
import time
from urllib.parse import urlsplit
from uuid import uuid4

import aiohttp

from .kucoin_market import FUTURES, INSTRUMENTS, quote

TOPIC = '/contractMarket/tickerV2:'
WS_HOST = 'ws-api-futures.kucoin.com'
MAX_ATTEMPTS = 5


class StreamClosed(Exception):
    def __init__(self, reason, close_code=None):
        self.reason = reason
        self.close_code = close_code


class KucoinQuotes:
    def __init__(self, probe):
        self.probe = probe
        self.counts = Counter()
        self.messages = Counter()
        self.subscribed = set()
        self.latest = {}
        self.failures = []

    def instruments(self):
        return {instrument: asset for instrument, asset in INSTRUMENTS.items()
                if ('kucoin', asset + 'USDT') in self.probe.contracts}

    def accept(self, message, received_ns):
        row = message.get('data')
        if not isinstance(row, dict) or not isinstance(row.get('symbol'), str):
            self.counts['invalid_message'] += 1
            return
        instrument = row['symbol']
        asset = INSTRUMENTS.get(instrument)
        symbol = asset + 'USDT' if asset is not None else None
        if message.get('topic') != TOPIC + instrument or ('kucoin', symbol) not in self.probe.contracts:
            self.counts['unexpected_topic'] += 1
            return
        try:
            source_ms, values = quote(row, asset)
            sequence = row['sequence']
            if type(sequence) is not int or sequence <= 0:
                raise ValueError('Invalid sequence')
        except (ValueError, TypeError, KeyError, ArithmeticError):
            self.counts['invalid_quote'] += 1
            return
        previous = self.latest.get(instrument)
        if previous is not None and (sequence <= previous[0] or row['ts'] < previous[1]):
            self.counts['out_of_order_or_duplicate'] += 1
            return
        state = self.probe.states['kucoin', symbol, 'quotes']
        if state.source_ms is not None and source_ms < state.source_ms:
            self.counts['older_than_current_state'] += 1
            return
        received_ms = received_ns // 1_000_000
        seq = self.probe.observation(
            'kucoin', 'kucoin_quotes_ws', {'ts_ns': row['ts'], 'exchange_sequence': sequence},
            symbol=symbol, values=values, transport='ws',
            received_at=datetime.fromtimestamp(received_ms / 1000, timezone.utc),
            received_monotonic_ns=time.monotonic_ns())
        if seq is not None and state.update(values, source_ms, received_ms, seq, 'event')[0]:
            self.latest[instrument] = sequence, row['ts']
            self.messages[instrument] += 1

    async def parameters(self, http):
        async with http.post(FUTURES + '/api/v1/bullet-public', allow_redirects=False,
                             timeout=aiohttp.ClientTimeout(total=min(5, self.probe.left()))) as response:
            response.raise_for_status()
            body = await response.json()
        if body['code'] == '429000':
            raise StreamClosed('rate_limited')
        if body['code'] != '200000':
            raise StreamClosed('public_token_api_error')
        data = body['data']
        endpoint = next((s for s in data['instanceServers']
                         if urlsplit(s['endpoint']).hostname == WS_HOST), None)
        if endpoint is None:
            raise StreamClosed('unexpected_websocket_endpoint')
        url = urlsplit(endpoint['endpoint'])
        if url.scheme != 'wss' or url.username or url.password or url.query or url.port not in (None, 443):
            raise StreamClosed('unexpected_websocket_endpoint')
        token = data['token']
        interval = endpoint['pingInterval'] / 1000
        timeout = endpoint['pingTimeout'] / 1000
        if not isinstance(token, str) or not token or not 2 <= interval <= 60 or not 2 <= timeout <= 60:
            raise StreamClosed('invalid_websocket_parameters')
        return endpoint['endpoint'], token, min(interval / 2, timeout / 2, 8), timeout

    async def consume(self, http):
        endpoint, token, interval, timeout = await self.parameters(http)
        async with asyncio.timeout(min(6, self.probe.left())):
            ws = await http.ws_connect(endpoint, params={'token': token, 'connectId': uuid4().hex},
                                       timeout=aiohttp.ClientWSTimeout(ws_close=2), max_msg_size=65536)
        try:
            welcome = await ws.receive_json(timeout=min(6, self.probe.left()))
            if not isinstance(welcome, dict) or welcome.get('type') != 'welcome':
                raise StreamClosed('unexpected_welcome')
            self.counts['connections'] += 1
            pending = {}
            for instrument in self.instruments():
                request_id = uuid4().hex
                pending[request_id] = instrument
                await ws.send_json({'id': request_id, 'type': 'subscribe',
                                    'topic': TOPIC + instrument, 'response': True})
            next_ping = time.monotonic() + interval
            pings = {}
            while not self.probe.stop.is_set() and self.probe.left() > 0:
                now = time.monotonic()
                if pings and now - min(pings.values()) > timeout:
                    raise StreamClosed('heartbeat_timeout')
                if now >= next_ping:
                    request_id = uuid4().hex
                    await ws.send_json({'id': request_id, 'type': 'ping'})
                    pings[request_id] = now
                    next_ping = now + interval
                try:
                    event = await ws.receive(timeout=max(.01, min(self.probe.left(), next_ping - now)))
                except TimeoutError:
                    continue
                if event.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                    raise StreamClosed(event.type.name.lower(), ws.close_code)
                if event.type != aiohttp.WSMsgType.TEXT:
                    continue
                received_ns = time.time_ns()
                try:
                    message = json.loads(event.data)
                except ValueError:
                    self.counts['invalid_message'] += 1
                    continue
                if not isinstance(message, dict):
                    self.counts['invalid_message'] += 1
                    continue
                kind = message.get('type')
                request_id = str(message.get('id'))
                if kind == 'ack' and request_id in pending:
                    self.subscribed.add(pending.pop(request_id))
                elif kind == 'pong' and request_id in pings:
                    pings.pop(request_id)
                    self.counts['pongs'] += 1
                elif kind == 'error':
                    raise StreamClosed('subscription_error')
                elif kind == 'message' and message.get('subject') == 'tickerV2':
                    self.accept(message, received_ns)
        finally:
            await ws.close()

    async def run(self, http):
        for attempt in range(MAX_ATTEMPTS):
            if self.probe.stop.is_set() or self.probe.left() <= 0:
                return
            self.counts['attempts'] += 1
            terminal = False
            try:
                await self.consume(http)
                return
            except StreamClosed as error:
                self.failures.append({'reason': error.reason, 'close_code': error.close_code})
                terminal = error.reason in ('rate_limited', 'unexpected_websocket_endpoint', 'subscription_error')
            except aiohttp.ClientResponseError as error:
                self.failures.append({'reason': 'http_status', 'status': error.status})
                terminal = error.status in (403, 429, 451)
            except (aiohttp.ClientError, TimeoutError, ValueError, TypeError, KeyError, ArithmeticError) as error:
                # The exception URL may contain a public socket token.
                self.failures.append({'reason': type(error).__name__})
            finally:
                self.latest.clear()
                for asset in self.instruments().values():
                    self.probe.states['kucoin', asset + 'USDT', 'quotes'].disconnect()
            if terminal or attempt == MAX_ATTEMPTS - 1:
                return
            delay = min(2**(attempt+1), 16)
            if self.probe.left() <= delay:
                return
            await asyncio.sleep(delay)

    def summary(self):
        return dict(counts=dict(self.counts), messages=dict(self.messages),
                    subscriptions=sorted(self.subscribed), failures=self.failures)
