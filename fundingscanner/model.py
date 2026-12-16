from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import math

SYMBOLS = ('BTCUSDT', 'ETHUSDT')
ALIASES = {
    'binance_quotes': {'b': 'bid', 'a': 'ask'},
    'binance_funding': {'r': 'funding_rate', 'T': 'next_funding_ms'},
    'binance_book': {'bidPrice': 'bid', 'askPrice': 'ask'},
    'binance_premium': {'lastFundingRate': 'funding_rate', 'nextFundingTime': 'next_funding_ms'},
    'binance_turnover': {'quoteVolume': 'turnover_usdt'},
    'bybit_ticker': {'bid1Price': 'bid', 'ask1Price': 'ask', 'fundingRate': 'funding_rate',
                     'nextFundingTime': 'next_funding_ms', 'turnover24h': 'turnover_usdt',
                     'fundingIntervalHour': 'interval_hours'},
}


def normalize(source, payload):
    result = {}
    for key, name in ALIASES.get(source, {}).items():
        if key not in payload:
            continue
        value = payload[key]
        if value is None or value == '':
            result[name] = None
            continue
        try:
            number = Decimal(str(value))
            if not number.is_finite():
                raise ValueError(f'Non-finite {key}')
            if name in ('next_funding_ms', 'interval_hours'):
                if number != number.to_integral_value():
                    raise ValueError(f'Fractional {key}')
                result[name] = int(number)
            else:
                result[name] = number
        except InvalidOperation as error:
            raise ValueError(f'Invalid numeric field {key}') from error
    if 'interval_hours' in result:
        value = result.pop('interval_hours')
        result['funding_interval_minutes'] = value * 60 if value is not None else None
    return result


def turnover_passes(value, confirmed):
    return confirmed and value is not None and value.is_finite() and value > Decimal('1000000')


def binance_interval(info, history, next_ms, full_info=True):
    if not full_info:
        return None, 'unconfirmed'
    if info is not None:
        hours = info.get('fundingIntervalHours')
        if isinstance(hours, int) and hours > 0:
            return hours * 60, 'explicit_api'
        return None, 'unconfirmed'
    regular = sorted({int(row['fundingTime']) for row in history
                      if row.get('rateType', 'Regular') == 'Regular' and row.get('fundingTime')})
    eight = 8 * 3600 * 1000
    if len(regular) >= 2 and regular[-1] - regular[-2] == eight and next_ms == regular[-1] + eight:
        return 480, 'documented_default_crosschecked'
    return None, 'unconfirmed'


@dataclass
class State:
    values: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)
    changed_at: dict = field(default_factory=dict)
    source_ms: int | None = None
    received_ms: int | None = None
    active: bool = False
    initialized: bool = False
    response_ms: int | None = None

    def disconnect(self):
        self.active = False
        self.initialized = False

    def update(self, values, source_ms, received_ms, seq, message_type='snapshot', *, response_ms=None):
        confirmation_ms = source_ms if source_ms is not None else response_ms
        previous_ms = self.source_ms if source_ms is not None else self.response_ms
        if not isinstance(confirmation_ms, int) or confirmation_ms <= 0:
            return False, 'missing_source_time'
        if self.initialized and previous_ms is not None and confirmation_ms < previous_ms:
            return False, 'older_source_message'
        if message_type == 'delta' and not self.initialized:
            return False, 'delta_without_snapshot'
        if message_type == 'snapshot':
            self.values = {}
            self.evidence = {}
            self.changed_at = {}
        for key, value in values.items():
            if key not in self.values or self.values[key] != value:
                self.changed_at[key] = received_ms
            self.values[key] = value
            self.evidence[key] = {'observation_seq': seq, 'field_observed_ms': received_ms,
                                  'source_message_ms': source_ms}
        self.source_ms = source_ms
        self.response_ms = response_ms
        self.received_ms = received_ms
        self.active = True
        self.initialized = True
        return True, None

    def quality(self, kind, now_ms, offset_ms=None, uncertainty_ms=None, *, source_max_age_ms=6000, allow_response_time=False):
        reasons = []
        required = ('bid', 'ask') if kind == 'quotes' else ('funding_rate', 'next_funding_ms')
        if not self.active or not self.initialized:
            reasons.append('stream_not_initialized_or_disconnected')
        if any(self.values.get(key) is None for key in required):
            reasons.append('required_field_missing')
        if self.received_ms is None or now_ms - self.received_ms > 6000:
            reasons.append('receipt_age_exceeds_6s')
        if offset_ms is None or uncertainty_ms is None:
            reasons.append('clock_offset_unconfirmed')
        else:
            confirmed_ms = self.source_ms
            if confirmed_ms is None and allow_response_time:
                confirmed_ms = self.response_ms
            age = None if confirmed_ms is None else now_ms + offset_ms - confirmed_ms
            if age is None:
                reasons.append('missing_source_time')
            elif age > source_max_age_ms + uncertainty_ms:
                reasons.append('response_age_exceeds_6s' if self.source_ms is None else 'source_age_exceeds_6s')
            elif age < -1000 - uncertainty_ms:
                reasons.append('response_time_in_future' if self.source_ms is None else 'source_time_in_future')
        if kind == 'quotes':
            bid, ask = self.values.get('bid'), self.values.get('ask')
            if bid is not None and ask is not None and (bid <= 0 or ask <= 0 or bid > ask):
                reasons.append('invalid_quote')
        elif self.values.get('next_funding_ms') is not None:
            adjusted_now = now_ms + (offset_ms or 0)
            if self.values['next_funding_ms'] <= adjusted_now:
                reasons.append('next_funding_not_in_future')
        return reasons

    def export(self):
        data = dict(values=self.values, evidence=self.evidence, observed_changed_ms=self.changed_at,
                    state_validated_source_ms=self.source_ms, last_received_ms=self.received_ms,
                    active=self.active, initialized=self.initialized)
        if self.response_ms is not None:
            data['http_response_ms'] = self.response_ms
        return data


def market_quality(venue, state, kind, now_ms, clock):
    # OKX publishes funding on a slower cadence. Keep the original source
    # timestamp and require a recent HTTP receipt as well as a bounded source age.
    source_max_age = 90_000 if (venue, kind) == ('okx', 'funding') else 6000
    reasons = state.quality(kind, now_ms, clock.get('offset_ms'), clock.get('uncertainty_ms'),
                            source_max_age_ms=source_max_age, allow_response_time=venue in ('kucoin', 'gate') and kind == 'funding')
    if source_max_age != 6000 and 'source_age_exceeds_6s' in reasons:
        reasons[reasons.index('source_age_exceeds_6s')] = 'source_age_exceeds_90s'
    return reasons
