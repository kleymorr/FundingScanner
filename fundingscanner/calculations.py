"""Percentage-only convergence scenarios; no orders, positions, balances or leverage.

Inputs/outputs use Decimal fractions (0.0001 = 0.01%). Formatting is a separate
boundary. Equal base quantity cancels from the sum-of-initial-notionals basis.
"""
from dataclasses import dataclass, field
from decimal import Decimal, localcontext
from itertools import combinations

from .model import State, market_quality
from .source_policy import CONFIRMED_TURNOVER_STATUSES

D = Decimal
MINUTE_MS = 60000
HOUR_MS = 3600000
METADATA_MAX_AGE_MS = 90000  # 60s refresh + 30s allowance; never a 24h freshness promise.
INTERVAL_ORIGINS = frozenset(('explicit_api','ticker_and_metadata','documented_default_crosschecked'))
METRICS = {'convergence':'convergence_after_fees','funding':'funding_contribution','combined':'combined'}
RATIO_FIELDS = ('entry_spread','exit_spread_now','funding_rate_difference','convergence_before_fees',
                'fee_fraction','convergence_after_fees','funding_contribution','combined','immediate_close_before_fees')
ASSUMPTIONS = (
    'equal_base_quantity; denominator=sum_initial_notionals; no_leverage',
    'exit_after_horizon_at_common_executable_price_X=(long_ask+short_bid)/2',
    'future_funding_mark_price_P=X; current_rates_and_intervals_held_constant',
    'both_legs_held_through_all_modelled_events; funding_window=(t0,t0+H]',
    'future_closing_fees_estimated_at_X; no_depth_or_slippage_model',
    'exchange_clock_offsets_held_constant; boundary_participation_not_guaranteed',
)


def number(value):
    return isinstance(value,Decimal) and value.is_finite()


@dataclass(frozen=True)
class Fees:
    open_rate: Decimal | None = None
    close_rate: Decimal | None = None

    @classmethod
    def uniform(cls, rate):
        return cls(rate,rate)


@dataclass(frozen=True)
class Market:
    exchange: str
    asset: str
    symbol: str
    verified_usdt_perpetual: bool
    quotes: State = field(default_factory=State)
    funding: State = field(default_factory=State)
    quote_clock: dict = field(default_factory=dict)
    funding_clock: dict = field(default_factory=dict)
    interval: dict = field(default_factory=dict)
    turnover: dict = field(default_factory=dict)
    fees: Fees = field(default_factory=Fees)
    historical: bool = False


@dataclass(frozen=True)
class Scenario:
    asset: str
    long_exchange: str
    short_exchange: str
    as_of_ms: int
    horizon_hours: int
    historical: bool
    common_exit_price: Decimal | None
    entry_spread: Decimal | None
    exit_spread_now: Decimal | None
    funding_rate_difference: Decimal | None
    convergence_before_fees: Decimal | None
    fee_fraction: Decimal | None
    convergence_after_fees: Decimal | None
    funding_contribution: Decimal | None
    combined: Decimal | None
    immediate_close_before_fees: Decimal | None
    long_events_ms: tuple | None
    short_events_ms: tuple | None
    eligible_at_as_of: bool
    reasons: tuple
    assumptions: tuple = ASSUMPTIONS

    def percentages(self,places=6):
        return {name:format_percent(getattr(self,name),places) for name in RATIO_FIELDS}


def horizon(value):
    if type(value) is not int or value not in (1,8):
        raise ValueError('Horizon must be 1 or 8 hours')
    return value


def funding_events(next_ms, interval_minutes, start_ms, hours):
    """Pure window enumeration. Equal left endpoint is excluded, right included.

    A genuinely past next event is rejected, never rolled forward. The public
    scenario additionally rejects next<=adjusted_now as an unpublished schedule.
    start_ms may be Decimal after a clock-offset correction; emitted times retain
    the original integer exchange timestamps.
    """
    horizon(hours)
    if type(next_ms) is not int or next_ms<=0:
        raise ValueError('Missing/invalid next funding timestamp')
    if type(interval_minutes) is not int or interval_minutes<=0:
        raise ValueError('Missing/invalid funding interval')
    if not isinstance(start_ms,(int,Decimal)) or isinstance(start_ms,bool):
        raise ValueError('Invalid funding window start')
    if isinstance(start_ms,Decimal) and not start_ms.is_finite():
        raise ValueError('Invalid funding window start')
    if next_ms<start_ms:
        raise ValueError('Past next funding timestamp; schedule must be refreshed')
    end_ms=start_ms+hours*HOUR_MS
    step=interval_minutes*MINUTE_MS
    cursor=next_ms+step if next_ms==start_ms else next_ms
    result=[]
    while cursor<=end_ms:
        result.append(cursor)
        cursor+=step
    return tuple(result)


def _clock(clock):
    try:
        offset=D(str(clock['offset_ms'])); uncertainty=D(str(clock['uncertainty_ms']))
        if not offset.is_finite() or not uncertainty.is_finite() or uncertainty<0:
            raise ValueError
        return offset,uncertainty
    except (KeyError,TypeError,ValueError,ArithmeticError):
        return None,None


def _quality(market, kind, now_ms):
    state=market.quotes if kind=='quotes' else market.funding
    clock=market.quote_clock if kind=='quotes' else market.funding_clock
    required=('bid','ask') if kind=='quotes' else ('funding_rate',)
    reasons=[]
    if any(not number(state.values.get(key)) for key in required):
        reasons.append('numeric_fields_missing_or_invalid')
    if kind=='funding' and type(state.values.get('next_funding_ms')) is not int:
        reasons.append('next_funding_missing_or_invalid')
    if reasons:
        return reasons
    offset,uncertainty=_clock(clock)
    reasons.extend(market_quality(market.exchange, state, kind, now_ms,
                                  {'offset_ms': offset, 'uncertainty_ms': uncertainty}))
    if state.received_ms is not None and state.received_ms>now_ms:
        reasons.append('received_after_calculation')
    return reasons


def turnover_admission_value(turnover, now_ms):
    if 'admission_floor' not in turnover:
        return turnover.get('value')
    floor = turnover['admission_floor']
    expires = turnover.get('admission_expires_ms')
    if number(floor) and type(expires) is int and now_ms <= expires:
        return floor
    return D(0)


def _metadata_reasons(market, now_ms):
    interval=market.interval; turnover=market.turnover
    intervals=[]; volumes=[]; fees=[]
    if type(interval.get('minutes')) is not int or interval['minutes']<=0 or interval.get('origin') not in INTERVAL_ORIGINS:
        intervals.append('funding_interval_unconfirmed')
    checked=interval.get('checked_ms')
    if type(checked) is not int or now_ms-checked>METADATA_MAX_AGE_MS:
        intervals.append('interval_confirmation_older_than_90s_or_unknown')
    elif checked>now_ms:
        intervals.append('interval_checked_after_calculation')
    value=turnover.get('value')
    if not number(value):
        volumes.append('turnover_unknown_or_invalid')
    elif turnover_admission_value(turnover, now_ms)<=D('1000000'):
        volumes.append('turnover_not_above_1000000')
    if turnover.get('unit_status') not in CONFIRMED_TURNOVER_STATUSES:
        volumes.append('turnover_unit_unconfirmed')
    received=turnover.get('received_ms')
    if type(received) is not int or now_ms-received>METADATA_MAX_AGE_MS:
        volumes.append('turnover_older_than_90s_or_unknown')
    elif received>now_ms:
        volumes.append('turnover_received_after_calculation')
    for name in ('open_rate','close_rate'):
        rate=getattr(market.fees,name)
        if rate is None:
            fees.append('fee_'+name+'_unknown')
        elif not number(rate) or rate<0 or rate>=1:
            fees.append('fee_'+name+'_invalid')
    return intervals,volumes,fees


def calculate(long, short, as_of_ms, hours):
    horizon(hours)
    if type(as_of_ms) is not int or as_of_ms<0:
        raise ValueError('Calculation time must be UTC epoch milliseconds')
    if long.exchange==short.exchange or long.asset!=short.asset:
        raise ValueError('A pair needs the same base asset on different exchanges')
    with localcontext() as context:
        context.prec=40
        reasons=[]; quote_ok=True; funding_ok=True; fee_ok=True; identity_ok=True
        for market in (long,short):
            if market.verified_usdt_perpetual is not True:
                reasons.append(market.exchange+':contract_identity_unconfirmed')
                identity_ok=False
            qr=_quality(market,'quotes',as_of_ms); fr=_quality(market,'funding',as_of_ms)
            ir,vr,cr=_metadata_reasons(market,as_of_ms)
            quote_ok=quote_ok and not qr
            funding_ok=funding_ok and not (fr or ir)
            fee_ok=fee_ok and not cr
            reasons.extend(market.exchange+':'+kind+':'+reason for kind,items in
                           (('quotes',qr),('funding',fr+ir),('turnover',vr),('fees',cr)) for reason in items)
        quote_ok=quote_ok and identity_ok
        funding_ok=funding_ok and identity_ok
        l_offset,_=_clock(long.quote_clock); s_offset,_=_clock(short.quote_clock)
        if quote_ok and abs((D(long.quotes.source_ms)-l_offset)-(D(short.quotes.source_ms)-s_offset))>3000:
            reasons.append('cross_exchange_quote_time_gap_exceeds_3s')
            quote_ok=False
        A=long.quotes.values.get('ask'); B=short.quotes.values.get('bid')
        C=long.quotes.values.get('bid'); Dprice=short.quotes.values.get('ask')
        numeric=identity_ok and all(number(v) and v>0 for v in (A,B,C,Dprice)) and C<=A and B<=Dprice
        entry=exit_spread=immediate=X=gross=cost=price=fund=combined=rate_difference=None
        le=se=None
        if numeric:
            # Last observed market spreads may be shown with stale status; never ranked.
            entry=(B-A)/A; exit_spread=(Dprice-C)/A
        if quote_ok:
            X=(A+B)/2; basis=A+B
            gross=(B-A)/basis
            immediate=((C-A)+(B-Dprice))/basis
            if fee_ok:
                cost=(A*long.fees.open_rate+B*short.fees.open_rate+
                      X*long.fees.close_rate+X*short.fees.close_rate)/basis
                price=gross-cost
        fl=long.funding.values.get('funding_rate'); fs=short.funding.values.get('funding_rate')
        if identity_ok and number(fl) and number(fs):
            rate_difference=fs-fl
        if funding_ok and quote_ok:
            # Membership is measured in each source clock over the same relative horizon.
            lf,_=_clock(long.funding_clock); sf,_=_clock(short.funding_clock)
            le=funding_events(long.funding.values['next_funding_ms'],long.interval['minutes'],D(as_of_ms)+lf,hours)
            se=funding_events(short.funding.values['next_funding_ms'],short.interval['minutes'],D(as_of_ms)+sf,hours)
            fund=(fs*len(se)-fl*len(le))/2
        if price is not None and fund is not None:
            combined=price+fund
        return Scenario(long.asset,long.exchange,short.exchange,as_of_ms,hours,long.historical or short.historical,
                        X,entry,exit_spread,rate_difference,gross,cost,price,fund,combined,immediate,le,se,
                        not reasons,tuple(dict.fromkeys(reasons)))


def evaluate_pairs(markets, as_of_ms, hours):
    """Both orientations, including negative entry spreads and negative outcomes."""
    markets=list(markets)
    keys=[(m.asset,m.exchange) for m in markets]
    if len(keys)!=len(set(keys)):
        raise ValueError('Duplicate asset/exchange; resolve contract identity first')
    result=[]
    for first,second in combinations(markets,2):
        if first.asset==second.asset and first.exchange!=second.exchange:
            result.extend((calculate(first,second,as_of_ms,hours),calculate(second,first,as_of_ms,hours)))
    return result


def rank_scenarios(scenarios, mode, hours, *, allow_historical=False):
    horizon(hours)
    if mode not in METRICS:
        raise ValueError('Unknown sort mode')
    field_name=METRICS[mode]
    allowed=[row for row in scenarios if row.horizon_hours==hours and row.eligible_at_as_of and
             (allow_historical or not row.historical) and getattr(row,field_name) is not None]
    return sorted(allowed,key=lambda row:(-getattr(row,field_name),row.asset,row.long_exchange,row.short_exchange))


def format_percent(value,places=6):
    if value is None:
        return None
    if not number(value) or type(places) is not int or not 0<=places<=12:
        raise ValueError('Invalid percentage or precision')
    with localcontext() as context:
        context.prec=max(40,len(value.as_tuple().digits)+abs(value.adjusted())+places+5)
        rendered=(value*100).quantize(D(1).scaleb(-places))
    if rendered==0:
        return '0%'
    text=format(abs(rendered),'f').rstrip('0').rstrip('.') if places else format(abs(rendered),'f')
    return ('−' if rendered<0 else '')+text+'%'
