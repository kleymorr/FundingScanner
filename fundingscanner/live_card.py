"""Bounded local IPC cache. Readers never start collection or refresh source clocks."""
from copy import deepcopy
from decimal import Decimal
import fcntl
import json
import os
from pathlib import Path
import tempfile
import time

from .calculation_archive import restore_state
from .calculations import Market,Fees
from .model import State

VENUES=('binance','bybit')
from .scope import ASSETS
from .okx_catalog import ASSET_INSTRUMENTS as OKX_INSTRUMENTS
from .kucoin_market import ASSET_INSTRUMENTS as KUCOIN_INSTRUMENTS

from .gate_market import ASSET_INSTRUMENTS as GATE_INSTRUMENTS

ADDITIONAL_INSTRUMENTS = {'okx': OKX_INSTRUMENTS, 'kucoin': KUCOIN_INSTRUMENTS, 'gate': GATE_INSTRUMENTS}
MARKET_VENUES = (*VENUES, *ADDITIONAL_INSTRUMENTS)


def market_symbol(venue, asset):
    if venue in ADDITIONAL_INSTRUMENTS:
        return ADDITIONAL_INSTRUMENTS[venue].get(asset)
    return asset + 'USDT'
LEASE_MS=3500
MAX_BYTES=1048576

def atomic_json(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    content=json.dumps(value,default=str,ensure_ascii=False,separators=(',',':')).encode()
    if len(content)>MAX_BYTES:raise ValueError('live_cache_too_large')
    fd,name=tempfile.mkstemp(prefix='.live-card-',dir=path.parent)
    try:
        with os.fdopen(fd,'wb') as f:f.write(content)
        os.replace(name,path)
    finally:
        if os.path.exists(name):os.unlink(name)

class LivePublisher:
    def __init__(self,path,run_id,final_path):
        self.path=Path(path);self.final_path=Path(final_path);self.run_id=str(run_id);self.readings={}
        self.path.parent.mkdir(parents=True,exist_ok=True)
        self.lock=(self.path.parent/'live-card.lock').open('a')
        try:fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BaseException:self.lock.close();raise
    def capture(self,probe,kind):
        for asset in ASSETS:
            for venue in getattr(probe, 'market_venues', VENUES):
                if market_symbol(venue, asset) is None:
                    continue
                state=probe.states.get((venue,asset+'USDT',kind),State())
                self.readings[asset,venue,kind]=deepcopy(state.export())
    def publish(self,probe,status='running'):
        assets={}
        for asset in ASSETS:
            symbol=asset+'USDT';legs={}
            for venue in getattr(probe, 'market_venues', VENUES):
                if market_symbol(venue, asset) is None:
                    continue
                states={}
                for kind in ('quotes','funding'):
                    raw=deepcopy(self.readings.get((asset,venue,kind),State().export()))
                    current=probe.states.get((venue,symbol,kind),State())
                    raw['active']=raw['active'] and current.active
                    raw['initialized']=raw['initialized'] and current.initialized
                    states[kind]=raw
                legs[venue]=dict(states=states,clock=probe.clock.get(venue,{}),verified=(venue,symbol) in probe.contracts,
                    interval=probe.intervals.get((venue,symbol),{}),turnover=probe.turnover.get((venue,symbol),{}))
            assets[asset]=legs
        value=dict(version=2,run_id=self.run_id,status=status,published_ms=time.time_ns()//1000000,
            published_monotonic_ns=time.monotonic_ns(),deadline_monotonic_ns=int(probe.deadline*1e9) if probe.deadline else None,assets=assets)
        atomic_json(self.path,value)
        if status!='running':atomic_json(self.final_path,value)
    def close(self):
        if not self.lock.closed:self.lock.close()

def read_live(path,*,asset='BTC',now_ms=None,monotonic_ns=None,_raw=None):
    if asset not in ASSETS:raise ValueError('unsupported_asset')
    now_ms=time.time_ns()//1000000 if now_ms is None else now_ms
    monotonic_ns=time.monotonic_ns() if monotonic_ns is None else monotonic_ns
    result=dict(run_id=None,as_of_ms=now_ms,historical=False,collector_status='unavailable',cache_reason='no_publisher',asset=asset,markets={})
    try:
        if _raw is None:
            with Path(path).open('rb') as f:raw=f.read(MAX_BYTES+1)
        else:raw=_raw
        if len(raw)>MAX_BYTES:raise ValueError('large_cache')
        data=json.loads(raw)
        if data['version']==1:
            legs=data['legs'] if asset=='BTC' else None
        elif data['version']==2:legs=data['assets'].get(asset)
        else:raise ValueError('cache_schema')
        if legs is not None and (not set(VENUES) <= set(legs) <= set(MARKET_VENUES)
                                 or any(market_symbol(venue, asset) is None for venue in legs)):
            raise ValueError('cache_legs')
        if type(data['published_ms']) is not int or type(data['published_monotonic_ns']) is not int:raise ValueError('cache_time')
        delta=(monotonic_ns-data['published_monotonic_ns'])/1e6
        wall_delta=now_ms-data['published_ms']
        deadline=data['deadline_monotonic_ns']
        if deadline is not None and type(deadline) is not int:raise ValueError('deadline')
        reason=None
        if data['status']!='running':reason='collector_stopped'
        elif delta<0 or wall_delta<0 or abs(wall_delta-delta)>1000:reason='cache_clock_discontinuity'
        elif delta>LEASE_MS:reason='publisher_heartbeat_expired'
        elif deadline is None or monotonic_ns>=deadline:reason='collector_deadline_reached'
        result.update(run_id=data['run_id'],collector_status='running' if reason is None else 'unavailable',cache_reason=reason,
                      published_ms=data['published_ms'],publisher_age_ms=delta)
        markets={}
        if legs is None:result.update(collector_status='unavailable',cache_reason='asset_not_published')
        for venue,leg in (legs or {}).items():
            states={k:restore_state(v) for k,v in leg['states'].items()}
            if set(states)!= {'quotes','funding'}:raise ValueError('cache_states')
            if reason:
                for state in states.values():state.disconnect()
            turnover=dict(leg['turnover'])
            if turnover.get('value') is not None:turnover['value']=Decimal(str(turnover['value']))
            if turnover.get('admission_floor') is not None:
                turnover['admission_floor'] = Decimal(str(turnover['admission_floor']))
            symbol = market_symbol(venue, asset)
            markets[venue]=Market(venue,asset,symbol,leg['verified'] is True,states['quotes'],states['funding'],
                leg['clock'],leg['clock'],leg['interval'],turnover,Fees(),historical=False)
        result['markets']=markets
    except FileNotFoundError:pass
    except (OSError,ValueError,KeyError,TypeError,AttributeError,ArithmeticError):
        result.update(collector_status='unavailable',cache_reason='cache_unreadable',markets={})
    if not result['markets']:
        result['markets']={venue:Market(venue,asset,asset+'USDT',False) for venue in VENUES}
    return result


def read_live_all(path):
    """One file image and one time boundary for all assets and orientations."""
    now=time.time_ns()//1000000;mono=time.monotonic_ns()
    try:
        with Path(path).open('rb') as file:raw=file.read(MAX_BYTES+1)
    except OSError:raw=b''
    return {asset:read_live(path,asset=asset,now_ms=now,monotonic_ns=mono,_raw=raw) for asset in ASSETS}
