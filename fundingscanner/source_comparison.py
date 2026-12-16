"""Timestamp-only diagnostics. No networking, database access, or price state."""
from copy import deepcopy
from datetime import datetime,timezone
import hashlib
import json
import math
import time
from pathlib import Path

SYMBOLS=('BTCUSDT','ETHUSDT')

def finite(value):return isinstance(value,(int,float)) and not isinstance(value,bool) and math.isfinite(value)

def validate_snapshot(snapshot,*,now_ns=None):
    if snapshot.get('version')!=1 or snapshot.get('planned_seconds')!=120:raise ValueError('unsupported_comparison_snapshot')
    clock=snapshot.get('binance_clock',{})
    if not all(finite(clock.get(k)) for k in ('offset_ms','uncertainty_ms','rtt_ms')) or clock['uncertainty_ms']<0 or clock['rtt_ms']<0:raise ValueError('invalid_clock')
    if not isinstance(snapshot.get('main_run_id'),str) or not snapshot['main_run_id']:raise ValueError('missing_main_run')
    deadline=snapshot.get('deadline_monotonic_ns');created=snapshot.get('created_monotonic_ns')
    if not isinstance(deadline,int) or not isinstance(created,int) or not 0<deadline-created<=120*10**9:raise ValueError('invalid_comparison_deadline')
    now_ns=time.monotonic_ns() if now_ns is None else now_ns
    if now_ns<created or now_ns>=deadline:raise ValueError('snapshot_outside_active_window')
    return snapshot

def read_snapshot(path):
    raw=Path(path).read_bytes();snapshot=validate_snapshot(json.loads(raw))
    return snapshot,hashlib.sha256(raw).hexdigest()

def write_snapshot(path,*,run_id,capture_directory,clock,deadline):
    path=Path(path);now_ns=time.monotonic_ns()
    snapshot=dict(version=1,planned_seconds=120,main_run_id=str(run_id),capture_directory=str(capture_directory),
        created_at_utc=datetime.now(timezone.utc).isoformat(),created_monotonic_ns=now_ns,
        deadline_monotonic_ns=int(deadline*10**9),binance_clock=deepcopy(clock))
    validate_snapshot(snapshot,now_ns=now_ns)
    # Exclusive write in a newly created comparison directory. Consumer waits for
    # valid complete JSON; an interrupted write is never accepted as calibration.
    with path.open('x') as handle:
        json.dump(snapshot,handle,indent=2);handle.write('\n');handle.flush()
    return snapshot

class FreshnessObserver:
    def __init__(self,clock):
        self.active=False;self.clock=deepcopy(clock);self.last={};self.windows={};self.previous_receipt={};self.counts={};self.rejected={}
    def reject(self,reason):self.rejected[reason]=self.rejected.get(reason,0)+1
    def receive(self,body,received_ms,received_ns):
        if not isinstance(body,dict):self.reject('invalid_envelope');return
        payload=body.get('data',body)
        if not isinstance(payload,dict):self.reject('invalid_payload');return
        symbol=payload.get('s')
        if symbol not in SYMBOLS:self.reject('unselected_symbol_or_control');return
        if payload.get('st',1)!=1:self.reject('non_UM');return
        if any(not isinstance(payload.get(k),int) or isinstance(payload[k],bool) or payload[k]<=0 for k in ('E','T','u')):
            self.reject('missing_or_invalid_timestamp_or_update_id');return
        w=dict(symbol=symbol,E=payload['E'],T=payload['T'],u=payload['u'],received_ms=received_ms,received_monotonic_ns=received_ns)
        age=received_ms+self.clock['offset_ms']-w['E']
        window=self.windows.setdefault(symbol,dict(count=0,first=None,last=None,max_arrival_age_ms=None,max_arrival_age_witness=None,max_receipt_gap_ms=0,older_source_messages=0))
        window['count']+=1;window['first']=window['first'] or w;window['last']=w
        if symbol in self.previous_receipt:window['max_receipt_gap_ms']=max(window['max_receipt_gap_ms'],(received_ns-self.previous_receipt[symbol])/1e6)
        self.previous_receipt[symbol]=received_ns
        if window['max_arrival_age_ms'] is None or age>window['max_arrival_age_ms']:
            window['max_arrival_age_ms']=age;window['max_arrival_age_witness']=w
        self.counts[symbol]=self.counts.get(symbol,0)+1
        if symbol in self.last and w['E']<self.last[symbol]['E']:
            window['older_source_messages']+=1;self.reject('older_source_message');return
        self.last[symbol]=w
    def checkpoint(self,now_ms,now_ns):
        states={}
        for symbol in SYMBOLS:
            last=self.last.get(symbol);reasons=[]
            if last is None:reasons=['missing_source_confirmation'];source_age=receipt_age=None
            else:
                source_age=now_ms+self.clock['offset_ms']-last['E'];receipt_age=(now_ns-last['received_monotonic_ns'])/1e6
                if source_age>6000+self.clock['uncertainty_ms']:reasons.append('source_age_exceeds_6s')
                if source_age<-1000-self.clock['uncertainty_ms']:reasons.append('source_time_in_future')
                if receipt_age>6000:reasons.append('receipt_age_exceeds_6s')
            if not self.active:reasons.append('stream_disconnected')
            states[symbol]=dict(active=self.active,timestamp_usable=not reasons,reasons=reasons,source_age_ms=source_age,receipt_age_ms=receipt_age,witness=deepcopy(last),window=deepcopy(self.windows.get(symbol)))
        result=dict(sampled_ms=now_ms,sampled_monotonic_ns=now_ns,states=states,counts=self.counts.copy(),rejected=self.rejected.copy())
        self.windows.clear()
        return result

def compare_checkpoints(main_rows,light_events,*,maximum_checkpoint_gap_ms=2000):
    """Use only previously completed light checkpoints, never a future witness."""
    checkpoints=[e['payload'] for e in light_events if e['source']=='timestamp_checkpoint']
    checkpoints.sort(key=lambda c:c['sampled_ms']);results=[]
    cursor=-1
    for row in sorted((r for r in main_rows if r.get('kind')=='quotes' and r.get('state',{}).get('stream','').startswith('binance:')),key=lambda r:r['sampled_at']):
        when=int(datetime.fromisoformat(row['sampled_at']).timestamp()*1000)
        while cursor+1<len(checkpoints) and checkpoints[cursor+1]['sampled_ms']<=when:cursor+=1
        if cursor<0:continue
        c=checkpoints[cursor];gap=when-c['sampled_ms']
        if gap>maximum_checkpoint_gap_ms:continue
        symbol=row['state']['stream'].split(':')[1];light=c['states'][symbol];w=light['witness']
        if w is not None and w['received_ms']>when:raise ValueError('future_light_witness')
        reasons=[]
        if w is None:reasons=['missing_source_confirmation']
        else:
            clock=row['state']['context']['clock'];age=when+clock['offset_ms']-w['E']
            if age>6000+clock['uncertainty_ms']:reasons.append('source_age_exceeds_6s')
            if age<-1000-clock['uncertainty_ms']:reasons.append('source_time_in_future')
            if when-w['received_ms']>6000:reasons.append('receipt_age_exceeds_6s')
        # Main has additional price/completeness/cross-venue gates. Compare only
        # the three timestamp reasons, and include disconnect separately.
        clock_reasons={'source_age_exceeds_6s','source_time_in_future','receipt_age_exceeds_6s','missing_source_time'}
        main_reasons=[r for r in row['reasons'] if r in clock_reasons]
        results.append(dict(symbol=symbol,main_sampled_at=row['sampled_at'],light_checkpoint_gap_ms=gap,main_time_reasons=main_reasons,main_active=row['state']['witness']['active'],light_active=light['active'],light_time_reasons=reasons))
    return results
