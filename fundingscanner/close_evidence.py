"""Bounded, allowlisted close evidence; no market frames or request metadata."""
from collections import Counter,deque
from copy import deepcopy
import json
import math
import re
from .ws_diagnostics import safe_text

CHANNELS=('binance:quotes','binance:funding','bybit:all')
SOURCES=frozenset(('ws_close_event','ws_error','ws_disconnected','ws_receive_timeout','ws_freshness_watchdog','ws_cleanup_timeout'))
SCHEMA={
 'kind':str,'group':str,'attempt':int,'phase':str,'close_code':int,'message_type':str,
 'peer_close_code':int,'peer_close_reason':str,'exception':None,'transport_exception':None,'message_exception':None,
 'first_local_close':{'during_receive':bool,'close_code_before':int,'exception_before':None,
    'requested_local_close_code':int,'observed_monotonic_ns':int,
    'reader_before_close':{'version':int,'supported':bool,'reader_eof':bool,'reader_exception':None,
       'transport_is_closing':bool,'unavailable_reason':str,'diagnostic_exception_type':str}},
 'local_task_cancelled':bool,'stop_requested':bool,'deadline_reached':bool,'reason':str,
 'connected_duration_ms':float,'limit_seconds':float}
EXCEPTION={'type':str,'errno':int,'http_status':int}  # Messages may embed URLs, credentials or addresses.


def text(value):
    value=safe_text(value,256)
    value=re.sub(r'(?i)\b(authorization|password|token|api[_-]?key)\s*[:=]\s*[^,;]*',r'\1=<redacted>',value)
    value=re.sub(r'\b\d{1,3}(?:\.\d{1,3}){3}\b','<ip>',value)
    value=re.sub(r'\b[0-9A-Fa-f]*:[0-9A-Fa-f:]+\b','<ip>',value)
    return value[:128]


def exception(value,depth=0):
    if not isinstance(value,dict):return None
    result=select(value,EXCEPTION)
    if depth<2 and isinstance(value.get('cause'),dict):result['cause']=exception(value['cause'],depth+1)
    return result


def select(value,schema):
    if not isinstance(value,dict):return {}
    result={}
    for key,typ in schema.items():
        if key not in value:continue
        item=value[key]
        if item is None:result[key]=None
        elif typ is None:result[key]=exception(item)
        elif isinstance(typ,dict):result[key]=select(item,typ)
        elif typ is str and isinstance(item,str):result[key]=text(item)
        elif typ is bool and type(item) is bool:result[key]=item
        elif typ is int and isinstance(item,int) and type(item) is not bool and abs(item)<2**63:result[key]=int(item)
        elif typ is float and type(item) in (int,float) and math.isfinite(item):result[key]=item
    return result


class CloseEvidence:
    PER_CHANNEL=20
    MAX_EVENT_BYTES=4096
    def __init__(self,channels=CHANNELS):
        allowed=set(CHANNELS)|{'binance:quotes:a','binance:quotes:b'}
        if not channels or len(set(channels))!=len(channels) or not set(channels)<=allowed:raise ValueError('unsupported_evidence_channels')
        self.events={k:deque(maxlen=self.PER_CHANNEL) for k in channels}
        self.seen=Counter();self.dropped=Counter();self.truncated=Counter()
    def capture(self,venue,record,stop_reason=None):
        source=record.get('source');payload=record.get('selected_payload',{})
        if source not in SOURCES or not isinstance(payload,dict):return
        channel=venue+':'+str(payload.get('kind'))+(':'+str(payload['group']) if payload.get('group') else '')
        if channel not in self.events:return
        received=record.get('received_at')
        event={'source':source,'connection_id':text(str(record.get('connection_id',''))),
            'received_at':received.isoformat() if hasattr(received,'isoformat') else None,
            'received_monotonic_ns':record.get('received_monotonic_ns'),
            'stop_reason':text(stop_reason) if isinstance(stop_reason,str) else None,
            'details':select(payload,SCHEMA)}
        # Exception messages are omitted; retain a specific known local watchdog tag.
        if source=='ws_error' and (payload.get('exception') or {}).get('message')=='market_confirmation_watchdog':
            event['details']['local_failure']='market_confirmation_watchdog'
        if len(json.dumps(event,allow_nan=False).encode())>self.MAX_EVENT_BYTES:
            event['details']={k:v for k,v in event['details'].items() if k in ('kind','attempt','phase','close_code','message_type','peer_close_code')}
            event['details_truncated']=True;self.truncated[channel]+=1
        self.seen[channel]+=1
        if len(self.events[channel])==self.PER_CHANNEL:self.dropped[channel]+=1
        self.events[channel].append(event)
    def export(self):
        return {'version':1,'per_channel_limit':self.PER_CHANNEL,'max_event_bytes':self.MAX_EVENT_BYTES,
                'channels':{key:{'observed':self.seen[key],'dropped':self.dropped[key],'truncated':self.truncated[key],
                                 'events':deepcopy(list(events))} for key,events in self.events.items()}}
