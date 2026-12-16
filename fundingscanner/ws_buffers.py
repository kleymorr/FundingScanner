"""Read-only, version-gated snapshots of aiohttp's decoded WS message queue.

This is diagnostic evidence, never a clock-source or market freshness override.
It does not time socket arrival, TLS decryption, parser admission, or exact dwell.
"""
from collections import deque
import time

import aiohttp

from .ws_network import NetworkProbe

SUPPORTED_AIOHTTP='3.14.5'

def unavailable_buffer_snapshot(reason,*,error_type=None):
    result=dict(version=1,aiohttp_version=aiohttp.__version__,observed_monotonic_ns=time.monotonic_ns(),
        supported=False,unavailable_reason=reason,queue_messages=None,queue_accounted_bytes=None,
        queue_high_water_accounted_bytes=None,protocol_reading_paused=None,parser_stalled_on_queue=None,
        oldest_observed_age_lower_bound_ms=None,parser_unparsed_bytes=None,os_receive_bytes=None,tls_buffer_bytes=None)
    if error_type is not None:result['diagnostic_exception_type']=error_type
    return result

class ReceiveBufferProbe:
    def __init__(self):
        self._head=None
        self._seen_ns=None

    def snapshot(self,ws,*,now_ns=None):
        now_ns=time.monotonic_ns() if now_ns is None else now_ns
        result=dict(version=1,aiohttp_version=aiohttp.__version__,observed_monotonic_ns=now_ns,
            supported=False,queue_messages=None,queue_accounted_bytes=None,queue_high_water_accounted_bytes=None,
            protocol_reading_paused=None,parser_stalled_on_queue=None,oldest_observed_age_lower_bound_ms=None,
            parser_unparsed_bytes=None,os_receive_bytes=None,tls_buffer_bytes=None)
        if aiohttp.__version__!=SUPPORTED_AIOHTTP:
            self._head=self._seen_ns=None
            return result|dict(unavailable_reason='unverified_aiohttp_version')
        try:
            queue=ws._reader
            buffer=queue._buffer
            size=queue._size;limit=queue._limit
            paused=queue._protocol._reading_paused
            stalled=queue._stalled_reader
            if not isinstance(buffer,deque) or type(size) is not int or type(limit) is not int or size<0 or limit<=0 or type(paused) is not bool:
                raise TypeError('unsupported_queue_layout')
            count=len(buffer)
            head=buffer[0][0] if count else None
        except (AttributeError,TypeError,IndexError):
            self._head=self._seen_ns=None
            return result|dict(unavailable_reason='unverified_queue_layout')
        if head is None or getattr(head,'type',None) not in (aiohttp.WSMsgType.TEXT,aiohttp.WSMsgType.BINARY):
            self._head=self._seen_ns=None
            lower=None
        elif head is self._head and self._seen_ns is not None and now_ns>=self._seen_ns:
            lower=(now_ns-self._seen_ns)/1e6
        else:
            # This starts when we first SEE an already queued message, not
            # when aiohttp enqueues it. Hold only one reference, no payload log.
            self._head=head;self._seen_ns=now_ns;lower=0.0
        return result|dict(supported=True,queue_messages=count,queue_accounted_bytes=size,
            queue_high_water_accounted_bytes=limit,protocol_reading_paused=paused,
            parser_stalled_on_queue=stalled is not None,oldest_observed_age_lower_bound_ms=lower)


class BufferPersistenceError(RuntimeError):
    """Diagnostic journal failure is a storage failure, not a network retry."""


class BufferDiagnostics:
    """Constant-size per-connection aggregation. Inspection errors are optional;
    persistence errors are deliberately NOT swallowed by this class.
    """
    def __init__(self):
        self.probe=ReceiveBufferProbe()
        self.network_probe=NetworkProbe()
        self.disabled_error_type=None
        self.totals=dict(samples=0,supported_samples=0,unavailable_samples=0,
            peak_queue_messages=None,peak_queue_accounted_bytes=None,
            max_oldest_observed_age_lower_bound_ms=None,paused_snapshots=0,parser_stalled_snapshots=0,
            sampling_cost_max_ms=0.0,last_supported=None,last_unavailable_reason=None)

    def sample(self,ws,phase):
        started=time.perf_counter_ns()
        # A disabled observer returns an explicitly unknown snapshot and is not
        # retried on every tick. No diagnostic exception text/payload is logged.
        if self.disabled_error_type is not None:
            snapshot=unavailable_buffer_snapshot('diagnostic_exception',error_type=self.disabled_error_type)
        else:
            try:
                snapshot=self.probe.snapshot(ws)
            except Exception as exc:
                self.disabled_error_type=type(exc).__name__[:80]
                self.probe=None  # release a possibly retained head
                snapshot=unavailable_buffer_snapshot('diagnostic_exception',error_type=self.disabled_error_type)
        if self.disabled_error_type is not None:
            snapshot.update(supported=False,unavailable_reason='diagnostic_exception',diagnostic_exception_type=self.disabled_error_type)
        network=self.network_probe.snapshot(ws)
        self.totals['samples']+=1
        supported=snapshot['supported'];self.totals['last_supported']=supported
        self.totals['last_unavailable_reason']=snapshot.get('unavailable_reason')
        self.totals['supported_samples' if supported else 'unavailable_samples']+=1
        for source,target in (('queue_messages','peak_queue_messages'),('queue_accounted_bytes','peak_queue_accounted_bytes'),('oldest_observed_age_lower_bound_ms','max_oldest_observed_age_lower_bound_ms')):
            value=snapshot[source]
            if value is not None:
                previous=self.totals[target];self.totals[target]=value if previous is None else max(previous,value)
        self.totals['paused_snapshots']+=int(snapshot['protocol_reading_paused'] is True)
        self.totals['parser_stalled_snapshots']+=int(snapshot['parser_stalled_on_queue'] is True)
        cost=(time.perf_counter_ns()-started)/1e6
        self.totals['sampling_cost_max_ms']=max(self.totals['sampling_cost_max_ms'],cost)
        return dict(version=1,phase=phase,snapshot=snapshot,network=network,sampling_cost_ms=cost,totals=self.summary())

    def summary(self):return self.totals.copy()|{'network':self.network_probe.totals.copy()}
