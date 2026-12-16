"""Bounded REST timing only; no response bodies, headers, addresses or URL logging."""
import time
import aiohttp

PHASES={
    'request_start':'await_response_headers',
    'pool_wait_start':'pool_wait','pool_wait_end':'connect_or_reuse',
    'connection_create_start':'connect','connection_create_end':'connection_ready',
    'dns_start':'dns','dns_end':'connect','dns_cache_hit':'connect','dns_cache_miss':'connect',
    'connection_reuse':'connection_ready','request_headers_sent':'await_response_headers',
    'response_headers_received':'headers_received','body_read_started':'body_read',
    'body_complete':'body_complete',
}
MAX_STEPS=24

class RestPhases:
    def __init__(self):
        self.started_ns=time.monotonic_ns()
        self.steps=[];self.last_phase='await_response_headers';self.dropped_steps=0
        self.trace_observed=False;self.http_status=None;self.response_decoded_bytes=None
        self.observer_error=None

    def mark(self,name,*,traced=False):
        # Called by optional TraceConfig hooks. An observer must not break HTTP.
        try:
            if name not in PHASES and name!='request_exception':return
            self.trace_observed|=traced
            elapsed=max(0,(time.monotonic_ns()-self.started_ns)/1e6)
            if name in PHASES:self.last_phase=PHASES[name]
            if len(self.steps)<MAX_STEPS:self.steps.append(dict(event=name,elapsed_ms=elapsed))
            else:self.dropped_steps+=1
        except Exception as exc:
            self.observer_error=type(exc).__name__[:80]

    def headers(self,status):
        if self.http_status is None:
            if type(status) is int:self.http_status=status
            self.mark('response_headers_received')

    def body_progress(self,response):
        # total_bytes counts decoded bytes fed to aiohttp, not bytes on the wire
        # or the number consumed by text(). Inspection never consumes content.
        try:
            count=response.content.total_bytes
            if type(count) is int and count>=0:self.response_decoded_bytes=count
        except Exception:
            pass

    def snapshot(self):
        return dict(version=1,trace_observed=self.trace_observed,
            last_phase=self.last_phase if self.observer_error is None else 'unknown',
            steps=[step.copy() for step in self.steps],dropped_steps=self.dropped_steps,
            http_status=self.http_status,response_decoded_bytes=self.response_decoded_bytes,
            observer_error=self.observer_error)


def rest_trace():
    """Request-scoped ctx keeps concurrent venues and WS tracing separate."""
    trace=aiohttp.TraceConfig()
    def hook(name):
        async def event(session,ctx,params):
            phase=getattr(ctx,'trace_request_ctx',None)
            if isinstance(phase,RestPhases):
                phase.mark(name,traced=True)
        return event
    for signal,name in (
        ('on_request_start','request_start'),
        ('on_connection_queued_start','pool_wait_start'),('on_connection_queued_end','pool_wait_end'),
        ('on_connection_create_start','connection_create_start'),('on_connection_create_end','connection_create_end'),
        ('on_dns_resolvehost_start','dns_start'),('on_dns_resolvehost_end','dns_end'),
        ('on_dns_cache_hit','dns_cache_hit'),('on_dns_cache_miss','dns_cache_miss'),
        ('on_connection_reuseconn','connection_reuse'),('on_request_headers_sent','request_headers_sent'),
        ('on_request_exception','request_exception')):
        getattr(trace,signal).append(hook(name))
    return trace
