"""Observe aiohttp's public close hook and handshake tracing, without patching aiohttp."""
import time

import aiohttp

from .ws_diagnostics import exception_info


def reader_close_evidence(ws):
    """Bounded, non-consuming observation before close can replace an error.

    EOF is a reader fact, not a peer CLOSE or an explanation of network loss.
    Private reader access is gated to the locally verified aiohttp version.
    Failure of this optional observer must never prevent socket cleanup.
    """
    result=dict(version=1,supported=False,reader_eof=None,reader_exception=None,
                transport_is_closing=None)
    if aiohttp.__version__!='3.14.5':
        return result|dict(unavailable_reason='unverified_aiohttp_version')
    try:
        reader=ws._reader
        eof=reader.is_eof()
        error=reader.exception()
        if type(eof) is not bool or (error is not None and not isinstance(error,BaseException)):
            return result|dict(unavailable_reason='unverified_reader_layout')
        result.update(supported=True,reader_eof=eof,reader_exception=exception_info(error))
        # Socket metadata can be unavailable during EOF; retain reader evidence.
        try:
            closing=ws._writer.transport.is_closing()
            if type(closing) is bool:result['transport_is_closing']=closing
        except Exception:
            pass
        return result
    except Exception as exc:
        return result|dict(unavailable_reason='reader_inspection_unavailable',
                           diagnostic_exception_type=type(exc).__name__[:80])


class ObservedWebSocketResponse(aiohttp.ClientWebSocketResponse):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.first_close_context = None
        self._observed_receives = 0

    async def receive(self,timeout=None):
        self._observed_receives += 1
        try:
            return await super().receive(timeout=timeout)
        finally:
            self._observed_receives -= 1

    async def close(self,*,code=aiohttp.WSCloseCode.OK,message=b''):
        if self.first_close_context is None:
            self.first_close_context = dict(
                during_receive=bool(self._observed_receives),
                close_code_before=self.close_code,
                exception_before=exception_info(self.exception()),
                requested_local_close_code=int(code),
                observed_monotonic_ns=time.monotonic_ns(),
                reader_before_close=reader_close_evidence(self))
        return await super().close(code=code,message=message)


def handshake_trace(probe):
    """Record registered WS attempts only. No IPs, headers, query strings, or bodies."""
    trace = aiohttp.TraceConfig()

    async def start(session,ctx,params):
        context=probe.handshake_context.get((params.url.host,params.url.path,params.url.query_string)) or probe.handshake_context.get((params.url.host,params.url.path))
        if context is None:
            ctx.ws_attempt=None
            return
        ctx.ws_attempt=dict(context)
        ctx.ws_attempt.update(host=params.url.host,path=params.url.path)
        ctx.ws_start_ns=time.monotonic_ns()
        ctx.ws_steps=[dict(phase='request_start',elapsed_ms=0)]

    def handler(name):
        async def event(session,ctx,params):
            if getattr(ctx,'ws_attempt',None) is not None:
                ctx.ws_steps.append(dict(phase=name,elapsed_ms=(time.monotonic_ns()-ctx.ws_start_ns)/1e6))
        return event

    async def finish(session,ctx,params):
        attempt=getattr(ctx,'ws_attempt',None)
        if attempt is None:
            return
        error=getattr(params,'exception',None)
        payload=dict(kind=attempt['kind'],attempt=attempt['attempt'],host=attempt['host'],path=attempt['path'],
            outcome='request_exception' if error is not None else 'response_headers_received',
            elapsed_ms=(time.monotonic_ns()-ctx.ws_start_ns)/1e6,
            phases=[step.copy() for step in ctx.ws_steps],exception=exception_info(error),
            http_status=getattr(getattr(params,'response',None),'status',None))
        ctx.ws_attempt=None
        probe.observation(attempt['venue'],'ws_handshake_trace',payload,transport='internal',connection_id=attempt['connection_id'])

    trace.on_request_start.append(start)
    for signal,name in (
        ('on_connection_queued_start','pool_wait_start'),('on_connection_queued_end','pool_wait_end'),
        ('on_dns_cache_hit','dns_cache_hit'),('on_dns_cache_miss','dns_cache_miss'),
        ('on_dns_resolvehost_start','dns_start'),('on_dns_resolvehost_end','dns_end'),
        ('on_connection_create_start','connection_create_start'),('on_connection_create_end','connection_create_end'),
        ('on_connection_reuseconn','connection_reuse'),('on_request_headers_sent','request_headers_sent')):
        getattr(trace,signal).append(handler(name))
    trace.on_request_end.append(finish)
    trace.on_request_exception.append(finish)
    return trace
