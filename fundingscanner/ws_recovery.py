"""Finite per-channel recovery policy; source freshness remains a separate gate."""
import aiohttp
from .rest_policy import retryable_exception


def backoff_seconds(failures,base,cap,jitter):
    return min(cap,base*(2**min(max(failures-1,0),20))+jitter)


def recoverable_ws_error(error,phase,closure):
    if phase=='process_text':
        return False  # Payload/encoder failures must not be hidden by reconnecting.
    if isinstance(error,aiohttp.WSServerHandshakeError):
        return error.status in (500,502,503,504)
    if phase=='close_event':
        code=closure.get('peer_close_code') or closure.get('close_code')
        return code in (None,1000,1001,1006,1011,1012,1013,1014)
    return retryable_exception(error)
