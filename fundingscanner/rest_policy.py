"""Conservative transient classification for periodic public REST checks only."""
import ssl
import aiohttp

RETRYABLE_FAILURE = object()


def retryable_http(status, code):
    # Explicit API errors and throttle/block responses always take the terminal path.
    return status in (500, 502, 503, 504) and code in (None, 0)


def retryable_exception(error):
    if isinstance(error, (ssl.SSLError, PermissionError,
                          aiohttp.ClientConnectorCertificateError, aiohttp.ClientConnectorSSLError)):
        return False
    return isinstance(error, (TimeoutError, aiohttp.ClientConnectionError,
                              aiohttp.ClientPayloadError, OSError))
