"""Bounded public WebSocket diagnostics; never serialize headers or full frames."""
import re


def safe_text(value, limit=512):
    text = str(value)
    text = re.sub(r'(?:https?|wss?)://[^\s\'\"<>]+', '<url>', text)
    text = re.sub(r'(?i)(authorization|password|token|api[_-]?key)(\s*[:=]\s*)([^\s,;]+)', r'\1\2<redacted>', text)
    return ''.join(ch if ch.isprintable() else ' ' for ch in text)[:limit]


def exception_info(error, depth=0):
    if not isinstance(error, BaseException):
        return None
    result = dict(type=type(error).__name__, message=safe_text(error))
    if isinstance(error, OSError):
        result['errno'] = error.errno
    status = getattr(error, 'status', None)
    if isinstance(status, int):
        result['http_status'] = status
    cause = error.__cause__
    if depth < 2 and cause is not error and cause is not None:
        result['cause'] = exception_info(cause, depth+1)
    return result


def socket_details(ws, message=None):
    get_exception = getattr(ws, 'exception', None)
    error = get_exception() if callable(get_exception) else None
    result = dict(close_code=getattr(ws, 'close_code', None), transport_exception=exception_info(error))
    first_close = getattr(ws, 'first_close_context', None)
    if first_close is not None:
        result['first_local_close'] = first_close.copy()
    if message is not None:
        typ = message.type
        result['message_type'] = getattr(typ, 'name', str(typ))
        if result['message_type'] == 'CLOSE':
            # Only CLOSE carries a peer-provided status/reason. 1006 is usually local.
            result['peer_close_code'] = message.data if isinstance(message.data, int) else None
            result['peer_close_reason'] = safe_text(getattr(message, 'extra', None) or '')
        elif result['message_type'] == 'ERROR':
            result['message_exception'] = exception_info(message.data)
    return result
