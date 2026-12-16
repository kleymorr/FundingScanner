"""Pure Telegram Mini App owner validation; no network, sessions or HTTP wiring.

Bot-token HMAC validation includes every decoded field except ``hash``.
Never log init_data, tokens, or the supplied user object.
"""
from dataclasses import dataclass
import hashlib
import hmac
import json
import re
from urllib.parse import parse_qsl


class AuthenticationError(ValueError):
    """Generic rejection deliberately contains no incoming credentials."""


@dataclass(frozen=True)
class OwnerIdentity:
    user_id: int
    auth_date: int


def validate_owner(init_data: str, bot_token: str, owner_id: int, *, now: int,
                   max_age: int = 300, future_tolerance: int = 30) -> OwnerIdentity:
    """Verify signed initData and an explicit single-owner allowlist.

    Accept age <= max_age and clock lead <= future_tolerance. These are local
    policy choices, not Telegram defaults. This does not create a session or
    prevent replay of a captured valid credential within its validity window.
    """
    if (not isinstance(bot_token, str) or not bot_token.strip()
            or type(owner_id) is not int or not 0 < owner_id < 2**52
            or type(now) is not int or type(max_age) is not int or max_age <= 0
            or type(future_tolerance) is not int or future_tolerance < 0):
        raise ValueError('Invalid authentication configuration')
    def reject():
        raise AuthenticationError('Telegram authentication rejected')
    if not isinstance(init_data, str) or not init_data or len(init_data) > 16384:
        reject()
    try:
        init_data.encode('utf-8', errors='strict')
        if re.search(r'%(?![0-9a-fA-F]{2})', init_data):
            reject()
        pairs = parse_qsl(init_data, keep_blank_values=True, strict_parsing=True,
                          encoding='utf-8', errors='strict', max_num_fields=64)
    except (ValueError, UnicodeError):
        reject()
    fields = dict(pairs)
    if len(fields) != len(pairs) or any(not re.fullmatch(r'[A-Za-z0-9_]+', k) for k in fields):
        reject()
    supplied_hash = fields.pop('hash', '')
    if not re.fullmatch(r'[0-9a-fA-F]{64}', supplied_hash):
        reject()
    check = '\n'.join(f'{key}={fields[key]}' for key in sorted(fields))
    secret = hmac.digest(b'WebAppData', bot_token.encode('utf-8'), 'sha256')
    expected = hmac.new(secret, check.encode('utf-8'), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, supplied_hash.lower()):
        reject()
    date = fields.get('auth_date', '')
    if not re.fullmatch(r'[0-9]{1,12}', date):
        reject()
    auth_date = int(date)
    if now - auth_date > max_age or auth_date - now > future_tolerance:
        reject()
    try:
        # Duplicate JSON fields are ambiguous and are rejected even if signed.
        def unique_object(pairs):
            result = dict(pairs)
            if len(result) != len(pairs):
                reject()
            return result
        user = json.loads(fields.get('user', ''), object_pairs_hook=unique_object)
    except (ValueError, TypeError, RecursionError):
        reject()
    if not isinstance(user, dict) or type(user.get('id')) is not int or user['id'] != owner_id:
        reject()
    return OwnerIdentity(user_id=owner_id, auth_date=auth_date)
