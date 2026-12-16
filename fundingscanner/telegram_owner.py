"""Select an owner from an explicitly requested private-chat setup challenge.

This never chooses the first sender automatically and performs no I/O.
"""
import hmac


class OwnerBindingError(ValueError):
    pass


def select_owner(updates, claim, *, bot_id, now):
    if (type(bot_id) is not int or type(now) is not int
            or not isinstance(claim, dict) or claim.get('bot_id') != bot_id
            or type(claim.get('created_at')) is not int
            or not 0 <= now - claim['created_at'] <= 3600
            or not isinstance(claim.get('code'), str) or len(claim['code']) != 24):
        raise OwnerBindingError('Invalid or expired owner challenge')
    if not isinstance(updates, list):
        raise OwnerBindingError('Invalid Telegram updates')
    expected = '/start ' + claim['code']
    candidates = set()
    for update in updates:
        if not isinstance(update, dict):
            continue
        message = update.get('message')
        if not isinstance(message, dict):
            continue
        text = message.get('text')
        if not isinstance(text, str) or not hmac.compare_digest(text.encode(), expected.encode()):
            continue
        sender, chat, date = message.get('from'), message.get('chat'), message.get('date')
        if not isinstance(sender, dict) or not isinstance(chat, dict):
            continue
        user_id = sender.get('id')
        if (type(user_id) is not int or not 0 < user_id < 2**52
                or sender.get('is_bot') is not False or chat.get('type') != 'private'
                or type(chat.get('id')) is not int or chat['id'] != user_id
                or type(date) is not int or not claim['created_at'] <= date <= now + 30):
            continue
        candidates.add(user_id)
    if len(candidates) != 1:
        raise OwnerBindingError('No unique owner message found')
    return candidates.pop()
