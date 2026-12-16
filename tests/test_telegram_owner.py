from copy import deepcopy
import unittest
from fundingscanner.telegram_owner import OwnerBindingError, select_owner


class OwnerBindingTests(unittest.TestCase):
    def setUp(self):
        self.claim = {'code': 'a'*24, 'created_at': 1000, 'bot_id': 99}
        self.message = {'text': '/start '+'a'*24, 'date': 1010,
                        'from': {'id': 42, 'is_bot': False},
                        'chat': {'id': 42, 'type': 'private'}}

    def select(self, messages, **kwargs):
        return select_owner([{'message': m} for m in messages], self.claim,
                            bot_id=kwargs.get('bot_id', 99), now=kwargs.get('now', 1020))

    def test_exact_private_message_and_duplicates(self):
        self.assertEqual(self.select([self.message, self.message]), 42)

    def test_never_first_sender_or_username(self):
        other = deepcopy(self.message);other['text'] = '/start';other['from']['username'] = 'owner'
        self.assertEqual(self.select([other, self.message]), 42)
        with self.assertRaises(OwnerBindingError):self.select([other])

    def test_ambiguous_senders_fail_closed(self):
        other = deepcopy(self.message);other['from']['id'] = 43;other['chat']['id'] = 43
        with self.assertRaises(OwnerBindingError):self.select([self.message, other])

    def test_group_bot_string_id_and_stale_message_rejected(self):
        changes = [('chat', 'type', 'group'), ('from', 'is_bot', True),
                   ('from', 'id', '42'), ('chat', 'id', 43)]
        for group, field, value in changes:
            message = deepcopy(self.message);message[group][field] = value
            with self.subTest(change=(group, field)), self.assertRaises(OwnerBindingError):self.select([message])
        for date in (999, 1051):
            message = deepcopy(self.message);message['date'] = date
            with self.assertRaises(OwnerBindingError):self.select([message])

    def test_expired_future_or_wrong_bot_challenge(self):
        for kwargs in ({'now': 4601}, {'now': 999}, {'bot_id': 100}):
            with self.assertRaises(OwnerBindingError):self.select([self.message], **kwargs)

    def test_malformed_and_edited_updates_cannot_bind(self):
        updates = [None, {}, {'message': None}, {'edited_message': self.message}, {'message': {'text': 42}}]
        with self.assertRaises(OwnerBindingError):select_owner(updates, self.claim, bot_id=99, now=1020)
