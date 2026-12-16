import hashlib
import hmac
import json
import unittest
from urllib.parse import urlencode
from fundingscanner.telegram_auth import AuthenticationError, OwnerIdentity, validate_owner

TOKEN = '123456:synthetic-test-token'
OWNER = 1234567890123
NOW = 1800000000


def signed(**changes):
    fields = {'auth_date': str(NOW), 'user': json.dumps({'id': OWNER, 'first_name': 'Имя + & ='}),
              'query_id': 'test+query/='}
    fields.update(changes)
    check = '\n'.join(key + '=' + value for key, value in sorted(fields.items()))
    secret = hmac.new(b'WebAppData', TOKEN.encode(), hashlib.sha256).digest()
    fields['hash'] = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
    return urlencode(fields)


class TelegramAuthTests(unittest.TestCase):
    def validate(self, data, **kwargs):
        return validate_owner(data, TOKEN, OWNER, now=NOW, **kwargs)

    def test_owner_and_percent_encoded_unicode(self):
        self.assertEqual(self.validate(signed()), OwnerIdentity(OWNER, NOW))

    def test_mutated_user_and_wrong_token_rejected(self):
        data = signed()
        with self.assertRaises(AuthenticationError):
            self.validate(data.replace(str(OWNER), '999'))
        with self.assertRaises(AuthenticationError):
            validate_owner(data, 'wrong-token', OWNER, now=NOW)

    def test_signed_other_user_and_username_impersonation_rejected(self):
        for user in ({'id': OWNER + 1, 'username': 'owner'}, {'username': 'owner'}, {'id': str(OWNER)}, {'id': True}, [], None):
            with self.subTest(user=user), self.assertRaises(AuthenticationError):
                self.validate(signed(user=json.dumps(user)))

    def test_age_and_future_boundaries(self):
        for age in (300, -30, 0):
            self.validate(signed(auth_date=str(NOW-age)))
        for age in (301, -31):
            with self.assertRaises(AuthenticationError):
                self.validate(signed(auth_date=str(NOW-age)))

    def test_hash_duplicates_and_bad_encoding(self):
        for data in ('', 'hash=abc', signed()+'&user=x', signed()+'&%75ser=x',
                     signed()+'&x=%ZZ', signed()+'&x=%FF', signed()+'&broken',
                     'x='+'a'*16385, signed()+'&hash='+'0'*64):
            with self.subTest(data_length=len(data)), self.assertRaises(AuthenticationError):
                self.validate(data)

    def test_invalid_signed_json_and_dates(self):
        for user in ('{', '{"id":1,"id":'+str(OWNER)+'}'):
            with self.assertRaises(AuthenticationError): self.validate(signed(user=user))
        for date in ('', 'NaN', str(NOW)+'.0', '-1'):
            with self.assertRaises(AuthenticationError): self.validate(signed(auth_date=date))

    def test_additional_fields_including_signature_are_signed(self):
        data = signed(signature='synthetic-signature', start_param='watch')
        self.validate(data)
        with self.assertRaises(AuthenticationError):
            self.validate(data.replace('synthetic-signature', 'changed'))

    def test_bad_configuration_fails_closed(self):
        for owner in (None, True, 0, -1, '123', 2**52):
            with self.assertRaises(ValueError): validate_owner(signed(), TOKEN, owner, now=NOW)
        with self.assertRaises(ValueError): validate_owner(signed(), '', OWNER, now=NOW)

    def test_error_does_not_disclose_payload_or_token(self):
        with self.assertRaises(AuthenticationError) as error: self.validate('SECRET=value')
        self.assertEqual(str(error.exception), 'Telegram authentication rejected')
