import hashlib
import hmac
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

from fundingscanner.telegram_server import (OwnerSessions, TelegramHandler, build_server,
                                          load_credentials, parse_origin)
from fundingscanner.telegram_auth import AuthenticationError

TOKEN = '12345:'+'synthetic_'*4
OWNER = 42
ORIGIN = 'https://scanner.example.com'


def signed(user=OWNER, date=None):
    fields = {'auth_date': str(int(time.time()) if date is None else date), 'user': json.dumps({'id': user})}
    check = '\n'.join(k+'='+v for k,v in sorted(fields.items()))
    secret = hmac.digest(b'WebAppData', TOKEN.encode(), 'sha256')
    return urlencode(fields | {'hash': hmac.digest(secret, check.encode(), 'sha256').hex()})


class SessionTests(unittest.TestCase):
    def test_expiry_is_monotonic_and_sessions_do_not_extend(self):
        clock = [100.0]
        store = OwnerSessions(TOKEN, OWNER, wall=lambda:1000, clock=lambda:clock[0], lifetime=43200)
        token = store.login(signed(date=1000))
        clock[0] = 100+301
        self.assertTrue(store.accepts(token))  # longer than initial login validity
        clock[0] = 100+43199
        self.assertTrue(store.accepts(token))
        clock[0] += 1
        self.assertFalse(store.accepts(token))
        self.assertFalse(OwnerSessions(TOKEN, OWNER).accepts(token))  # restart

    def test_reject_wrong_owner_tampering_and_expired_login(self):
        store = OwnerSessions(TOKEN, OWNER)
        for value in (signed(user=99), signed(date=1), signed()+'x'):
            with self.assertRaises(AuthenticationError):store.login(value)
        self.assertFalse(store.accepts(None));self.assertFalse(store.accepts('x'*500))

    def test_session_count_and_login_rate_are_bounded(self):
        clock = [100.0]
        store = OwnerSessions(TOKEN, OWNER, wall=lambda:1000, clock=lambda:clock[0])
        tokens=[]
        for _ in range(40):
            tokens.append(store.login(signed(date=1000)));clock[0]+=61
        self.assertEqual(len(store.sessions),32);self.assertFalse(store.accepts(tokens[0]));self.assertTrue(store.accepts(tokens[-1]))
        for _ in range(30):store.login(signed(date=1000))
        with self.assertRaises(OverflowError):store.login(signed(date=1000))
        clock[0]+=60;store.login(signed(date=1000))

    def test_private_configuration_and_missing_owner(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'telegram.json'
            path.write_text(json.dumps({'bot_token':TOKEN,'owner_id':OWNER}));path.chmod(0o600)
            self.assertEqual(load_credentials(path),(TOKEN,OWNER))
            path.chmod(0o644)
            with self.assertRaises(ValueError):load_credentials(path)
            path.chmod(0o600);link=Path(tmp)/'link';link.symlink_to(path)
            with self.assertRaises(OSError):load_credentials(link)
            path.write_text(json.dumps({'bot_token':TOKEN,'owner_id':None}))
            with self.assertRaises(ValueError):load_credentials(path)

    def test_https_origin_is_explicit(self):
        self.assertEqual(parse_origin(ORIGIN),ORIGIN)
        for origin in ('http://scanner.example.com','https://x/path','https://x/','https://a@x','https://x?q=1','https://localhost','https://x:0'):
            with self.assertRaises(ValueError):parse_origin(origin)


class TelegramRouteTests(unittest.TestCase):
    def setUp(self):
        self.server=build_server(ORIGIN,TOKEN,OWNER,port=0)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    def tearDown(self):
        self.server.shutdown();self.server.server_close();self.thread.join()
    def request(self,method,path,body=None,session=None,origin=ORIGIN,host='scanner.example.com',extra=None):
        connection=HTTPConnection('127.0.0.1',self.server.server_port,timeout=3)
        headers={'Host':host,'Content-Type':'application/json'}
        if origin is not None:headers['Origin']=origin
        if session is not None:headers['X-Funding-Session']=session
        if extra:headers.update(extra)
        connection.request(method,path,None if body is None else json.dumps(body),headers)
        response=connection.getresponse();result=response.status,dict(response.getheaders()),response.read();connection.close();return result
    def login(self):
        status,_,body=self.request('POST','/api/auth',{'init_data':signed()})
        self.assertEqual(status,200);return json.loads(body)['session']

    def test_every_private_route_is_blocked_before_read_or_write(self):
        routes=[('GET','/api/card'),('GET','/api/settings'),('GET','/api/pins'),
                ('POST','/api/card'),('POST','/api/settings'),('POST','/api/pins'),
                ('POST','/api/pins/view'),('GET','/api/future'),('POST','/api/future')]
        with patch('fundingscanner.local_card.response_payload') as card, patch('fundingscanner.local_card.fetch_settings') as settings, patch('fundingscanner.local_card.pin_view') as pins, patch('fundingscanner.local_card.settings_mutation') as mutate, patch('fundingscanner.local_card.pin_mutation') as pin:
            for method,path in routes:
                with self.subTest(method=method,path=path):self.assertEqual(self.request(method,path,{})[0],401)
            for mock in (card,settings,pins,mutate,pin):mock.assert_not_called()

    def test_owner_session_reaches_all_current_routes(self):
        session=self.login()
        for path,target in (('/api/card','response_payload'),('/api/settings','fetch_settings'),('/api/pins','pin_view')):
            with patch('fundingscanner.local_card.'+target,return_value={'checked':True}) as action:
                self.assertEqual(self.request('GET',path,session=session)[0],200);action.assert_called_once()
        for path,target in (('/api/card','response_payload'),('/api/settings','settings_mutation'),('/api/pins','pin_mutation'),('/api/pins/view','pin_view')):
            with patch('fundingscanner.local_card.'+target,return_value={'checked':True}) as action:
                self.assertEqual(self.request('POST',path,{},session=session)[0],200);action.assert_called_once()

    def test_wrong_origin_host_forged_session_and_internal_stop(self):
        session=self.login()
        for origin in (None,'https://evil.example','null'):
            self.assertEqual(self.request('POST','/api/settings',{},session=session,origin=origin)[0],403)
            self.assertEqual(self.request('POST','/api/auth',{'init_data':signed()},origin=origin)[0],403)
        self.assertEqual(self.request('GET','/api/card',session=session,host='evil.example')[0],403)
        self.assertEqual(self.request('GET','/api/card',session='x'*43)[0],401)
        self.assertEqual(self.request('POST','/internal/stop',{},session=session)[0],404)
        self.assertEqual(self.request('GET','/api/card?session='+session)[0],401)

    def test_bad_login_and_expired_session(self):
        for payload in ({'init_data':signed(user=99)},{'init_data':signed(date=1)},{'init_data':'x'},{'init_data':None},{},[]):
            self.assertEqual(self.request('POST','/api/auth',payload)[0],401)
        session=self.login()
        self.server.owner_sessions.clock=lambda:float('inf')
        self.assertEqual(self.request('GET','/api/settings',session=session)[0],401)
        self.assertEqual(self.request('POST','/api/pins',{},session=session)[0],401)

    def test_public_shell_csp_no_credentials_or_control(self):
        for path in ('/','/app.js','/telegram.js','/style.css','/health'):
            status,headers,body=self.request('GET',path,origin=None)
            self.assertEqual(status,200);self.assertEqual(headers['Cache-Control'],'no-store')
            self.assertNotIn(TOKEN.encode(),body);self.assertNotIn('Set-Cookie',headers)
            self.assertIn('frame-ancestors https://web.telegram.org',headers['Content-Security-Policy'])
        status,_,html=self.request('GET','/')
        self.assertIn(b'telegram-locked',html);self.assertIn(b'/telegram.js',html)
        for path in ('/.local/telegram.json','/internal/stop','/../.local/telegram.json'):
            self.assertEqual(self.request('GET',path)[0],404)

    def test_oversized_body_and_chunked_mutations_rejected(self):
        self.assertEqual(self.request('POST','/api/auth',{'init_data':'x'*32768})[0],401)
        session=self.login()
        self.assertEqual(self.request('POST','/api/settings',{},session=session,extra={'Transfer-Encoding':'chunked'})[0],400)
        self.assertEqual(self.request('POST','/api/auth',{},extra={'Transfer-Encoding':'chunked'})[0],401)
