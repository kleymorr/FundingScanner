"""Separate loopback gateway for an HTTPS reverse proxy; no exchange requests.

Only the static shell, SDK bootstrap and minimal health are public. All /api/*
routes except the login exchange require an opaque owner session header.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import threading
import time
from urllib.parse import urlsplit
from http.server import ThreadingHTTPServer

from .local_card import Handler, WEB, load_card, fetch_settings
from .probe import ROOT
from .telegram_auth import validate_owner, AuthenticationError


CSP = ("default-src 'self'; script-src 'self' https://telegram.org; style-src 'self'; "
       "connect-src 'self'; img-src 'self' data:; object-src 'none'; base-uri 'none'; "
       "form-action 'self'; frame-ancestors https://web.telegram.org")


def parse_origin(value):
    parsed = urlsplit(value)
    if (parsed.scheme != 'https' or not parsed.hostname or parsed.username or parsed.password
            or parsed.path or parsed.query or parsed.fragment
            or not re.fullmatch(r'[a-z0-9.-]+(?::[0-9]+)?', parsed.netloc)
            or parsed.hostname in ('localhost', '127.0.0.1')):
        raise ValueError('Нужен точный HTTPS origin без пути, например https://scanner.example.com')
    if parsed.port is not None and not 1 <= parsed.port <= 65535:
        raise ValueError('Некорректный порт origin')
    return value


def load_credentials(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.getuid()):
            raise ValueError('Требуются приватные настройки Telegram с правами 0600')
        raw = stream.read(32769)
        if len(raw) > 32768:
            raise ValueError('Некорректная конфигурация Telegram')
    config = json.loads(raw)
    token, owner = config.get('bot_token'), config.get('owner_id')
    if (not isinstance(token, str) or not re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]{20,}', token)
            or type(owner) is not int or not 0 < owner < 2**52):
        raise ValueError('Токен и ID владельца должны быть настроены')
    return token, owner


class OwnerSessions:
    def __init__(self, token, owner, *, wall=time.time, clock=time.monotonic, lifetime=43200):
        self.token, self.owner = token, owner
        self.wall, self.clock, self.lifetime = wall, clock, lifetime
        self.sessions = {}
        self.attempts = []
        self.lock = threading.Lock()

    def login(self, init_data):
        with self.lock:
            now = self.clock()
            self.attempts = [t for t in self.attempts if now-t < 60]
            if len(self.attempts) >= 30:
                raise OverflowError('Login rate limit')
            self.attempts.append(now)
            validate_owner(init_data, self.token, self.owner, now=int(self.wall()))
            self.sessions = {k: v for k, v in self.sessions.items() if v > now}
            if len(self.sessions) >= 32:
                del self.sessions[min(self.sessions, key=self.sessions.get)]
            value = secrets.token_urlsafe(32)
            self.sessions[hashlib.sha256(value.encode()).digest()] = now+self.lifetime
            return value

    def accepts(self, value):
        if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{43}', value):
            return False
        key = hashlib.sha256(value.encode()).digest()
        with self.lock:
            deadline = self.sessions.get(key)
            if deadline is None:
                return False
            if deadline <= self.clock():
                del self.sessions[key]
                return False
            return True


class TelegramHandler(Handler):
    def log_message(self, format, *args):
        # Never log paths/query strings, headers, bodies, initData or credentials.
        pass

    def allowed_host(self):
        return (len(self.headers.get_all('Host', [])) == 1
                and self.headers.get('Host') == urlsplit(self.server.public_origin).netloc)

    def allowed_origin(self):
        return (len(self.headers.get_all('Origin', [])) == 1
                and self.headers.get('Origin') == self.server.public_origin)

    def end_headers(self):
        self.send_header('Permissions-Policy', 'camera=(), microphone=(), geolocation=()')
        super().end_headers()

    def send_header(self, keyword, value):
        if keyword.lower() == 'content-security-policy':
            value = CSP
        super().send_header(keyword, value)

    def authorized(self):
        return (len(self.headers.get_all('X-Funding-Session', [])) == 1
                and self.server.owner_sessions.accepts(self.headers.get('X-Funding-Session')))

    def do_GET(self):
        if not self.allowed_host():
            return self.send(403, {'error': 'Недопустимый адрес'})
        if self.path.startswith('/api/') and not self.authorized():
            return self.send(401, {'error': 'Откройте приложение через своего Telegram-бота.'})
        if self.path == '/health':
            return self.send(200, {'project': 'fundingscanner-telegram', 'authentication_required': True})
        if self.path == '/':
            html = (WEB/'index.html').read_text()
            html = html.replace('<html lang="ru">', '<html lang="ru" class="telegram-locked">')
            html = html.replace('<script src="/app.js" defer>', '<script src="https://telegram.org/js/telegram-web-app.js" defer></script><script src="/telegram.js" defer></script><script src="/app.js" defer>')
            html = html.replace('<body>', '<body><p id="telegram-access" role="alert">Проверяем вход через Telegram…</p>')
            html = html.replace('Локальный просмотр', 'Telegram Mini App')
            return self.send(200, html.encode(), 'text/html; charset=utf-8')
        if self.path == '/telegram.js':
            return self.send(200, (WEB/'telegram.js').read_bytes(), 'text/javascript; charset=utf-8')
        return super().do_GET()

    def do_POST(self):
        if not self.allowed_host() or not self.allowed_origin():
            return self.send(403, {'error': 'Недопустимый источник запроса'})
        if self.path == '/api/auth':
            try:
                if (len(self.headers.get_all('Content-Length', [])) != 1
                        or self.headers.get('Transfer-Encoding') is not None):
                    raise ValueError()
                length = int(self.headers.get('Content-Length', '0'))
                if (not 0 < length <= 32768
                        or self.headers.get('Content-Type', '').split(';')[0] != 'application/json'):
                    raise ValueError()
                data = json.loads(self.rfile.read(length))
                if not isinstance(data, dict) or set(data) != {'init_data'}:
                    raise ValueError()
                session = self.server.owner_sessions.login(data['init_data'])
                return self.send(200, {'session': session, 'expires_in': self.server.owner_sessions.lifetime})
            except OverflowError:
                return self.send(429, {'error': 'Слишком много попыток входа. Подождите минуту.'})
            except (ValueError, TypeError, AuthenticationError):
                return self.send(401, {'error': 'Вход не подтверждён. Закройте и заново откройте Mini App.'})
        if not self.path.startswith('/api/'):
            return self.send(404, {'error': 'Страница не найдена'})
        if not self.authorized():
            return self.send(401, {'error': 'Сеанс завершён. Заново откройте Mini App.'})
        if (len(self.headers.get_all('Content-Length', [])) != 1
                or self.headers.get('Transfer-Encoding') is not None):
            return self.send(400, {'error': 'Недопустимый запрос'})
        return super().do_POST()

    def setup(self):
        super().setup()
        self.connection.settimeout(10)


class GatewayServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 16

    def handle_error(self, request, client_address):
        # No exception repr/traceback which could disclose request credentials.
        print('Telegram gateway request failed; sensitive details suppressed', flush=True)


def build_server(origin, token, owner, *, port=55801):
    origin = parse_origin(origin)
    server = GatewayServer(('127.0.0.1', port), TelegramHandler)
    server.public_origin = origin
    server.owner_sessions = OwnerSessions(token, owner)
    server.settings_reader = fetch_settings
    return server


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--origin', required=True)
    parser.add_argument('--port', type=int, default=55801)
    args = parser.parse_args()
    token, owner = load_credentials(ROOT/'.local/telegram.json')
    server = build_server(args.origin, token, owner, port=args.port)
    try:
        from .local_card import initial_datasets
        server.datasets = initial_datasets()
        server.dataset = server.datasets['BTC']
        print('Telegram gateway ready on loopback; HTTPS reverse proxy is required.', flush=True)
        server.serve_forever(poll_interval=.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    try:
        main()
    except Exception:
        raise SystemExit('Telegram gateway failed: check private configuration, origin, port and database; sensitive details suppressed')
