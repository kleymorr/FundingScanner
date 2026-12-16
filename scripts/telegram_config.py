#!/usr/bin/env python3
"""Local interactive credential creation; never calls Telegram or prints tokens."""
import getpass
import json
import os
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]


def save_new(path, username, token):
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{4,31}', username) or not username.lower().endswith('bot'):
        raise ValueError('Некорректный username бота')
    if not isinstance(token, str) or not re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]{20,}', token):
        raise ValueError('Неверный формат токена; файл не создан')
    # Exclusive creation refuses existing files/symlinks and prevents overwrite.
    payload = json.dumps({'bot_username': username, 'bot_token': token, 'owner_id': None}, indent=2)+'\n'
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        Path(path).unlink(missing_ok=True)
        raise


def main():
    if len(sys.argv) != 2:
        print('Использование: scripts/telegram-config FunUnlockBot', file=sys.stderr)
        return 2
    if not sys.stdin.isatty():
        print('Запустите команду в обычном Терминале: нужен скрытый ввод.', file=sys.stderr)
        return 2
    private = ROOT / '.local'
    private.mkdir(mode=0o700, exist_ok=True)
    path = private / 'telegram.json'
    if path.exists() or path.is_symlink():
        print('Конфигурация уже существует; перезапись отключена.', file=sys.stderr)
        return 2
    try:
        token = getpass.getpass('Вставьте токен BotFather (ввод скрыт) и нажмите Enter: ').strip()
        save_new(path, sys.argv[1].removeprefix('@'), token)
    except (ValueError, OSError):
        print('Не удалось сохранить конфигурацию: проверьте формат и права. Токен не выводится.', file=sys.stderr)
        return 1
    except (EOFError, KeyboardInterrupt):
        print('\nВвод отменён.', file=sys.stderr)
        return 1
    print('Токен сохранён локально с правами 0600. ID владельца ещё не настроен.')
    print('Соединение с Telegram не проверялось. Сообщите в чате: «токен сохранён».')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
