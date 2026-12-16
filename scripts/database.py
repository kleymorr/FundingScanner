"""Local project PostgreSQL lifecycle. Standard library + installed PostgreSQL tools."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import socket
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = Path(os.environ.get('FUNDINGSCANNER_POSTGRES_CONFIG', str(ROOT / 'config/postgres.json')))
if not CONFIG_PATH.is_absolute():
    CONFIG_PATH = ROOT / CONFIG_PATH
CFG = json.loads(CONFIG_PATH.read_text())
LOCAL = ROOT / '.local'
DATA = LOCAL / 'postgres/data'
LOGS = ROOT / 'var/log'
BACKUPS = ROOT / 'var/backups'
CREDENTIALS = LOCAL / 'credentials.json'
PASSFILE = LOCAL / 'pgpass'


def stamp():
    return datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')


def env():
    # Explicit project connections; inherited libpq variables must not redirect us.
    result = {k: v for k, v in os.environ.items() if not k.startswith('PG')}
    result.update(PGPASSFILE=str(PASSFILE), PGCONNECT_TIMEOUT='4',
                  PGAPPNAME='fundingscanner_local_admin', PGTZ='UTC')
    return result


def run(tool, *args, sql=None, capture=False, check=True):
    command = [str(Path(CFG['pg_bin']) / tool), *map(str, args)]
    return subprocess.run(command, input=sql, text=True, env=env(),
                          capture_output=capture, check=check)


def db(sql, *, database=None, admin=False, port=None):
    return run('psql', '-X', '-w', '-qAt', '-v', 'ON_ERROR_STOP=1',
               '-h', CFG['host'], '-p', port or CFG['port'],
               '-U', CFG['admin_user'] if admin else CFG['owner_user'],
               '-d', database or CFG['database'], sql=sql, capture=True).stdout.strip()


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def ident(value):
    return '"' + value.replace('"', '""') + '"'


def private_write(path, text):
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, 'w') as file:
        file.write(text)
    path.chmod(0o600)


def credentials():
    LOCAL.mkdir(mode=0o700, exist_ok=True)
    LOCAL.chmod(0o700)
    if not CREDENTIALS.exists():
        if (DATA / 'PG_VERSION').exists():
            raise RuntimeError('Existing cluster but credentials missing: restore credentials, do not reset.')
        value = {role: secrets.token_urlsafe(32) for role in ('admin_password', 'owner_password')}
        private_write(CREDENTIALS, json.dumps(value, indent=2) + '\n')
    value = json.loads(CREDENTIALS.read_text())
    # Wildcard port supports the isolated restore cluster; only loopback/project roles.
    private_write(PASSFILE, ''.join(
        f"{CFG['host']}:*:*:{CFG[user]}:{value[password]}\n"
        for user, password in [('admin_user', 'admin_password'), ('owner_user', 'owner_password')]))
    return value


def require_free(port):
    with socket.socket() as probe:
        probe.bind((CFG['host'], port))


def running(data=DATA):
    if not (data / 'PG_VERSION').exists():
        return False
    return run('pg_ctl', '-D', data, 'status', capture=True, check=False).returncode == 0


def verify_identity(data=DATA, port=None):
    actual = db('SHOW data_directory;', database='postgres', admin=True, port=port)
    if Path(actual).resolve() != data.resolve():
        raise RuntimeError(f'Wrong PostgreSQL data_directory: {actual}')


def initialize_cluster(data, port, password):
    if (data / 'PG_VERSION').exists():
        return
    data.parent.mkdir(parents=True, exist_ok=True)
    if data.exists() and any(data.iterdir()):
        raise RuntimeError(f'Nonempty directory without PG_VERSION; inspect manually: {data}')
    pwfile = data.parent / 'init-password'
    private_write(pwfile, password + '\n')
    try:
        run('initdb', '-D', data, '-U', CFG['admin_user'], '--encoding=UTF8', '--locale=C',
            '--auth-local=scram-sha-256', '--auth-host=scram-sha-256', f'--pwfile={pwfile}')
    finally:
        pwfile.unlink(missing_ok=True)
    # TCP only: no global or long-path UNIX socket shared with any other project.
    with (data / 'postgresql.conf').open('a') as file:
        file.write(f"\n# FundingScanner local cluster\nlisten_addresses = '127.0.0.1'\n"
                   f"port = {int(port)}\nunix_socket_directories = ''\n"
                   "timezone = 'UTC'\nlog_timezone = 'UTC'\n"
                   "shared_buffers = '64MB'\nmax_connections = 20\n"
                   "password_encryption = 'scram-sha-256'\n"
                   "logging_collector = off\nlog_min_duration_statement = 1000\n")
    # Match only project roles on IPv4 loopback; no trust authentication.
    (data / 'pg_hba.conf').write_text(
        '# Project local roles only; all unmatched connections are rejected.\n'
        f"host all {CFG['admin_user']},{CFG['owner_user']} 127.0.0.1/32 scram-sha-256\n")


def start_cluster(data=DATA, port=None, logfile=None):
    port = port or CFG['port']
    if not (data / 'PG_VERSION').exists():
        raise RuntimeError('Cluster is not initialized. Run ./scripts/db init')
    if not running(data):
        require_free(port)
        LOGS.mkdir(parents=True, exist_ok=True)
        run('pg_ctl', '-D', data, '-l', logfile or LOGS / 'postgres.log', '-w', '-t', '20', 'start')
    verify_identity(data, port)


def stop_cluster(data=DATA, port=None):
    if running(data):
        verify_identity(data, port)
        run('pg_ctl', '-D', data, '-m', 'fast', '-w', '-t', '20', 'stop')
    else:
        print('PostgreSQL этого проекта остановлена.')


def create_database(database, port):
    value = json.loads(CREDENTIALS.read_text())
    exists = db('SELECT 1 FROM pg_roles WHERE rolname=' + literal(CFG['owner_user']),
                database='postgres', admin=True, port=port)
    if not exists:
        db(f"CREATE ROLE {ident(CFG['owner_user'])} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE "
           f"PASSWORD {literal(value['owner_password'])};", database='postgres', admin=True, port=port)
    exists = db('SELECT 1 FROM pg_database WHERE datname=' + literal(database),
                database='postgres', admin=True, port=port)
    if not exists:
        db(f'CREATE DATABASE {ident(database)} OWNER {ident(CFG["owner_user"])} TEMPLATE template0;',
           database='postgres', admin=True, port=port)


def migrate(database=None, port=None):
    sql = ['BEGIN;', "SELECT pg_advisory_xact_lock(6720261031);",
           'CREATE TABLE IF NOT EXISTS public.schema_migrations ('
           'version text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now());']
    for file in sorted((ROOT / 'migrations').glob('*.sql')):
        if not re.fullmatch(r'[0-9]{3}_[a-z0-9_]+\.sql', file.name):
            raise RuntimeError('Unexpected migration filename: ' + file.name)
        digest = hashlib.sha256(file.read_bytes()).hexdigest()
        name = literal(file.name)
        sql += [f"DO $check$ BEGIN IF EXISTS (SELECT 1 FROM public.schema_migrations "
                f"WHERE version={name} AND sha256<>{literal(digest)}) THEN "
                "RAISE EXCEPTION 'Applied migration has changed'; END IF; END $check$;",
                f'SELECT EXISTS(SELECT 1 FROM public.schema_migrations WHERE version={name}) AS applied \\gset',
                '\\if :applied', '\\else', file.read_text(),
                f'INSERT INTO public.schema_migrations(version,sha256) VALUES ({name},{literal(digest)});',
                '\\endif']
    sql.append('COMMIT;')
    output = db('\n'.join(sql), database=database, port=port)
    if output:
        print(output)
    print('Миграции проверены и применены.')


def logical_state(*, port=None, database=None, snapshot=None):
    prefix = 'BEGIN ISOLATION LEVEL REPEATABLE READ;\n'
    if snapshot:
        prefix += 'SET TRANSACTION SNAPSHOT ' + literal(snapshot) + ';\n'
    tables = [row for row in db(prefix + "SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename;\nCOMMIT;", port=port, database=database).splitlines() if row]
    sql = [prefix]
    for table in tables:
        sql.append(f"SELECT {literal(table)} || ':' || row_to_json(t)::text "
                   f"FROM (SELECT * FROM public.{ident(table)}) t ORDER BY row_to_json(t)::text;")
    sql += ["SELECT 'constraint:' || conrelid::regclass::text || ':' || conname || ':' || "
            "pg_get_constraintdef(oid) FROM pg_constraint WHERE connamespace='public'::regnamespace "
            "ORDER BY conrelid::regclass::text, conname;",
            "SELECT 'index:' || indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY indexdef;",
            "SELECT 'column:' || table_name || ':' || column_name || ':' || data_type || ':' || "
            "is_nullable || ':' || coalesce(column_default,'') || ':' || is_identity "
            "FROM information_schema.columns WHERE table_schema='public' ORDER BY table_name, ordinal_position;",
            'COMMIT;']
    value = db('\n'.join(sql), port=port, database=database)
    return hashlib.sha256(value.encode()).hexdigest()


def backup():
    verify_identity()
    BACKUPS.mkdir(parents=True, exist_ok=True)
    directory = BACKUPS / stamp()
    directory.mkdir(mode=0o700)
    # Keep exported snapshot alive while dump and reference fingerprint read it.
    exporter = subprocess.Popen(
        [str(Path(CFG['pg_bin']) / 'psql'), '-X', '-w', '-qAt', '-v', 'ON_ERROR_STOP=1',
         '-h', CFG['host'], '-p', str(CFG['port']), '-U', CFG['owner_user'], '-d', CFG['database']],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env())
    try:
        exporter.stdin.write('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSELECT pg_export_snapshot();\n')
        exporter.stdin.flush()
        snapshot = exporter.stdout.readline().strip()
        if not re.fullmatch(r'[0-9A-F]+-[0-9A-F]+-[0-9]+', snapshot):
            raise RuntimeError('Could not export backup snapshot')
        run('pg_dump', '-w', '-h', CFG['host'], '-p', CFG['port'], '-U', CFG['owner_user'],
            '-d', CFG['database'], '-Fc', '--snapshot=' + snapshot, '-f', directory / 'database.dump')
        state = logical_state(snapshot=snapshot)
        metadata = dict(created_at_utc=datetime.now(timezone.utc).isoformat(),
                        database=CFG['database'], logical_sha256=state,
                        archive_sha256=hashlib.sha256((directory / 'database.dump').read_bytes()).hexdigest(),
                        postgres_version=run('postgres', '--version', capture=True).stdout.strip())
        (directory / 'manifest.json').write_text(json.dumps(metadata, indent=2) + '\n')
        shutil.copytree(ROOT / 'migrations', directory / 'migrations')
        shutil.copytree(ROOT / 'config', directory / 'config')
    finally:
        exporter.communicate('ROLLBACK;\n', timeout=10)
    run('pg_restore', '--list', directory / 'database.dump', capture=True)
    print('Резервная копия: ' + str(directory))
    return directory


def restore_check(directory):
    directory = Path(directory).resolve()
    metadata = json.loads((directory / 'manifest.json').read_text())
    archive = directory / 'database.dump'
    if hashlib.sha256(archive.read_bytes()).hexdigest() != metadata['archive_sha256']:
        raise RuntimeError('Backup archive checksum mismatch')
    credentials()
    target = ROOT / 'var/restore-checks' / stamp()
    data = target / 'data'
    port = CFG['restore_port']
    require_free(port)
    initialize_cluster(data, port, json.loads(CREDENTIALS.read_text())['admin_password'])
    try:
        start_cluster(data, port, target / 'postgres.log')
        create_database('funding_restore', port)
        run('pg_restore', '-w', '-h', CFG['host'], '-p', port, '-U', CFG['owner_user'],
            '-d', 'funding_restore', '--no-owner', '--no-privileges', '--exit-on-error',
            '--single-transaction', archive)
        actual = logical_state(port=port, database='funding_restore')
        if actual != metadata['logical_sha256']:
            raise RuntimeError('Restored data/schema fingerprint differs from backup snapshot')
        # Sequences are not MVCC; verify their next values cannot collide with restored ids.
        db("DO $$ DECLARE t text; n bigint; m bigint; BEGIN "
           "FOREACH t IN ARRAY ARRAY['assets','exchanges','contracts'] LOOP "
           "EXECUTE format('SELECT max(id) FROM public.%I',t) INTO m; "
           "EXECUTE format('SELECT nextval(%L)', pg_get_serial_sequence('public.'||t,'id')) INTO n; "
           "IF m IS NOT NULL AND n<=m THEN RAISE EXCEPTION 'Unsafe sequence %', t; END IF; "
           "END LOOP; END $$;", port=port, database='funding_restore')
        report = {'result': 'PASS', 'backup': str(directory), 'logical_sha256': actual,
                  'isolated_data_directory': str(data), 'port': port,
                  'checks': ['archive SHA256', 'rows', 'columns', 'PK/FK/CHECK/UNIQUE', 'indexes', 'identity sequences']}
        (target / 'result.json').write_text(json.dumps(report, indent=2) + '\n')
        print('PASS: восстановление в отдельный кластер; строки, схема и индексы совпадают.')
        print('Отчёт: ' + str(target / 'result.json'))
    finally:
        if running(data):
            stop_cluster(data, port)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['init', 'start', 'stop', 'status', 'migrate',
                                          'psql', 'backup', 'restore-check', 'check', 'info'])
    parser.add_argument('path', nargs='?')
    args = parser.parse_args()
    if args.command == 'info':
        print(json.dumps({k: v for k, v in CFG.items() if k != 'pg_bin'}, indent=2))
        print('Пароли: ' + str(CREDENTIALS))
        return
    if args.command == 'status':
        if not running():
            print('STOPPED: кластер FundingScanner не запущен.')
            return
        verify_identity()
        print(db("SELECT current_database(), current_user, inet_server_addr(), inet_server_port();"))
        print('RUNNING: ' + str(DATA))
        print(db('SELECT pg_size_pretty(pg_database_size(current_database()));'))
        return
    if args.command == 'restore-check':
        if not args.path:
            parser.error('restore-check requires backup directory')
        restore_check(args.path)
        return
    if args.command == 'init':
        value = credentials()
        if not running():
            require_free(CFG['port'])
        initialize_cluster(DATA, CFG['port'], value['admin_password'])
        start_cluster()
        create_database(CFG['database'], CFG['port'])
        migrate()
        return
    if args.command == 'start':
        start_cluster()
        return
    if args.command == 'stop':
        stop_cluster()
        return
    verify_identity()
    if args.command == 'migrate':
        migrate()
    elif args.command == 'backup':
        backup()
    elif args.command == 'check':
        before = logical_state()
        print(db((ROOT / 'tests/catalog.sql').read_text()))
        if logical_state() != before:
            raise RuntimeError('Fixture transaction changed persisted rows')
        print('PASS: постоянные строки после ROLLBACK не изменились; identity может иметь пропуски.')
    elif args.command == 'psql':
        options = ['-f', str(Path(args.path).resolve())] if args.path else []
        run('psql', '-X', '-w', '-v', 'ON_ERROR_STOP=1', '-h', CFG['host'], '-p', CFG['port'],
            '-U', CFG['owner_user'], '-d', CFG['database'], *options)


if __name__ == '__main__':
    os.umask(0o077)
    try:
        main()
    except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as error:
        print(f'ERROR: {error}', file=sys.stderr)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            print(error.stderr, file=sys.stderr)
        sys.exit(1)
