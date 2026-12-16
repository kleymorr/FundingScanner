"""Repeatable bounded stage-2 acceptance checks; no exchange requests."""
from pathlib import Path
import hashlib
import importlib.util
import json
import os
import socket
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location('project_db', ROOT / 'scripts/database.py')
db = importlib.util.module_from_spec(spec)
spec.loader.exec_module(db)
os.umask(0o077)
results = []
report = ROOT / 'var/checks' / db.stamp()
report.mkdir(parents=True)


def command(*args, expected=0):
    result = subprocess.run([str(ROOT / 'scripts/db'), *args], capture_output=True, text=True)
    results.append(dict(command=['./scripts/db', *args], exit_code=result.returncode,
                        stdout=result.stdout, stderr=result.stderr))
    if result.returncode != expected:
        raise RuntimeError(f'Unexpected exit code for {args}: {result.returncode}')
    return result


def assertion(name, success):
    if not success:
        raise RuntimeError(name)
    results.append(dict(check=name, result='PASS'))


ok = False
try:
    command('status')
    before = db.logical_state()
    command('init')
    command('migrate')
    assertion('Repeated init/migrations preserve rows and schema', db.logical_state() == before)
    assertion('All migration files applied', int(db.db('SELECT count(*) FROM public.schema_migrations;')) == len(list((ROOT/'migrations').glob('*.sql'))))
    assertion('Owner is not superuser/createdb/createrole', db.db(
        'SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname=current_user;') == 'f')
    assertion('Only loopback listener', db.db('SHOW listen_addresses;') == '127.0.0.1')
    assertion('No shared UNIX socket', db.db('SHOW unix_socket_directories;', admin=True) == '')
    assertion('UTC database', db.db('SHOW timezone;') == 'UTC')
    assertion('Correct data directory', db.db('SHOW data_directory;', admin=True) == str(db.DATA))
    assertion('Private credentials mode 600', (db.CREDENTIALS.stat().st_mode & 0o777) == 0o600)
    assertion('Private pgpass mode 600', (db.PASSFILE.stat().st_mode & 0o777) == 0o600)
    command('check')
    assertion('No synthetic contracts persisted', db.db("SELECT count(*) FROM public.contracts WHERE exchange_symbol LIKE 'STAGE2_TEST_%';") == '0')
    command('psql', str(ROOT / 'sql/learning.sql'))

    # Demonstrate checksum protection without leaving a changed migration behind.
    migration = ROOT / 'migrations/001_catalog.sql'
    original = migration.read_bytes()
    try:
        migration.write_bytes(original + b'\n-- stage2 checksum rejection probe\n')
        rejected = command('migrate', expected=1)
        assertion('Changed migration rejected', 'Applied migration has changed' in rejected.stderr)
    finally:
        migration.write_bytes(original)
    assertion('Rejected migration left database unchanged', db.logical_state() == before)

    bad_env = db.env()
    bad_env['PGPASSWORD'] = 'stage2-intentionally-invalid-password'
    auth = subprocess.run([str(Path(db.CFG['pg_bin']) / 'psql'), '-X', '-w', '-h', db.CFG['host'],
                           '-p', str(db.CFG['port']), '-U', db.CFG['owner_user'],
                           '-d', db.CFG['database'], '-c', 'SELECT 1;'],
                          capture_output=True, text=True, env=bad_env)
    assertion('Wrong password rejected', auth.returncode != 0 and 'password authentication failed' in auth.stderr)

    directory = db.backup()
    results.append(dict(check='Snapshot backup created', directory=str(directory), result='PASS'))
    command('stop')
    command('stop')
    stopped = command('status')
    assertion('Source stopped before restore', 'STOPPED' in stopped.stdout)

    # Occupied-port check: scripts must not replace or stop the listener.
    with socket.socket() as listener:
        listener.bind((db.CFG['host'], db.CFG['port']))
        listener.listen(1)
        command('start', expected=1)
        assertion('Occupied primary port rejected; listener still open', listener.fileno() >= 0)

    command('restore-check', str(directory))
    assertion('Source remains stopped after independent restore', not db.running())
    command('start')
    command('start')
    assertion('Source restart preserves data', db.logical_state() == before)
    command('status')
    ok = True
finally:
    if not db.running():
        db.start_cluster()
    output = dict(result='PASS' if ok else 'FAIL', finished_at_utc=datetime.now(timezone.utc).isoformat(),
                  root=str(ROOT), checks=results)
    (report / 'results.json').write_text(json.dumps(output, indent=2, ensure_ascii=False) + '\n')
    print(('PASS' if ok else 'FAIL') + ': ' + str(report / 'results.json'))
