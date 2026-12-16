"""Linux process entrypoints. Plans can be inspected without a network or database."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


def command(kind,environment=None):
    env=os.environ if environment is None else environment
    if kind=='web':
        from fundingscanner.telegram_server import parse_origin
        origin=parse_origin(env.get('FUNDINGSCANNER_ORIGIN',''))
        if origin=='https://scanner.example.com':raise ValueError('Replace example origin before deployment')
        return [sys.executable,'-u','-m','fundingscanner.telegram_server','--origin',origin,'--port','55801']
    if kind!='collect':raise ValueError('Unknown service')
    if env.get('FUNDINGSCANNER_COLLECTION_APPROVED')!='yes':
        raise ValueError('Collection is disabled; set approval only for a separately approved finite run')
    raw=env.get('FUNDINGSCANNER_SESSION_SECONDS','120')
    if not raw.isascii() or not raw.isdecimal() or not 1<=int(raw)<=1800:
        raise ValueError('A single finite capture must be 1..1800 seconds')
    return [sys.executable,'-u','-m','fundingscanner.probe','--seconds',str(int(raw)),'--storage','latest','--publish-card']


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('service',choices=('web','collect'))
    parser.add_argument('--plan',action='store_true',help='Only print non-secret command; never starts services')
    args=parser.parse_args()
    cmd=command(args.service)
    if args.plan:print(json.dumps({'mode':'plan_only','argv':cmd,'network_started':False}));return
    if sys.platform!='linux':raise ValueError('Execution is Linux-only; use --plan for local preparation')
    config=Path(os.environ.get('FUNDINGSCANNER_POSTGRES_CONFIG',''))
    if not config.is_absolute() or config.name!='postgres.linux.json' or not config.is_file():
        raise ValueError('Explicit Linux PostgreSQL configuration is required')
    # Exec lets systemd deliver SIGTERM directly to the bounded probe; no shell or retries.
    os.chdir(ROOT);os.execv(cmd[0],cmd)


if __name__=='__main__':
    try:main()
    except (ValueError,OSError):raise SystemExit('Invalid server setup or unapproved collection. Check server.env; no market process started.')
