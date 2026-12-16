"""Prepare/update ONLY the owner's bot menu after real public HTTPS checks.

Default is a non-network plan. --apply is for the later approved Linux deployment.
"""
import argparse
import asyncio
from datetime import datetime,timezone
import json
from pathlib import Path
import sys
from server_runtime import command,ROOT


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply',action='store_true')
    args=parser.parse_args()
    origin=command('web')[command('web').index('--origin')+1]
    if not args.apply:
        print(json.dumps({'mode':'plan_only','origin':origin,'menu_scope':'owner_private_chat','network_started':False}));return
    if sys.platform!='linux':raise ValueError('Apply is Linux-only')
    import miniapp_access as access
    name=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    access.CHECK=ROOT/'var/checks'/('server-https-'+name)
    state={'origin':origin,'instance':'server-'+name}
    access.verify(state)
    asyncio.run(access.menu(state))


if __name__=='__main__':
    try:main()
    except Exception:raise SystemExit('Server menu not confirmed; details suppressed to protect credentials. See the HTTPS check report.')
