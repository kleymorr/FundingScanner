"""Local watchlist CLI, uses this project's PostgreSQL only."""
import argparse,json
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import psycopg
from fundingscanner.probe import connection_kwargs,dbtool
from fundingscanner.pins import PinKey,pin,unpin,list_pins

def serialize(pair):
    return dict(asset=pair.key.asset,long_exchange=pair.key.long_exchange,
                short_exchange=pair.key.short_exchange,pinned_at=pair.pinned_at.isoformat())

def main():
    parser=argparse.ArgumentParser(description='Personal USDT perpetual watchlist, not trade positions')
    commands=parser.add_subparsers(dest='command',required=True)
    commands.add_parser('list')
    for command in ('add','remove'):
        sub=commands.add_parser(command)
        for name in ('asset','long_exchange','short_exchange'):sub.add_argument(name)
    args=parser.parse_args()
    try:
        key=PinKey(args.asset,args.long_exchange,args.short_exchange) if args.command!='list' else None
        dbtool.verify_identity()
        with psycopg.connect(**connection_kwargs()) as connection:
            if args.command=='list':
                connection.execute('SET TRANSACTION READ ONLY')
                result=dict(pins=[serialize(p) for p in list_pins(connection)])
            elif args.command=='add':result=dict(pin=serialize(pin(connection,key)))
            else:result=dict(removed=unpin(connection,key))
        print(json.dumps(result,ensure_ascii=False,indent=2))
    except ValueError as exc:parser.error(str(exc))

if __name__=='__main__':main()
