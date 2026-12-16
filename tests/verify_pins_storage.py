"""Verify real PostgreSQL constraints and CLI persistence; no exchange calls.

All constraint/catalog fixtures roll back. The CLI test briefly commits one
explicitly temporary ETH watchlist membership and removes only that membership.
"""
from pathlib import Path
import json,subprocess
import psycopg
from psycopg.errors import CheckViolation,UniqueViolation,ForeignKeyViolation
from fundingscanner.probe import dbtool,connection_kwargs
from fundingscanner.pins import PinKey,pin,unpin,list_pins
P=Path.cwd();C=P/'var/checks/pins-storage-20261104'

def check_error(c,sql,params,error):
    try:
        with c.transaction():c.execute(sql,params)
    except error:return
    raise AssertionError('Expected '+error.__name__)

def cli(*args):
    result=subprocess.run([str(P/'scripts/pins'),*args],cwd=P,text=True,capture_output=True,check=True,timeout=10)
    return json.loads(result.stdout)

def main():
    dbtool.verify_identity();cases=[]
    with psycopg.connect(**connection_kwargs()) as c:
        baseline=list_pins(c);assert baseline==[],'New table must start empty; do not change existing user pins'
        ids={r[0]:r[1] for r in c.execute('SELECT code,id FROM exchanges')};asset=c.execute("SELECT id FROM assets WHERE code='BTC'").fetchone()[0]
        keys=[PinKey(asset,l,s) for asset in ('BTC','ETH') for l,s in (('binance','bybit'),('bybit','binance'))]
        for key in keys:pin(c,key)
        assert len(list_pins(c))==4
        first=pin(c,keys[0]);assert pin(c,keys[0])==first and len(list_pins(c))==4
        cases.append('four directed identities; duplicate preserves original pinned_at')
        insert='INSERT INTO pinned_pairs(asset_id,long_exchange_id,short_exchange_id) VALUES (%s,%s,%s)'
        check_error(c,insert,(asset,ids['binance'],ids['binance']),CheckViolation)
        check_error(c,insert,(asset,ids['binance'],ids['bybit']),UniqueViolation)
        assert c.execute('SELECT 1 FROM assets WHERE id=32767').fetchone() is None
        assert c.execute('SELECT 1 FROM exchanges WHERE id=32767').fetchone() is None
        check_error(c,insert,(32767,ids['binance'],ids['bybit']),ForeignKeyViolation)
        check_error(c,insert,(asset,32767,ids['bybit']),ForeignKeyViolation)
        check_error(c,insert,(asset,ids['binance'],32767),ForeignKeyViolation)
        cases.append('PostgreSQL CHECK, UNIQUE and all three foreign keys reject invalid rows')
        assert unpin(c,keys[0]) and not unpin(c,keys[0]);assert set(x.key for x in list_pins(c))==set(keys[1:])
        cases.append('unpin affects exact directed identity only; repeated remove returns false')
        c.execute('UPDATE exchanges SET enabled_for_search=false')
        pin(c,keys[0]);assert len(list_pins(c))==4
        cases.append('search-disabled venues neither prevent pin nor hide existing pins')
        # No identity sequence advancement: explicit temporary negative catalog id.
        assert c.execute('SELECT 1 FROM assets WHERE id=-1').fetchone() is None
        c.execute("INSERT INTO assets(id,code) OVERRIDING SYSTEM VALUE VALUES(-1,'SYNTHETICPIN')")
        for key in (PinKey('SYNTHETICPIN','binance','bybit'),PinKey('UNKNOWNPIN','binance','bybit'),PinKey('BTC','unknownvenue','bybit')):
            try:pin(c,key)
            except ValueError:pass
            else:raise AssertionError('Unknown/unverified pair accepted')
        cases.append('application rejects absent assets/venues or missing contract pair')
        c.rollback();assert list_pins(c)==baseline;c.rollback()
    # The process creating this membership exits before another process reads it.
    key=PinKey('ETH','bybit','binance');owned=None
    try:
        created=cli('add',*key.values())['pin'];owned=created['pinned_at']
        observed=cli('list')['pins'];assert observed==[created]
        assert cli('add',*key.values())['pin']==created
        with psycopg.connect(**connection_kwargs()) as independent:
            actual=list_pins(independent);assert len(actual)==1 and actual[0].key==key and actual[0].pinned_at.isoformat()==owned
        assert cli('remove',*key.values())['removed'] is True;owned=None
        assert cli('remove',*key.values())['removed'] is False
        assert cli('list')['pins']==[]
        cases.append('CLI add process exits; new process and connection read persisted membership; duplicate and remove verified')
        (C/'cli-persistence.json').write_text(json.dumps(dict(result='PASS',temporary_pin=created,observed_in_new_process=observed,temporary_pin_removed=True),indent=2)+'\n')
    finally:
        if owned is not None:
            with psycopg.connect(**connection_kwargs()) as cleanup:
                cleanup.execute('''DELETE FROM pinned_pairs p USING assets a,exchanges l,exchanges s
                  WHERE p.asset_id=a.id AND p.long_exchange_id=l.id AND p.short_exchange_id=s.id
                  AND a.code=%s AND l.code=%s AND s.code=%s AND p.pinned_at=%s''',(*key.values(),owned))
    with psycopg.connect(**connection_kwargs()) as c:
        assert list_pins(c)==baseline
        assert c.execute("SELECT 1 FROM assets WHERE code='SYNTHETICPIN'").fetchone() is None
    result=dict(result='PASS',cases=cases,synthetic_constraint_rows_rolled_back=True,temporary_committed_pin_removed=True,final_pin_count=0,market_requests=0)
    (C/'postgres-tests.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
if __name__=='__main__':main()
