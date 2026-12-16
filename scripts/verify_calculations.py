"""Verify scenarios on saved PostgreSQL captures, in a read-only transaction.

No market calls. Actual unset fees stay unset. A separate explicitly labelled
0.05% example uses in-memory copies and cannot enter the live ranking.
"""
from collections import Counter,defaultdict
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
import psycopg
from psycopg.rows import dict_row
from fundingscanner.probe import ROOT,dbtool,connection_kwargs,dumps
from fundingscanner.calculation_archive import archive_frames,epoch_ms
from fundingscanner.calculations import evaluate_pairs,rank_scenarios,Fees,METRICS

RUNS=('0ad29be1-6ab4-4837-99bb-197bbfd36bcc','6c6a880c-863e-4f27-b590-04762bb8273a')


def check_rational_oracle(row,markets):
    """Independent exact-rational leg PnLs and bounded event enumeration."""
    by_exchange={m.exchange:m for m in markets if m.asset==row.asset}
    long=by_exchange[row.long_exchange]; short=by_exchange[row.short_exchange]
    A=Fraction(long.quotes.values['ask']); B=Fraction(short.quotes.values['bid'])
    C=Fraction(long.quotes.values['bid']); D=Fraction(short.quotes.values['ask'])
    X=(A+B)/2; basis=A+B
    events=[]
    for market in (long,short):
        start=Fraction(row.as_of_ms)+Fraction(Decimal(str(market.funding_clock['offset_ms'])))
        step=market.interval['minutes']*60000
        next_ms=market.funding.values['next_funding_ms']
        # At least one minute per interval -> no more than 480 payments over 8h.
        events.append(tuple(next_ms+index*step for index in range(481)
            if start<next_ms+index*step<=start+row.horizon_hours*3600000))
    assert events==[row.long_events_ms,row.short_events_ms]
    fees=A*Fraction(long.fees.open_rate)+B*Fraction(short.fees.open_rate)
    fees+=X*Fraction(long.fees.close_rate)+X*Fraction(short.fees.close_rate)
    price=((X-A)+(B-X)-fees)/basis
    funding=(sum((X*Fraction(short.funding.values['funding_rate']) for _ in events[1]),Fraction(0))-
             sum((X*Fraction(long.funding.values['funding_rate']) for _ in events[0]),Fraction(0)))/basis
    expected={'entry_spread':(B-A)/A,'exit_spread_now':(D-C)/A,
              'convergence_before_fees':((X-A)+(B-X))/basis,'fee_fraction':fees/basis,
              'convergence_after_fees':price,'funding_contribution':funding,'combined':price+funding,
              'immediate_close_before_fees':((C-A)+(B-D))/basis}
    for name,value in expected.items():
        assert abs(Fraction(getattr(row,name))-value)<Fraction(1,10**35),(name,row.as_of_ms)


def score_rows(rows,mode,hours):
    ranked=rank_scenarios(rows,mode,hours,allow_historical=True)
    field=METRICS[mode]
    return [dict(asset=row.asset,long=row.long_exchange,short=row.short_exchange,
                 sort_value_percent=row.percentages()[field],percentages=row.percentages(),
                 long_events_ms=row.long_events_ms,short_events_ms=row.short_events_ms,
                 common_exit_price=str(row.common_exit_price),assumptions=row.assumptions) for row in ranked]


def main():
    os.umask(0o077)
    dbtool.verify_identity()
    directory=ROOT/'var/analyses'/(dbtool.stamp()+'_calculations')
    directory.mkdir(parents=True,exist_ok=False)
    report=dict(result='PASS',market_requests=0,database_writes=0,historical_only=True,
                illustrative_fee_percent='0.05%',illustrative_fees_saved_as_settings=False,captures=[])
    with psycopg.connect(**connection_kwargs(),row_factory=dict_row,autocommit=True) as connection:
        connection.execute('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY')
        assert connection.execute('SHOW transaction_read_only').fetchone()['transaction_read_only']=='on'
        report['database_transaction_read_only']=True
        fees=list(connection.execute('SELECT code,execution_fee_rate FROM public.exchanges ORDER BY code'))
        report['actual_fee_settings']=fees
        with (directory/'scenarios.jsonl').open('w') as output:
            for run_id in RUNS:
                run=connection.execute('SELECT id,status,storage_format,purpose,started_at,finished_at FROM public.probe_runs WHERE id=%s',
                                       (run_id,)).fetchone()
                assert run and run['purpose']=='capture' and run['status']=='complete'
                contracts={row['id']:row for row in connection.execute(
                    'SELECT DISTINCT c.id,e.id AS exchange_id,e.code AS exchange,a.code AS asset,c.exchange_symbol AS symbol,'
                    'c.market_type,c.settlement_currency,c.base_units_per_contract,e.execution_fee_rate '
                    'FROM public.contracts c JOIN public.exchanges e ON e.id=c.exchange_id '
                    'JOIN public.assets a ON a.id=c.asset_id JOIN public.probe_samples s ON s.contract_id=c.id '
                    'WHERE s.run_id=%s',(run_id,))}
                wrappers=[]
                for table,kind in (('market_observations','observation'),('probe_samples','sample')):
                    condition=" AND (storage_format=2 OR source IN ('instrument','clock_calibration'))" if kind=='observation' else ''
                    wrappers.extend(dict(table=kind,data=json.loads(dumps(row))) for row in connection.execute(
                        f'SELECT * FROM public.{table} WHERE run_id=%s'+condition+' ORDER BY seq',(run_id,)))
                counts=Counter(); reasons=Counter(); last={}; last_markets=None
                for now,markets in archive_frames(wrappers,contracts):
                    if len(markets)!=len(contracts):
                        continue
                    counts['frames']+=1
                    last_markets=(now,markets)
                    for name,current in (('actual_fees',markets),('illustrative_fees',
                        [replace(m,fees=Fees.uniform(Decimal('.0005'))) for m in markets])):
                        last[name]={}
                        for hours in (1,8):
                            rows=evaluate_pairs(current,now,hours)
                            counts[name+'_scenarios']+=len(rows)
                            for row in rows:
                                if not row.eligible_at_as_of:
                                    counts[name+'_excluded']+=1
                                else:
                                    counts[name+'_eligible_historical']+=1
                                    check_rational_oracle(row,current)
                                    counts[name+'_rational_oracle_matches']+=1
                                if name=='illustrative_fees':
                                    reasons.update(row.reasons)
                                assert rank_scenarios(rows,'combined',hours)==[], 'Historical data entered live ranking'
                                if name=='actual_fees' and all(f['execution_fee_rate'] is None for f in fees):
                                    assert row.convergence_after_fees is None and row.combined is None
                                    assert not row.eligible_at_as_of
                                output.write(dumps(dict(run_id=run_id,fee_case=name,as_of_ms=now,hours=hours,
                                    asset=row.asset,long=row.long_exchange,short=row.short_exchange,
                                    percentages=row.percentages(),eligible_historical=row.eligible_at_as_of,
                                    reasons=row.reasons,long_events_ms=row.long_events_ms,short_events_ms=row.short_events_ms))+'\n')
                            last[name][str(hours)]={mode:score_rows(rows,mode,hours) for mode in METRICS}
                assert last_markets, 'No historical input frames'
                now,markets=last_markets
                stale=[replace(m,fees=Fees.uniform(Decimal('.0005'))) for m in markets]
                for when in (now+10000,epoch_ms(datetime.now(timezone.utc))):
                    rows=evaluate_pairs(stale,when,8)
                    assert all(row.convergence_after_fees is None and not row.eligible_at_as_of for row in rows)
                    assert rank_scenarios(rows,'combined',8,allow_historical=True)==[]
                report['captures'].append(dict(run_id=run_id,storage_format=run['storage_format'],
                    counts=dict(counts),illustrative_exclusion_reasons=dict(reasons),
                    last_complete_frame_ms=now,last_frame_rankings=last,
                    last_inputs=[dict(asset=m.asset,exchange=m.exchange,bid=m.quotes.values.get('bid'),
                        ask=m.quotes.values.get('ask'),funding_rate=m.funding.values.get('funding_rate'),
                        next_funding_ms=m.funding.values.get('next_funding_ms'),interval_minutes=m.interval.get('minutes'),
                        actual_open_fee=m.fees.open_rate,actual_close_fee=m.fees.close_rate) for m in markets],
                    stale_after_10s_excluded=True,stale_at_current_time_excluded=True))
        report['actual_fee_settings_unchanged']=fees==list(connection.execute(
            'SELECT code,execution_fee_rate FROM public.exchanges ORDER BY code'))
        assert report['actual_fee_settings_unchanged']
        connection.execute('ROLLBACK')
    report['scenarios_sha256']=hashlib.sha256((directory/'scenarios.jsonl').read_bytes()).hexdigest()
    report['limitations']=['Historical samples revalidated at shared as-of time, not a replay of all duplicate packets.',
        'Illustrative commissions are synthetic, not user settings or recommendations.',
        'P=X, constant future funding/schedules, estimated exit fees; no slippage or fill guarantee.']
    (directory/'results.json').write_text(json.dumps(report,default=str,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(dict(directory=str(directory),result=report['result'],captures=[
        dict(run_id=c['run_id'],counts=c['counts'],reasons=c['illustrative_exclusion_reasons']) for c in report['captures']]),indent=2))


if __name__=='__main__':
    main()
