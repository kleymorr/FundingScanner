"""Read-only project health snapshot, no exchange calls and no alert messages."""
import json
import os
from pathlib import Path
import shutil
import sys
import time
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))

def main():
 from fundingscanner.probe import dbtool,connection_kwargs
 from fundingscanner.live_card import read_live_all
 import psycopg
 usage=shutil.disk_usage(ROOT)
 report={'disk_free_bytes':usage.free,'disk_total_bytes':usage.total,
  'disk_below_preparation_reserve':usage.free<max(5*1024**3,usage.total//10),'database':'unavailable'}
 try:
  dbtool.verify_identity()
  with psycopg.connect(**connection_kwargs()) as connection:
   connection.execute('SET TRANSACTION READ ONLY')
   report['database_bytes']=connection.execute('SELECT pg_database_size(current_database())').fetchone()[0]
   report['active_runs']=connection.execute("SELECT count(*) FROM probe_runs WHERE status IN ('preparing','running')").fetchone()[0]
  report['database']='identity_verified'
 except Exception:report['database_error']='connection_or_identity_check_failed'
 data=read_live_all(ROOT/'.local/live-card.json')
 report['market']={asset:{k:row.get(k) for k in ('collector_status','cache_reason','published_ms')} for asset,row in data.items()}
 backups=sorted((ROOT/'var/backups').glob('*/manifest.json'))
 if backups:
  report['last_backup_manifest']=str(backups[-1].relative_to(ROOT));report['last_backup_age_seconds']=max(0,time.time()-backups[-1].stat().st_mtime)
 else:report['last_backup_manifest']=None
 print(json.dumps(report,indent=2))
 return 1 if report['database']!='identity_verified' or report['disk_below_preparation_reserve'] else 0
if __name__=='__main__':raise SystemExit(main())
