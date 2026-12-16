"""Read existing capture journals; create a new WS review, without market/DB writes."""
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys
from zoneinfo import ZoneInfo
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from fundingscanner.probe import dbtool


def main():
    root=Path(__file__).resolve().parent.parent
    report=[]
    for directory in sorted((root/'var/probes').iterdir()):
        summary_path=directory/'summary.json'
        if not summary_path.exists():continue
        summary=json.loads(summary_path.read_text())
        if 'http_attempts' not in summary or 'planned_seconds' not in summary:continue
        journal=directory/'accepted.jsonl'
        timeline=[];openings={};sent=Counter()
        first_open=None
        digest=hashlib.sha256()
        with journal.open('rb') as source:
            for line in source:
                digest.update(line)
                row=json.loads(line)
                if row['table']!='observation':continue
                data=row['data'];event=data.get('selected_payload',{})
                if event.get('type')=='source_observation':data=event['data']
                name=data.get('source','')
                if name not in ('ws_connected','ws_error','ws_close_event','ws_disconnected','ws_ping_received','ws_pong_sent'):continue
                payload=data.get('selected_payload',{})
                at=datetime.fromisoformat(data['received_at'])
                connection=data.get('connection_id')
                if name=='ws_connected':
                    openings[connection]=at
                    if first_open is None:first_open=at
                if name=='ws_pong_sent':sent[at.replace(microsecond=0).isoformat()]+=1
                timeline.append(dict(source=name,at_utc=at.isoformat(),at_bishkek=at.astimezone(ZoneInfo('Asia/Bishkek')).isoformat(),
                    connection_id=connection,kind=payload.get('kind'),attempt=payload.get('attempt'),
                    seconds_since_connection_open=(at-openings[connection]).total_seconds() if connection in openings else None,
                    error=data.get('error'),details={k:v for k,v in payload.items() if k not in ('market_states','clock','url')}))
        report.append(dict(run_id=summary['run_id'],status=summary['status'],stop_reason=summary.get('stop_reason'),
            elapsed_seconds=summary['elapsed_seconds'],planned_seconds=summary['planned_seconds'],
            incoming_records=summary.get('incoming_records'),http_attempts=summary['http_attempts'],
            ws_openings=summary['ws_openings'],event_loop_lag_max_ms=summary.get('event_loop_lag_max_ms'),
            queue_highwater=summary.get('queue_highwater'),max_logged_pongs_per_second=max(sent.values(),default=0),
            timeline=timeline,journal_sha256=digest.hexdigest()))
    target=root/'var/analyses'/(dbtool.stamp()+'_ws_history');target.mkdir(parents=True)
    (target/'review.json').write_text(json.dumps(dict(market_calls=0,runs=report,limitations=[
        'No recorded server reason does not prove who closed the network connection.',
        'No recorded ping in legacy diagnostics does not prove no ping on the wire.',
        'Cannot write to closing transport may be a cleanup failure after EOF, reproduced locally.',
        'Two-attempt exhaustion is a local run policy, not a Binance rule.']),indent=2)+'\n')
    print(target)
    print(json.dumps([dict(run_id=r['run_id'],elapsed_seconds=r['elapsed_seconds'],stop_reason=r['stop_reason'],ws_openings=r['ws_openings'],max_logged_pongs_per_second=r['max_logged_pongs_per_second']) for r in report],indent=2))


if __name__=='__main__':main()
