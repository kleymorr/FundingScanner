"""Fixed loopback-only admission experiments. No remote URL or PostgreSQL."""
import asyncio,json,time,sys
from pathlib import Path
from unittest.mock import patch
import aiohttp
from aiohttp import web
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from fundingscanner.probe import Probe
from fundingscanner.ws_transport import ObservedWebSocketResponse,handshake_trace
from fundingscanner.accounting import validate_accounting
from fundingscanner.recording import decode_stored
P=Path(__file__).resolve().parent.parent
OUT=None

async def exercise(mode):
    target=120000 if mode=='above_old_input_limit' else 2500 if mode=='input_boundary' else 500
    directory=OUT/mode;directory.mkdir(parents=True,exist_ok=False)
    with patch('fundingscanner.probe.ROOT',directory):probe=Probe(120,'compact')
    probe.exchanges={'binance':1,'bybit':2};probe.contracts={(v,s):i+1 for i,(v,s) in enumerate((v,s) for v in ('binance','bybit') for s in ('BTCUSDT','ETHUSDT'))}
    for venue in ('binance','bybit'):
        probe.clock[venue]={'offset_ms':0,'uncertainty_ms':0}
        probe.observation(venue,'clock_calibration',probe.clock[venue])
    if mode=='input_boundary':probe.limits['input_events_max']=2000
    if mode=='storage_boundary':probe.limits.update(persisted_records_max=40,shutdown_records_reserve=16)
    release=asyncio.Event()
    async def handler(request):
        ws=web.WebSocketResponse(compress=False);await ws.prepare(request)
        try:
            for i in range(target):
                now=time.time_ns()//1000000
                await ws.send_json({'s':'BTCUSDT' if i%2==0 else 'ETHUSDT','E':now,'T':now,'u':i,'b':str(100+i%10/10) if mode=='storage_boundary' else '100','a':'105'})
            release.set()
            async for _ in ws:pass
        except (ConnectionError,RuntimeError):pass
        return ws
    app=web.Application();app.router.add_get('/fixed-local',handler);runner=web.AppRunner(app,shutdown_timeout=.1);await runner.setup()
    site=web.TCPSite(runner,'127.0.0.1',0);await site.start();url=f'http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/fixed-local'
    probe.first_request=time.monotonic();probe.deadline=time.monotonic()+30;tasks=[];started=time.monotonic()
    try:
        async with asyncio.timeout(30):
            async with aiohttp.ClientSession(trust_env=False,ws_response_class=ObservedWebSocketResponse,trace_configs=[handshake_trace(probe)]) as session:
                tasks=[asyncio.create_task(probe.websocket(session,'binance','quotes',url)),asyncio.create_task(probe.samples('quotes',.25)),asyncio.create_task(probe.diagnostics(.25))]
                try:
                    while probe.sources['binance:binance_quotes']<target and not probe.stop.is_set():
                        if tasks[0].done():raise RuntimeError('ws_ended_before_test_condition')
                        await asyncio.sleep(.005)
                finally:
                    probe.finalizing=True;probe.stop.set()
                    for t in tasks:t.cancel()
                    await asyncio.gather(*tasks,return_exceptions=True)
            if probe.compact:probe.compact.finish()
        probe.journal.flush()
        wrappers=[json.loads(l) for l in (probe.directory/'accepted.jsonl').read_text().splitlines()]
        decoded=list(decode_stored(wrappers));samples=[w for w in wrappers if w['table']=='sample']
        assert len(decoded)==len(samples)
        for a,b in zip(decoded,samples):assert a['usable']==b['data']['usable'] and a['reasons']==b['data']['reasons']
        counts=0
        for w in wrappers:
            data=w['data'];event=data.get('state') if w['table']=='sample' else data.get('selected_payload',{})
            if event.get('type')=='confirmation' and data['kind']=='quotes' and event['stream'].startswith('binance:'):counts+=event['window']['count']
            if event.get('type')=='tail_confirmation' and event['stream'].startswith('binance:'):counts+=event['windows'].get('quotes',{}).get('count',0)
        assert counts==probe.sources['binance:binance_quotes']
        if mode=='above_old_input_limit':assert counts==120000 and probe.reason is None
        elif mode=='input_boundary':assert probe.reason=='incoming_record_limit' and probe.normal_inputs==2000
        else:assert probe.reason=='record_limit' and probe.seq<=40
        summary=probe.summary('local_test_only');accounting=validate_accounting(summary)
        result=dict(result='PASS',mode=mode,elapsed_seconds=time.monotonic()-started,market_requests=0,database_connections=0,external_connections=0,normal_inputs=probe.normal_inputs,stop_reason=probe.reason,
            admitted_quotes=counts,journal_records=probe.seq,reconstructed_checkpoints=len(decoded),shutdown_inputs=probe.shutdown_inputs,shutdown_records=probe.shutdown_records,queue_highwater=probe.highwater,accounting=accounting,limits=probe.limits)
        (directory/'summary.json').write_text(json.dumps(summary,default=str,indent=2)+'\n');(directory/'result.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result),flush=True)
        return result
    finally:
        for t in tasks:t.cancel()
        if tasks:await asyncio.gather(*tasks,return_exceptions=True)
        probe.journal.close();await runner.cleanup()
async def main():
    results=[await exercise(mode) for mode in ('above_old_input_limit','input_boundary','storage_boundary')]
    (OUT/'loopback-result.json').write_text(json.dumps({'result':'PASS','cases':results},indent=2)+'\n')
if __name__=='__main__':
    import argparse
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();OUT=args.output.resolve();OUT.mkdir(parents=True,exist_ok=False)
    asyncio.run(main())
