"""Fixed loopback experiments; no remote URL, market data or PostgreSQL."""
import argparse
import asyncio
import contextlib
import hashlib
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import tempfile
import time
import aiohttp
from aiohttp import web
ROOT=Path(__file__).resolve().parent.parent
sys.path.insert(0,str(ROOT))
from fundingscanner.ws_network import NetworkProbe
from fundingscanner.ws_buffers import BufferDiagnostics

@contextlib.contextmanager
def local_tls():
    with tempfile.TemporaryDirectory(prefix='funding-local-tls-') as directory:
        p=Path(directory)
        (p/'openssl.cnf').write_text('[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n[dn]\nCN=localhost\n[ext]\nsubjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:TRUE\n')
        subprocess.run(['/usr/bin/openssl','req','-x509','-newkey','rsa:2048','-nodes','-days','1','-config',str(p/'openssl.cnf'),'-keyout',str(p/'key.pem'),'-out',str(p/'cert.pem')],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,timeout=10)
        server=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);server.load_cert_chain(p/'cert.pem',p/'key.pem')
        client=ssl.create_default_context(cafile=str(p/'cert.pem'))
        yield server,client

async def exercise(mode,server_ssl=None,client_ssl=None):
    if mode not in ('server_wait','paused_transport','paused_tls_app'):raise ValueError(mode)
    if mode=='paused_tls_app' and server_ssl is None:raise ValueError('tls_required')
    release=asyncio.Event();sent=asyncio.Event();count=1 if mode=='server_wait' else 32
    server_times={}
    async def handler(request):
        ws=web.WebSocketResponse(compress=False);await ws.prepare(request)
        await release.wait()
        server_times['source_ns']=time.monotonic_ns()
        if mode=='server_wait':await asyncio.sleep(.18)
        server_times['send_ns']=time.monotonic_ns()
        for seq in range(count):await ws.send_json({'seq':seq,'synthetic':True,'padding':'x'*4096})
        sent.set()
        async for _ in ws:pass
        return ws
    runner=web.AppRunner(web.Application(),shutdown_timeout=.1);runner.app.router.add_get('/fixed-local',handler)
    await runner.setup();site=web.TCPSite(runner,'127.0.0.1',0,ssl_context=server_ssl);await site.start()
    port=site._server.sockets[0].getsockname()[1]
    diagnostic=BufferDiagnostics();samples=[]
    def snap(ws,phase):
        value=diagnostic.sample(ws,phase)
        samples.append({'phase':phase,'network':value['network'],'decoded_queue':value['snapshot'],'totals':value['totals']})
    started=time.monotonic()
    try:
        async with asyncio.timeout(4):
            async with aiohttp.ClientSession(trust_env=False) as session:
                async with session.ws_connect(f'{"https" if server_ssl else "http"}://127.0.0.1:{port}/fixed-local',ssl=client_ssl,compress=0,timeout=aiohttp.ClientWSTimeout(ws_close=.2)) as ws:
                    await asyncio.sleep(.03)
                    snap(ws,'connected')
                    # Pause the underlying TCP transport: SSL app-level pause may
                    # still drain kernel bytes into the TLS layer. Local lab only.
                    transport=ws._writer.transport
                    tcp_transport=transport._ssl_protocol._transport if server_ssl else transport
                    paused=tcp_transport if mode=='paused_transport' else transport
                    if mode!='server_wait':paused.pause_reading()
                    try:
                        release.set()
                        if mode=='server_wait':
                            await asyncio.sleep(.06);snap(ws,'while_server_waits')
                        else:
                            await asyncio.wait_for(sent.wait(),1);await asyncio.sleep(.06);snap(ws,'while_transport_paused')
                    finally:
                        if mode!='server_wait':paused.resume_reading()
                    receipts=[]
                    for seq in range(count):
                        message=await ws.receive(timeout=1)
                        if message.type!=aiohttp.WSMsgType.TEXT:raise AssertionError('unexpected_frame')
                        data=json.loads(message.data);assert data['seq']==seq
                        receipts.append(time.monotonic_ns())
                    await asyncio.sleep(.01);snap(ws,'drained')
                    assert all(x['network']['supported'] for x in samples),'native_socket_metrics_unavailable'
                    middle=samples[1]
                    assert middle['decoded_queue']['queue_messages']==0
                    if mode=='paused_transport':assert middle['network']['kernel_receive_bytes']>0
                    elif mode=='paused_tls_app':
                        assert middle['network']['kernel_receive_bytes']==0
                        assert middle['network']['counter_delta']['rx_bytes']>0
                    else:
                        assert middle['network']['kernel_receive_bytes']==0
                        assert middle['network']['counter_delta']['rx_bytes']==0
                        assert (server_times['send_ns']-server_times['source_ns'])/1e6>=150
                    return dict(result='PASS',mode=mode,tls=server_ssl is not None,received=count,elapsed_seconds=time.monotonic()-started,
                        source_to_send_ms=(server_times['send_ns']-server_times['source_ns'])/1e6,
                        source_to_first_receipt_ms=(receipts[0]-server_times['source_ns'])/1e6,samples=samples)
    finally:
        release.set();await runner.cleanup()

def main():
    os.umask(0o077);parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--output',required=True,type=Path);args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    with local_tls() as (server,client):
        async def cases():
            return [await exercise(mode,*contexts) for contexts in ((None,None),(server,client)) for mode in (('server_wait','paused_transport','paused_tls_app') if contexts[0] else ('server_wait','paused_transport'))]
        results=asyncio.run(cases())
    result=dict(result='PASS',market_requests=0,database_connections=0,external_connections=0,cases=results)
    (args.output/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({'result':'PASS','cases':[{k:v for k,v in r.items() if k!='samples'} for r in results]},indent=2))
if __name__=='__main__':main()
