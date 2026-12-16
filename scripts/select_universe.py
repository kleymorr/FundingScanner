"""Explicit one-shot public REST inventory. No streams, market DB writes or retries."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import time
import urllib.parse
import urllib.request
import ssl
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
import certifi
from fundingscanner.universe import rank_candidates


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args()
    args.output.mkdir(parents=True,exist_ok=False)
    calls=[]
    def get(name,url):
        started=datetime.now(timezone.utc).isoformat()
        t=time.monotonic()
        with urllib.request.urlopen(url,timeout=15,context=ssl.create_default_context(cafile=certifi.where())) as response:
            raw=response.read(16*1024*1024+1)
            if len(raw)>16*1024*1024:raise ValueError('response too large')
        received=datetime.now(timezone.utc).isoformat()
        body=json.loads(raw)
        (args.output/(name+'.json')).write_bytes(raw)
        calls.append(dict(name=name,url=url,request_started_at=started,received_at=received,
            elapsed_seconds=time.monotonic()-t,sha256=hashlib.sha256(raw).hexdigest(),bytes=len(raw),
            source_response_ms=body.get('time') if isinstance(body,dict) else None))
        (args.output/'requests.json').write_text(json.dumps(calls,indent=2))
        if isinstance(body,dict) and 'retCode' in body and body['retCode']!=0:
            raise ValueError('Bybit returned nonzero retCode')
        return body
    bi=get('binance-instruments','https://fapi.binance.com/fapi/v1/exchangeInfo')['symbols']
    yi=[];cursor='';seen=set()
    for page in range(3):
        url='https://api.bybit.com/v5/market/instruments-info?'+urllib.parse.urlencode(
            dict(category='linear',limit=1000,**({'cursor':cursor} if cursor else {})))
        result=get('bybit-instruments-'+str(page+1),url)['result']
        yi.extend(result['list']);cursor=result.get('nextPageCursor','')
        if not cursor:break
        if cursor in seen:raise ValueError('repeated pagination cursor')
        seen.add(cursor)
    if cursor:raise ValueError('inventory exceeds three-page safety limit; no partial ranking')
    bt=get('binance-tickers','https://fapi.binance.com/fapi/v1/ticker/24hr')
    yt=get('bybit-tickers','https://api.bybit.com/v5/market/tickers?category=linear')['result']['list']
    selected=rank_candidates(bi,yi,bt,yt)
    if len(selected)!=10:raise ValueError('fewer than ten eligible common contracts')
    result=dict(purpose='candidate_only_not_active',created_at=datetime.now(timezone.utc).isoformat(),
        method='descending min(binance quoteVolume, bybit turnover24h), exact symbol/base identity, each >1000000 USDT',
        caveats=['24h turnover is activity, not executable depth','sequential non-atomic REST snapshot',
                 'received_at does not mean source field changed','not automatically applied to collector or database'],
        inventory_counts=dict(binance=len(bi),bybit=len(yi)),selected=selected)
    (args.output/'selection.json').write_text(json.dumps(result,indent=2,ensure_ascii=False)+'\n')
    print(json.dumps(result,indent=2,ensure_ascii=False))
if __name__=='__main__':main()
