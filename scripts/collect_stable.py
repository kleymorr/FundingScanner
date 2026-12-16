"""Launch the pinned best-observed collector without changing app or DB settings."""
import argparse,hashlib,json,os
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]

def command(seconds,retry_mode='exponential'):
    if retry_mode not in ('exponential','fixed'):raise ValueError('unsupported_retry_mode')
    if type(seconds) is not int or not 1<=seconds<=1800:raise ValueError('seconds must be 1..1800')
    config=json.loads((ROOT/'config/stable-collector.json').read_text())
    module=ROOT/'fundingscanner/stable_probe.py'
    if hashlib.sha256(module.read_bytes()).hexdigest()!=config['collector_sha256']:
        raise RuntimeError('Pinned stable collector changed; review it before launching')
    target=config['retry_modes'][retry_mode]
    if hashlib.sha256((ROOT/target['path']).read_bytes()).hexdigest()!=target['sha256']:
        raise RuntimeError('Selected collector changed; review before launching')
    return [str(ROOT/'.venv/bin/python'),'-u','-m',target['module'],'--seconds',str(seconds),'--storage','latest','--publish-card']

def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,required=True,choices=range(1,1801),metavar='1..1800')
    parser.add_argument('--retry-mode',choices=('exponential','fixed'),default='exponential')
    args=parser.parse_args(argv);args=command(args.seconds,args.retry_mode)
    os.chdir(ROOT)
    if Path('/usr/bin/caffeinate').exists():args=['/usr/bin/caffeinate','-i',*args]
    os.execv(args[0],args)

if __name__=='__main__':main()
