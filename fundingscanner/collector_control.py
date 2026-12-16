"""Local cooperative stop, scoped to one UUID. Never sends signals to a PID."""
import asyncio
import fcntl
import json
import os
from pathlib import Path
import tempfile
import uuid


def atomic(path,value):
    fd,name=tempfile.mkstemp(prefix='.collector-',dir=path.parent)
    try:
        with os.fdopen(fd,'w') as stream:json.dump(value,stream)
        os.replace(name,path)
    finally:
        if os.path.exists(name):os.unlink(name)


def read_runtime(directory):
    path=Path(directory)/'collector-runtime.json'
    try:
        data=json.loads(path.read_text())
        if data.get('project')!='fundingscanner-collector':return None
        uuid.UUID(data['run_id'])
        if not isinstance(data.get('pid'),int):return None
        return data
    except (OSError,ValueError,KeyError,TypeError):return None


def request_stop(directory):
    """Writing a UUID request cannot kill unrelated/reused processes or later runs."""
    directory=Path(directory);data=read_runtime(directory)
    if data is None:return None
    # Ensure a collector actually holds our lock; a stale runtime is not active.
    with (directory/'collector-control.lock').open('a') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:pass
        else:return None
    atomic(directory/('collector-stop-'+data['run_id']+'.json'),{'run_id':data['run_id']})
    return data['run_id']


class CollectorControl:
    def __init__(self,directory):self.directory=Path(directory);self.run_id=None
    def __enter__(self):
        self.directory.mkdir(parents=True,exist_ok=True,mode=0o700)
        self.lock=(self.directory/'collector-control.lock').open('a')
        try:fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BaseException:self.lock.close();raise
        return self
    def publish(self,probe):
        self.run_id=str(probe.run_id)
        self.request=self.directory/('collector-stop-'+self.run_id+'.json')
        atomic(self.directory/'collector-runtime.json',dict(project='fundingscanner-collector',run_id=self.run_id,
            pid=os.getpid(),seconds=probe.duration,directory=str(probe.directory)))
    async def watch(self,probe):
        while not probe.stop.is_set():
            try:data=json.loads(self.request.read_text())
            except (OSError,ValueError):data={}
            if data.get('run_id')==self.run_id:
                probe.finish_early('user_requested_stop');return
            await asyncio.sleep(.2)
    def __exit__(self,*args):
        if self.run_id:
            data=read_runtime(self.directory)
            if data and data['run_id']==self.run_id:(self.directory/'collector-runtime.json').unlink(missing_ok=True)
            self.request.unlink(missing_ok=True)
        self.lock.close()
