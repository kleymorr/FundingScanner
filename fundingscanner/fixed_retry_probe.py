"""Opt-in fixed WS retry delay over the pinned stable collector; no live run on import."""
import argparse
import asyncio
import json
import os
import random
import signal
import time
import uuid
from urllib.parse import urlsplit
import aiohttp
from . import stable_probe as stable
from .ws_buffers import BufferPersistenceError
from .ws_diagnostics import exception_info,socket_details
from .ws_recovery import recoverable_ws_error,backoff_seconds
from .collector_control import CollectorControl

utcnow=stable.utcnow

class Probe(stable.Probe):
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.limits.update(ws_retry_mode='fixed',ws_fixed_retry_seconds=5,
            ws_fixed_retry_scope='binance:quotes')

    def summary(self,status):
        result=super().summary(status)
        result.update(ws_retry_mode='fixed',ws_retry_scope='binance:quotes',ws_retry_delay_seconds={'base':5,'jitter_max':1})
        return result

    async def websocket(self,session,venue,kind,url):
            last_disconnect_ns = None
            channel_key=venue+':'+kind
            channel=self.ws_channels.setdefault(channel_key,dict(status='not_started',attempts=0,failures=0,consecutive_failures=0))
            while channel['attempts'] < self.limits['ws_attempts_per_channel']:
                if self.stop.is_set() or self.left()<=0:
                    return
                if self.ws_openings>=self.limits['ws_openings_max']:
                    self.channel_unavailable(venue,kind,channel,'global_opening_budget_exhausted')
                    return
                attempt=channel['attempts']
                channel.update(status='connecting',attempts=attempt+1,last_attempt_at=utcnow().isoformat())
                self.ws_openings+=1
                connection_id=uuid.uuid4()
                ws = None  # A failed handshake must not inherit the previous socket.
                closure = {}
                cancelled = False
                phase = 'handshake'
                connected_ns = None
                healthy_since_ns = None
                this_connection_ready = False
                address = urlsplit(url)
                handshake_key = (address.hostname,address.path)
                self.handshake_context[handshake_key] = dict(venue=venue,kind=kind,attempt=attempt+1,connection_id=connection_id)
                try:
                    async with asyncio.timeout(min(5,self.left())):
                        ws=await session.ws_connect(url,autoping=False,timeout=aiohttp.ClientWSTimeout(ws_close=1),max_msg_size=2**20)
                    connected_ns = time.monotonic_ns()
                    phase = 'subscribe'
                    channel.update(status='awaiting_fresh_data',last_connected_at=utcnow().isoformat())
                    self.observation(venue,'ws_connected',{'url':url,'kind':kind,'attempt':attempt+1,
                        'since_previous_disconnect_ms': (connected_ns-last_disconnect_ns)/1e6 if last_disconnect_ns is not None else None},transport='internal',connection_id=connection_id)
                    async with self.bounded_ws_context(ws,venue,kind,connection_id):
                        try:
                            self.start_ws_buffer(venue,kind,ws,connection_id)
                            ping_task=None
                            if venue=='bybit':
                                await ws.send_json({'op':'subscribe','args':['tickers.'+symbol for symbol in self.symbols]})
                                async def ping():
                                    while not self.stop.is_set():
                                        await asyncio.sleep(20)
                                        if self.left()>0 and not ws.closed:
                                            await ws.send_json({'op':'ping'})
                                            self.observation(venue,'ws_ping_sent',{'kind':kind},transport='internal',connection_id=connection_id)
                                ping_task=asyncio.create_task(ping())
                            try:
                                while not self.stop.is_set() and self.left()>0:
                                    phase = 'receive'
                                    now_ns=time.monotonic_ns()
                                    ages=self.ws_confirmation_ages(venue,kind,connected_ns,now_ns)
                                    if any(age>6 for age in ages.values()):
                                        healthy_since_ns=None
                                        channel['status']='awaiting_fresh_data'
                                    if any(age>=self.limits['ws_unconfirmed_reconnect_seconds'] for age in ages.values()):
                                        self.observation(venue,'ws_freshness_watchdog',dict(kind=kind,ages_seconds=ages),transport='internal',connection_id=connection_id)
                                        raise ConnectionError('market_confirmation_watchdog')
                                    if ping_task is not None and ping_task.done():
                                        phase='send_ping'
                                        if ping_task.cancelled():
                                            raise RuntimeError('ping_task_cancelled_unexpectedly')
                                        raise ping_task.exception() or RuntimeError('ping_task_ended_unexpectedly')
                                    try:
                                        message=await ws.receive(timeout=min(5,self.left()))
                                    except TimeoutError:
                                        # A quiet or wrong-routed channel is not evidence of unchanged state.
                                        self.observation(venue,'ws_receive_timeout',{'kind':kind, **self.ws_health(venue,kind,connection_id)},transport='internal',connection_id=connection_id)
                                        continue
                                    received_monotonic_ns=time.monotonic_ns()
                                    received_wall=utcnow()
                                    if message.type==aiohttp.WSMsgType.TEXT:
                                        phase = 'process_text'
                                        self.message(venue,kind,json.loads(message.data),connection_id,
                                                     received_monotonic_ns=received_monotonic_ns,received_at=received_wall)
                                        ages=self.ws_confirmation_ages(venue,kind,connected_ns,time.monotonic_ns())
                                        # Missing streams have no confirmation; TCP/PING/PONG are never data readiness.
                                        ready=all((venue,symbol,channel_kind) in self.fresh_market_confirmations and
                                            self.fresh_market_confirmations[venue,symbol,channel_kind]>=connected_ns
                                            for symbol in self.symbols for channel_kind in (('quotes','funding') if venue=='bybit' else (kind,))) and all(age<=6 for age in ages.values())
                                        if ready:
                                            healthy_since_ns=healthy_since_ns or time.monotonic_ns()
                                            channel['status']='receiving'
                                            if not this_connection_ready:
                                                self.observation(venue,'ws_channel_data_ready',dict(kind=kind,attempt=attempt+1,
                                                    after_failures=channel['failures'],ready_delay_ms=(time.monotonic_ns()-connected_ns)/1e6),transport='internal',connection_id=connection_id)
                                                this_connection_ready=True
                                        else:
                                            healthy_since_ns=None
                                            channel['status']='awaiting_fresh_data'
                                    elif message.type==aiohttp.WSMsgType.PING:
                                        self.observation(venue,'ws_ping_received',{'kind':kind},transport='internal',
                                            connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                        phase = 'send_pong'
                                        await ws.pong(message.data)
                                        self.observation(venue,'ws_pong_sent',{'kind':kind},transport='internal',connection_id=connection_id)
                                    elif message.type==aiohttp.WSMsgType.PONG:
                                        self.observation(venue,'ws_pong_received',{'kind':kind},transport='internal',
                                            connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                    elif message.type in (aiohttp.WSMsgType.CLOSED,aiohttp.WSMsgType.CLOSE,aiohttp.WSMsgType.ERROR):
                                        phase = 'close_event'
                                        closure = socket_details(ws, message)
                                        self.observation(venue,'ws_close_event',{'kind':kind,'attempt':attempt+1,
                                            **closure, **self.ws_health(venue,kind,connection_id)}, transport='internal',
                                            connection_id=connection_id,received_at=received_wall,received_monotonic_ns=received_monotonic_ns)
                                        raise ConnectionError('WebSocket '+closure['message_type'])
                            finally:
                                # Capture before __aexit__ sends a local close or changes socket state.
                                if not closure:
                                    closure = socket_details(ws)
                                if ping_task:
                                    ping_task.cancel()
                                    await asyncio.gather(ping_task,return_exceptions=True)
                        finally:
                            self.finish_ws_buffer(connection_id)
                    return
                except asyncio.CancelledError:
                    cancelled = True
                    raise
                except Exception as error:
                    recoverable=not isinstance(error,BufferPersistenceError) and recoverable_ws_error(error,phase,closure)
                    channel['failures']+=1
                    fresh_at_failure=connected_ns is not None and all(age<=6 for age in self.ws_confirmation_ages(venue,kind,connected_ns,time.monotonic_ns()).values())
                    if fresh_at_failure and healthy_since_ns is not None and (time.monotonic_ns()-healthy_since_ns)/1e9>=self.limits['ws_healthy_reset_seconds']:
                        channel['consecutive_failures']=0
                    channel['consecutive_failures']+=1
                    channel['last_failure_at']=utcnow().isoformat()
                    self.observation(venue,'ws_error',{'kind':kind,'attempt':attempt+1,'phase':phase,'recoverable':recoverable,
                        'exception':exception_info(error),**(closure or socket_details(ws))},transport='internal',connection_id=connection_id,
                                     error=type(error).__name__+':'+exception_info(error)['message'][:250])
                    if not recoverable:
                        channel['status']='fatal'
                        self.finish_early(venue+':'+kind+':ws_fatal:'+type(error).__name__)
                finally:
                    self.handshake_context.pop(handshake_key,None)
                    if cancelled or self.stop.is_set() or self.left()<=0:
                        if channel['status']!='fatal':channel['status']='stopped'
                    last_disconnect_ns = time.monotonic_ns()
                    self.observation(venue,'ws_disconnected',{'kind':kind,'attempt':attempt+1,'phase':phase,
                        **(closure or socket_details(ws)), **self.ws_health(venue,kind,connection_id),
                        'connected_duration_ms':(last_disconnect_ns-connected_ns)/1e6 if connected_ns is not None else None,
                        'local_task_cancelled':cancelled,'stop_requested':self.stop.is_set(),'deadline_reached':self.left()<=0,
                        'reason':'run_stopping' if cancelled or self.left()<=0 or self.stop.is_set() else 'connection_failed'},
                        transport='internal',connection_id=connection_id)
                    for symbol in self.symbols:
                        for state_kind in ('quotes','funding') if venue=='bybit' else (kind,):
                            self.states[venue,symbol,state_kind].disconnect()
                if cancelled or self.stop.is_set() or self.left()<=0:
                    if channel['status']!='fatal':channel['status']='stopped'
                    return
                if channel['attempts']>=self.limits['ws_attempts_per_channel']:
                    break
                delay=(self.limits['ws_fixed_retry_seconds']+random.random()*self.limits['ws_backoff_jitter_seconds']
                   if venue=='binance' and kind=='quotes' else backoff_seconds(channel['consecutive_failures'],
                       self.limits['ws_backoff_base_seconds'],self.limits['ws_backoff_cap_seconds'],
                       random.random()*self.limits['ws_backoff_jitter_seconds']))
                channel.update(status='backoff',retry_delay_seconds=delay)
                self.observation(venue,'ws_channel_retry_scheduled',dict(kind=kind,next_attempt=channel['attempts']+1,
                    delay_seconds=delay),transport='internal')
                try:
                    retry=await self.ws_recovery_pause(delay)
                except asyncio.CancelledError:
                    channel['status']='stopped'
                    raise
                if not retry:
                    if self.stop.is_set() or self.left()<=0:channel['status']='stopped'
                    else:self.channel_unavailable(venue,kind,channel,'deadline_before_next_retry')
                    return
            self.channel_unavailable(venue,kind,channel,'channel_opening_budget_exhausted')


async def main_async(duration,storage='latest',publish_card=True):
    stable.dbtool.verify_identity()
    with CollectorControl(stable.ROOT/'.local') as control:
        probe=Probe(duration,storage,publish_card=publish_card)
        control.publish(probe)
        task=asyncio.current_task();loop=asyncio.get_running_loop()
        for sig in (signal.SIGINT,signal.SIGTERM):loop.add_signal_handler(sig,task.cancel)
        watcher=asyncio.create_task(control.watch(probe))
        try:return await probe.execute()
        finally:
            watcher.cancel();await asyncio.gather(watcher,return_exceptions=True)


def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds',type=int,required=True,choices=range(1,1801),metavar='1..1800')
    parser.add_argument('--storage',choices=('latest',),default='latest')
    parser.add_argument('--publish-card',action='store_true')
    args=parser.parse_args()
    result=asyncio.run(main_async(args.seconds,args.storage,args.publish_card))
    return 0 if result['status']=='complete' else 2

if __name__=='__main__':raise SystemExit(main())
