"""Read-only Darwin socket observations, never a market freshness override.

ABI: local Mac SDK netinet/tcp.h tcp_connection_info (112 bytes).
FIONREAD is encrypted kernel TCP data for TLS sockets, not decrypted frames.
RTT/retransmits describe local TCP, not server publication or reverse-path loss.
"""
import array
import fcntl
import platform
import socket
import struct
import sys
import termios
import time

FORMAT='=4B13I7Q'
TCP_KEYS=('state','snd_wscale','rcv_wscale','pad','options','flags','rto_ms','maxseg_bytes',
    'snd_ssthresh_bytes','snd_cwnd_bytes','snd_wnd_bytes','snd_buffer_bytes','rcv_wnd_bytes',
    'rtt_latest_ms','rtt_smoothed_ms','rtt_variance_raw','tfo_bits','tx_packets','tx_bytes',
    'tx_retransmit_bytes','rx_packets','rx_bytes','rx_out_of_order_bytes','tx_retransmit_packets')
PUBLIC_KEYS=('state','rto_ms','snd_buffer_bytes','rcv_wnd_bytes','rtt_latest_ms','rtt_smoothed_ms',
    'tx_packets','tx_bytes','tx_retransmit_bytes','rx_packets','rx_bytes','rx_out_of_order_bytes','tx_retransmit_packets')
COUNTERS=('tx_packets','tx_bytes','tx_retransmit_bytes','rx_packets','rx_bytes','rx_out_of_order_bytes','tx_retransmit_packets')

class NetworkProbe:
    """One instance per connection. No reads/consumption, addresses or socket refs."""
    def __init__(self):
        self.previous=None
        self.disabled_error_type=None
        self.totals=dict(samples=0,supported_samples=0,unavailable_samples=0,
            peak_kernel_receive_bytes=None,max_sampling_cost_ms=0.0)

    def snapshot(self,ws):
        started=time.monotonic_ns()
        result=dict(version=1,observed_monotonic_ns=started,supported=False,
            kernel_receive_bytes=None,tcp=None,counter_delta=None,interval_ms=None)
        try:
            if self.disabled_error_type:
                result.update(unavailable_reason='observer_disabled',diagnostic_exception_type=self.disabled_error_type)
            elif sys.platform!='darwin' or platform.machine() not in ('arm64','x86_64') or struct.calcsize(FORMAT)!=112:
                result['unavailable_reason']='unverified_platform_abi'
            else:
                import aiohttp
                if aiohttp.__version__!='3.14.5':
                    result['unavailable_reason']='unverified_aiohttp_version'
                else:
                    transport=ws._writer.transport
                    sock=transport.get_extra_info('socket')
                    if sock is None or sock.fileno()<0:
                        result['unavailable_reason']='socket_unavailable'
                    elif sock.family not in (socket.AF_INET,socket.AF_INET6) or sock.type!=socket.SOCK_STREAM:
                        result['unavailable_reason']='unsupported_socket'
                    else:
                        # These operations neither receive data nor alter socket options.
                        raw=sock.getsockopt(socket.IPPROTO_TCP,socket.TCP_CONNECTION_INFO,112)
                        if len(raw)!=112:raise ValueError('unsupported_tcp_info_size')
                        values=dict(zip(TCP_KEYS,struct.unpack(FORMAT,raw)))
                        pending=array.array('i',[0]);fcntl.ioctl(sock.fileno(),termios.FIONREAD,pending,True)
                        if pending[0]<0:raise ValueError('invalid_pending_count')
                        tcp={k:values[k] for k in PUBLIC_KEYS}
                        result.update(supported=True,kernel_receive_bytes=pending[0],tcp=tcp)
                        if self.previous is not None:
                            old_ns,old=self.previous
                            if started>old_ns and all(tcp[k]>=old[k] for k in COUNTERS):
                                result['counter_delta']={k:tcp[k]-old[k] for k in COUNTERS}
                                result['interval_ms']=(started-old_ns)/1e6
                            else:result['delta_unavailable_reason']='counter_reset_or_clock_regression'
                        self.previous=(started,tcp)
        except (AttributeError,OSError) as exc:
            # A closing socket is normally unavailable. Do not retain exception text.
            result.update(unavailable_reason='socket_inspection_unavailable',diagnostic_exception_type=type(exc).__name__)
        except Exception as exc:
            self.disabled_error_type=type(exc).__name__[:80]
            result.update(unavailable_reason='diagnostic_exception',diagnostic_exception_type=self.disabled_error_type)
        if not result['supported']:self.previous=None
        cost=(time.monotonic_ns()-started)/1e6
        self.totals['samples']+=1
        self.totals['supported_samples' if result['supported'] else 'unavailable_samples']+=1
        value=result['kernel_receive_bytes']
        if value is not None:
            peak=self.totals['peak_kernel_receive_bytes'];self.totals['peak_kernel_receive_bytes']=value if peak is None else max(peak,value)
        self.totals['max_sampling_cost_ms']=max(self.totals['max_sampling_cost_ms'],cost)
        return result|dict(sampling_cost_ms=cost,totals=self.totals.copy())
