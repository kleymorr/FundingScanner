import json
import socket
import struct
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from fundingscanner.ws_network import NetworkProbe,FORMAT

class NetworkProbeTests(unittest.TestCase):
    def ws(self,raw=None):
        if raw is None:raw=struct.pack(FORMAT,*range(24))
        sock=SimpleNamespace(family=socket.AF_INET,type=socket.SOCK_STREAM,fileno=lambda:123,getsockopt=lambda *args:raw)
        return SimpleNamespace(_writer=SimpleNamespace(transport=SimpleNamespace(get_extra_info=lambda key:sock)))
    def ioctl(self,fd,option,buffer,mutate):buffer[0]=777
    def test_counters_are_per_connection_and_no_payload_is_retained(self):
        probe=NetworkProbe()
        with patch('fundingscanner.ws_network.fcntl.ioctl',side_effect=self.ioctl):
            a=probe.snapshot(self.ws());b=probe.snapshot(self.ws())
        self.assertTrue(a['supported']);self.assertEqual(a['kernel_receive_bytes'],777)
        self.assertIsNone(a['counter_delta']);self.assertEqual(b['counter_delta']['rx_bytes'],0)
        self.assertNotIn('address',json.dumps(a));self.assertNotIn('fileno',json.dumps(a))
        self.assertEqual(a['tcp']['rtt_latest_ms'],13);self.assertEqual(a['tcp']['rx_bytes'],21)
    def test_closed_socket_is_unknown_not_zero(self):
        result=NetworkProbe().snapshot(object())
        self.assertFalse(result['supported']);self.assertIsNone(result['kernel_receive_bytes']);self.assertIsNone(result['tcp'])
    def test_unknown_platform_is_unknown(self):
        with patch('fundingscanner.ws_network.sys.platform','other'):
            result=NetworkProbe().snapshot(object())
        self.assertEqual(result['unavailable_reason'],'unverified_platform_abi')
    def test_bad_abi_disables_and_does_not_log_exception_text(self):
        probe=NetworkProbe();a=probe.snapshot(self.ws(b'PRIVATE_SECRET'));b=probe.snapshot(self.ws())
        self.assertFalse(a['supported']);self.assertEqual(b['unavailable_reason'],'observer_disabled')
        self.assertNotIn('PRIVATE_SECRET',json.dumps(a))
    def test_failed_sample_breaks_delta_continuity(self):
        probe=NetworkProbe()
        with patch('fundingscanner.ws_network.fcntl.ioctl',side_effect=self.ioctl):
            probe.snapshot(self.ws());probe.snapshot(object());after=probe.snapshot(self.ws())
        self.assertIsNone(after['counter_delta'])
    def test_counter_regression_is_unknown_and_new_connection_resets(self):
        probe=NetworkProbe()
        with patch('fundingscanner.ws_network.fcntl.ioctl',side_effect=self.ioctl):
            probe.snapshot(self.ws());value=probe.snapshot(self.ws(struct.pack(FORMAT,*([0]*24))))
            fresh=NetworkProbe().snapshot(self.ws())
        self.assertIsNone(value['counter_delta']);self.assertEqual(value['delta_unavailable_reason'],'counter_reset_or_clock_regression')
        self.assertIsNone(fresh['counter_delta'])
    def test_os_failure_does_not_stop_observer_or_leak_message(self):
        with patch('fundingscanner.ws_network.fcntl.ioctl',side_effect=OSError('PRIVATE_SECRET')):
            result=NetworkProbe().snapshot(self.ws())
        self.assertFalse(result['supported']);self.assertNotIn('PRIVATE_SECRET',json.dumps(result))

    def test_unknown_aiohttp_is_explicitly_unavailable(self):
        with patch('aiohttp.__version__','unknown'):
            value=NetworkProbe().snapshot(object())
        self.assertEqual(value['unavailable_reason'],'unverified_aiohttp_version')

class LocalNetworkIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_tls_underlying_pause_and_application_pause_are_distinguishable(self):
        import importlib.util
        from pathlib import Path
        path=Path(__file__).resolve().parents[1]/'scripts/check_network_pauses.py'
        spec=importlib.util.spec_from_file_location('network_lab',path)
        lab=importlib.util.module_from_spec(spec);spec.loader.exec_module(lab)
        with lab.local_tls() as (server,client):
            kernel=await lab.exercise('paused_transport',server,client)
            application=await lab.exercise('paused_tls_app',server,client)
        self.assertGreater(kernel['samples'][1]['network']['kernel_receive_bytes'],0)
        self.assertEqual(application['samples'][1]['network']['kernel_receive_bytes'],0)
        self.assertGreater(application['samples'][1]['network']['counter_delta']['rx_bytes'],0)
        for result in (kernel,application):
            self.assertEqual(result['samples'][-1]['totals']['network']['supported_samples'],3)
            self.assertEqual(json.loads(json.dumps(result)),result)
