import importlib.util
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('miniapp_control',ROOT/'scripts/miniapp_control.py')
control=importlib.util.module_from_spec(spec);spec.loader.exec_module(control)

class MiniappControlTests(unittest.TestCase):
    def test_only_cloudflare_origin_is_extracted(self):
        for text in ('https://evil.example.com','https://abc.trycloudflare.com.evil.test','https://abc.trycloudflare.com:80','http://abc.trycloudflare.com'):
            self.assertIsNone(control.tunnel_origin(text))
        self.assertEqual(control.tunnel_origin('| https://hello-world.trycloudflare.com |'),'https://hello-world.trycloudflare.com')

    def test_stop_identity_requires_exact_instance_and_script(self):
        state={'pid':123,'instance':'a'*32}
        command=f'{control.PYTHON} -u {control.SCRIPT} run '+state['instance']
        with patch.object(control.subprocess,'run',return_value=SimpleNamespace(returncode=0,stdout=command)):
            self.assertTrue(control.own_process(state));self.assertFalse(control.own_process(state|{'instance':'b'*32}))
        with patch.object(control.subprocess,'run',return_value=SimpleNamespace(returncode=0,stdout='unrelated process')):
            self.assertFalse(control.own_process(state))
        self.assertFalse(control.own_process({'pid':True,'instance':'a'*32}))

class MenuNormalizationTests(unittest.TestCase):
    def test_only_empty_https_path_equals_root_slash(self):
        import sys
        from copy import deepcopy
        sys.path.insert(0,str(ROOT/'scripts'))
        from miniapp_access import menu_equal
        original={'type':'web_app','text':'Открыть сканер','web_app':{'url':'https://example.com'}}
        slash=deepcopy(original);slash['web_app']['url']+='/'
        self.assertTrue(menu_equal(original,slash))
        self.assertEqual(original['web_app']['url'],'https://example.com')
        for url in ('https://other.com/','https://example.com/path/','https://example.com/?q=1'):
            different=deepcopy(original);different['web_app']['url']=url
            self.assertFalse(menu_equal(original,different))
        self.assertFalse(menu_equal(original,{'type':'default'}))
