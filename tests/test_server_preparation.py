import importlib.util
import json
import os
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[1]

def module(name):
 spec=importlib.util.spec_from_file_location('test_'+name,ROOT/'scripts'/f'{name}.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

class ServerPreparationTests(unittest.TestCase):
 def test_mac_configuration_is_default(self):
  with patch.dict(os.environ,{},clear=True):m=module('database')
  self.assertEqual(m.CFG,json.loads((ROOT/'config/postgres.json').read_text()))
  self.assertEqual(m.DATA,ROOT/'.local/postgres/data')

 def test_explicit_linux_configuration_does_not_change_data_path(self):
  with patch.dict(os.environ,{'FUNDINGSCANNER_POSTGRES_CONFIG':'deploy/linux/postgres.linux.json'}):m=module('database')
  self.assertEqual(m.CFG['pg_bin'],'/usr/lib/postgresql/18/bin');self.assertEqual(m.CFG['port'],55432)
  self.assertEqual(m.DATA,ROOT/'.local/postgres/data')

 def test_collector_is_denied_without_separate_approval(self):
  m=module('server_runtime')
  for env in ({},{'FUNDINGSCANNER_COLLECTION_APPROVED':'no'},{'FUNDINGSCANNER_COLLECTION_APPROVED':'true'}):
   with self.assertRaises(ValueError):m.command('collect',env)
  cmd=m.command('collect',{'FUNDINGSCANNER_COLLECTION_APPROVED':'yes','FUNDINGSCANNER_SESSION_SECONDS':'120'})
  self.assertIn('120',cmd);self.assertIn('--publish-card',cmd);self.assertNotIn('while',cmd)

 def test_collector_is_finite_and_no_origin_placeholder(self):
  m=module('server_runtime')
  for value in ('0','1801','forever','1.5','-1'):
   with self.assertRaises(ValueError):m.command('collect',{'FUNDINGSCANNER_COLLECTION_APPROVED':'yes','FUNDINGSCANNER_SESSION_SECONDS':value})
  for origin in ('','http://example.com','https://scanner.example.com'):
   with self.assertRaises(ValueError):m.command('web',{'FUNDINGSCANNER_ORIGIN':origin})
  self.assertIn('https://my-scanner.example.org',m.command('web',{'FUNDINGSCANNER_ORIGIN':'https://my-scanner.example.org'}))

 def test_release_excludes_private_runtime_and_history(self):
  m=module('package_release')
  with tempfile.TemporaryDirectory() as tmp:
   root=Path(tmp)
   for directory in (*m.DIRECTORIES,'.local','var','config','tests'):(root/directory).mkdir()
   for name in m.FILES:(root/name).write_text('placeholder')
   (root/'fundingscanner/app.py').write_text('print(1)')
   (root/'.local/telegram.json').write_text('SECRET-TOKEN')
   (root/'config/postgres.json').write_text('MAC-PATH')
   (root/'var/history.json').write_text('PRIVATE-HISTORY')
   archive=root/'release.tar.gz';manifest=m.build(root,archive)
   self.assertNotIn('.local/telegram.json',manifest);self.assertNotIn('config/postgres.json',manifest)
   with tarfile.open(archive) as tar:
    contents=b''.join(tar.extractfile(member).read() for member in tar.getmembers() if member.isfile())
   self.assertNotIn(b'SECRET-TOKEN',contents);self.assertNotIn(b'PRIVATE-HISTORY',contents);self.assertNotIn(b'MAC-PATH',contents)

 def test_release_refuses_symlink_escape(self):
  m=module('package_release')
  with tempfile.TemporaryDirectory() as tmp:
   root=Path(tmp)
   for directory in m.DIRECTORIES:(root/directory).mkdir()
   (root/'fundingscanner/secret.py').symlink_to('/etc/passwd')
   with self.assertRaises(ValueError):m.release_files(root)

 def test_services_do_not_schedule_or_retry_market_collection(self):
  text=(ROOT/'deploy/linux/systemd/fundingscanner-collector.service').read_text()
  self.assertIn('Restart=no',text)
  self.assertFalse(list((ROOT/'deploy/linux').rglob('*.timer')))
  for p in (ROOT/'deploy/linux/systemd').glob('*.service'):
   self.assertNotIn('/Users/',p.read_text());self.assertIn('User=fundingscanner',p.read_text())
