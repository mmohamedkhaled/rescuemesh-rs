import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from physical_openloop_publish import archive_assets,publish_assets,sha256,capture_raw


class EvidencePublicationTests(unittest.TestCase):
    def archive(self,root):
        path=root/'raw-requests.tar.gz'
        with tarfile.open(path,'w:gz') as archive:
            data=bytes(range(256))*10
            member=tarfile.TarInfo('client/requests.csv');member.size=len(data)
            archive.addfile(member,io.BytesIO(data))
        return path

    def test_multipart_roundtrip_and_retry_preserve_original_archive(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);archive=self.archive(root)
            paths,manifest=archive_assets(archive,root,limit=100)
            joined=b''.join((root/part['name']).read_bytes() for part in manifest['parts'])
            self.assertGreater(len(manifest['parts']),1)
            self.assertEqual(joined,archive.read_bytes())
            self.assertEqual(hashlib.sha256(joined).hexdigest(),manifest['archive_sha256'])
            with tarfile.open(fileobj=io.BytesIO(joined)) as restored:
                self.assertEqual(restored.extractfile('client/requests.csv').read(),bytes(range(256))*10)
            before={p.name:sha256(p) for p in paths}
            again,second=archive_assets(archive,root,limit=100)
            self.assertEqual(before,{p.name:sha256(p) for p in again})
            self.assertEqual(manifest,second)

    def test_single_asset_and_existing_corrupt_part_fail_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);archive=self.archive(root)
            paths,manifest=archive_assets(archive,root,limit=10000)
            self.assertEqual(paths[0],archive);self.assertEqual(len(manifest['parts']),1)
            archive_assets(archive,root,limit=100)
            (root/(archive.name+'.part001')).write_bytes(b'x'*100)
            with self.assertRaisesRegex(RuntimeError,'different bytes'):
                archive_assets(archive,root,limit=100)

    def publish(self,root,paths,manifest,*,corrupt=False,no_digest=False):
        config=dict(repo='example/private',branch='test',release_tag='evidence')
        assets={p.name:dict(name=p.name,size=p.stat().st_size,digest=None if no_digest else 'sha256:'+sha256(p)) for p in paths}
        if corrupt:assets[corrupt]['digest']='sha256:'+'0'*64
        release=dict(html_url='https://github.com/example/private/releases/tag/evidence',assets=list(assets.values()))
        calls=[]
        def command(argv,**kwargs):
            calls.append(argv)
            if argv[:2]==['gh','api']:return json.dumps(release)
            if argv[:3]==['gh','release','download']:
                name=argv[argv.index('--pattern')+1];destination=Path(argv[argv.index('--dir')+1]);destination.mkdir(exist_ok=True)
                (destination/name).write_bytes((root/name).read_bytes())
                return ''
            raise AssertionError('Existing immutable assets should not be uploaded again: '+repr(argv))
        with patch('physical_openloop_publish.subprocess.run',return_value=SimpleNamespace(returncode=0)),patch('physical_openloop_publish.run',side_effect=command):
            result=publish_assets(config,root,paths,manifest)
        return result,calls

    def test_all_existing_assets_are_digest_verified_including_manifest(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);paths,manifest=archive_assets(self.archive(root),root,limit=100)
            result,calls=self.publish(root,paths,manifest)
            self.assertTrue(result['all_assets_verified']);self.assertTrue(result['verified'])
            for path in paths:
                with self.subTest(asset=path.name),self.assertRaisesRegex(RuntimeError,'digest differs'):
                    self.publish(root,paths,manifest,corrupt=path.name)

    def test_digest_unavailable_requires_download_verification_for_each_asset(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);paths,manifest=archive_assets(self.archive(root),root,limit=100)
            result,calls=self.publish(root,paths,manifest,no_digest=True)
            self.assertTrue(result['verified'])
            self.assertEqual(sum(c[:3]==['gh','release','download'] for c in calls),len(paths))

    def test_disk_budget_preserves_finished_archive_before_splitting(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);archive=self.archive(root);before=archive.read_bytes()
            with patch('physical_openloop_publish.shutil.disk_usage',return_value=SimpleNamespace(free=1)):
                with self.assertRaisesRegex(RuntimeError,'disk headroom'):
                    archive_assets(archive,root,limit=100)
            self.assertEqual(archive.read_bytes(),before)
            self.assertEqual(list(root.glob('*.part*')),[])

    def test_local_stream_export_retains_failed_output_and_bounds_low_disk(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);destination=root/'raw.part';config=dict(root='/unused')
            # Run the real subprocess/pipe path locally; the remote protocol is
            # replaced, so the test neither contacts SSH nor consumes disk space.
            with patch('physical_openloop_publish.RAW',''),patch('physical_openloop_publish.ssh',
                    return_value=[sys.executable,'-c','import sys;sys.stdin.buffer.read();sys.stdout.buffer.write(b"evidence");sys.exit(3)']):
                with self.assertRaisesRegex(RuntimeError,'Raw export failed'):
                    capture_raw(config,destination)
            self.assertEqual(destination.read_bytes(),b'evidence')
            with patch('physical_openloop_publish.shutil.disk_usage',return_value=SimpleNamespace(free=1)):
                with self.assertRaisesRegex(RuntimeError,'disk headroom'):
                    capture_raw(config,destination)
            self.assertEqual(destination.read_bytes(),b'evidence')

    def test_disk_floor_stops_running_export_without_deleting_originals(self):
        with tempfile.TemporaryDirectory() as temp:
            destination=Path(temp)/'raw.part'
            with patch('physical_openloop_publish.RAW',''),patch('physical_openloop_publish.ssh',
                    return_value=[sys.executable,'-c','import sys,time;sys.stdin.buffer.read();time.sleep(10)']),\
                 patch('physical_openloop_publish.shutil.disk_usage',side_effect=[SimpleNamespace(free=2*1024**3),SimpleNamespace(free=1)]):
                with self.assertRaisesRegex(RuntimeError,'disk safety floor'):
                    capture_raw(dict(root='/unused'),destination)
            self.assertTrue(destination.exists())

    def test_real_archive_stream_includes_raw_requests_and_excludes_node_stores(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);case=root/'evidence/0001-paxos';(case/'client1').mkdir(parents=True)
            (case/'client1/requests.csv').write_text('seq,outcome\n1,ok\n')
            (case/'node1/paxos').mkdir(parents=True);(case/'node1/paxos/log.bin').write_bytes(b'original WAL')
            (case/'node1/events.jsonl').write_text('{"event":"retained"}\n')
            (root/'status.json').write_text('{"status":"completed"}\n')
            destination=root/'request-export.part'
            with patch('physical_openloop_publish.ssh',return_value=[sys.executable,'-c','exec(__import__("sys").stdin.read())']):
                capture_raw(dict(root=str(root)),destination)
            with tarfile.open(destination) as archive:
                self.assertIn('evidence/0001-paxos/client1/requests.csv',archive.getnames())
                self.assertFalse(any('node1' in name for name in archive.getnames()))
                self.assertEqual(archive.extractfile('evidence/0001-paxos/client1/requests.csv').read(),b'seq,outcome\n1,ok\n')
            self.assertEqual((case/'node1/paxos/log.bin').read_bytes(),b'original WAL')


if __name__=='__main__':unittest.main()
