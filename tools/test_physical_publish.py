import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from physical_openloop_publish import archive_assets,publish_assets,sha256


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


if __name__=='__main__':unittest.main()
