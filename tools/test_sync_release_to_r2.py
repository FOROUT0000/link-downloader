import hashlib
import tempfile
import unittest
from pathlib import Path

import sync_release_to_r2
import testkit


class _ReviewS3:
    def __init__(self, objects=None, post_upload=None):
        self.objects = dict(objects or {})
        self.uploads = []
        self.post_upload = post_upload

    def head_object(self, Bucket, Key):
        return self.objects[Key]

    def upload_file(self, Filename, Bucket, Key, ExtraArgs):
        content = Path(Filename).read_bytes()
        self.uploads.append(Key)
        uploaded = {
            "ContentLength": len(content),
            "Metadata": dict(ExtraArgs["Metadata"]),
        }
        if self.post_upload is not None:
            uploaded.update(self.post_upload)
        self.objects[Key] = uploaded


class SyncReleaseToR2PublishTests(unittest.TestCase):
    PACKAGE_CONTENTS = {
        "LinkDownloader-2.9.0-android.apk": b"apk-package",
        "LinkDownloader-2.9.0-windows-setup.exe": b"setup-package",
        "LinkDownloader-2.9.0-windows.zip": b"zip-package",
    }

    @classmethod
    def build_assets(cls):
        return [
            {
                "name": name,
                "size": len(content),
                "digest": "sha256:" + hashlib.sha256(content).hexdigest(),
            }
            for name, content in cls.PACKAGE_CONTENTS.items()
        ]

    def setUp(self):
        self.assets = self.build_assets()
        temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(temporary_directory.cleanup)
        self.paths = {}
        for name, content in self.PACKAGE_CONTENTS.items():
            path = Path(temporary_directory.name) / name
            path.write_bytes(content)
            self.paths[name] = path

    def matching_object(self, asset):
        return {
            "ContentLength": asset["size"],
            "Metadata": {"sha256": asset["digest"].removeprefix("sha256:")},
        }

    def publish(self, fake_s3, existing=None):
        if existing is None:
            existing = {
                name: stored["ContentLength"]
                for name, stored in fake_s3.objects.items()
            }
        sync_release_to_r2.publish_assets(
            fake_s3, "test-bucket", self.assets, self.paths, existing
        )

    def test_publishes_assets_missing_from_bucket(self):
        fake_s3 = _ReviewS3()
        self.publish(fake_s3)
        self.assertEqual(fake_s3.uploads, [asset["name"] for asset in self.assets])

    def test_skips_asset_with_matching_digest_and_size(self):
        existing_asset = self.assets[0]
        fake_s3 = _ReviewS3({
            existing_asset["name"]: self.matching_object(existing_asset),
        })
        self.publish(fake_s3)
        self.assertEqual(fake_s3.uploads, [asset["name"] for asset in self.assets[1:]])

    def test_rejects_existing_asset_with_missing_digest_before_upload(self):
        asset = self.assets[0]
        stored_objects = (
            {"ContentLength": asset["size"]},
            {"ContentLength": asset["size"], "Metadata": None},
            {"ContentLength": asset["size"], "Metadata": {}},
        )
        for stored_object in stored_objects:
            with self.subTest(stored_object=stored_object):
                fake_s3 = _ReviewS3({asset["name"]: stored_object})
                with self.assertRaisesRegex(ValueError, "without a SHA-256 digest"):
                    self.publish(fake_s3)
                self.assertEqual(fake_s3.uploads, [])

    def test_rejects_existing_asset_with_different_digest_before_upload(self):
        asset = self.assets[0]
        digests = (
            hashlib.sha256(b"other-package").hexdigest(),
            "not-a-sha256-digest",
        )
        for stored_digest in digests:
            with self.subTest(stored_digest=stored_digest):
                fake_s3 = _ReviewS3({
                    asset["name"]: {
                        "ContentLength": asset["size"],
                        "Metadata": {"sha256": stored_digest},
                    }
                })
                with self.assertRaisesRegex(ValueError, "different SHA-256 digest"):
                    self.publish(fake_s3)
                self.assertEqual(fake_s3.uploads, [])

    def test_rejects_existing_asset_with_different_size_before_upload(self):
        asset = self.assets[0]
        mismatched_head = self.matching_object(asset)
        mismatched_head["ContentLength"] += 1
        fake_s3 = _ReviewS3({asset["name"]: mismatched_head})
        with self.subTest(case="HEAD size"):
            with self.assertRaisesRegex(ValueError, "different size"):
                self.publish(fake_s3, existing={asset["name"]: asset["size"]})
            self.assertEqual(fake_s3.uploads, [])

        fake_s3 = _ReviewS3({asset["name"]: self.matching_object(asset)})
        with self.subTest(case="listed size"):
            with self.assertRaisesRegex(ValueError, "different size"):
                self.publish(fake_s3, existing={asset["name"]: asset["size"] + 1})
            self.assertEqual(fake_s3.uploads, [])

    def test_later_conflict_prevents_all_uploads(self):
        last_asset = self.assets[-1]
        expected_digest = last_asset["digest"].removeprefix("sha256:")
        conflicts = {
            "missing digest": {"ContentLength": last_asset["size"]},
            "different digest": {
                "ContentLength": last_asset["size"],
                "Metadata": {"sha256": hashlib.sha256(b"other-package").hexdigest()},
            },
            "different size": {
                "ContentLength": last_asset["size"] + 1,
                "Metadata": {"sha256": expected_digest},
            },
        }
        for label, stored_object in conflicts.items():
            with self.subTest(case=label):
                fake_s3 = _ReviewS3({last_asset["name"]: stored_object})
                with self.assertRaisesRegex(ValueError, "Refusing to overwrite"):
                    self.publish(fake_s3)
                self.assertEqual(fake_s3.uploads, [])

    def test_verifies_uploaded_object_after_publishing(self):
        fake_s3 = _ReviewS3(post_upload={"ContentLength": self.assets[0]["size"] + 1})
        with self.assertRaisesRegex(ValueError, "R2 upload verification failed"):
            self.publish(fake_s3)
        self.assertEqual(fake_s3.uploads, [self.assets[0]["name"]])


if __name__ == "__main__":
    unittest.main(testRunner=testkit.CheckedRunner)
