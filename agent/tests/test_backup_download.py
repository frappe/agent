from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import tarfile
import tempfile
import unittest
from unittest.mock import patch

from agent.backup_download import BackupDownload, Manifest, write_tar
from agent.base import AgentException
from agent.site import Site

SITE = "example.frappe.cloud"
STORE = "store/example.frappe.cloud/public"
MTIME = 1_700_000_000


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def file_entry(path: str, data: bytes) -> dict:
    return {
        "type": "file",
        "path": path,
        "sha256": sha(data),
        "size": len(data),
        "mtime": MTIME,
        "mode": 0o644,
    }


def dir_entry(path: str) -> dict:
    return {"type": "dir", "path": path, "mtime": MTIME, "mode": 0o755}


class ManifestTestCase(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.mkdtemp()
        self.objects = {}

    def manifest(self, entries: list[dict], header: dict | None = None) -> Manifest:
        header = header or {"version": 1, "site": SITE, "folder": "public", "store": STORE}
        path = os.path.join(self.directory, "manifest.jsonl.gz")
        with gzip.open(path, "wt", encoding="utf-8") as f:
            for line in [header, *entries]:
                f.write(json.dumps(line) + "\n")
        return Manifest(path)

    def store(self, manifest: Manifest, data: bytes, stored: bytes | None = None):
        self.objects[manifest.object_key(sha(data))] = data if stored is None else stored

    def open_object(self, key: str):
        return io.BytesIO(self.objects[key])

    def build(self, manifest: Manifest) -> bytes:
        out = io.BytesIO()
        write_tar(manifest, self.open_object, out)
        return out.getvalue()


class TestWriteTar(ManifestTestCase):
    def test_tar_holds_every_file_under_the_bench_backup_prefix(self):
        files = {"files/a.pdf": b"a" * 700, "files/sub/b.txt": b"hello", "files/empty.txt": b""}
        manifest = self.manifest(
            [dir_entry("files"), dir_entry("files/sub")] + [file_entry(p, d) for p, d in files.items()]
        )
        for data in files.values():
            self.store(manifest, data)

        with tarfile.open(fileobj=io.BytesIO(self.build(manifest))) as tar:
            names = tar.getnames()
            contents = {m.name: tar.extractfile(m).read() for m in tar.getmembers() if m.isfile()}

        self.assertIn(f"./{SITE}/public/files", names)
        self.assertEqual(contents, {f"./{SITE}/public/{p}": d for p, d in files.items()})

    def test_tar_size_matches_the_built_tar(self):
        long_name = "files/" + "x" * 150 + ".txt"
        files = {"files/a.bin": os.urandom(5000), long_name: b"long", "files/ünïcode.txt": b"u"}
        manifest = self.manifest([dir_entry("files")] + [file_entry(p, d) for p, d in files.items()])
        for data in files.values():
            self.store(manifest, data)

        self.assertEqual(len(self.build(manifest)), manifest.tar_size())

    def test_same_manifest_gives_the_same_bytes(self):
        manifest = self.manifest([file_entry("files/a.txt", b"same")])
        self.store(manifest, b"same")

        self.assertEqual(self.build(manifest), self.build(manifest))

    def test_agent_restore_extracts_into_the_site_folder(self):
        manifest = self.manifest([dir_entry("files"), file_entry("files/a.txt", b"restored")])
        self.store(manifest, b"restored")
        tar_path = os.path.join(self.directory, "files.tar")
        with open(tar_path, "wb") as f:
            f.write(self.build(manifest))

        site_directory = os.path.join(self.directory, SITE)
        os.makedirs(site_directory)
        Site._safe_extract_tar(tar_path, dest=site_directory, strip=2)

        with open(os.path.join(site_directory, "public", "files", "a.txt"), "rb") as f:
            self.assertEqual(f.read(), b"restored")

    def test_changed_object_fails_instead_of_writing_wrong_data(self):
        manifest = self.manifest([file_entry("files/a.txt", b"original")])
        self.store(manifest, b"original", stored=b"tampered")

        with self.assertRaisesRegex(AgentException, "does not match the manifest"):
            self.build(manifest)

    def test_shorter_object_fails_the_tar(self):
        manifest = self.manifest([file_entry("files/a.txt", b"original")])
        self.store(manifest, b"original", stored=b"orig")

        with self.assertRaises(OSError):
            self.build(manifest)

    def test_missing_object_fails_the_tar(self):
        manifest = self.manifest([file_entry("files/a.txt", b"original")])

        with self.assertRaises(KeyError):
            self.build(manifest)


class TestManifestValidation(ManifestTestCase):
    def test_paths_outside_files_are_refused(self):
        for path in ("../etc/passwd", "/etc/passwd", "files/../../x", "other/a.txt", "filesystem/a"):
            with self.subTest(path=path):
                manifest = self.manifest([file_entry(path, b"x")])
                with self.assertRaisesRegex(AgentException, "Unsafe path"):
                    list(manifest.entries())

    def test_unknown_version_is_refused(self):
        with self.assertRaisesRegex(AgentException, "Unsupported manifest version"):
            self.manifest([], header={"version": 2, "site": SITE, "folder": "public", "store": STORE})

    def test_unknown_folder_is_refused(self):
        with self.assertRaisesRegex(AgentException, "Unsupported manifest folder"):
            self.manifest([], header={"version": 1, "site": SITE, "folder": "sites", "store": STORE})


class TestBackupDownloadRun(ManifestTestCase):
    def backup_download(self, manifest: Manifest) -> BackupDownload:
        with patch("agent.backup_download.get_s3_client") as get_s3_client:
            download = BackupDownload(
                {"bucket": "backups", "key": "manifest.jsonl.gz"},
                {"bucket": "backups", "key": "downloads/example/files.tar"},
                {"ACCESS_KEY": "a", "SECRET_KEY": "s", "REGION": "ap-south-1", "PROVIDER": "AWS S3"},
            )
        download.s3 = get_s3_client.return_value

        def download_manifest(bucket, key, fileobj):
            with open(manifest.path, "rb") as f:
                fileobj.write(f.read())

        download.s3.download_fileobj.side_effect = download_manifest
        return download

    def test_returns_the_uploaded_key_and_size(self):
        manifest = self.manifest([file_entry("files/a.txt", b"x")])
        download = self.backup_download(manifest)
        download.s3.head_object.return_value = {"ContentLength": manifest.tar_size()}

        with patch.object(BackupDownload, "upload"):
            result = download.run()

        self.assertEqual(
            result, {"bucket": "backups", "key": "downloads/example/files.tar", "size": manifest.tar_size()}
        )
        download.s3.delete_object.assert_not_called()

    def test_short_upload_is_deleted_and_fails(self):
        manifest = self.manifest([file_entry("files/a.txt", b"x")])
        download = self.backup_download(manifest)
        download.s3.head_object.return_value = {"ContentLength": 512}

        with patch.object(BackupDownload, "upload"), self.assertRaisesRegex(AgentException, "expected"):
            download.run()

        download.s3.delete_object.assert_called_once_with(Bucket="backups", Key="downloads/example/files.tar")

    def test_failed_upload_is_deleted(self):
        manifest = self.manifest([file_entry("files/a.txt", b"x")])
        download = self.backup_download(manifest)

        failure = AgentException({"traceback": "rcat"})
        with patch.object(BackupDownload, "upload", side_effect=failure), self.assertRaises(AgentException):
            download.run()

        download.s3.delete_object.assert_called_once()

    def test_rcat_writes_to_the_destination_with_streaming_limits(self):
        download = self.backup_download(self.manifest([]))

        command = download.rcat_command(["--s3-provider", "AWS"], 10 * 1024**3)

        self.assertEqual(command[:2], ["rclone", "rcat"])
        self.assertEqual(command[-1], ":s3:backups/downloads/example/files.tar")
        self.assertEqual(command[command.index("--buffer-size") + 1], "0")
        self.assertEqual(command[command.index("--s3-upload-concurrency") + 1], "1")


if __name__ == "__main__":
    unittest.main()
