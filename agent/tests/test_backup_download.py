from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import subprocess
import tarfile
import tempfile
import unittest
from typing import ClassVar
from unittest.mock import Mock, patch

from agent.backup_download import BackupDownload, prepare_archives
from agent.backup_manifest import Manifest, write_tar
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
        "version": 1,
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

    def store(self, manifest: Manifest, data: bytes, stored: bytes | None = None, version: int = 1):
        key = manifest.object_key({"sha256": sha(data), "version": version})
        self.objects[key] = data if stored is None else stored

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


class TestObjectVersions(ManifestTestCase):
    def test_object_key_names_the_exact_version(self):
        manifest = self.manifest([])
        digest = sha(b"x")

        key = manifest.object_key({"sha256": digest, "version": 3})

        self.assertEqual(key, f"{STORE}/{digest[:2]}/{digest[2:4]}/{digest}.v3")

    def test_tar_uses_the_version_the_manifest_lists(self):
        # v1 holds other content under the same sha256 (a hash conflict), v2 the real file
        manifest = self.manifest([{**file_entry("files/a.txt", b"real"), "version": 2}])
        self.store(manifest, b"real", stored=b"conflicting", version=1)
        self.store(manifest, b"real", version=2)

        with tarfile.open(fileobj=io.BytesIO(self.build(manifest))) as tar:
            # Restored under the user's own file name, never the store's "<sha256>.v2"
            self.assertEqual(tar.getnames(), [f"./{SITE}/public/files/a.txt"])
            self.assertEqual(tar.extractfile(f"./{SITE}/public/files/a.txt").read(), b"real")

    def test_files_sharing_one_object_keep_their_own_names(self):
        manifest = self.manifest(
            [file_entry("files/a.pdf", b"same"), file_entry("files/copy of a.pdf", b"same")]
        )
        self.store(manifest, b"same")

        with tarfile.open(fileobj=io.BytesIO(self.build(manifest))) as tar:
            names = [f"./{SITE}/public/files/a.pdf", f"./{SITE}/public/files/copy of a.pdf"]
            self.assertEqual(tar.getnames(), names)
            self.assertEqual([tar.extractfile(name).read() for name in names], [b"same", b"same"])

    def test_wrong_version_fails_instead_of_restoring_other_content(self):
        manifest = self.manifest([file_entry("files/a.txt", b"real")])
        self.store(manifest, b"real", stored=b"conflicting", version=1)

        with self.assertRaisesRegex(AgentException, "does not match the manifest"):
            self.build(manifest)


class TestBenchBackupCompatibility(ManifestTestCase):
    """The tar must look like `bench backup`'s, which Frappe's restore expects."""

    FILES: ClassVar[dict] = {
        "files/a.txt": b"alpha",
        "files/sub/b.pdf": b"beta" * 300,
        "files/sub/deep/c": b"",
    }

    def write_site_files(self, sites: str):
        for path, data in self.FILES.items():
            full_path = os.path.join(sites, SITE, "public", path)
            os.makedirs(os.path.dirname(full_path), exist_ok=True)
            with open(full_path, "wb") as f:
                f.write(data)

    def manifest_for_files(self) -> Manifest:
        dirs = [dir_entry(d) for d in ("files", "files/sub", "files/sub/deep")]
        manifest = self.manifest(dirs + [file_entry(p, d) for p, d in self.FILES.items()])
        for data in self.FILES.values():
            self.store(manifest, data)
        return manifest

    def test_member_names_match_bench_backup(self):
        sites = os.path.join(self.directory, "sites")
        self.write_site_files(sites)
        reference = os.path.join(self.directory, "reference.tar")
        # What frappe.utils.backups.backup_files runs, from the sites directory
        subprocess.run(["tar", "-cf", reference, f"./{SITE}/public/files"], cwd=sites, check=True)

        with tarfile.open(reference) as tar:
            expected = sorted(tar.getnames())
        with tarfile.open(fileobj=io.BytesIO(self.build(self.manifest_for_files()))) as tar:
            actual = sorted(tar.getnames())

        self.assertEqual(actual, expected)

    def test_frappe_restore_extracts_into_the_site(self):
        tar_path = os.path.join(self.directory, "files.tar")
        with open(tar_path, "wb") as f:
            f.write(self.build(self.manifest_for_files()))
        site_directory = os.path.join(self.directory, SITE)
        os.makedirs(site_directory)

        # What frappe.installer.extract_files runs, from the site directory
        subprocess.run(["tar", "xf", tar_path, "--strip", "2"], cwd=site_directory, check=True)

        for path, data in self.FILES.items():
            with open(os.path.join(site_directory, "public", path), "rb") as f:
                self.assertEqual(f.read(), data)


class TestManifestValidation(ManifestTestCase):
    def test_file_without_an_object_version_is_refused(self):
        entry = file_entry("files/a.txt", b"x")
        for version in (None, 0, "1", True):
            with self.subTest(version=version):
                manifest = self.manifest([{**entry, "version": version}])
                with self.assertRaisesRegex(AgentException, "no object version"):
                    list(manifest.entries())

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


class TestPrepareArchives(unittest.TestCase):
    def test_failed_archive_deletes_the_ones_already_uploaded(self):
        archives = [
            {"name": name, "manifest": {"bucket": "b", "key": f"{name}.manifest"}, "destination": {}}
            for name in ("public", "private")
        ]
        public, private = Mock(), Mock()
        private.run.side_effect = AgentException({"traceback": "rcat"})

        builds = patch("agent.backup_download.BackupDownload", side_effect=[public, private])
        with builds, self.assertRaises(AgentException):
            prepare_archives(archives, {})

        public.delete.assert_called_once()
        private.delete.assert_not_called()

    def test_returns_each_archive_by_name(self):
        archives = [{"name": "public", "manifest": {}, "destination": {}}]
        public = Mock()
        public.run.return_value = {"key": "k", "size": 10}

        with patch("agent.backup_download.BackupDownload", return_value=public):
            self.assertEqual(prepare_archives(archives, {}), {"public": {"key": "k", "size": 10}})
