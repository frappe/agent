"""Build a site's files tar from a backup manifest and stream it to S3.

A manifest is gzipped JSON lines. The first line is a header:
    {"version": 1, "site": "<site>", "folder": "public"|"private", "store": "<key prefix>"}
Every other line is a file or a directory under that folder:
    {"type": "file", "path": "files/a.pdf", "sha256": "...", "size": 10, "mtime": 1700000000, "mode": 420}
    {"type": "dir", "path": "files", "mtime": 1700000000, "mode": 493}
A file's content is the object "<store>/<sha256[:2]>/<sha256[2:4]>/<sha256>".
"""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import os
import subprocess
import tarfile
import tempfile
from typing import IO, Callable, Iterator

from agent.base import AgentException
from agent.offsite import get_rclone_s3_options, get_s3_client

MANIFEST_VERSION = 1
FOLDERS = ("public", "private")

# Format, encoding and owner are fixed, so one manifest always gives the same bytes
TAR_FORMAT = tarfile.PAX_FORMAT
TAR_ENCODING = "utf-8"
TAR_ERRORS = "surrogateescape"
TAR_OWNER = {"uid": 1000, "gid": 1000, "uname": "frappe", "gname": "frappe"}
READ_SIZE = 1024 * 1024


class BackupDownload:
    """Streams the tar for one manifest into `rclone rcat`, so it never touches the disk."""

    def __init__(self, manifest: dict, destination: dict, auth: dict):
        from botocore.config import Config

        self.manifest_bucket, self.manifest_key = manifest["bucket"], manifest["key"]
        self.bucket, self.key = destination["bucket"], destination["key"]
        self.auth = auth
        # Without timeouts a stalled GET would hold the worker until the job times out
        config = Config(connect_timeout=60, read_timeout=300, retries={"max_attempts": 5})
        self.s3 = get_s3_client(auth, config)

    def run(self) -> dict:
        with tempfile.NamedTemporaryFile(suffix=".jsonl.gz") as manifest_file:
            self.s3.download_fileobj(self.manifest_bucket, self.manifest_key, manifest_file)
            manifest_file.flush()
            manifest = Manifest(manifest_file.name)
            size = manifest.tar_size()
            try:
                self.upload(manifest, size)
                self.verify(size)
            except BaseException:
                self.delete()
                raise
        return {"bucket": self.bucket, "key": self.key, "size": size}

    def upload(self, manifest: Manifest, size: int):
        try:
            flags, env = get_rclone_s3_options(self.auth)
        except KeyError as e:
            raise AgentException({"traceback": f"Offsite auth missing/unsupported key: {e}"}) from e

        with tempfile.TemporaryFile() as stderr:
            process = subprocess.Popen(
                self.rcat_command(flags, size), stdin=subprocess.PIPE, stderr=stderr, env=env
            )
            try:
                write_tar(manifest, self.open_object, process.stdin)
                process.stdin.close()
            except BrokenPipeError as e:
                process.wait()
                raise AgentException({"traceback": f"rclone rcat stopped early: {read_tail(stderr)}"}) from e
            except BaseException:
                process.kill()
                process.wait()
                raise
            if process.wait() != 0:
                raise AgentException(
                    {"traceback": f"rclone rcat exited {process.returncode}: {read_tail(stderr)}"}
                )

    def rcat_command(self, flags: list[str], size: int) -> list[str]:
        from agent.site import Site

        total_ram = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
        return [
            "rclone",
            "rcat",
            *flags,
            # Same memory limits as streaming backups: one chunk in memory at a time
            "--buffer-size",
            "0",
            "--s3-chunk-size",
            Site.pick_stream_chunk_size(size, total_ram),
            "--s3-upload-concurrency",
            "1",
            "--s3-no-check-bucket",
            "--contimeout",
            "60s",
            "--timeout",
            "300s",
            "--retries",
            "1",
            "--low-level-retries",
            "3",
            f":s3:{self.bucket}/{self.key}",
        ]

    def open_object(self, key: str):
        return contextlib.closing(self.s3.get_object(Bucket=self.manifest_bucket, Key=key)["Body"])

    def verify(self, size: int):
        # rcat finalizes on any EOF, so a stream cut short can still look uploaded
        uploaded = self.s3.head_object(Bucket=self.bucket, Key=self.key)["ContentLength"]
        if uploaded != size:
            raise AgentException({"traceback": f"Uploaded tar is {uploaded} bytes, expected {size}"})

    def delete(self):
        with contextlib.suppress(Exception):
            self.s3.delete_object(Bucket=self.bucket, Key=self.key)


class Manifest:
    def __init__(self, path: str):
        self.path = path
        self.header = next(self._lines(), None) or {}
        self.validate_header()
        self.site, self.folder = self.header["site"], self.header["folder"]
        self.store = self.header["store"].rstrip("/")

    def validate_header(self):
        if self.header.get("version") != MANIFEST_VERSION:
            raise AgentException({"traceback": f"Unsupported manifest version: {self.header.get('version')}"})
        if self.header.get("folder") not in FOLDERS:
            raise AgentException({"traceback": f"Unsupported manifest folder: {self.header.get('folder')}"})
        if not self.header.get("site") or not self.header.get("store"):
            raise AgentException({"traceback": "Manifest header needs a site and a store"})

    def entries(self) -> Iterator[dict]:
        lines = self._lines()
        next(lines, None)
        for entry in lines:
            validate_entry(entry)
            yield entry

    def tar_info(self, entry: dict) -> tarfile.TarInfo:
        # The "./<site>/<folder>/" prefix matches `bench backup`, which restores strip
        info = tarfile.TarInfo(f"./{self.site}/{self.folder}/{entry['path']}")
        info.mtime, info.mode = int(entry["mtime"]), int(entry["mode"])
        for field, value in TAR_OWNER.items():
            setattr(info, field, value)
        if entry["type"] == "dir":
            info.type = tarfile.DIRTYPE
        else:
            info.size = int(entry["size"])
        return info

    def object_key(self, sha256: str) -> str:
        return f"{self.store}/{sha256[:2]}/{sha256[2:4]}/{sha256}"

    def tar_size(self) -> int:
        """The exact size of the tar `write_tar` makes, without reading any file."""
        total = 0
        for entry in self.entries():
            info = self.tar_info(entry)
            total += len(info.tobuf(TAR_FORMAT, TAR_ENCODING, TAR_ERRORS)) + round_up(
                info.size, tarfile.BLOCKSIZE
            )
        # Two empty blocks end the archive, then tarfile pads it to a whole record
        return round_up(total + 2 * tarfile.BLOCKSIZE, tarfile.RECORDSIZE)

    def _lines(self) -> Iterator[dict]:
        with gzip.open(self.path, "rt", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    yield json.loads(line)


def write_tar(manifest: Manifest, open_object: Callable, out: IO[bytes]):
    with tarfile.open(
        fileobj=out, mode="w|", format=TAR_FORMAT, encoding=TAR_ENCODING, errors=TAR_ERRORS
    ) as tar:
        for entry in manifest.entries():
            info = manifest.tar_info(entry)
            if not info.isfile():
                tar.addfile(info)
                continue
            with open_object(manifest.object_key(entry["sha256"])) as body:
                reader = HashingReader(body)
                tar.addfile(info, reader)
                reader.verify(entry["sha256"], entry["path"])


class HashingReader:
    """Hashes what tarfile reads, so a wrong or changed object fails the job."""

    def __init__(self, body):
        self.body = body
        self.sha256 = hashlib.sha256()

    def read(self, size: int = -1) -> bytes:
        size = size if size and size > 0 else READ_SIZE
        # tarfile treats a short read as the end of the data, so fill the buffer
        data = b""
        while len(data) < size:
            chunk = self.body.read(size - len(data))
            if not chunk:
                break
            data += chunk
        self.sha256.update(data)
        return data

    def verify(self, expected: str, path: str):
        # tarfile reads exactly `size` bytes, so leftover data means a wrong size
        if self.body.read(1) or self.sha256.hexdigest() != expected:
            raise AgentException({"traceback": f"Stored object for {path} does not match the manifest"})


def validate_entry(entry: dict):
    path = entry.get("path") or ""
    inside_files = path == "files" or path.startswith("files/")
    if os.path.isabs(path) or ".." in path.split("/") or not inside_files:
        raise AgentException({"traceback": f"Unsafe path in manifest: {path!r}"})
    if entry.get("type") not in ("file", "dir"):
        raise AgentException({"traceback": f"Unknown manifest entry type for {path!r}"})
    if entry["type"] == "file" and len(entry.get("sha256") or "") != 64:
        raise AgentException({"traceback": f"Manifest entry {path!r} has no sha256"})


def round_up(value: int, multiple: int) -> int:
    return -(-value // multiple) * multiple


def read_tail(file: IO[bytes], limit: int = 4000) -> str:
    file.seek(0)
    return file.read().decode(errors="replace")[-limit:]
