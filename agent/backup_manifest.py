"""Backup manifests, the store's object versions, and the tar a manifest stands for.

A manifest is gzipped JSON lines, named "<backup>-files.manifest.jsonl.gz" or
"<backup>-private-files.manifest.jsonl.gz". The first line is a header:
    {"version": 1, "site": "<site>", "folder": "public"|"private", "store": "<key prefix>"}
Every other line is a file or a directory under that folder:
    {"type": "file", "path": "files/a.pdf", "sha256": "...", "size": 10, "version": 1,
     "mtime": 1700000000, "mode": 420}
    {"type": "dir", "path": "files", "mtime": 1700000000, "mode": 493}

Object versions. Store objects are named by content, never by path, and are written once:
    <store>/<sha256[:2]>/<sha256[2:4]>/<sha256>.v<version>
- A file whose content changes gets a new sha256, so a new object. Older manifests keep
  pointing at the object they listed; nothing is overwritten.
- Writers reuse an object only when its sha256 and size both match. Same sha256 with a
  different size is a hash conflict: the writer lists "<sha256>.v*" and uploads the next
  free version. S3 object versioning is not used.
- Readers fetch exactly the version a manifest lists, then check its sha256 and size.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import tarfile
from typing import IO, Callable, Iterator

from agent.base import AgentException

MANIFEST_VERSION = 1
MANIFEST_SUFFIX = ".manifest.jsonl.gz"
FOLDERS = ("public", "private")

# Format, encoding and owner are fixed, so one manifest always gives the same bytes
TAR_FORMAT = tarfile.PAX_FORMAT
TAR_ENCODING = "utf-8"
TAR_ERRORS = "surrogateescape"
TAR_OWNER = {"uid": 1000, "gid": 1000, "uname": "frappe", "gname": "frappe"}
READ_SIZE = 1024 * 1024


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

    def object_key(self, entry: dict) -> str:
        sha256 = entry["sha256"]
        return f"{self.store}/{sha256[:2]}/{sha256[2:4]}/{sha256}.v{entry['version']}"

    def tar_info(self, entry: dict) -> tarfile.TarInfo:
        # `bench backup` runs `tar -cf X ./<site>/<folder>/files` from sites/, and every
        # restore strips the first two parts ("." and the site), so match it exactly
        info = tarfile.TarInfo(f"./{self.site}/{self.folder}/{entry['path']}")
        info.mtime, info.mode = int(entry["mtime"]), int(entry["mode"])
        for field, value in TAR_OWNER.items():
            setattr(info, field, value)
        if entry["type"] == "dir":
            info.type = tarfile.DIRTYPE
        else:
            info.size = int(entry["size"])
        return info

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
            with open_object(manifest.object_key(entry)) as body:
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
    if entry["type"] == "file":
        validate_file_entry(entry, path)


def validate_file_entry(entry: dict, path: str):
    if len(entry.get("sha256") or "") != 64:
        raise AgentException({"traceback": f"Manifest entry {path!r} has no sha256"})
    version = entry.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise AgentException({"traceback": f"Manifest entry {path!r} has no object version"})


def round_up(value: int, multiple: int) -> int:
    return -(-value // multiple) * multiple
