"""Build the files tars of a manifest backup and stream them to S3, never to disk.

The manifest format and the store's object versions are in agent/backup_manifest.py.
"""

from __future__ import annotations

import contextlib
import os
import subprocess
import tempfile
from typing import IO

from agent.backup_manifest import Manifest, write_tar
from agent.base import AgentException
from agent.offsite import get_oci_endpoint, get_rclone_provider


def prepare_archives(archives: list[dict], auth: dict) -> dict:
    """Build every archive, or none: a failure deletes the ones already uploaded."""
    downloads = [
        (archive["name"], BackupDownload(archive["manifest"], archive["destination"], auth))
        for archive in archives
    ]
    results = {}
    try:
        for name, download in downloads:
            results[name] = download.run()
    except BaseException:
        for name, download in downloads:
            if name in results:
                download.delete()
        raise
    return results


class BackupDownload:
    """Streams the tar for one manifest into `rclone rcat`, so it never touches the disk."""

    def __init__(self, manifest: dict, destination: dict, auth: dict):
        self.manifest_bucket, self.manifest_key = manifest["bucket"], manifest["key"]
        self.bucket, self.key = destination["bucket"], destination["key"]
        self.auth = auth
        self.s3 = get_s3_client(auth)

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


def get_s3_client(auth: dict):
    """offsite.get_s3_client's client, with timeouts: a stalled GET would hold the worker for hours."""
    import boto3
    from botocore.config import Config

    config = Config(connect_timeout=60, read_timeout=300, retries={"max_attempts": 5})
    options = {"aws_access_key_id": auth["ACCESS_KEY"], "aws_secret_access_key": auth["SECRET_KEY"]}
    if auth.get("REGION"):
        options["region_name"] = auth["REGION"]
    if auth.get("PROVIDER") == "OCI":
        options["endpoint_url"] = get_oci_endpoint(auth)
        config = config.merge(Config(s3={"addressing_style": "path"}))
    return boto3.client("s3", config=config, **options)


def get_rclone_s3_options(auth: dict) -> tuple[list[str], dict]:
    """rclone's S3 flags and environment, the same as streaming backups use in site.py.
    Raises KeyError for missing or unknown auth keys."""
    rclone_provider, endpoint = get_rclone_provider(auth)
    flags = [
        "--s3-provider",
        rclone_provider,
        "--s3-region",
        auth["REGION"],
        "--s3-endpoint",
        endpoint,
        "--s3-env-auth=true",
    ]
    # Credentials go via env so they stay out of the process table. GOMEMLIMIT and
    # GOGC cap rclone's Go heap, so it stays a small earlyoom target.
    env = {
        **os.environ,
        "GOMEMLIMIT": "400MiB",
        "GOGC": "20",
        "AWS_ACCESS_KEY_ID": auth["ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": auth["SECRET_KEY"],
    }
    return flags, env


def read_tail(file: IO[bytes], limit: int = 4000) -> str:
    file.seek(0)
    return file.read().decode(errors="replace")[-limit:]
