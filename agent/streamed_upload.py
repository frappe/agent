"""Checks that the objects of a streamed backup reached S3.

rclone rcat can exit 0 and still leave no object behind, so a streamed backup
looks up every object after the upload and fails when one is missing or empty.
"""

from __future__ import annotations

import json
import subprocess

from agent.base import AgentException

# Lines of rclone's stderr kept per object in the step output
LOG_TAIL_LINES = 20


class StreamedUploads:
    def __init__(self, s3_flags: list[str], s3_env: dict, bucket: str, prefix: str):
        self.s3_flags = s3_flags
        self.s3_env = s3_env
        self.bucket = bucket
        self.prefix = prefix

    def verify(self, s3_names: dict, rclone_results: dict) -> tuple[dict, str]:
        """Sizes in S3 per streamed file, and the upload log. Raises if an object is missing or empty."""
        sizes = {}
        problems = {}
        for file, s3_name in s3_names.items():
            sizes[file], problem = self.stat(s3_name)
            if problem:
                problems[s3_name] = problem

        log = self.log(s3_names, rclone_results, sizes)
        if problems:
            raise AgentException(
                {
                    "traceback": f"Streamed backup files did not reach S3 intact: {problems}",
                    "output": log,
                }
            )
        return sizes, log

    def stat(self, s3_name: str) -> tuple[int | None, str | None]:
        """The object's size in S3, and what is wrong with it (None when it is fine)."""
        try:
            listing = self.lsjson(s3_name)
        except (OSError, subprocess.TimeoutExpired) as e:
            return None, f"size lookup failed: {e}"
        if listing.returncode != 0:
            return None, f"size lookup failed: {listing.stderr.decode().strip()}"

        try:
            entries = json.loads(listing.stdout.decode() or "[]")
            size = entries[0]["Size"] if entries else None
        except (ValueError, KeyError, IndexError, TypeError) as e:
            return None, f"size lookup gave unreadable output: {e}"

        if size is None:
            return None, "missing in S3 after upload"
        if size == 0:
            # No streamed file is ever empty: a tar is at least 10 KiB and the dump is gzipped
            return 0, "empty in S3 after upload"
        return size, None

    def log(self, s3_names: dict, rclone_results: dict, sizes: dict) -> str:
        lines = []
        for file, s3_name in s3_names.items():
            exit_code, stderr = rclone_results.get(file, (None, ""))
            lines.append(f"{s3_name}: rclone exit {exit_code}, {sizes.get(file)} bytes in S3")
            tail = (stderr or "").strip().splitlines()[-LOG_TAIL_LINES:]
            lines.extend(f"    {line}" for line in tail)
        return "\n".join(lines)

    def lsjson(self, s3_name: str) -> subprocess.CompletedProcess:
        # S3 lists a missing key as an empty array with exit 0, not as an error
        return subprocess.run(
            [
                "rclone",
                "lsjson",
                *self.s3_flags,
                "--contimeout",
                "60s",
                "--timeout",
                "60s",
                "--retries",
                "3",
                "--low-level-retries",
                "3",
                f":s3:{self.bucket}/{self.prefix}/{s3_name}",
            ],
            capture_output=True,
            env=self.s3_env,
            timeout=300,
        )
