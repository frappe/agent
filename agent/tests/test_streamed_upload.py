from __future__ import annotations

import json
import subprocess
import unittest
from unittest.mock import patch

from agent.base import AgentException
from agent.site import Site
from agent.streamed_upload import LOG_TAIL_LINES, StreamedUploads

CONFIG = "20261207_190046-site_test-%stream%-site_config_backup.json"
DATABASE = "20261207_190046-site_test-%stream%-database.sql.gz"
S3_NAMES = {
    CONFIG: "20261207_190046-site_test-stream-site_config_backup.json",
    DATABASE: "20261207_190046-site_test-stream-database.sql.gz",
}
FILE_TYPES = {CONFIG: "site_config", DATABASE: "database"}


def listing(sizes: dict, failing: tuple = ()):
    """A fake subprocess.run for `rclone lsjson`: sizes by S3 name, None for a missing key."""

    def run(args, **kwargs):
        s3_name = args[-1].rsplit("/", 1)[-1]
        if s3_name in failing:
            return subprocess.CompletedProcess(args, 3, b"", b"Failed to lsjson: AccessDenied")
        size = sizes.get(s3_name)
        entries = [] if size is None else [{"Name": s3_name, "Size": size}]
        return subprocess.CompletedProcess(args, 0, json.dumps(entries).encode(), b"")

    return run


class TestStreamedUploads(unittest.TestCase):
    def setUp(self):
        self.uploads = StreamedUploads(["--s3-provider", "AWS"], {}, "bucket", "site.test/2026-12-07")
        self.rclone_results = {
            CONFIG: (0, "INFO  : config: Copied (new)\nTransferred: 377 B / 377 B, 100%"),
            DATABASE: (0, "INFO  : database: Copied (new)"),
        }

    def verify(self, run):
        with patch("agent.streamed_upload.subprocess.run", side_effect=run):
            return self.uploads.verify(S3_NAMES, self.rclone_results)

    def test_verify_returns_sizes_and_rclone_log_when_every_object_is_in_s3(self):
        sizes, log = self.verify(listing({S3_NAMES[CONFIG]: 377, S3_NAMES[DATABASE]: 8_625_852_539}))

        self.assertEqual(sizes, {CONFIG: 377, DATABASE: 8_625_852_539})
        self.assertIn(f"{S3_NAMES[CONFIG]}: rclone exit 0, 377 bytes in S3", log)
        self.assertIn("    Transferred: 377 B / 377 B, 100%", log)
        self.assertIn("    INFO  : database: Copied (new)", log)

    def test_verify_fails_when_rcat_exited_0_but_the_object_is_missing(self):
        with self.assertRaises(AgentException) as raised:
            self.verify(listing({S3_NAMES[DATABASE]: 8_625_852_539}))

        data = raised.exception.data
        self.assertIn(S3_NAMES[CONFIG], data["traceback"])
        self.assertIn("missing in S3 after upload", data["traceback"])
        self.assertNotIn(S3_NAMES[DATABASE], data["traceback"])
        self.assertIn(f"{S3_NAMES[CONFIG]}: rclone exit 0, None bytes in S3", data["output"])
        self.assertIn("INFO  : config: Copied (new)", data["output"])

    def test_verify_fails_when_an_object_is_empty(self):
        with self.assertRaises(AgentException) as raised:
            self.verify(listing({S3_NAMES[CONFIG]: 0, S3_NAMES[DATABASE]: 8_625_852_539}))

        self.assertIn("empty in S3 after upload", raised.exception.data["traceback"])

    def test_verify_fails_when_the_size_lookup_fails(self):
        sizes = {S3_NAMES[CONFIG]: 377, S3_NAMES[DATABASE]: 8_625_852_539}
        with self.assertRaises(AgentException) as raised:
            self.verify(listing(sizes, failing=(S3_NAMES[DATABASE],)))

        traceback = raised.exception.data["traceback"]
        self.assertIn("size lookup failed: Failed to lsjson: AccessDenied", traceback)

    def test_verify_fails_when_the_size_lookup_times_out(self):
        def run(args, **kwargs):
            raise subprocess.TimeoutExpired(args, 300)

        with self.assertRaises(AgentException) as raised:
            self.verify(run)

        self.assertIn("size lookup failed", raised.exception.data["traceback"])

    def test_log_keeps_only_the_tail_of_rclone_stderr(self):
        stderr = "\n".join(f"line {n}" for n in range(LOG_TAIL_LINES + 5))
        log = self.uploads.log({CONFIG: S3_NAMES[CONFIG]}, {CONFIG: (0, stderr)}, {CONFIG: 377})

        self.assertNotIn("    line 4\n", log)
        self.assertIn("    line 5", log)
        self.assertEqual(len(log.splitlines()), LOG_TAIL_LINES + 1)


class TestFinalizeStreamedOffsiteBackup(unittest.TestCase):
    def finalize(self, sizes: dict):
        site = Site.__new__(Site)
        site.name = "site.test"
        run = listing(sizes)
        with patch("agent.streamed_upload.subprocess.run", side_effect=run):
            return Site.finalize_streamed_offsite_backup.__wrapped__(
                site,
                threads=[],
                rclone_results={CONFIG: (0, "INFO  : config: Copied (new)"), DATABASE: (0, "")},
                files_to_stream=[CONFIG, DATABASE],
                s3_names=S3_NAMES,
                file_types=FILE_TYPES,
                s3_flags=[],
                s3_env={},
                bucket="bucket",
                prefix="site.test/2026-12-07",
            )

    def test_finalize_reports_sizes_from_s3_and_puts_the_rclone_log_in_the_step_output(self):
        result = self.finalize({S3_NAMES[CONFIG]: 377, S3_NAMES[DATABASE]: 8_625_852_539})

        self.assertEqual(result["backups"]["site_config"]["size"], 377)
        self.assertEqual(result["backups"]["database"]["size"], 8_625_852_539)
        self.assertEqual(
            result["offsite"][S3_NAMES[CONFIG]],
            f"site.test/2026-12-07/{S3_NAMES[CONFIG]}",
        )
        self.assertIn("INFO  : config: Copied (new)", result["output"])

    def test_finalize_fails_instead_of_reporting_a_missing_object_as_size_0(self):
        with self.assertRaises(AgentException):
            self.finalize({S3_NAMES[DATABASE]: 8_625_852_539})


if __name__ == "__main__":
    unittest.main()
