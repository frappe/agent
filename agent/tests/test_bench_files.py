from __future__ import annotations

import os
import shutil
import tempfile
import unittest

from agent.base import Base
from agent.bench_files import (
    BenchFileLock,
    backup_file,
    list_files,
    make_directories,
    open_file,
    remove_file,
    replace_file,
)


class TestBenchFiles(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir)
        self.root = os.path.join(self.dir, "sites")
        self.other = os.path.join(self.dir, "other")
        for folder in (self.root, self.other):
            os.mkdir(folder)
        self.other_file = os.path.join(self.other, "file")
        self.write(self.other_file, "other")

    def write(self, path: str, content: str):
        with open(path, "w") as file:
            file.write(content)

    def read(self, path: str) -> str:
        with open(path) as file:
            return file.read()

    def path(self, *parts: str) -> str:
        return os.path.join(self.root, *parts)

    def assert_other_folder_is_unchanged(self):
        self.assertEqual(os.listdir(self.other), ["file"])
        self.assertEqual(self.read(self.other_file), "other")

    def test_reads_and_writes_files_below_the_root(self):
        make_directories(self.path("a", "b"), self.root)
        make_directories(self.path("a", "b"), self.root)
        with open_file(self.path("a", "b", "file"), "w", self.root) as file:
            file.write("é")
        with open_file(self.path("a", "b", "file"), root=self.root) as file:
            self.assertEqual(file.read(), "é")
        remove_file(self.path("a", "b", "file"), self.root)
        self.assertEqual(os.listdir(self.path("a", "b")), [])

    def test_does_not_open_a_link(self):
        os.symlink(self.other_file, self.path("file"))
        os.symlink(self.other, self.path("folder"))
        os.symlink(os.path.join(self.other, "new"), self.path("new"))
        for path in (self.path("file"), self.path("folder", "file"), self.path("new")):
            for mode in ("r", "w", "a", "x"):
                with self.subTest(path=path, mode=mode), self.assertRaises(OSError):
                    open_file(path, mode, self.root)
        with self.assertRaises(OSError):
            make_directories(self.path("folder", "new"), self.root)
        with self.assertRaises(OSError):
            remove_file(self.path("folder", "file"), self.root)
        self.assert_other_folder_is_unchanged()

    def test_does_not_leave_the_root(self):
        with self.assertRaises(ValueError):
            open_file(self.other_file, root=self.root)

    def test_missing_file_error_has_the_full_path(self):
        with self.assertRaises(FileNotFoundError) as error:
            open_file(self.path("missing"))
        self.assertEqual(error.exception.filename, self.path("missing"))

    def test_replaces_a_link_and_not_its_target(self):
        self.write(self.path("file"), "old")
        for name in ("file.bak", "config"):
            os.symlink(self.other_file, self.path(name))
        backup_file(self.path("file"))
        replace_file(self.path("config"), "new")
        self.assertEqual(self.read(self.path("file.bak")), "old")
        self.assertEqual(self.read(self.path("config")), "new")
        self.assertFalse(os.path.islink(self.path("file.bak")) or os.path.islink(self.path("config")))
        self.assert_other_folder_is_unchanged()

    def test_replace_keeps_or_sets_the_file_mode(self):
        self.write(self.path("file"), "old")
        os.chmod(self.path("file"), 0o640)
        replace_file(self.path("file"), "new")
        self.assertEqual(os.stat(self.path("file")).st_mode & 0o777, 0o640)
        replace_file(self.path("file"), "new", mode=0o600)
        self.assertEqual(os.stat(self.path("file")).st_mode & 0o777, 0o600)

    def test_lists_only_regular_files(self):
        self.write(self.path("web.log"), "log")
        os.symlink(self.other_file, self.path("link.log"))
        os.mkdir(self.path("folder"))
        self.assertEqual([name for name, _ in list_files(self.root)], ["web.log"])

    def test_lock_does_not_follow_a_link(self):
        os.symlink(self.other_file, self.path("link.lock"))
        with self.assertRaises(OSError):
            BenchFileLock(self.path("link.lock")).acquire()
        self.assert_other_folder_is_unchanged()

        first, second = BenchFileLock(self.path("lock")), BenchFileLock(self.path("lock"), timeout=0)
        with first:
            self.assertTrue(first.is_locked)
            self.assertRaises(TimeoutError, second.acquire)
        with second:
            self.assertTrue(second.is_locked)

    def test_log_that_is_a_link_is_not_sent(self):
        base = Base()
        base.logs_directory = self.root
        os.symlink(self.other_file, self.path("web.log"))
        self.assertEqual(base.logs, [])
        self.assertEqual(base.retrieve_log("web.log"), "")

    def test_config_keeps_its_previous_version(self):
        base = Base()
        base.config_file = self.path("config.json")
        self.write(base.config_file, '{"a": 1}')
        os.symlink(self.other_file, base.config_file + ".bak")
        config = base.get_config(for_update=True)
        base.set_config({**config, "b": 2})
        self.assertEqual(base.config, {"a": 1, "b": 2})
        self.assertEqual(self.read(base.config_file + ".bak"), '{"a": 1}')
        self.assertEqual(os.stat(base.config_file).st_mode & 0o777, 0o600)
        self.assertFalse(base._config_file_lock.is_locked)
        self.assert_other_folder_is_unchanged()
