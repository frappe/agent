from __future__ import annotations

import os
import shutil
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

from agent.database import Database
from agent.file_pruner import FilePruner, validate_prune_files_request
from agent.tests.test_database import DatabaseTestInstance

DAY = 24 * 60 * 60


def make_site_directory() -> str:
    directory = tempfile.mkdtemp()
    for folder in ("public/files", "private/files", "private/backups"):
        os.makedirs(os.path.join(directory, folder))
    return directory


def write_file(path: str, content: str = "data", days_old: int = 0) -> str:
    with open(path, "w") as f:
        f.write(content)
    if days_old:
        moment = time.time() - days_old * DAY
        os.utime(path, (moment, moment))
    return path


class TestValidatePruneFilesRequest(unittest.TestCase):
    def test_accepts_known_file_types(self):
        validate_prune_files_request(["Public Files", "Private Files", "Backups"], 30)

    def test_rejects_unknown_file_type(self):
        with self.assertRaisesRegex(ValueError, "Logs"):
            validate_prune_files_request(["Backups", "Logs"], 30)

    def test_rejects_empty_file_types(self):
        with self.assertRaises(ValueError):
            validate_prune_files_request([], 30)

    def test_rejects_bad_days(self):
        for days in (0, -5, None, "30", 1.5, True):
            with self.subTest(days=days), self.assertRaises(ValueError):
                validate_prune_files_request(["Backups"], days)


class TestPruneBackups(unittest.TestCase):
    def setUp(self):
        self.site_directory = make_site_directory()
        self.backups = os.path.join(self.site_directory, "private", "backups")
        self.database = MagicMock()

    def tearDown(self):
        shutil.rmtree(self.site_directory)

    def prune(self, days=30):
        return FilePruner(self.site_directory, self.database).prune(["Backups"], days)

    def test_deletes_only_backups_older_than_cutoff(self):
        write_file(os.path.join(self.backups, "old-database.sql.gz"), "12345", days_old=40)
        write_file(os.path.join(self.backups, "new-database.sql.gz"), days_old=5)

        result = self.prune()

        self.assertEqual(result, {"Backups": {"records": 0, "files": 1, "size": 5}})
        self.assertEqual(os.listdir(self.backups), ["new-database.sql.gz"])
        self.database.db.execute_sql.assert_not_called()

    def test_leaves_folders_links_and_fifos_alone(self):
        target = write_file(os.path.join(self.site_directory, "site_config.json"), days_old=40)
        os.symlink(target, os.path.join(self.backups, "link.json"))
        os.mkfifo(os.path.join(self.backups, "stream.fifo"))
        os.mkdir(os.path.join(self.backups, "folder"))
        for name in ("link.json", "stream.fifo", "folder"):
            moment = time.time() - 40 * DAY
            os.utime(os.path.join(self.backups, name), (moment, moment), follow_symlinks=False)

        self.assertEqual(self.prune()["Backups"]["files"], 0)
        self.assertTrue(os.path.exists(target))
        self.assertEqual(sorted(os.listdir(self.backups)), ["folder", "link.json", "stream.fifo"])

    def test_missing_backups_folder_prunes_nothing(self):
        shutil.rmtree(self.backups)

        self.assertEqual(self.prune()["Backups"]["files"], 0)


class TestPathIn(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()

    def tearDown(self):
        shutil.rmtree(self.root)

    def test_keeps_names_in_the_folder(self):
        self.assertEqual(
            FilePruner._path_in(self.root, "sub/a.png"),
            os.path.join(os.path.realpath(self.root), "sub", "a.png"),
        )

    def test_refuses_names_that_lead_out_of_the_folder(self):
        for relative in ("../site_config.json", "a/../../b", "", "."):
            with self.subTest(relative=relative):
                self.assertIsNone(FilePruner._path_in(self.root, relative))

    def test_does_not_follow_a_link_to_its_target(self):
        outside = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, outside)
        os.symlink(os.path.join(outside, "a.png"), os.path.join(self.root, "a.png"))

        self.assertEqual(
            FilePruner._path_in(self.root, "a.png"), os.path.join(os.path.realpath(self.root), "a.png")
        )


class TestPruneUploadedFiles(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.instance = DatabaseTestInstance()
        cls.db_name = "prune_files_test"
        cls.instance.create_database(cls.db_name)
        cls.instance.create_database_user(cls.db_name, "prune_files_user", "prune_files_password")

    @classmethod
    def tearDownClass(cls):
        cls.instance.destroy()

    def setUp(self):
        self.database = Database(
            self.instance.host, self.instance.port, "prune_files_user", "prune_files_password", self.db_name
        )
        self.sql("DROP TABLE IF EXISTS `tabFile`")
        self.sql(
            "CREATE TABLE `tabFile` (`name` varchar(140) PRIMARY KEY, `creation` datetime(6),"
            " `is_folder` int(1) NOT NULL DEFAULT 0, `file_url` longtext, `thumbnail_url` varchar(140))"
        )
        self.site_directory = make_site_directory()
        self.public = os.path.join(self.site_directory, "public", "files")
        self.private = os.path.join(self.site_directory, "private", "files")

    def tearDown(self):
        self.database.db.close()
        shutil.rmtree(self.site_directory)

    def sql(self, query, params=None):
        return self.database.db.execute_sql(query, params)

    def insert(self, name, file_url, days_old, thumbnail_url=None, is_folder=0):
        self.sql(
            "INSERT INTO `tabFile` (`name`, `creation`, `is_folder`, `file_url`, `thumbnail_url`)"
            " VALUES (%s, NOW() - INTERVAL %s DAY, %s, %s, %s)",
            (name, days_old, is_folder, file_url, thumbnail_url),
        )

    def names(self):
        return sorted(row[0] for row in self.sql("SELECT `name` FROM `tabFile`").fetchall())

    def prune(self, file_types, days=30, batch_size=2):
        return FilePruner(self.site_directory, self.database, batch_size=batch_size).prune(file_types, days)

    def test_deletes_old_public_records_and_their_files(self):
        for i in range(7):
            write_file(os.path.join(self.public, f"f{i}.png"), "12")
            self.insert(f"r{i}", f"/files/f{i}.png", 100 if i % 2 else 5)

        result = self.prune(["Public Files"])

        self.assertEqual(result, {"Public Files": {"records": 3, "files": 3, "size": 6}})
        self.assertEqual(self.names(), ["r0", "r2", "r4", "r6"])
        self.assertEqual(sorted(os.listdir(self.public)), ["f0.png", "f2.png", "f4.png", "f6.png"])

    def test_keeps_a_file_that_a_newer_record_shares(self):
        write_file(os.path.join(self.public, "shared.png"))
        self.insert("old", "/files/shared.png", 100)
        self.insert("new", "/files/shared.png", 5)

        result = self.prune(["Public Files"])

        self.assertEqual(result["Public Files"], {"records": 1, "files": 0, "size": 0})
        self.assertTrue(os.path.exists(os.path.join(self.public, "shared.png")))

    def test_deletes_thumbnails_with_their_records(self):
        write_file(os.path.join(self.public, "a.png"))
        write_file(os.path.join(self.public, "a_small.png"))
        self.insert("a", "/files/a.png", 100, thumbnail_url="/files/a_small.png")

        self.assertEqual(self.prune(["Public Files"])["Public Files"]["files"], 2)
        self.assertEqual(os.listdir(self.public), [])

    def test_public_and_private_files_are_pruned_apart(self):
        write_file(os.path.join(self.public, "a.png"))
        write_file(os.path.join(self.private, "b.pdf"))
        self.insert("pub", "/files/a.png", 100)
        self.insert("priv", "/private/files/b.pdf", 100)

        self.prune(["Private Files"])

        self.assertEqual(self.names(), ["pub"])
        self.assertEqual(os.listdir(self.public), ["a.png"])
        self.assertEqual(os.listdir(self.private), [])

    def test_leaves_folders_links_and_files_without_records(self):
        self.insert("Home", None, 100, is_folder=1)
        self.insert("web", "https://example.com/a.png", 100)
        write_file(os.path.join(self.public, "orphan.png"), days_old=100)

        self.assertEqual(self.prune(["Public Files"])["Public Files"], {"records": 0, "files": 0, "size": 0})
        self.assertEqual(self.names(), ["Home", "web"])
        self.assertEqual(os.listdir(self.public), ["orphan.png"])

    def test_a_record_cannot_delete_a_file_outside_its_folder(self):
        config = write_file(os.path.join(self.site_directory, "site_config.json"))
        self.insert("evil", "/files/../../site_config.json", 100)

        self.assertEqual(self.prune(["Public Files"])["Public Files"]["files"], 0)
        self.assertTrue(os.path.exists(config))

    def test_a_missing_file_is_not_an_error(self):
        self.insert("gone", "/files/gone.png", 100)

        self.assertEqual(self.prune(["Public Files"])["Public Files"], {"records": 1, "files": 0, "size": 0})


class TestPruneFilesRoute(unittest.TestCase):
    def setUp(self):
        from agent.web import application

        self.client = application.test_client()
        # debug skips the access token check; it is a property, so patch.object cannot restore it
        debug = application.debug
        application.debug = True
        self.addCleanup(setattr, application, "debug", debug)
        server = patch("agent.web.Server").start()
        self.addCleanup(patch.stopall)
        self.site = server.return_value.benches.__getitem__.return_value.sites.__getitem__.return_value
        self.site.prune_files_job.return_value = 7

    def post(self, data):
        return self.client.post("/benches/bench-1/sites/site.test/files/prune", json=data)

    def test_starts_the_job(self):
        response = self.post({"file_types": ["Backups", "Public Files"], "older_than_days": 30})

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), {"job": 7})
        self.site.prune_files_job.assert_called_once_with(["Backups", "Public Files"], 30)

    def test_refuses_a_bad_request(self):
        response = self.post({"file_types": ["site_config.json"], "older_than_days": 30})

        self.assertEqual(response.status_code, 400)
        self.assertIn("site_config.json", response.get_json()["message"])
        self.site.prune_files_job.assert_not_called()


if __name__ == "__main__":
    unittest.main()
