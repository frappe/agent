from __future__ import annotations

import gzip
import json
import os
import shutil
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from agent.site import Site
from agent.tests.test_database import DatabaseTestInstance

DB_NAME = "restore_db"
DB_PASSWORD = "restore_password"

# What mariadb-dump writes for a Frappe JSON field holding '', which json_valid rejects
INVALID_JSON_DUMP = """
DROP TABLE IF EXISTS `tabEncounter`;
CREATE TABLE `tabEncounter` (
  `name` varchar(140) NOT NULL,
  `custom_post` longtext DEFAULT NULL CHECK (json_valid(`custom_post`)),
  PRIMARY KEY (`name`)
);
INSERT INTO `tabEncounter` VALUES ('ENC-1','');
"""


class TestRestoreSiteTables(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.db = DatabaseTestInstance()
        cls.db.create_database(DB_NAME)
        cls.db.create_database_user(DB_NAME, DB_NAME, DB_PASSWORD)

    @classmethod
    def tearDownClass(cls):
        cls.db.destroy()

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.site = self._create_site()
        os.makedirs(self.site.backup_directory)
        with gzip.open(os.path.join(self.site.backup_directory, "tabEncounter.sql.gz"), "wt") as f:
            f.write(INVALID_JSON_DUMP)

    def tearDown(self):
        shutil.rmtree(self.test_dir)

    def _create_site(self) -> Site:
        site_directory = os.path.join(self.test_dir, "sites", "site.test")
        os.makedirs(site_directory)
        config = {
            "db_name": DB_NAME,
            "db_password": DB_PASSWORD,
            "db_host": "127.0.0.1",
            "db_port": self.db.port,
        }
        with open(os.path.join(site_directory, "site_config.json"), "w") as f:
            json.dump(config, f)
        bench = SimpleNamespace(
            sites_directory=os.path.dirname(site_directory),
            host="127.0.0.1",
            db_port=self.db.port,
            server=SimpleNamespace(job_record=None),
        )
        return Site("site.test", bench)

    def _restored_rows(self) -> str:
        query = f"SELECT name, QUOTE(custom_post) FROM {DB_NAME}.tabEncounter"
        root_password = self.db.db_root_password
        output = self.db.execute_cmd(f'mysql -h 127.0.0.1 -uroot -p{root_password} -sN -e "{query}"')
        return output.strip()

    def test_restore_site_tables_restores_rows_that_fail_json_check_constraint(self):
        Site.restore_site_tables.__wrapped__(self.site)
        self.assertEqual(self._restored_rows(), "ENC-1\t''")

    def test_restore_touched_tables_restores_rows_that_fail_json_check_constraint(self):
        with patch.object(Site, "tables_to_restore", ["tabEncounter"]), patch.object(
            Site, "drop_new_tables", return_value={}
        ):
            self.site._restore_touched_tables()
        self.assertEqual(self._restored_rows(), "ENC-1\t''")


class TestReadsBlockedDuringRestore(unittest.TestCase):
    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.test_dir)
        site_directory = os.path.join(self.test_dir, "site.test")
        os.makedirs(os.path.join(site_directory, ".migrate"))
        for file, content in {
            "site_config.json": {"db_name": "db", "db_password": "password", "maintenance_mode": 1},
            "touched_tables.json": ["tabUser"],
            ".migrate/tabUser.sql.gz": "",
        }.items():
            with open(os.path.join(site_directory, file), "w") as f:
                json.dump(content, f)
        bench = SimpleNamespace(
            sites_directory=self.test_dir,
            host="127.0.0.1",
            db_port=3306,
            server=SimpleNamespace(job_record=None),
        )
        self.site = Site("site.test", bench)

        self.setting_during_restore = []
        for method in ("_load_table_dump", "drop_new_tables"):
            patcher = patch.object(Site, method, side_effect=self._record_setting)
            patcher.start()
            self.addCleanup(patcher.stop)

    def _record_setting(self, *args):
        self.setting_during_restore.append(self.site.config.get("allow_reads_during_maintenance"))
        return {}

    def _set_reads(self, value):
        self.site.set_config({**self.site.config, "allow_reads_during_maintenance": value})

    def test_recovery_blocks_reads_and_then_goes_back_to_the_default(self):
        self.site._restore_touched_tables()
        self.assertEqual(self.setting_during_restore, [0, 0])
        self.assertNotIn("allow_reads_during_maintenance", self.site.config)
        self.assertEqual(self.site.config["maintenance_mode"], 1)

    def test_restore_tables_blocks_reads_and_then_puts_the_setting_of_the_site_back(self):
        self._set_reads(1)
        Site.restore_site_tables.__wrapped__(self.site)
        self.assertEqual(self.setting_during_restore, [0])
        self.assertEqual(self.site.config["allow_reads_during_maintenance"], 1)

    def test_failed_restore_puts_the_setting_back(self):
        with patch.object(Site, "_load_table_dump", side_effect=ValueError), self.assertRaises(ValueError):
            self.site._restore_touched_tables()
        self.assertNotIn("allow_reads_during_maintenance", self.site.config)

    def test_restore_after_a_killed_job_puts_the_original_setting_back(self):
        # What a job killed in the middle of the restore leaves behind
        self._set_reads(0)
        with open(self.site.previous_reads_file, "w") as f:
            json.dump({"allow_reads_during_maintenance": 1}, f)

        Site.restore_site_tables.__wrapped__(self.site)
        self.assertEqual(self.site.config["allow_reads_during_maintenance"], 1)
