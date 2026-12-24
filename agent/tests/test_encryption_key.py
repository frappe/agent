from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from unittest.mock import Mock, patch

import peewee
from cryptography.fernet import Fernet, InvalidToken

from agent.base import Base
from agent.database import CustomPeeweeDB, Database
from agent.encryption_key import EncryptionKeyError, EncryptionKeyRotation
from agent.site import Site
from agent.tests.test_database import DatabaseTestInstance


class FakeSite(Base):
    """A site config file and a database, without a bench"""

    def __init__(self, directory: str, connect):
        super().__init__()
        self.directory = directory
        self.config_file = os.path.join(directory, "site_config.json")
        self.db_instance = connect


class TestEncryptionKeyRotation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.instance = DatabaseTestInstance()
        cls.instance.create_database("rotate_test")
        cls.instance.create_database_user("rotate_test", "rotate_user", "rotate_password")

    @classmethod
    def tearDownClass(cls):
        cls.instance.destroy()

    def setUp(self):
        self.database = self.connect()
        for table in ("__Auth", "tabDefaultValue"):
            self.sql(f"DROP TABLE IF EXISTS `{table}`")
        self.sql(
            "CREATE TABLE `__Auth` (doctype varchar(140), name varchar(255), fieldname varchar(140), "
            "password text, encrypted int(1) DEFAULT 0, PRIMARY KEY (doctype, name, fieldname)) "
            "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
        )
        self.sql(
            "CREATE TABLE `tabDefaultValue` (name varchar(140) PRIMARY KEY, defkey varchar(140), "
            "defvalue text) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
        )
        self.directory = tempfile.mkdtemp()
        self.old_key = Fernet.generate_key().decode()
        self.site = FakeSite(self.directory, self.connect)
        self.write_config(encryption_key=self.old_key)

    def tearDown(self):
        self.database.db.close()
        shutil.rmtree(self.directory)

    def connect(self) -> Database:
        return Database(
            self.instance.host, self.instance.port, "rotate_user", "rotate_password", "rotate_test"
        )

    def sql(self, query, params=None):
        self.database.db.execute_sql("SET NAMES utf8mb4")
        return self.database.db.execute_sql(query, params)

    def write_config(self, **values):
        with open(self.site.config_file, "w") as f:
            json.dump({"db_name": "rotate_test", **values}, f)

    def add_password(self, name, value, encrypted=1, key=None):
        if encrypted:
            value = Fernet(key or self.old_key).encrypt(value.encode()).decode()
        self.sql(
            "INSERT INTO `__Auth` VALUES ('Email Account', %s, 'password', %s, %s)", (name, value, encrypted)
        )

    def add_otp_secret(self, value):
        encrypted = Fernet(self.old_key).encrypt(value.encode()).decode()
        self.sql("INSERT INTO `tabDefaultValue` VALUES ('d1', 'a@example.com_otpsecret', %s)", (encrypted,))

    def stored(self, name) -> str:
        return self.sql("SELECT password FROM `__Auth` WHERE name = %s", (name,)).fetchone()[0]

    def read(self, value) -> str:
        """Decrypt with the key that is in the site config now"""
        return Fernet(self.site.config["encryption_key"]).decrypt(value.encode()).decode()

    def rotate(self) -> dict:
        return EncryptionKeyRotation(self.site).run()

    def assert_nothing_changed(self):
        self.assertEqual(self.site.config["encryption_key"], self.old_key)
        self.assertEqual(self.read(self.stored("Inbox")), "secret")

    def test_every_secret_is_readable_only_with_the_new_key(self):
        self.add_password("Inbox", "secret")
        self.add_password("Inbox 📬", "other secret")
        self.add_otp_secret("otp")

        result = self.rotate()

        self.assertNotEqual(self.site.config["encryption_key"], self.old_key)
        self.assertEqual(self.read(self.stored("Inbox")), "secret")
        self.assertEqual(self.read(self.stored("Inbox 📬")), "other secret")
        self.assertEqual(self.read(self.sql("SELECT defvalue FROM `tabDefaultValue`").fetchone()[0]), "otp")
        with self.assertRaises(InvalidToken):
            Fernet(self.old_key).decrypt(self.stored("Inbox").encode())
        self.assertEqual(result["rotated"], {"Email Account (password)": 2, "User (two-factor secret)": 1})

    def test_login_password_hashes_and_other_config_keys_stay(self):
        self.write_config(encryption_key=self.old_key, backup_encryption_key="passphrase", limits={"a": 1})
        self.add_password("Administrator", "$pbkdf2-sha256$hash", encrypted=0)

        self.rotate()

        self.assertEqual(self.stored("Administrator"), "$pbkdf2-sha256$hash")
        self.assertEqual(self.site.config["backup_encryption_key"], "passphrase")
        self.assertEqual(self.site.config["limits"], {"a": 1})

    def test_backup_encryption_key_with_the_same_value_is_replaced_too(self):
        self.write_config(encryption_key=self.old_key, backup_encryption_key=self.old_key)

        self.rotate()

        config = self.site.config
        self.assertNotIn(self.old_key, config.values())
        self.assertNotEqual(config["backup_encryption_key"], config["encryption_key"])

    def test_a_secret_the_old_key_cannot_read_is_left_alone(self):
        self.add_password("Inbox", "secret")
        self.add_password("Broken", "lost", key=Fernet.generate_key())
        broken = self.stored("Broken")

        result = self.rotate()

        self.assertEqual(self.stored("Broken"), broken)
        self.assertEqual(result["unreadable"], {"Email Account (password)": 1})

    def test_refuses_a_key_that_reads_no_secret(self):
        self.add_password("Broken", "lost", key=Fernet.generate_key())

        with self.assertRaisesRegex(EncryptionKeyError, "cannot read any stored secret"):
            self.rotate()

        self.assertEqual(self.site.config["encryption_key"], self.old_key)

    def test_failed_config_write_changes_nothing(self):
        self.add_password("Inbox", "secret")
        rotation = EncryptionKeyRotation(self.site)
        write = patch.object(self.site, "set_config", side_effect=OSError("No space left"))
        with write, self.assertRaisesRegex(OSError, "No space left"):
            rotation.run()
        self.assertTrue(rotation.config_matches_database)
        self.assert_nothing_changed()

    def fail_the_commit(self, committed: bool, keep_transaction_open=False):
        """Fail the one commit that follows the config write. Peewee also commits after plain reads."""
        commit = CustomPeeweeDB.commit
        failures = []

        def fail_once(database):
            config_written = self.site.config["encryption_key"] != self.old_key
            if failures or not config_written:
                return commit(database)
            failures.append(database)
            if committed:
                commit(database)
            if keep_transaction_open:
                # The server doesn't know yet that the agent has lost this connection
                self.addCleanup(database.connection().close)
                database._state.conn = Mock()
            raise RuntimeError("Lost connection")

        return patch.object(CustomPeeweeDB, "commit", fail_once)

    def test_failed_commit_puts_the_old_key_back(self):
        self.add_password("Inbox", "secret")
        with self.fail_the_commit(committed=False), self.assertRaisesRegex(RuntimeError, "Lost connection"):
            self.rotate()
        self.assert_nothing_changed()

    def test_new_key_stays_when_the_commit_worked_but_its_reply_was_lost(self):
        self.add_password("Inbox", "secret")
        with self.fail_the_commit(committed=True), self.assertRaisesRegex(RuntimeError, "Lost connection"):
            self.rotate()
        self.assertNotEqual(self.site.config["encryption_key"], self.old_key)
        self.assertEqual(self.read(self.stored("Inbox")), "secret")

    def test_old_key_comes_back_when_the_server_still_holds_the_lost_transaction(self):
        self.add_password("Inbox", "secret")
        rotation = EncryptionKeyRotation(self.site)
        lost_connection = self.fail_the_commit(committed=False, keep_transaction_open=True)
        with lost_connection, self.assertRaisesRegex(RuntimeError, "Lost connection"):
            rotation.run()
        self.assertTrue(rotation.config_matches_database)
        self.assert_nothing_changed()

    def fail_to_reconnect(self, *results):
        return patch.object(EncryptionKeyRotation, "_end_rotation_connection", side_effect=results)

    @patch("agent.encryption_key.RECONNECT_INTERVAL_SECONDS", 0)
    def test_waits_for_a_database_that_restarts(self):
        self.add_password("Inbox", "secret")
        refused = peewee.OperationalError(2003, "Can't connect")
        with self.fail_the_commit(committed=False), self.fail_to_reconnect(refused, refused, None):
            self.assertRaisesRegex(RuntimeError, "Lost connection", self.rotate)
        self.assert_nothing_changed()

    @patch("agent.encryption_key.RECONNECT_INTERVAL_SECONDS", 0)
    @patch("agent.encryption_key.RECONNECT_SECONDS", -1)
    def test_reports_when_the_database_does_not_come_back(self):
        self.add_password("Inbox", "secret")
        rotation = EncryptionKeyRotation(self.site)
        refused = peewee.OperationalError(2003, "Can't connect")
        with self.fail_the_commit(committed=False), self.fail_to_reconnect(refused):
            self.assertRaisesRegex(EncryptionKeyError, "Could not read which", rotation.run)
        self.assertFalse(rotation.config_matches_database)
        self.assertNotEqual(self.site.config["encryption_key"], self.old_key)

    def test_refuses_tables_that_cannot_roll_back(self):
        self.add_password("Inbox", "secret")
        # The primary key of __Auth is too long for MyISAM
        self.sql("ALTER TABLE `tabDefaultValue` ENGINE=MyISAM")
        with self.assertRaisesRegex(EncryptionKeyError, "not InnoDB: tabDefaultValue"):
            self.rotate()
        self.assert_nothing_changed()

    def test_config_lock_is_free_after_a_failure(self):
        self.add_password("Broken", "lost", key=Fernet.generate_key())
        with self.assertRaises(EncryptionKeyError):
            self.rotate()
        self.assertFalse(self.site._config_file_lock.is_locked)


class TestValidateRotation(unittest.TestCase):
    def assert_refused(self, config: dict, message: str):
        site = type("FakeSite", (), {"config": config})()
        with self.assertRaisesRegex(EncryptionKeyError, message) as error:
            EncryptionKeyRotation(site).validate()
        self.assertNotIn("not-a-key", str(error.exception))

    def test_refuses_sites_that_cannot_be_rotated(self):
        key = Fernet.generate_key().decode()
        self.assert_refused({"encryption_key": key, "db_type": "postgres"}, "Only sites on MariaDB")
        self.assert_refused({}, "has no encryption_key")
        self.assert_refused({"encryption_key": "not-a-key"}, "not a valid key")


class TestRotateEncryptionKeyJob(unittest.TestCase):
    STEPS = (
        "enable_maintenance_mode",
        "wait_for_config_cache",
        "wait_till_ready",
        "rotate_encryption_key",
        "clear_cache",
        "disable_maintenance_mode",
    )

    def run_job(
        self, config: dict, failing_step: str | None = None, config_matches_database=True
    ) -> list[str]:
        """Run the job without its decorator, and return the steps that ran"""
        calls = []

        def record(name):
            def step(*args):
                calls.append(name)
                if name == failing_step:
                    raise RuntimeError(name)

            return step

        site = type("FakeSite", (), {"config": config, **{s: staticmethod(record(s)) for s in self.STEPS}})()
        with patch("agent.site.EncryptionKeyRotation") as rotation:
            rotation.return_value.config_matches_database = config_matches_database
            try:
                Site.rotate_encryption_key_job.__wrapped__(site)
            except RuntimeError as error:
                self.assertEqual(str(error), failing_step)
        return calls

    def test_rotates_inside_maintenance_mode(self):
        self.assertEqual(self.run_job({}), list(self.STEPS))

    def test_deactivated_site_stays_in_maintenance_mode(self):
        self.assertEqual(self.run_job({"maintenance_mode": 1}), list(self.STEPS[1:-1]))

    def test_failure_brings_the_site_back(self):
        calls = self.run_job({}, failing_step="wait_till_ready")
        self.assertNotIn("rotate_encryption_key", calls)
        self.assertEqual(calls[-1], "disable_maintenance_mode")

    def test_site_stays_in_maintenance_mode_if_its_key_may_be_wrong(self):
        calls = self.run_job({}, failing_step="rotate_encryption_key", config_matches_database=False)
        self.assertEqual(calls[-1], "rotate_encryption_key")
