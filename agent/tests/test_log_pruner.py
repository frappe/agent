from __future__ import annotations

import unittest

from agent.database import Database
from agent.log_pruner import LogPruner, validate_prune_request
from agent.tests.test_database import DatabaseTestInstance


class TestValidatePruneRequest(unittest.TestCase):
    def test_accepts_known_doctypes(self):
        validate_prune_request(["Version", "Error Log"], 30)

    def test_rejects_unknown_doctype(self):
        with self.assertRaisesRegex(ValueError, "Sales Invoice"):
            validate_prune_request(["Version", "Sales Invoice"], 30)

    def test_rejects_empty_doctypes(self):
        with self.assertRaises(ValueError):
            validate_prune_request([], 30)

    def test_rejects_bad_days(self):
        for days in (0, -5, None, "30", 1.5, True):
            with self.subTest(days=days), self.assertRaises(ValueError):
                validate_prune_request(["Version"], days)


class TestLogPruner(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.instance = DatabaseTestInstance()
        cls.db_name = "prune_test"
        cls.instance.create_database(cls.db_name)
        cls.instance.create_database_user(cls.db_name, "prune_user", "prune_password")

    @classmethod
    def tearDownClass(cls):
        cls.instance.destroy()

    def setUp(self):
        self.database = Database(
            self.instance.host, self.instance.port, "prune_user", "prune_password", self.db_name
        )
        for table in ("tabVersion", "tabError Log", "tabEmail Queue", "tabEmail Queue Recipient"):
            self.sql(f"DROP TABLE IF EXISTS `{table}`")
        # Version has hash names, Error Log has autoincrement names, as in recent Frappe
        self.create_table("tabVersion")
        self.create_table("tabError Log", name_type="bigint")

    def tearDown(self):
        self.database.db.close()

    def create_table(self, table, name_type="varchar(140)"):
        self.sql(f"CREATE TABLE `{table}` (`name` {name_type} PRIMARY KEY, `creation` datetime(6))")

    def sql(self, query, params=None):
        return self.database.db.execute_sql(query, params)

    def insert(self, table, name, days_old):
        self.sql(
            f"INSERT INTO `{table}` (`name`, `creation`) VALUES (%s, NOW() - INTERVAL %s DAY)",
            (name, days_old),
        )

    def names(self, table):
        return sorted(row[0] for row in self.sql(f"SELECT `name` FROM `{table}`").fetchall())

    def test_prunes_only_rows_older_than_cutoff(self):
        for i in range(25):
            self.insert("tabVersion", f"v{i:02d}", 100 if i % 2 else 5)
            self.insert("tabError Log", i, 100 if i % 3 else 5)

        deleted = LogPruner(self.database, batch_size=4).prune(["Version", "Error Log"], 30)

        self.assertEqual(deleted, {"tabVersion": 12, "tabError Log": 16})
        self.assertEqual(self.names("tabVersion"), [f"v{i:02d}" for i in range(25) if i % 2 == 0])
        self.assertEqual(self.names("tabError Log"), [i for i in range(25) if i % 3 == 0])

    def test_leaves_unselected_doctypes_alone(self):
        self.insert("tabVersion", "old", 100)
        self.insert("tabError Log", 1, 100)

        LogPruner(self.database).prune(["Version"], 30)

        self.assertEqual(self.names("tabVersion"), [])
        self.assertEqual(self.names("tabError Log"), [1])

    def test_prunes_email_queue_recipients_with_the_queue(self):
        self.create_table("tabEmail Queue")
        self.create_table("tabEmail Queue Recipient")
        self.insert("tabEmail Queue", "q1", 100)
        self.insert("tabEmail Queue Recipient", "r1", 100)

        deleted = LogPruner(self.database).prune(["Email Queue"], 30)

        self.assertEqual(deleted, {"tabEmail Queue": 1, "tabEmail Queue Recipient": 1})

    def test_skips_doctypes_missing_on_the_site(self):
        deleted = LogPruner(self.database).prune(["Version", "Webhook Request Log"], 30)

        self.assertEqual(deleted, {"tabVersion": 0})

    def test_stats_lists_only_existing_doctypes(self):
        self.insert("tabVersion", "v1", 1)
        self.sql("ANALYZE TABLE `tabVersion`")

        stats = {row["doctype"]: row for row in LogPruner(self.database).stats()}

        self.assertEqual(set(stats), {"Version", "Error Log"})
        self.assertGreater(stats["Version"]["size"], 0)


if __name__ == "__main__":
    unittest.main()
