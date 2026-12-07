from __future__ import annotations

import unittest
from shlex import quote

from testcontainers.mysql import MySqlContainer

from agent.database import Database


class DatabaseTestInstance:
    """Test database instance with few utility functions"""

    def __init__(self) -> None:
        self.db_root_password = "123456"
        self.db_container = MySqlContainer(image="mariadb:10.6", MYSQL_ROOT_PASSWORD=self.db_root_password)
        self.db_container.start()

    @property
    def host(self):
        return self.db_container.get_container_host_ip()

    @property
    def port(self):
        return int(self.db_container.get_exposed_port(3306))

    def destroy(self) -> None:
        self.db_container.stop(force=True, delete_volume=True)

    def execute_cmd(self, cmd) -> str:
        code, output = self.db_container.exec(cmd)
        if code != 0:
            raise Exception(output.decode())
        return output.decode()

    def create_database(self, db_name: str):
        query = quote(f"CREATE DATABASE {db_name}")
        root_password = quote(self.db_root_password)
        self.execute_cmd(f"mysql -h 127.0.0.1 -uroot -p{root_password} -e {query}")

    def remove_database(self, db_name: str):
        query = quote(f"DROP DATABASE IF EXISTS {db_name}")
        root_password = quote(self.db_root_password)
        self.execute_cmd(f"mysql -h 127.0.0.1 -uroot -p{root_password} -e {query}")

    def create_database_user(self, db_name: str, username: str, password: str):
        queries = [
            f"CREATE USER '{username}'@'%' IDENTIFIED BY '{password}'",
            f"GRANT ALL ON {db_name}.* TO '{username}'@'%'",
            "FLUSH PRIVILEGES",
        ]
        for query in queries:
            command = f'mysql -h 127.0.0.1 -uroot -p{self.db_root_password} -e "{query}"'
            self.execute_cmd(command)

    def remove_database_user(self, username: str):
        query = quote(f"""
                      DROP USER IF EXISTS '{username}'@'%';
                      FLUSH PRIVILEGES;
                      """)
        root_password = quote(self.db_root_password)
        self.execute_cmd(f"mysql -h 127.0.0.1 -uroot -p{root_password} -e {query}")


class TestDatabase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.instance = DatabaseTestInstance()

    @classmethod
    def tearDownClass(cls):
        cls.instance.destroy()

    def setUp(self) -> None:
        # create test databases (db1, db2) with user
        self.db1__name = "db1"
        self.db1__username = "db1_dummy_user1"
        self.db1__password = "db1_dummy_password"
        self._setup_db(self.db1__name, self.db1__username, self.db1__password)

        self.db2__name = "db2"
        self.db2__username = "db2_dummy_user1"
        self.db2__password = "db1_dummy_password"
        self._setup_db(self.db2__name, self.db2__username, self.db2__password)

    def _setup_db(self, db_name: str, username: str, password: str):
        # setup
        self.instance.create_database(db_name)
        self.instance.create_database_user(db_name, username, password)

        db = self._db(db_name, username, password)
        success, _ = db.execute_query(
            """
        CREATE TABLE Person (
            id int,
            name varchar(255)
        );
        INSERT INTO Person (id, name) VALUES (1, "John Doe");
        INSERT INTO Person (id, name) VALUES (2, "Jane Smith");
        INSERT INTO Person (id, name) VALUES (3, "Alice Johnson");
        INSERT INTO Person (id, name) VALUES (4, "Bob Brown");
        INSERT INTO Person (id, name) VALUES (5, "Charlie Davis");
        CREATE TABLE Product (
            id int,
            name varchar(255)
        );
        INSERT INTO Product (id, name) VALUES (1, "Book");
        INSERT INTO Product (id, name) VALUES (2, "Car");
        INSERT INTO Product (id, name) VALUES (3, "House");
        INSERT INTO Product (id, name) VALUES (4, "Computer");
        INSERT INTO Product (id, name) VALUES (5, "Table");
        CREATE TABLE Account (
            id int,
            name varchar(255)
        );
        INSERT INTO Account (id, name) VALUES (1, "John Doe");
        INSERT INTO Account (id, name) VALUES (2, "Jane Smith");
        INSERT INTO Account (id, name) VALUES (3, "Alice Johnson");
        INSERT INTO Account (id, name) VALUES (4, "Bob Brown");
        INSERT INTO Account (id, name) VALUES (5, "Charlie Davis");
        """,
            commit=True,
            as_dict=True,
        )
        if not success:
            raise Exception(f"Failed to prepare test database ({db_name})")

    def tearDown(self) -> None:
        self.instance.remove_database(self.db1__name)
        self.instance.remove_database_user(self.db1__username)

        self.instance.remove_database(self.db2__name)
        self.instance.remove_database_user(self.db2__username)

    def _db(self, db_name: str, username: str, password: str) -> Database:
        return Database(self.instance.host, self.instance.port, username, password, db_name)

    # Test cases for _run_sql method
    def test_run_sql_fn(self):
        """Basic test for `_run_sql` function"""
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        data = db._run_sql("SELECT * FROM Person", commit=False, as_dict=True)
        self.assertEqual(data[0]["row_count"], 5)

    def test_db1_user_shouldnt_be_able_to_access_db2(self):
        db = self._db(self.db2__name, self.db1__username, self.db1__password)
        with self.assertRaises(Exception) as cm:
            db._run_sql(
                """
                SELECT *
                FROM Person
                WHERE name = 'Bob Brown'
                """,
                commit=False,
                as_dict=True,
            )
        self.assertIn("Access denied for user 'db1_dummy_user1'@'%' to database 'db2'", str(cm.exception))

    def test_run_sql_fn_with_commit_disabled_shouldnt_allow_ddl_queries(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        with self.assertRaises(Exception) as cm:
            db._run_sql(
                """
                CREATE TABLE Person2 (
                    id int,
                    name varchar(255)
                );
                """,
                commit=False,
                as_dict=True,
            )
        self.assertIn(
            "Provided DDL query is not allowed in read only mode",
            str(cm.exception),
            "DDL Query should be failed for non-commit mode",
        )

    def test_run_sql_fn_shouldnt_allow_dcl_queries(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        with self.assertRaises(Exception) as cm:
            db._run_sql(
                """
                REVOKE ALL PRIVILEGES ON *.* FROM 'db1_dummy_user1'@'%';
                """,
                commit=True,
                as_dict=True,
            )
        self.assertIn(
            "DCL query is not allowed to execute",
            str(cm.exception),
            "DCL queries should be failed in any condition",
        )

    def test_run_sql_fn_shouldnt_allow_tcl_queries(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        with self.assertRaises(Exception) as cm:
            db._run_sql(
                """
                COMMIT;
                """,
                commit=True,
                as_dict=True,
            )
        self.assertIn(
            "TCL query is not allowed to execute",
            str(cm.exception),
            "TCL queries should be failed in any condition",
        )

    def test_run_sql_fn_with_commit_enabled_should_persist_changes(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        db._run_sql(
            """
            INSERT INTO Person (id, name) VALUES (6, "John Doe2");
            """,
            commit=True,
            as_dict=True,
        )
        data = db._run_sql(
            """
            SELECT *
            FROM Person
            WHERE name = 'John Doe2'
            """,
            commit=False,
            as_dict=True,
        )
        self.assertEqual(data[0]["row_count"], 1)

    def test_run_sql_fn_with_commit_disabled_should_not_persist_changes(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        db._run_sql(
            """
            INSERT INTO Person (id, name) VALUES (6, "John Doe2");
            """,
            commit=False,
            as_dict=True,
        )
        data = db._run_sql(
            """
            SELECT *
            FROM Person
            WHERE name = 'John Doe2'
            """,
            commit=False,
            as_dict=True,
        )
        self.assertEqual(data[0]["row_count"], 0)

    def test_run_sql_fn_in_read_only_mode_refuses_every_write(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        for query in (
            # a leading comment gets past the DDL prefix check
            "/**/ DROP TABLE Person",
            "/*!50000 DROP TABLE Person */",
            "INSERT INTO Person (id, name) VALUES (6, 'X')",
            # settings the query could otherwise turn back
            "SET SESSION TRANSACTION READ WRITE;\n/**/ DROP TABLE Person",
            "SET STATEMENT max_statement_time = 0 FOR SELECT SLEEP(1)",
            # a `--` comment must not hide the line after it
            "/**/ --\nSET STATEMENT tx_read_only = 0 FOR DROP TABLE Person /*\nSELECT 1 */",
            "-- people\nSELECT * FROM Person",
        ):
            with self.subTest(query), self.assertRaises(Exception) as cm:
                db._run_sql(query, read_only=True, as_dict=True)
            self.assertIn("read only mode", str(cm.exception))
        data = db._run_sql(
            "/* people */ (SELECT * FROM Person LIMIT 1) UNION (SELECT * FROM Person LIMIT 1)",
            read_only=True,
            as_dict=True,
        )
        self.assertEqual(data[0]["row_count"], 1)

    def test_run_sql_fn_in_read_only_mode_runs_one_statement_as_written(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        # the timeout is per statement, so MariaDB must refuse a second one
        with self.assertRaises(Exception) as cm:
            db._run_sql("SELECT * FROM Person LOCK IN SHARE MODE;\nSELECT SLEEP(1)", read_only=True)
        self.assertIn("SQL syntax", str(cm.exception))
        # not split where a comment ends in a semicolon
        data = db._run_sql("SELECT * FROM Person -- people;\n-- all of them", read_only=True, as_dict=True)
        self.assertEqual(data[0]["row_count"], 5)

    def test_run_sql_fn_in_read_only_mode_has_mariadb_refuse_writes(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        # gets past the statement check, as a SELECT calling a function that writes would
        with self.assertRaises(Exception) as cm:
            db._run_sql("SELECT * FROM Person FOR UPDATE", read_only=True, as_dict=True)
        self.assertIn("READ ONLY transaction", str(cm.exception))

    def test_run_sql_fn_after_a_read_only_call_can_write_again(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        success, _ = db.execute_query("INSERT INTO Person (id, name) VALUES (6, 'X')", read_only=True)
        self.assertFalse(success)
        db._run_sql("INSERT INTO Person (id, name) VALUES (6, 'X')", commit=True)
        data = db._run_sql("SELECT * FROM Person", as_dict=True)
        self.assertEqual(data[0]["row_count"], 6)

    def test_run_sql_fn_with_max_rows_returns_at_most_that_many(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        data = db._run_sql(
            "SELECT * FROM Person;\nSELECT * FROM Product WHERE id = 1", as_dict=True, max_rows=2
        )
        self.assertEqual((data[0]["row_count"], data[0]["truncated"]), (2, True))
        self.assertEqual(len(data[0]["output"]), 2)
        self.assertEqual((data[1]["row_count"], data[1]["truncated"]), (1, False))

    def test_run_sql_fn_with_timeout_stops_a_slow_statement(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        success, output = db.execute_query("SELECT SLEEP(5)", timeout=0.5)
        self.assertFalse(success)
        self.assertIn("max_statement_time exceeded", output)

    def test_execute_query_refuses_invalid_limits(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        for limits in (
            {"timeout": "1; DROP TABLE Person"},
            {"timeout": 0},
            {"timeout": 0.0000001},
            {"read_only": ""},
            {"read_only": True, "commit": True},
            {"timeout": 10**400},
            {"max_rows": 2**63},
            {"max_rows": True},
            {"max_rows": 1.5},
        ):
            with self.subTest(limits):
                success, _ = db.execute_query("SELECT 1", **limits)
                self.assertFalse(success)

    def test_create_user(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)

        # create user
        try:
            db.create_user("test_user", "test_user_password")
        except:
            print(f"Failed query: {db.query}")
            raise

        # fetch users
        success, output = db.execute_query("SELECT User FROM mysql.user;", commit=False, as_dict=False)
        self.assertTrue(success)
        self.assertIsInstance(output, list)

        users = [x[0] for x in output[0].get("output", []).get("data", [])]
        self.assertIn("test_user", users)

    def test_remove_user(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)

        # add a dummy user
        db.create_user("test_user", "test_user_password")

        # remove user
        try:
            db.remove_user("test_user")
        except:
            print(f"Failed query: {db.query}")
            raise

        # fetch users
        success, output = db.execute_query("SELECT User FROM mysql.user;", commit=False, as_dict=False)
        self.assertTrue(success)
        self.assertIsInstance(output, list)

        users = [x[0] for x in output[0].get("output", []).get("data", [])]
        self.assertNotIn("test_user", users)

    def test_create_read_only_permission(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)
        db.create_user("user1", "test_password")  # create user

        user1_db = self._db(self.db1__name, "user1", "test_password")

        # try to access the database
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have access to the database")
        self.assertIn("Access denied for user", str(output))

        db.modify_user_permissions("user1", "read_only")

        # try to access the database again
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to the database")
        self.assertGreater(len(output), 0)

        # user shouldnt have write access
        success, output = user1_db.execute_query('INSERT INTO Person (id, name) VALUES (10, "Test Person");')
        self.assertFalse(success, "User `user1` should not have write access to the database")
        self.assertIn("INSERT command denied to user", str(output))

    def test_create_read_write_permission(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)
        db.create_user("user1", "test_password")  # create user

        user1_db = self._db(self.db1__name, "user1", "test_password")

        # try to access the database
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have access to the database")
        self.assertIn("Access denied for user", str(output))

        db.modify_user_permissions("user1", "read_write")

        # try to access the database again
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to the database")
        self.assertGreater(len(output), 0)

        # user should have write access
        success, _ = user1_db.execute_query('INSERT INTO Person (id, name) VALUES (10, "Test Person");')
        self.assertTrue(success, "User `user1` should have write access to the database")

    def test_granular_permission_table_level(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)
        user1_db = self._db(self.db1__name, "user1", "test_password")

        db.create_user("user1", "test_password")  # create user

        # modify access
        try:
            db.modify_user_permissions(
                "user1",
                "granular",
                permissions={
                    "Person": {"mode": "read_only", "columns": "*"},
                    "Product": {"mode": "read_write", "columns": "*"},
                },
            )
        except Exception:
            if hasattr(db, "last_executed_query"):
                print("Failed query: ", db.last_executed_query)
            raise

        # verify access for `Person` table
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to `Person` table")
        self.assertGreater(len(output), 0)

        success, output = user1_db.execute_query('INSERT INTO Person (id, name) VALUES (10, "Test Person");')
        self.assertFalse(success, "User `user1` should not have write access to `Person` table")
        self.assertIn("INSERT command denied to user", str(output))

        # verify access for `Product` table
        success, output = user1_db.execute_query("SELECT * FROM Product;")
        self.assertTrue(success, "User `user1` should have read access to `Product` table")
        self.assertGreater(len(output), 0)

        success, _ = user1_db.execute_query('INSERT INTO Product (id, name) VALUES (10, "Test Product");')
        self.assertTrue(success, "User `user1` should have write access to `Product` table")

        # verify access for `Account` table
        success, output = user1_db.execute_query("SELECT * FROM Account;")
        self.assertFalse(success, "User `user1` should not have access to `Account` table")
        self.assertIn("SELECT command denied to user", str(output))

        # purge access and verify
        db.modify_user_permissions("user1", "granular", permissions={})

        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have access to `Person` table")
        success, output = user1_db.execute_query("SELECT * FROM Product;")
        self.assertFalse(success, "User `user1` should not have access to `Product` table")
        success, output = user1_db.execute_query("SELECT * FROM Account;")
        self.assertFalse(success, "User `user1` should not have access to `Account` table")

    def test_granular_permission_column_level(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)
        user1_db = self._db(self.db1__name, "user1", "test_password")

        db.create_user("user1", "test_password")  # create user

        # modify access [read_only]
        try:
            db.modify_user_permissions(
                "user1", "granular", permissions={"Person": {"mode": "read_only", "columns": ["id"]}}
            )
        except Exception:
            if hasattr(db, "last_executed_query"):
                print("Failed query: ", db.last_executed_query)
            raise

        # verify access for `Person` table
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have read access to all columns of `Person` table")
        self.assertIn("SELECT command denied to user", str(output))

        success, output = user1_db.execute_query("SELECT id FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to `id` column of `Person` table")
        self.assertGreater(len(output), 0)

        # modify access [read_write]
        try:
            db.modify_user_permissions(
                "user1", "granular", permissions={"Person": {"mode": "read_write", "columns": ["id"]}}
            )
        except Exception:
            if hasattr(db, "last_executed_query"):
                print("Failed query: ", db.last_executed_query)
            raise

        # verify access for `Person` table
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have read access to all columns of `Person` table")
        self.assertIn("SELECT command denied to user", str(output))

        success, output = user1_db.execute_query("SELECT id FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to `id` column of `Person` table")
        self.assertGreater(len(output), 0)

        success, output = user1_db.execute_query("UPDATE Person SET name = 'Columbia' WHERE id = 1;")
        self.assertFalse(success, "User `user1` should have write access to `name` col of `Person` table")
        self.assertIn("UPDATE command denied to user", str(output))

        success, output = user1_db.execute_query("UPDATE Person SET id = 2 WHERE name = 'Columbia';")
        self.assertFalse(success, "User `user1` should have write access to `id` col of `Person` table")
        self.assertIn("SELECT command denied to user", str(output))

        success, output = user1_db.execute_query("UPDATE Person SET id = 50 WHERE id = 1;")
        self.assertTrue(success, "User `user1` should have write access to `id` col of `Person` table")

        success, output = user1_db.execute_query("DELETE FROM Person WHERE id = 2;")
        self.assertFalse(success, "User `user1` should have write access to `id` col of `Person` table")
        self.assertIn("DELETE command denied to user", str(output))

    def test_revoke_permission(self):
        db = self._db(self.db1__name, "root", self.instance.db_root_password)
        db.create_user("user1", "test_password")  # create user
        db.modify_user_permissions("user1", "read_only")

        user1_db = self._db(self.db1__name, "user1", "test_password")

        # try to access the database
        success, _ = user1_db.execute_query("SELECT * FROM Person;")
        self.assertTrue(success, "User `user1` should have read access to the database")

        # revoke permission
        # setting no permission in granular mode, will revoke all existing permissions
        db.modify_user_permissions("user1", "granular", permissions={})

        # try to access the database again
        success, output = user1_db.execute_query("SELECT * FROM Person;")
        self.assertFalse(success, "User `user1` should not have access to the database")
        self.assertIn("Access denied for user", str(output))

    def test_explain_queries_is_keyed_by_the_given_query(self):
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        query = "SELECT * FROM Person WHERE id = 1;"
        data = db.explain_queries([query])
        self.assertEqual(list(data.keys()), [query])
        self.assertEqual(data[query][0]["table"], "Person")

    def test_explain_queries_skips_a_query_that_cannot_be_explained(self):
        """A truncated query from the slow query log must not fail the other queries"""
        db = self._db(self.db1__name, self.db1__username, self.db1__password)
        truncated = "UPDATE Person SET name='{\\'user\\': \\'a@b.c\\', \\'ip\\': \\'41.32.# Time: 2611"
        valid = "SELECT * FROM Product WHERE id = 2"
        data = db.explain_queries([truncated, valid])
        self.assertNotIn(truncated, data)
        self.assertEqual(data[valid][0]["table"], "Product")
