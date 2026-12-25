from __future__ import annotations

import os
import time
from collections import Counter
from contextlib import suppress
from typing import TYPE_CHECKING, NamedTuple

import peewee

if TYPE_CHECKING:
    from cryptography.fernet import Fernet

    from agent.site import Site

SECRET_TABLES = ("__Auth", "tabDefaultValue")
OTP_SECRET_SUFFIX = "_otpsecret"
# Long enough for a database server to restart
RECONNECT_SECONDS = 300
RECONNECT_INTERVAL_SECONDS = 5
# "Unknown thread id" and "You are not owner of thread", when another connection has the id now
CONNECTION_GONE_ERRORS = (1094, 1095)


class EncryptionKeyError(Exception):
    pass


class StoredSecret(NamedTuple):
    label: str
    value: str
    update_query: str
    row: tuple


class EncryptionKeyRotation:
    """Give a site a new encryption_key and re-encrypt every secret stored with the old one.

    Frappe encrypts saved passwords in `__Auth` and two-factor secrets in `tabDefaultValue`.
    The new key is on disk before the database commits, so no crash can lose it.
    """

    def __init__(self, site: Site):
        self.site = site
        # False while the config can have another key than the database
        self.config_matches_database = True

    def validate(self):
        """Refuse a site that cannot be rotated, before it goes into maintenance mode"""
        config = self.site.config
        if config.get("db_type", "mariadb") != "mariadb":
            raise EncryptionKeyError("Only sites on MariaDB can rotate their encryption key")
        if not config.get("encryption_key"):
            raise EncryptionKeyError("The site config has no encryption_key")
        load_key(config["encryption_key"])

    def run(self) -> dict:
        self.db = self.site.db_instance().db
        try:
            config = self.site.get_config(for_update=True)
            return self._rotate(config)
        finally:
            self.site._config_file_lock.release()
            self.db.close()

    def _rotate(self, config: dict) -> dict:
        new_config = with_new_keys(config)
        self.old, self.new = load_key(config["encryption_key"]), load_key(new_config["encryption_key"])
        self._validate_engines()
        self.connection_id = self.db.execute_sql("SELECT CONNECTION_ID()").fetchone()[0]
        try:
            with self.db.atomic():
                result = self._reencrypt()
                self.config_matches_database = False
                self._write_config(new_config)
        except BaseException:
            if not self.config_matches_database:
                self._match_config_to_database(config, result)
            raise
        self.config_matches_database = True
        return result

    def _match_config_to_database(self, old_config: dict, result: dict):
        """Put the old config back if the rotation was undone. A lost connection hides that."""
        committed = bool(result["rotated"]) and self._database_uses_new_key()
        # A failed config write has already put the old config back
        if not committed and self.site.config != old_config:
            self._write_config(old_config)
        self.config_matches_database = True

    def _validate_engines(self):
        """Only InnoDB can undo a rotation that fails halfway"""
        rows = self.db.execute_sql(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name IN (%s, %s) AND engine != 'InnoDB'",
            SECRET_TABLES,
        ).fetchall()
        if rows:
            raise EncryptionKeyError(f"These tables are not InnoDB: {', '.join(row[0] for row in rows)}")

    def _reencrypt(self) -> dict:
        rotated, unreadable = Counter(), Counter()
        for secret in self._stored_secrets():
            value = decrypt(self.old, secret.value)
            if value is None:
                unreadable[secret.label] += 1
                continue
            self._update(secret, self.new.encrypt(value).decode())
            rotated[secret.label] += 1
        if unreadable and not rotated:
            raise EncryptionKeyError("The encryption_key in the site config cannot read any stored secret")
        # Press shows this output, so it has counts and no names of records
        return {"rotated": dict(rotated), "unreadable": dict(unreadable)}

    def _update(self, secret: StoredSecret, value: str):
        cursor = self.db.execute_sql(secret.update_query, (value, *secret.row))
        if cursor.rowcount != 1:
            raise EncryptionKeyError(f"Could not update a secret of {secret.label}")

    def _stored_secrets(self) -> list[StoredSecret]:
        # Names can have characters outside the default utf8 of the connection, such as emoji
        self.db.execute_sql("SET NAMES utf8mb4")
        passwords = self.db.execute_sql(
            "SELECT doctype, name, fieldname, password FROM `__Auth` WHERE encrypted = 1 FOR UPDATE"
        ).fetchall()
        otp_secrets = self.db.execute_sql(
            "SELECT name, defvalue FROM `tabDefaultValue` WHERE RIGHT(defkey, %s) = %s FOR UPDATE",
            (len(OTP_SECRET_SUFFIX), OTP_SECRET_SUFFIX),
        ).fetchall()
        return [
            StoredSecret(
                f"{doctype} ({fieldname})",
                password or "",
                "UPDATE `__Auth` SET password = %s WHERE doctype = %s AND name = %s AND fieldname = %s",
                (doctype, name, fieldname),
            )
            for doctype, name, fieldname, password in passwords
        ] + [
            StoredSecret(
                "User (two-factor secret)",
                value or "",
                "UPDATE `tabDefaultValue` SET defvalue = %s WHERE name = %s",
                (name,),
            )
            for name, value in otp_secrets
        ]

    def _write_config(self, config: dict):
        self.site.set_config(config, release_lock=False)
        with self.site.open_shared(self.site.config_file) as config_file:
            os.fsync(config_file.fileno())

    def _database_uses_new_key(self) -> bool:
        deadline = time.monotonic() + RECONNECT_SECONDS
        while True:
            try:
                self._end_rotation_connection()
                return any(decrypt(self.new, secret.value) is not None for secret in self._stored_secrets())
            except Exception as error:
                if time.monotonic() > deadline:
                    raise EncryptionKeyError(
                        "Could not read which encryption_key the database uses. The site config has the new "
                        "key. If that key cannot read the saved passwords, put the old key back"
                    ) from error
            time.sleep(RECONNECT_INTERVAL_SECONDS)

    def _end_rotation_connection(self):
        """The server can keep a lost connection open, with its transaction neither committed nor undone"""
        with suppress(Exception):
            self.db.close()
        try:
            self.db.execute_sql("KILL CONNECTION %s", (self.connection_id,))
        except peewee.PeeweeException as error:
            if error.args[0] not in CONNECTION_GONE_ERRORS:
                raise


def with_new_keys(config: dict) -> dict:
    from cryptography.fernet import Fernet

    new_config = {**config, "encryption_key": Fernet.generate_key().decode()}
    # Sites upgraded from v13 can have the same value for both keys
    if config.get("backup_encryption_key") == config["encryption_key"]:
        new_config["backup_encryption_key"] = Fernet.generate_key().decode()
    return new_config


def load_key(key: str) -> Fernet:
    from cryptography.fernet import Fernet

    try:
        return Fernet(key)
    except (ValueError, TypeError):
        # Not chained: the original error must not carry the key into a traceback
        raise EncryptionKeyError("The encryption_key in the site config is not a valid key") from None


def decrypt(fernet: Fernet, value: str) -> bytes | None:
    from cryptography.fernet import InvalidToken

    try:
        return fernet.decrypt(value.encode())
    except InvalidToken:
        return None
