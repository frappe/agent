from __future__ import annotations

import os
from collections import Counter
from contextlib import suppress
from typing import TYPE_CHECKING, NamedTuple

if TYPE_CHECKING:
    from cryptography.fernet import Fernet

    from agent.site import Site

SECRET_TABLES = ("__Auth", "tabDefaultValue")
OTP_SECRET_SUFFIX = "_otpsecret"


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
        config_written = False
        try:
            with self.db.atomic():
                result = self._reencrypt()
                config_written = True
                self._write_config(new_config)
        except BaseException:
            if config_written and self._database_uses_old_key(result):
                self._write_config(config)
            raise
        return result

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
        with open(self.site.config_file) as config_file:
            os.fsync(config_file.fileno())

    def _database_uses_old_key(self, result: dict) -> bool:
        """Whether the rotation was undone. A lost connection hides the result of a commit.

        If the database can't be reached, say no: the new key exists only in the site config,
        while Press has the old one.
        """
        if not result["rotated"]:
            return True
        with suppress(Exception):
            self.db.close()
        try:
            return not any(decrypt(self.new, secret.value) for secret in self._stored_secrets())
        except Exception:
            return False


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
