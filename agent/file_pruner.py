from __future__ import annotations

import os
import stat
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent.database import Database

PUBLIC_FILES = "Public Files"
PRIVATE_FILES = "Private Files"
BACKUPS = "Backups"

# File URL prefix and folder (relative to the site folder) of each kind of uploaded file
FILE_LOCATIONS: dict[str, tuple[str, str]] = {
    PUBLIC_FILES: ("/files/", os.path.join("public", "files")),
    PRIVATE_FILES: ("/private/files/", os.path.join("private", "files")),
}
PRUNABLE_FILE_TYPES = (PUBLIC_FILES, PRIVATE_FILES, BACKUPS)

# Rows of the primary key that one pass covers, so each transaction stays short
BATCH_SIZE = 1_000


def validate_prune_files_request(file_types: list[str], older_than_days: int) -> None:
    if not file_types:
        raise ValueError("Select at least one kind of file to prune")
    if unknown := [file_type for file_type in file_types if file_type not in PRUNABLE_FILE_TYPES]:
        raise ValueError(f"Files cannot be pruned: {', '.join(unknown)}")
    if isinstance(older_than_days, bool) or not isinstance(older_than_days, int) or older_than_days < 1:
        raise ValueError("older_than_days must be a whole number of days, 1 or more")


class FilePruner:
    """Delete uploaded files and onsite backups older than a cutoff.

    Uploaded files are pruned through their File records: a record older than the cutoff
    is deleted, then its file on disk is deleted if no other File record points to it.
    Files on disk without a File record are left alone, as apps also write to these folders.
    """

    def __init__(self, site_directory: str, database: Database, batch_size: int = BATCH_SIZE):
        self.site_directory = site_directory
        self.database = database
        self.batch_size = batch_size

    def prune(self, file_types: list[str], older_than_days: int) -> dict[str, dict]:
        """Delete files older than the cutoff. Return the records, files and bytes deleted per kind."""
        validate_prune_files_request(file_types, older_than_days)
        result = {}
        try:
            for file_type in file_types:
                if file_type == BACKUPS:
                    result[file_type] = self._prune_backups(older_than_days)
                else:
                    result[file_type] = self._prune_uploaded_files(file_type, older_than_days)
        finally:
            self.database.db.close()
        return result

    def _prune_uploaded_files(self, file_type: str, older_than_days: int) -> dict:
        prefix, folder = FILE_LOCATIONS[file_type]
        directory = os.path.join(self.site_directory, folder)
        records, urls = self._delete_file_records(prefix, older_than_days)

        files = size = 0
        for url in sorted(urls - self._referenced_urls(urls)):
            path = self._path_in(directory, url[len(prefix) :])
            if path and (deleted := _unlink(path)) is not None:
                files += 1
                size += deleted
        return {"records": records, "files": files, "size": size}

    def _delete_file_records(self, prefix: str, older_than_days: int) -> tuple[int, set[str]]:
        """Delete old File records under the prefix. Return the count and the URLs they pointed to."""
        records = 0
        urls: set[str] = set()
        after = None
        while True:
            upper = self._range_end(after)
            rows = self._old_records_in_range(prefix, after, upper, older_than_days)
            if rows:
                names = [name for name, _, _ in rows]
                placeholders = ", ".join(["%s"] * len(names))
                # Outside a transaction, execute_sql commits each DELETE on its own
                cursor = self.database.db.execute_sql(
                    f"DELETE FROM `tabFile` WHERE `name` IN ({placeholders})", tuple(names)
                )
                records += cursor.rowcount
                for _, file_url, thumbnail_url in rows:
                    urls.update(url for url in (file_url, thumbnail_url) if url and url.startswith(prefix))
            if upper is None:
                return records, urls
            after = upper

    def _range_end(self, after):
        """Name of the last row in the next range, or None when the range reaches the end of the table."""
        where, params = ("WHERE `name` > %s", [after]) if after is not None else ("", [])
        cursor = self.database.db.execute_sql(
            f"SELECT `name` FROM `tabFile` {where} ORDER BY `name` LIMIT 1 OFFSET %s",
            (*params, self.batch_size - 1),
        )
        row = cursor.fetchone()
        return row[0] if row else None

    def _old_records_in_range(self, prefix: str, after, upper, older_than_days: int) -> list[tuple]:
        conditions = [
            "`is_folder` = 0",
            "`file_url` LIKE %s",
            "`creation` < NOW() - INTERVAL %s DAY",
        ]
        params = [_like_prefix(prefix), older_than_days]
        if after is not None:
            conditions.append("`name` > %s")
            params.append(after)
        if upper is not None:
            conditions.append("`name` <= %s")
            params.append(upper)

        cursor = self.database.db.execute_sql(
            f"SELECT `name`, `file_url`, `thumbnail_url` FROM `tabFile` WHERE {' AND '.join(conditions)}",
            tuple(params),
        )
        return list(cursor.fetchall())

    def _referenced_urls(self, urls: set[str]) -> set[str]:
        """The URLs that File records still point to, as Frappe shares one file between equal uploads."""
        referenced: set[str] = set()
        ordered = sorted(urls)
        for start in range(0, len(ordered), self.batch_size):
            chunk = ordered[start : start + self.batch_size]
            placeholders = ", ".join(["%s"] * len(chunk))
            for column in ("file_url", "thumbnail_url"):
                cursor = self.database.db.execute_sql(
                    f"SELECT DISTINCT `{column}` FROM `tabFile` WHERE `{column}` IN ({placeholders})",
                    tuple(chunk),
                )
                referenced.update(row[0] for row in cursor.fetchall())
        return referenced

    def _prune_backups(self, older_than_days: int) -> dict:
        directory = os.path.join(self.site_directory, "private", "backups")
        cutoff = time.time() - older_than_days * 24 * 60 * 60
        files = size = 0
        if not os.path.isdir(directory):
            return {"records": 0, "files": 0, "size": 0}

        with os.scandir(directory) as entries:
            for entry in entries:
                # Skip folders, links and the FIFOs that streamed backups make here
                if not entry.is_file(follow_symlinks=False):
                    continue
                if entry.stat(follow_symlinks=False).st_mtime >= cutoff:
                    continue
                if (deleted := _unlink(entry.path)) is not None:
                    files += 1
                    size += deleted
        return {"records": 0, "files": files, "size": size}

    @staticmethod
    def _path_in(directory: str, relative: str) -> str | None:
        """Path of the file in the directory, or None if the name leads out of it."""
        root = os.path.realpath(directory)
        joined = os.path.normpath(os.path.join(root, relative))
        # Resolve links in the folders only, so a link itself is never followed to its target
        path = os.path.join(os.path.realpath(os.path.dirname(joined)), os.path.basename(joined))
        if not relative or path == root or os.path.commonpath([root, path]) != root:
            return None
        return path


def _like_prefix(prefix: str) -> str:
    return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def _unlink(path: str) -> int | None:
    """Delete a regular file. Return its size, or None if it is not a regular file or is already gone."""
    try:
        info = os.lstat(path)
        if not stat.S_ISREG(info.st_mode):
            return None
        os.remove(path)
    except FileNotFoundError:
        return None
    return info.st_size
