from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from agent.database import Database

# Frappe log DocTypes that no other record links to, with the tables each one owns.
# Only these tables can be pruned, so a caller can never name a table to delete from.
PRUNABLE_DOCTYPES: dict[str, tuple[str, ...]] = {
    "Version": ("tabVersion",),
    "Deleted Document": ("tabDeleted Document",),
    "Error Log": ("tabError Log",),
    "Activity Log": ("tabActivity Log",),
    "Access Log": ("tabAccess Log",),
    "View Log": ("tabView Log",),
    "Route History": ("tabRoute History",),
    "Scheduled Job Log": ("tabScheduled Job Log",),
    "Notification Log": ("tabNotification Log",),
    "Email Queue": ("tabEmail Queue", "tabEmail Queue Recipient"),
    "Integration Request": ("tabIntegration Request",),
    "Webhook Request Log": ("tabWebhook Request Log",),
    "Unhandled Email": ("tabUnhandled Email",),
    "API Request Log": ("tabAPI Request Log",),
    "Submission Queue": ("tabSubmission Queue",),
}

# Rows of the primary key that one DELETE covers, so each transaction stays short
BATCH_SIZE = 10_000


def validate_prune_request(doctypes: list[str], older_than_days: int) -> None:
    if not doctypes:
        raise ValueError("Select at least one DocType to prune")
    if unknown := [doctype for doctype in doctypes if doctype not in PRUNABLE_DOCTYPES]:
        raise ValueError(f"DocTypes cannot be pruned: {', '.join(unknown)}")
    if isinstance(older_than_days, bool) or not isinstance(older_than_days, int) or older_than_days < 1:
        raise ValueError("older_than_days must be a whole number of days, 1 or more")


class LogPruner:
    def __init__(self, database: Database, batch_size: int = BATCH_SIZE):
        self.database = database
        self.batch_size = batch_size

    def stats(self) -> list[dict]:
        """Size and estimated row count of each prunable DocType that exists on the site."""
        tables = self._table_stats()
        result = []
        for doctype, doctype_tables in PRUNABLE_DOCTYPES.items():
            present = [tables[table] for table in doctype_tables if table in tables]
            if not present:
                continue
            result.append(
                {
                    "doctype": doctype,
                    "size": sum(size for size, _ in present),
                    "rows": sum(rows for _, rows in present),
                }
            )
        return result

    def prune(self, doctypes: list[str], older_than_days: int) -> dict[str, int]:
        """Delete rows older than the cutoff. Return the rows deleted from each table."""
        validate_prune_request(doctypes, older_than_days)
        existing = self._table_stats()
        deleted = {}
        try:
            for doctype in doctypes:
                for table in PRUNABLE_DOCTYPES[doctype]:
                    if table in existing:
                        deleted[table] = self._prune_table(table, older_than_days)
        finally:
            self.database.db.close()
        return deleted

    def _table_stats(self) -> dict[str, tuple[int, int]]:
        tables = [table for doctype_tables in PRUNABLE_DOCTYPES.values() for table in doctype_tables]
        placeholders = ", ".join(["%s"] * len(tables))
        cursor = self.database.db.execute_sql(
            "SELECT `table_name`, `data_length` + `index_length`, `table_rows`"
            " FROM information_schema.tables"
            f" WHERE `table_schema` = %s AND `table_name` IN ({placeholders})",
            (self.database.database_name, *tables),
        )
        return {name: (int(size or 0), int(rows or 0)) for name, size, rows in cursor.fetchall()}

    def _prune_table(self, table: str, older_than_days: int) -> int:
        # Walk the primary key in ranges, so each row is read once with or without an index on creation
        deleted = 0
        after = None
        while True:
            upper = self._range_end(table, after)
            deleted += self._delete_range(table, after, upper, older_than_days)
            if upper is None:
                return deleted
            after = upper

    def _range_end(self, table: str, after):
        """Name of the last row in the next range, or None when the range reaches the end of the table."""
        where, params = ("WHERE `name` > %s", [after]) if after is not None else ("", [])
        cursor = self.database.db.execute_sql(
            f"SELECT `name` FROM `{table}` {where} ORDER BY `name` LIMIT 1 OFFSET %s",
            (*params, self.batch_size - 1),
        )
        row = cursor.fetchone()
        return row[0] if row else None

    def _delete_range(self, table: str, after, upper, older_than_days: int) -> int:
        conditions = ["`creation` < NOW() - INTERVAL %s DAY"]
        params = [older_than_days]
        if after is not None:
            conditions.append("`name` > %s")
            params.append(after)
        if upper is not None:
            conditions.append("`name` <= %s")
            params.append(upper)

        # Outside a transaction, execute_sql commits each DELETE on its own
        cursor = self.database.db.execute_sql(
            f"DELETE FROM `{table}` WHERE {' AND '.join(conditions)}",
            tuple(params),
        )
        return cursor.rowcount
