"""Explicit empty-database schema initializer (`init-db`) for ONIX FTP Automation."""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any

from onix_automation.config import DbConfig
from onix_automation.db import create_direct_connection
from onix_automation.errors import DatabaseError
from onix_automation.sql_utils import split_sql_statements
from onix_automation.tables import ALL_TABLES, TAB_APP_LOCKS

LEGACY_TABLES = frozenset(
    {
        "ftp_files",
        "file_items",
        "file_history",
        "update_logs",
        "scan_runs",
        "app_locks",
        "schema_migrations",
    }
)
KNOWN_ONIX_TABLES = frozenset(ALL_TABLES) | LEGACY_TABLES

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent.parent.parent / "db" / "schema" / "schema.sql"


class SchemaInitError(DatabaseError):
    """Raised when `init-db` preconditions or post-initialization verification fail."""


def _fetch_existing_tables(cur: Any, db_name: str) -> list[str]:
    cur.execute(
        "SELECT TABLE_NAME FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME ASC",
        (db_name,),
    )
    return [str(r[0]) for r in cur.fetchall()]


def _verify_initialized_schema(cur: Any, db_name: str) -> None:
    tables = _fetch_existing_tables(cur, db_name)
    expected = set(ALL_TABLES)
    actual = set(tables)
    if "schema_migrations" in actual:
        raise SchemaInitError("Unexpected schema_migrations table exists after init-db")
    if actual != expected:
        raise SchemaInitError(
            f"Initialized table set mismatch: expected={sorted(expected)}, actual={sorted(actual)}"
        )

    cur.execute(
        "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION",
        (db_name,),
    )
    bad_cols = [
        f"{t}.{c}"
        for t, c in cur.fetchall()
        if str(c).encode("utf-8") != str(c).upper().encode("utf-8")
    ]
    if bad_cols:
        raise SchemaInitError(f"Non-uppercase column(s) found after init-db: {bad_cols}")

    cur.execute(f"SELECT COUNT(*) FROM {TAB_APP_LOCKS} WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
    if int(cur.fetchone()[0]) != 1:
        raise SchemaInitError("Mandatory ONIX_GLOBAL_LOCK seed row missing after init-db")


def init_database(db_cfg: DbConfig, schema_path: Path | None = None) -> list[str]:
    """Initialize an empty database from `db/schema/schema.sql`.

    Refuses to run if any ONIX table (new or legacy) or any existing table already exists.
    Never drops, alters, or creates `schema_migrations`.
    """
    target_schema = schema_path or DEFAULT_SCHEMA_PATH
    if not target_schema.is_file():
        raise SchemaInitError(f"Schema SQL file not found: {target_schema}")

    sql_text = target_schema.read_text(encoding="utf-8")
    statements = split_sql_statements(sql_text)
    if not statements:
        raise SchemaInitError(f"Schema SQL file is empty: {target_schema}")

    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            existing = _fetch_existing_tables(cur, db_cfg.database)
            existing_onix = [t for t in existing if t.lower() in KNOWN_ONIX_TABLES]
            if existing_onix:
                raise SchemaInitError(
                    f"Refusing init-db on non-empty database {db_cfg.database!r}: "
                    f"existing ONIX table(s) detected: {existing_onix}"
                )
            if existing:
                raise SchemaInitError(
                    f"Refusing init-db on non-empty database {db_cfg.database!r}: "
                    f"existing table(s) detected: {existing}"
                )

            for stmt in statements:
                cur.execute(stmt)
            conn.commit()
            _verify_initialized_schema(cur, db_cfg.database)
            return sorted(ALL_TABLES)
        except Exception:
            with contextlib.suppress(Exception):
                conn.rollback()
            raise
        finally:
            cur.close()
    finally:
        conn.close()
