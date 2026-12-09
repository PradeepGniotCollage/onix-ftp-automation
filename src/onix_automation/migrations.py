"""Versioned SQL migration discovery, checksum verification, and runner."""

from __future__ import annotations

import contextlib
import hashlib
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mysql.connector import Error as MySQLError

from onix_automation.config import DbConfig, load_env
from onix_automation.db import create_direct_connection
from onix_automation.errors import MigrationError

logger = logging.getLogger(__name__)

MIGRATION_FILENAME_RE = re.compile(r"^V(\d+)__([A-Za-z0-9_]+)\.sql$")
MIGRATION_LOCK_NAME = "onix_migrations"

SCHEMA_MIGRATIONS_DDL = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INT NOT NULL,
    filename VARCHAR(255) NOT NULL,
    checksum CHAR(64) NOT NULL,
    status VARCHAR(20) NOT NULL,
    applied_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    error_message TEXT NULL,
    PRIMARY KEY (version),
    CONSTRAINT chk_schema_migrations_status
        CHECK (status IN ('STARTED', 'APPLIED', 'FAILED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


@dataclass(frozen=True)
class MigrationFile:
    """Represents a single versioned SQL migration file."""

    version: int
    description: str
    filename: str
    path: Path
    checksum: str
    sql_text: str


# Compute SHA-256 hex digest with normalized LF line endings.
def compute_sql_checksum(sql_text: str) -> str:
    """Compute SHA-256 hex digest with normalized LF line endings."""
    normalized = sql_text.replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


# Discover and numerically sort V<num>__<desc>.sql files in migrations_dir.
def discover_migrations(migrations_dir: Path) -> list[MigrationFile]:
    """Discover and numerically sort V<num>__<desc>.sql files in migrations_dir."""
    if not migrations_dir.exists() or not migrations_dir.is_dir():
        raise MigrationError(f"Migrations directory does not exist: {migrations_dir}")

    discovered: list[MigrationFile] = []
    seen_versions: dict[int, str] = {}

    for entry in sorted(migrations_dir.iterdir(), key=lambda p: p.name):
        if not entry.is_file() or entry.suffix.lower() != ".sql":
            continue
        match = MIGRATION_FILENAME_RE.match(entry.name)
        if not match:
            raise MigrationError(
                f"Invalid migration filename {entry.name!r}; expected V<version>__<desc>.sql"
            )
        version = int(match.group(1))
        description = match.group(2)
        if version in seen_versions:
            raise MigrationError(
                f"Duplicate migration version {version}: {seen_versions[version]} and {entry.name}"
            )
        seen_versions[version] = entry.name

        sql_text = entry.read_text(encoding="utf-8")
        discovered.append(
            MigrationFile(
                version=version,
                description=description,
                filename=entry.name,
                path=entry,
                checksum=compute_sql_checksum(sql_text),
                sql_text=sql_text,
            )
        )

    discovered.sort(key=lambda m: m.version)
    return discovered


# Split a SQL script into statements, respecting quotes and comments.
def split_sql_statements(sql_text: str) -> list[str]:
    """Split a SQL script into statements, respecting quotes and comments.

    Handles single quotes, double quotes, backticks, escaped characters (\\ and doubled
    quotes), inline `--` / `#` comments, and `/* ... */` block comments.
    """
    statements: list[str] = []
    buf: list[str] = []
    n = len(sql_text)
    i = 0
    in_quote: str | None = None
    in_line_comment = False
    in_block_comment = False

    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""

        if in_line_comment:
            if ch == "\n":
                in_line_comment = False
                buf.append(ch)
            i += 1
            continue

        if in_block_comment:
            if ch == "*" and nxt == "/":
                in_block_comment = False
                i += 2
            else:
                i += 1
            continue

        if in_quote is not None:
            buf.append(ch)
            if ch == "\\" and i + 1 < n:
                buf.append(nxt)
                i += 2
                continue
            if ch == in_quote:
                if nxt == in_quote:
                    buf.append(nxt)
                    i += 2
                    continue
                in_quote = None
            i += 1
            continue

        # Not in quote or comment
        if ch == "-" and nxt == "-":
            in_line_comment = True
            i += 2
            continue
        if ch == "#":
            in_line_comment = True
            i += 1
            continue
        if ch == "/" and nxt == "*":
            in_block_comment = True
            i += 2
            continue
        if ch in {"'", '"', "`"}:
            in_quote = ch
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf.clear()
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


class MigrationRunner:
    """Applies versioned SQL migrations safely under a MySQL advisory lock."""

    # Initialize the object with its configuration and state.
    def __init__(self, db_cfg: DbConfig, migrations_dir: Path) -> None:
        self.db_cfg = db_cfg
        self.migrations_dir = migrations_dir

    # Execute the main workflow for this runner.
    def run(self) -> list[int]:
        """Acquire advisory lock, validate applied history, and apply pending migrations.

        Returns list of newly applied migration version numbers.
        """
        migrations = discover_migrations(self.migrations_dir)
        conn = create_direct_connection(self.db_cfg)
        lock_acquired = False

        try:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT GET_LOCK(%s, %s)",
                    (MIGRATION_LOCK_NAME, self.db_cfg.migration_lock_timeout),
                )
                row = cur.fetchone()
                if not row or row[0] != 1:
                    raise MigrationError(
                        f"Timed out acquiring MySQL advisory lock {MIGRATION_LOCK_NAME!r}"
                    )
                lock_acquired = True

                cur.execute(SCHEMA_MIGRATIONS_DDL)
                conn.commit()

                applied_rows = self._fetch_applied_rows(cur)
                self._validate_history(migrations, applied_rows)

                newly_applied: list[int] = []
                for mig in migrations:
                    existing = applied_rows.get(mig.version)
                    if existing is not None and existing["status"] == "APPLIED":
                        continue
                    self._apply_single(conn, cur, mig)
                    newly_applied.append(mig.version)

                return newly_applied
            finally:
                if lock_acquired:
                    try:
                        cur.execute("SELECT RELEASE_LOCK(%s)", (MIGRATION_LOCK_NAME,))
                        cur.fetchone()
                    except MySQLError as exc:
                        logger.warning("Failed to release migration lock: %s", exc)
                cur.close()
        finally:
            conn.close()

    # Fetch applied rows.
    @staticmethod
    def _fetch_applied_rows(cur: Any) -> dict[int, dict[str, Any]]:
        cur.execute(
            "SELECT version, filename, checksum, status, error_message "
            "FROM schema_migrations ORDER BY version ASC"
        )
        rows: dict[int, dict[str, Any]] = {}
        for version, filename, checksum, status, error_message in cur.fetchall():
            rows[int(version)] = {
                "version": int(version),
                "filename": filename,
                "checksum": checksum,
                "status": status,
                "error_message": error_message,
            }
        return rows

    # Validate history.
    @staticmethod
    def _validate_history(
        migrations: list[MigrationFile],
        applied_rows: dict[int, dict[str, Any]],
    ) -> None:
        # First check ALL rows in schema_migrations (even if file was removed/renamed)
        for version, existing in sorted(applied_rows.items()):
            status = existing["status"]
            if status in {"STARTED", "FAILED"}:
                raise MigrationError(
                    f"Migration V{version:03d} ({existing['filename']}) is in status {status}; "
                    "half-applied DDL detected, refusing to auto-rerun."
                )

        for mig in migrations:
            existing = applied_rows.get(mig.version)
            if existing is None:
                continue
            if existing["checksum"] != mig.checksum:
                raise MigrationError(
                    f"Checksum mismatch for already-applied migration V{mig.version:03d} "
                    f"({mig.filename}): DB has {existing['checksum']}, "
                    f"disk has {mig.checksum}."
                )

    # Apply single.
    @staticmethod
    def _apply_single(conn: Any, cur: Any, mig: MigrationFile) -> None:
        statements = split_sql_statements(mig.sql_text)
        if not statements:
            raise MigrationError(f"Migration {mig.filename} contains no SQL statements")

        logger.info("Applying migration V%03d (%s)...", mig.version, mig.filename)
        cur.execute(
            "INSERT INTO schema_migrations (version, filename, checksum, status, applied_at) "
            "VALUES (%s, %s, %s, 'STARTED', UTC_TIMESTAMP())",
            (mig.version, mig.filename, mig.checksum),
        )
        conn.commit()

        try:
            for stmt in statements:
                cur.execute(stmt)
                if getattr(cur, "with_rows", False):
                    cur.fetchall()
            cur.execute(
                "UPDATE schema_migrations "
                "SET status = 'APPLIED', applied_at = UTC_TIMESTAMP(), error_message = NULL "
                "WHERE version = %s",
                (mig.version,),
            )
            conn.commit()
            logger.info("Applied migration V%03d (%s) successfully.", mig.version, mig.filename)
        except Exception as exc:
            with contextlib.suppress(MySQLError):
                conn.rollback()
            try:
                cur.execute(
                    "UPDATE schema_migrations "
                    "SET status = 'FAILED', error_message = %s "
                    "WHERE version = %s",
                    (str(exc)[:4000], mig.version),
                )
                conn.commit()
            except MySQLError:
                pass
            raise MigrationError(
                f"Migration V{mig.version:03d} ({mig.filename}) failed: {exc}"
            ) from exc


# Main command-line entry point for running this tool.
def main() -> int:
    """CLI entry point for running migrations directly."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    load_env()
    db_cfg = DbConfig.from_env(prefer_migrator=True)
    migrations_dir = Path(__file__).resolve().parent.parent.parent / "db" / "migrations"
    runner = MigrationRunner(db_cfg=db_cfg, migrations_dir=migrations_dir)
    applied = runner.run()
    print(f"Migrations complete. Newly applied versions: {applied}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
