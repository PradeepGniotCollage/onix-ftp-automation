"""Production-safe one-time schema rename upgrade and rollback wrapper.

Never runs automatically at application startup. Requires explicit maintenance-mode
confirmation, verified non-empty mysqldump backup, and full pre/post verification.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from onix_automation.config import DbConfig, load_env  # noqa: E402
from onix_automation.db import create_direct_connection  # noqa: E402
from onix_automation.sql_utils import split_sql_statements  # noqa: E402

TABLE_MAP: dict[str, str] = {
    "ftp_files": "tab_ftp_files",
    "file_items": "tab_file_items",
    "file_history": "tab_file_history",
    "update_logs": "tab_update_logs",
    "scan_runs": "tab_scan",
    "app_locks": "tab_app_locks",
}
LEGACY_TABLES = tuple(TABLE_MAP.keys())
NEW_TABLES = tuple(TABLE_MAP.values())
V004_NEW_TABLES = (
    "tab_fto_files",
    "tab_file_items",
    "tab_file_history",
    "tab_update_logs",
    "tab_scan",
    "tab_app_locks",
)
UPGRADE_SQL_PATH = PROJECT_ROOT / "db" / "upgrade" / "one_time_rename.sql"
ROLLBACK_SQL_PATH = PROJECT_ROOT / "db" / "upgrade" / "rollback_rename.sql"
REDUCE_SQL_PATH = PROJECT_ROOT / "db" / "upgrade" / "V004__column_reduction.sql"
REDUCE_ROLLBACK_SQL_PATH = PROJECT_ROOT / "db" / "upgrade" / "V004__column_reduction_rollback.sql"
V005_SQL_PATH = PROJECT_ROOT / "db" / "upgrade" / "V005__naming_and_scan_counters.sql"
V005_ROLLBACK_SQL_PATH = (
    PROJECT_ROOT / "db" / "upgrade" / "V005__naming_and_scan_counters_rollback.sql"
)
BASELINE_PATH = PROJECT_ROOT / "db" / "legacy" / "baseline_v001_v003.json"
MAPPING_PATH = PROJECT_ROOT / "db" / "legacy" / "identifier_mapping.json"
MIGRATIONS_DIR = PROJECT_ROOT / "db" / "legacy"

FINAL_EXPECTED_COLUMN_COUNTS: dict[str, int] = {
    "tab_scan": 13,
    "tab_ftp_files": 20,
    "tab_file_history": 12,
    "tab_file_items": 11,
    "tab_update_logs": 9,
    "tab_app_locks": 9,
}
PRE_V005_EXPECTED_COLUMN_COUNTS: dict[str, int] = {
    "tab_scan": 14,
    "tab_fto_files": 20,
    "tab_file_history": 12,
    "tab_file_items": 11,
    "tab_update_logs": 9,
    "tab_app_locks": 9,
}
PRE_V004_EXPECTED_COLUMN_COUNTS: dict[str, int] = {
    "tab_scan": 19,
    "tab_fto_files": 21,
    "tab_file_history": 12,
    "tab_file_items": 11,
    "tab_update_logs": 11,
    "tab_app_locks": 11,
}


class UpgradePreconditionError(RuntimeError):
    """Raised when a mandatory safety precondition fails before any DDL executes."""


class UpgradeExecutionError(RuntimeError):
    """Raised when DDL execution or post-verification fails after upgrade begins."""


@dataclass(frozen=True)
class UpgradeResult:
    mode: str
    database: str
    backup_file: Path
    pre_counts: dict[str, int]
    post_counts: dict[str, int]
    last_completed_step: str
    pre_status_counts: dict[str, int] = field(default_factory=dict)
    post_status_counts: dict[str, int] = field(default_factory=dict)
    converted_rows: int = 0


_EXPECTED_LEGACY_STATUSES = frozenset(
    {"QUEUED", "RUNNING", "COMPLETED", "FAILED", "HOLD", "SKIPPED"}
)
_EXPECTED_NEW_STATUSES = frozenset(
    {"SCHEDULED", "RUNNING", "COMPLETED", "FAILED", "HOLD", "SKIPPED"}
)
_PRESERVED_OTHER_STATUSES = ("RUNNING", "COMPLETED", "FAILED", "HOLD", "SKIPPED")


def _lf_sha256(text: str) -> str:
    norm = text.replace("\r\n", "\n").replace("\r", "\n")
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()


def find_mysqldump_binary() -> str:
    found = shutil.which("mysqldump")
    if found:
        return found
    for candidate in (
        Path(r"C:\Program Files\MySQL\MySQL Server 8.0\bin\mysqldump.exe"),
        Path(r"C:\Program Files\MySQL\MySQL Server 8.4\bin\mysqldump.exe"),
        Path("/usr/bin/mysqldump"),
    ):
        if candidate.is_file():
            return str(candidate)
    raise UpgradePreconditionError(
        "mysqldump binary not found in PATH or standard MySQL directories"
    )


def build_sanitized_mysqldump_cmd(
    db_cfg: DbConfig,
    backup_file: Path,
    *,
    mysqldump_bin: str | None = None,
) -> list[str]:
    binary = mysqldump_bin or find_mysqldump_binary()
    return [
        binary,
        f"--host={db_cfg.host}",
        f"--port={db_cfg.port}",
        f"--user={db_cfg.user}",
        "--single-transaction",
        "--routines",
        "--triggers",
        "--no-tablespaces",
        f"--result-file={backup_file}",
        db_cfg.database,
    ]


def run_verified_backup(db_cfg: DbConfig, backup_dir: Path) -> Path:
    if not backup_dir.exists():
        backup_dir.mkdir(parents=True, exist_ok=True)
    probe = backup_dir / f".write_probe_{os.getpid()}_{datetime.now(UTC):%Y%m%d%H%M%S}.tmp"
    try:
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
    except OSError as exc:
        raise UpgradePreconditionError(
            f"Backup directory {backup_dir} is not writable: {exc}"
        ) from exc

    ts = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    backup_file = backup_dir / f"{db_cfg.database}_pre_rename_{ts}_{os.getpid()}.sql"
    if backup_file.exists():
        raise UpgradePreconditionError(f"Refusing to overwrite existing backup file: {backup_file}")

    cmd = build_sanitized_mysqldump_cmd(db_cfg, backup_file)
    print("Executing pre-upgrade backup command (credentials passed via MYSQL_PWD):")
    print(" ", " ".join(cmd))

    env = os.environ.copy()
    env["MYSQL_PWD"] = db_cfg.password
    proc = subprocess.run(
        cmd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").replace(db_cfg.password, "***")
        raise UpgradePreconditionError(
            f"mysqldump backup failed (exit={proc.returncode}): {err.strip()}"
        )
    if not backup_file.is_file() or backup_file.stat().st_size == 0:
        raise UpgradePreconditionError(
            f"Backup verification failed: {backup_file} is missing or empty"
        )
    print(f"Verified non-empty backup ({backup_file.stat().st_size} bytes): {backup_file}")
    return backup_file


def _fetch_table_names(cur: Any, db_name: str) -> set[str]:
    cur.execute(
        "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s",
        (db_name,),
    )
    return {str(r[0]) for r in cur.fetchall()}


def _verify_upgrade_preconditions(
    cur: Any,
    db_cfg: DbConfig,
    backup_dir: Path,
    *,
    legacy_no_migrations_table: bool = False,
) -> bool:
    tables = _fetch_table_names(cur, db_cfg.database)
    has_migrations_table = "schema_migrations" in tables
    expected = set(LEGACY_TABLES) | ({"schema_migrations"} if has_migrations_table else set())

    missing_legacy = sorted(set(LEGACY_TABLES) - tables)
    if missing_legacy:
        raise UpgradePreconditionError(f"Missing legacy ONIX table(s): {missing_legacy}")
    if not has_migrations_table:
        if not legacy_no_migrations_table:
            raise UpgradePreconditionError(
                "Missing schema_migrations table required to verify V001..V003 "
                "(pass --legacy-no-migrations-table after verifying legacy baseline structure)"
            )
        logger.warning(
            "WARNING: schema_migrations missing on %s; proceeding under "
            "--legacy-no-migrations-table using structural baseline verification.",
            db_cfg.database,
        )

    unexpected_new = sorted(set(NEW_TABLES) & tables)
    if unexpected_new:
        raise UpgradePreconditionError(
            f"Target renamed table(s) already exist: {unexpected_new}; aborting"
        )
    extra = sorted(tables - expected)
    if extra:
        raise UpgradePreconditionError(
            f"Unexpected table(s) present in {db_cfg.database!r}: {extra}; aborting"
        )

    # Confirm daemon stopped and no RUNNING work
    cur.execute("SELECT status FROM app_locks WHERE lock_name = 'ONIX_GLOBAL_LOCK'")
    lock_row = cur.fetchone()
    if lock_row is None:
        raise UpgradePreconditionError("ONIX_GLOBAL_LOCK row missing from app_locks")
    if str(lock_row[0]) != "RELEASED":
        raise UpgradePreconditionError(
            f"Daemon/worker still holds ONIX_GLOBAL_LOCK (status={lock_row[0]!r}); "
            "stop daemon first"
        )

    cur.execute("SELECT COUNT(*) FROM scan_runs WHERE status = 'RUNNING'")
    running_scans = int(cur.fetchone()[0])
    if running_scans > 0:
        raise UpgradePreconditionError(
            f"{running_scans} scan_runs row(s) still RUNNING; stop daemon before upgrade"
        )

    cur.execute("SELECT COUNT(*) FROM ftp_files WHERE status = 'RUNNING'")
    running_files = int(cur.fetchone()[0])
    if running_files > 0:
        raise UpgradePreconditionError(
            f"{running_files} ftp_files row(s) have status='RUNNING'; aborting"
        )

    # Confirm schema matches V001 + V002 + V003 when schema_migrations is present
    if has_migrations_table:
        cur.execute(
            "SELECT version, filename, checksum, status "
            "FROM schema_migrations ORDER BY version ASC"
        )
        mig_rows = cur.fetchall()
        expected_migs = [
            (1, "V001__core_schema.sql"),
            (2, "V002__audit_fixes.sql"),
            (3, "V003__audit_phase2_fixes.sql"),
        ]
        if [(int(r[0]), str(r[1])) for r in mig_rows] != expected_migs:
            raise UpgradePreconditionError(
                f"schema_migrations versions {[(r[0], r[1], r[3]) for r in mig_rows]} "
                "do not match V001..V003"
            )
        for ver, fname, csum, status in mig_rows:
            if status != "APPLIED":
                raise UpgradePreconditionError(
                    f"Migration V{ver:03d} ({fname}) has non-APPLIED status={status!r}"
                )
            expected_hash = _lf_sha256((MIGRATIONS_DIR / fname).read_text(encoding="utf-8"))
            if csum != expected_hash:
                raise UpgradePreconditionError(
                    f"Checksum mismatch on {fname}: DB={csum}, file={expected_hash}"
                )

    baseline = json.loads(BASELINE_PATH.read_text(encoding="utf-8"))
    expected_cols = [
        (
            c["table_name"],
            int(c["ordinal_position"]),
            c["column_name"].lower(),
            c["column_type"].lower(),
        )
        for c in baseline["columns"]
    ]
    cur.execute(
        "SELECT TABLE_NAME, ORDINAL_POSITION, COLUMN_NAME, COLUMN_TYPE "
        "FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = %s "
        "AND TABLE_NAME <> 'schema_migrations' "
        "ORDER BY TABLE_NAME, ORDINAL_POSITION",
        (db_cfg.database,),
    )
    actual_cols = [
        (str(r[0]), int(r[1]), str(r[2]).lower(), str(r[3]).lower()) for r in cur.fetchall()
    ]
    if actual_cols != expected_cols:
        raise UpgradePreconditionError(
            "Existing schema columns do not match V001..V003 baseline; aborting before DDL"
        )

    # Confirm backup directory writable up front
    if not backup_dir.exists():
        backup_dir.mkdir(parents=True, exist_ok=True)
    probe = backup_dir / f".precheck_probe_{os.getpid()}.tmp"
    try:
        probe.write_text("probe", encoding="utf-8")
        probe.unlink(missing_ok=True)
    except OSError as exc:
        raise UpgradePreconditionError(
            f"Backup location {backup_dir} is not writable: {exc}"
        ) from exc
    return has_migrations_table


def _capture_row_counts(cur: Any, tables: tuple[str, ...]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for t in tables:
        cur.execute(f"SELECT COUNT(*) FROM `{t}`")
        counts[t] = int(cur.fetchone()[0])
    return counts


def _capture_column_counts(cur: Any, table: str, column: str) -> dict[str, int]:
    cur.execute(f"SELECT `{column}`, COUNT(*) FROM `{table}` GROUP BY `{column}`")
    return {str(r[0]): int(r[1]) for r in cur.fetchall()}


def _verify_post_upgrade(
    cur: Any,
    db_name: str,
    pre_counts: dict[str, int],
    pre_status_counts: dict[str, int],
    pre_file_status_counts: dict[str, int],
    *,
    expect_v004_only: bool = False,
) -> tuple[dict[str, int], dict[str, int]]:
    target_tables = V004_NEW_TABLES if expect_v004_only else NEW_TABLES
    target_ftp_table = "tab_fto_files" if expect_v004_only else "tab_ftp_files"
    expected_col_counts = (
        PRE_V005_EXPECTED_COLUMN_COUNTS if expect_v004_only else FINAL_EXPECTED_COLUMN_COUNTS
    )
    table_map = {**TABLE_MAP, "ftp_files": target_ftp_table}

    post_counts = _capture_row_counts(cur, target_tables)
    for old_t, new_t in table_map.items():
        if post_counts[new_t] != pre_counts[old_t]:
            raise UpgradeExecutionError(
                f"Row count mismatch on {old_t} -> {new_t}: "
                f"pre={pre_counts[old_t]}, post={post_counts[new_t]}"
            )

    post_status_counts = _capture_column_counts(cur, target_ftp_table, "STATUS")
    if post_status_counts.get("QUEUED", 0) != 0:
        raise UpgradeExecutionError(
            f"QUEUED rows still remain in {target_ftp_table}.STATUS: {post_status_counts}"
        )
    expected_scheduled = pre_status_counts.get("QUEUED", 0)
    if post_status_counts.get("SCHEDULED", 0) != expected_scheduled:
        raise UpgradeExecutionError(
            f"SCHEDULED count mismatch: expected={expected_scheduled}, "
            f"actual={post_status_counts.get('SCHEDULED', 0)}"
        )
    for st in _PRESERVED_OTHER_STATUSES:
        if post_status_counts.get(st, 0) != pre_status_counts.get(st, 0):
            raise UpgradeExecutionError(
                f"Unexpected change in STATUS={st!r}: "
                f"pre={pre_status_counts.get(st, 0)}, post={post_status_counts.get(st, 0)}"
            )
    post_file_status_counts = _capture_column_counts(cur, target_ftp_table, "FILE_STATUS")
    if expect_v004_only:
        if post_file_status_counts != pre_file_status_counts:
            raise UpgradeExecutionError(
                f"FILE_STATUS counts changed unexpectedly: "
                f"pre={pre_file_status_counts}, post={post_file_status_counts}"
            )
    else:
        if post_file_status_counts.get("QUEUED", 0) != 0:
            raise UpgradeExecutionError(
                f"QUEUED rows still remain in {target_ftp_table}.FILE_STATUS: "
                f"{post_file_status_counts}"
            )
        expected_fs_sched = pre_file_status_counts.get("QUEUED", 0) + pre_file_status_counts.get(
            "SCHEDULED", 0
        )
        if post_file_status_counts.get("SCHEDULED", 0) != expected_fs_sched:
            raise UpgradeExecutionError(
                f"FILE_STATUS SCHEDULED count mismatch: expected={expected_fs_sched}, "
                f"actual={post_file_status_counts.get('SCHEDULED', 0)}"
            )
        for fst in ("DISCOVERED", "DOWNLOADED", "DUPLICATE", "FAILED"):
            if post_file_status_counts.get(fst, 0) != pre_file_status_counts.get(fst, 0):
                raise UpgradeExecutionError(
                    f"Unexpected change in FILE_STATUS={fst!r}: "
                    f"pre={pre_file_status_counts.get(fst, 0)}, "
                    f"post={post_file_status_counts.get(fst, 0)}"
                )

    # Binary uppercase column check
    cur.execute(
        "SELECT TABLE_NAME, COLUMN_NAME "
        "FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
        "AND BINARY COLUMN_NAME <> BINARY UPPER(COLUMN_NAME)",
        (db_name, *target_tables),
    )
    bad_cols = cur.fetchall()
    if bad_cols:
        raise UpgradeExecutionError(f"Non-uppercase columns remain: {bad_cols}")

    # Mandatory ONIX_GLOBAL_LOCK seed row
    cur.execute("SELECT COUNT(*) FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
    if int(cur.fetchone()[0]) != 1:
        raise UpgradeExecutionError("ONIX_GLOBAL_LOCK row missing from tab_app_locks")

    mapping = json.loads(MAPPING_PATH.read_text(encoding="utf-8"))

    # Verify foreign keys, indexes, and CHECK constraints
    if not expect_v004_only:
        expected_fks = {
            info["new_name"]
            for t_fks in mapping["foreign_keys"].values()
            for info in t_fks.values()
        }
        cur.execute(
            "SELECT CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS "
            "WHERE CONSTRAINT_SCHEMA = %s AND CONSTRAINT_TYPE = 'FOREIGN KEY' "
            "AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s)",
            (db_name, *target_tables),
        )
        actual_fks = {str(r[0]) for r in cur.fetchall()}
        if actual_fks != expected_fks:
            raise UpgradeExecutionError(
                f"FK mismatch: expected={sorted(expected_fks)}, actual={sorted(actual_fks)}"
            )

        expected_chks = {
            info["new_name"]
            for t_chks in mapping["check_constraints"].values()
            for info in t_chks.values()
        }
        cur.execute(
            "SELECT CONSTRAINT_NAME FROM information_schema.TABLE_CONSTRAINTS "
            "WHERE CONSTRAINT_SCHEMA = %s AND CONSTRAINT_TYPE = 'CHECK' "
            "AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s)",
            (db_name, *target_tables),
        )
        actual_chks = {str(r[0]) for r in cur.fetchall()}
        if actual_chks != expected_chks:
            raise UpgradeExecutionError(
                f"CHECK mismatch: expected={sorted(expected_chks)}, actual={sorted(actual_chks)}"
            )

        expected_idxs = {
            new_idx for t_idxs in mapping["indexes"].values() for new_idx in t_idxs.values()
        }
        if not expect_v004_only:
            expected_idxs |= {"idx_tab_ftp_files_status_completed", "idx_tab_scan_notif"}
        cur.execute(
            "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS "
            "WHERE TABLE_SCHEMA = %s AND INDEX_NAME <> 'PRIMARY' "
            "AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s)",
            (db_name, *target_tables),
        )
        actual_idxs = {str(r[0]) for r in cur.fetchall()}
        if actual_idxs != expected_idxs:
            raise UpgradeExecutionError(
                f"Index mismatch: expected={sorted(expected_idxs)}, actual={sorted(actual_idxs)}"
            )

    status_chk = "chk_tab_fto_files_status" if expect_v004_only else "chk_tab_ftp_files_status"
    cur.execute(
        "SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS "
        "WHERE CONSTRAINT_SCHEMA = %s AND CONSTRAINT_NAME = %s",
        (db_name, status_chk),
    )
    chk_row = cur.fetchone()
    chk_clause = str(chk_row[0]) if chk_row else ""
    if "SCHEDULED" not in chk_clause or "QUEUED" in chk_clause:
        raise UpgradeExecutionError(
            f"{status_chk} must allow SCHEDULED and exclude QUEUED; got {chk_clause!r}"
        )

    if not expect_v004_only:
        cur.execute(
            "SELECT CHECK_CLAUSE FROM information_schema.CHECK_CONSTRAINTS "
            "WHERE CONSTRAINT_SCHEMA = %s AND CONSTRAINT_NAME = 'chk_tab_ftp_files_file_status'",
            (db_name,),
        )
        fs_row = cur.fetchone()
        fs_clause = str(fs_row[0]) if fs_row else ""
        if "SCHEDULED" not in fs_clause or "QUEUED" in fs_clause:
            raise UpgradeExecutionError(
                f"chk_tab_ftp_files_file_status must use SCHEDULED; got {fs_clause!r}"
            )

    cur.execute(
        "SELECT TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
        "GROUP BY TABLE_NAME",
        (db_name, *target_tables),
    )
    col_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
    if col_counts != expected_col_counts:
        raise UpgradeExecutionError(
            f"Final column count mismatch: expected={expected_col_counts}, actual={col_counts}"
        )

    cur.execute(
        "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
        "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'tab_app_locks' AND CONSTRAINT_NAME = 'PRIMARY'",
        (db_name,),
    )
    pk_cols = [str(r[0]) for r in cur.fetchall()]
    if pk_cols != ["LOCK_NAME"]:
        raise UpgradeExecutionError(
            f"tab_app_locks PRIMARY KEY must be ['LOCK_NAME'], got {pk_cols}"
        )

    return post_counts, post_status_counts


def run_upgrade(
    db_cfg: DbConfig,
    *,
    backup_dir: Path,
    confirm_maintenance: bool,
    legacy_no_migrations_table: bool = False,
    upgrade_sql_path: Path = UPGRADE_SQL_PATH,
) -> UpgradeResult:
    if not confirm_maintenance:
        raise UpgradePreconditionError(
            "Explicit maintenance-mode confirmation required (--confirm-maintenance)"
        )

    step = "init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            _verify_upgrade_preconditions(
                cur,
                db_cfg,
                backup_dir,
                legacy_no_migrations_table=legacy_no_migrations_table,
            )
            step = "prechecks_passed"

            pre_counts = _capture_row_counts(cur, LEGACY_TABLES)
            pre_status_counts = _capture_column_counts(cur, "ftp_files", "status")
            unexpected_st = set(pre_status_counts) - _EXPECTED_LEGACY_STATUSES
            if unexpected_st:
                raise UpgradePreconditionError(
                    f"Unexpected ftp_files.status value(s) found: {sorted(unexpected_st)}"
                )
            pre_file_status_counts = _capture_column_counts(cur, "ftp_files", "file_status")
            step = "row_and_status_counts_captured"
        finally:
            cur.close()
    finally:
        conn.close()

    backup_file = run_verified_backup(db_cfg, backup_dir)
    step = f"backup_verified:{backup_file}"

    statements = split_sql_statements(upgrade_sql_path.read_text(encoding="utf-8"))
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            for idx, stmt in enumerate(statements, start=1):
                cur.execute(stmt)
                step = f"upgrade_sql_stmt_{idx}_of_{len(statements)}"
            conn.commit()

            post_counts, post_status_counts = _verify_post_upgrade(
                cur,
                db_cfg.database,
                pre_counts,
                pre_status_counts,
                pre_file_status_counts,
            )
            step = "post_upgrade_verified_before_drop"

            cur.execute("DROP TABLE IF EXISTS schema_migrations")
            conn.commit()
            step = "schema_migrations_dropped"

            final_tables = _fetch_table_names(cur, db_cfg.database)
            if final_tables != set(NEW_TABLES):
                raise UpgradeExecutionError(
                    f"Final table set mismatch: expected={sorted(NEW_TABLES)}, "
                    f"actual={sorted(final_tables)}"
                )
            step = "completed"
            return UpgradeResult(
                mode="upgrade",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=post_status_counts.get("SCHEDULED", 0),
            )
        except Exception as exc:
            raise UpgradeExecutionError(
                f"Upgrade failed after step={step!r}: {exc}. "
                f"Backup is preserved intact at {backup_file}. "
                "Do NOT re-run blind DDL; inspect DB state or restore from backup via: "
                f"mysql --host={db_cfg.host} --port={db_cfg.port} "
                f"--user={db_cfg.user} {db_cfg.database} < {backup_file}"
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def run_rollback(
    db_cfg: DbConfig,
    *,
    backup_file: Path,
    confirm_maintenance: bool,
    confirm_rollback: bool,
    rollback_sql_path: Path = ROLLBACK_SQL_PATH,
) -> UpgradeResult:
    if not confirm_maintenance or not confirm_rollback:
        raise UpgradePreconditionError(
            "Both --confirm-maintenance and --confirm-rollback are required for rollback"
        )
    if not backup_file.is_file() or backup_file.stat().st_size == 0:
        raise UpgradePreconditionError(
            f"Verified non-empty pre-upgrade backup required at {backup_file} before rollback"
        )

    step = "rollback_init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            tables = _fetch_table_names(cur, db_cfg.database)
            if set(NEW_TABLES) - tables:
                raise UpgradePreconditionError(
                    f"Cannot run identifier rollback; missing table(s): "
                    f"{sorted(set(NEW_TABLES) - tables)}"
                )
            if set(LEGACY_TABLES) & tables:
                raise UpgradePreconditionError(
                    f"Legacy table(s) already present: {sorted(set(LEGACY_TABLES) & tables)}"
                )

            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            lock_row = cur.fetchone()
            if lock_row is None or str(lock_row[0]) != "RELEASED":
                raise UpgradePreconditionError("Daemon/worker still holds lock; stop daemon first")

            cur.execute("SELECT COUNT(*) FROM tab_ftp_files WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError(
                    "tab_ftp_files has RUNNING row(s); aborting rollback"
                )

            pre_counts = _capture_row_counts(cur, NEW_TABLES)
            pre_status_counts = _capture_column_counts(cur, "tab_ftp_files", "STATUS")
            unexpected_st = set(pre_status_counts) - _EXPECTED_NEW_STATUSES
            if unexpected_st:
                raise UpgradePreconditionError(
                    f"Unexpected tab_ftp_files.STATUS value(s) found: {sorted(unexpected_st)}"
                )
            pre_file_status_counts = _capture_column_counts(cur, "tab_ftp_files", "FILE_STATUS")
            step = "rollback_prechecks_passed"

            statements = split_sql_statements(rollback_sql_path.read_text(encoding="utf-8"))
            for idx, stmt in enumerate(statements, start=1):
                cur.execute(stmt)
                step = f"rollback_sql_stmt_{idx}_of_{len(statements)}"
            conn.commit()

            post_counts = _capture_row_counts(cur, LEGACY_TABLES)
            for old_t, new_t in TABLE_MAP.items():
                if post_counts[old_t] != pre_counts[new_t]:
                    raise UpgradeExecutionError(
                        f"Rollback row count mismatch on {new_t} -> {old_t}: "
                        f"pre={pre_counts[new_t]}, post={post_counts[old_t]}"
                    )

            post_status_counts = _capture_column_counts(cur, "ftp_files", "status")
            if post_status_counts.get("SCHEDULED", 0) != 0:
                raise UpgradeExecutionError(
                    f"SCHEDULED rows still remain in ftp_files.status: {post_status_counts}"
                )
            expected_queued = pre_status_counts.get("SCHEDULED", 0)
            if post_status_counts.get("QUEUED", 0) != expected_queued:
                raise UpgradeExecutionError(
                    f"Rollback QUEUED count mismatch: expected={expected_queued}, "
                    f"actual={post_status_counts.get('QUEUED', 0)}"
                )
            for st in _PRESERVED_OTHER_STATUSES:
                if post_status_counts.get(st, 0) != pre_status_counts.get(st, 0):
                    raise UpgradeExecutionError(
                        f"Rollback changed status={st!r}: "
                        f"pre={pre_status_counts.get(st, 0)}, post={post_status_counts.get(st, 0)}"
                    )
            post_file_status_counts = _capture_column_counts(cur, "ftp_files", "file_status")
            expected_fs_queued = pre_file_status_counts.get(
                "SCHEDULED", 0
            ) + pre_file_status_counts.get("QUEUED", 0)
            if post_file_status_counts.get("QUEUED", 0) != expected_fs_queued:
                raise UpgradeExecutionError(
                    f"Rollback file_status QUEUED mismatch: expected={expected_fs_queued}, "
                    f"post={post_file_status_counts}"
                )
            for fst in ("DISCOVERED", "DOWNLOADED", "DUPLICATE", "FAILED"):
                if post_file_status_counts.get(fst, 0) != pre_file_status_counts.get(fst, 0):
                    raise UpgradeExecutionError(
                        f"Rollback altered file_status={fst!r}: "
                        f"pre={pre_file_status_counts}, post={post_file_status_counts}"
                    )

            final_tables = _fetch_table_names(cur, db_cfg.database)
            if final_tables != set(LEGACY_TABLES):
                raise UpgradeExecutionError(
                    f"Unexpected table set after rollback: {sorted(final_tables)}"
                )

            cur.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                "version INT NOT NULL, "
                "filename VARCHAR(255) NOT NULL, "
                "checksum CHAR(64) NOT NULL, "
                "status VARCHAR(20) NOT NULL, "
                "applied_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()), "
                "error_message TEXT NULL, "
                "PRIMARY KEY (version), "
                "CONSTRAINT chk_schema_migrations_status "
                "CHECK (status IN ('STARTED', 'APPLIED', 'FAILED'))"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            )
            for ver, fname in (
                (1, "V001__core_schema.sql"),
                (2, "V002__audit_fixes.sql"),
                (3, "V003__audit_phase2_fixes.sql"),
            ):
                csum = _lf_sha256((MIGRATIONS_DIR / fname).read_text(encoding="utf-8"))
                cur.execute(
                    "INSERT INTO schema_migrations (version, filename, checksum, status) "
                    "VALUES (%s, %s, %s, 'APPLIED') "
                    "ON DUPLICATE KEY UPDATE filename=VALUES(filename), "
                    "checksum=VALUES(checksum), status='APPLIED'",
                    (ver, fname, csum),
                )
            conn.commit()
            step = "rollback_completed"
            return UpgradeResult(
                mode="rollback",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=post_status_counts.get("QUEUED", 0),
            )
        except UpgradePreconditionError:
            raise
        except Exception as exc:
            raise UpgradeExecutionError(
                f"Rollback failed after step={step!r}: {exc}. "
                f"Pre-upgrade backup remains intact at {backup_file} for Path B full restore."
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def run_column_reduction(
    db_cfg: DbConfig,
    *,
    backup_dir: Path,
    confirm_maintenance: bool,
    reduce_sql_path: Path = REDUCE_SQL_PATH,
) -> UpgradeResult:
    """Apply V004 forward column reduction (85 -> 75 columns) on an existing tab_* DB."""
    if not confirm_maintenance:
        raise UpgradePreconditionError(
            "Explicit maintenance-mode confirmation required (--confirm-maintenance)"
        )

    step = "reduce_init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            tables = _fetch_table_names(cur, db_cfg.database)
            if tables != set(V004_NEW_TABLES):
                raise UpgradePreconditionError(
                    f"V004 column reduction requires exact 6 tab_* tables; found {sorted(tables)}"
                )
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            lock_row = cur.fetchone()
            if lock_row is None or str(lock_row[0]) != "RELEASED":
                raise UpgradePreconditionError("Daemon/worker still holds ONIX_GLOBAL_LOCK")
            cur.execute("SELECT COUNT(*) FROM tab_scan WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError("tab_scan has RUNNING row(s); stop daemon first")
            cur.execute("SELECT COUNT(*) FROM tab_fto_files WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError(
                    "tab_fto_files has RUNNING row(s); stop daemon first"
                )

            cur.execute(
                "SELECT TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
                "GROUP BY TABLE_NAME",
                (db_cfg.database, *V004_NEW_TABLES),
            )
            pre_col_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            if pre_col_counts != PRE_V004_EXPECTED_COLUMN_COUNTS:
                raise UpgradePreconditionError(
                    f"V004 precondition failed; expected 85-column schema "
                    f"{PRE_V004_EXPECTED_COLUMN_COUNTS}, got {pre_col_counts}"
                )

            pre_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            pre_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")
            pre_file_status_counts = _capture_column_counts(cur, "tab_fto_files", "FILE_STATUS")
            step = "reduce_prechecks_passed"
        finally:
            cur.close()
    finally:
        conn.close()

    backup_file = run_verified_backup(db_cfg, backup_dir)
    step = f"backup_verified:{backup_file}"

    statements = split_sql_statements(reduce_sql_path.read_text(encoding="utf-8"))
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            for idx, stmt in enumerate(statements, start=1):
                cur.execute(stmt)
                step = f"reduce_sql_stmt_{idx}_of_{len(statements)}"
            conn.commit()

            post_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            if post_counts != pre_counts:
                raise UpgradeExecutionError(
                    f"Row count mismatch after V004: pre={pre_counts}, post={post_counts}"
                )
            post_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")
            if post_status_counts != pre_status_counts:
                raise UpgradeExecutionError(
                    f"STATUS counts changed after V004: "
                    f"pre={pre_status_counts}, post={post_status_counts}"
                )
            _verify_post_upgrade(
                cur,
                db_cfg.database,
                {
                    old_t: pre_counts[new_t]
                    for old_t, new_t in {**TABLE_MAP, "ftp_files": "tab_fto_files"}.items()
                },
                {
                    "QUEUED": pre_status_counts.get("SCHEDULED", 0),
                    **{k: v for k, v in pre_status_counts.items() if k != "SCHEDULED"},
                },
                pre_file_status_counts,
                expect_v004_only=True,
            )
            step = "reduce_completed"
            return UpgradeResult(
                mode="reduce",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=0,
            )
        except Exception as exc:
            raise UpgradeExecutionError(
                f"V004 column reduction failed after step={step!r}: {exc}. "
                f"Verified backup preserved at {backup_file}."
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def run_column_reduction_rollback(
    db_cfg: DbConfig,
    *,
    backup_file: Path,
    confirm_maintenance: bool,
    confirm_rollback: bool,
    rollback_sql_path: Path = REDUCE_ROLLBACK_SQL_PATH,
) -> UpgradeResult:
    """Roll back V004 column reduction (75 -> 85 columns) on a tab_* DB."""
    if not confirm_maintenance or not confirm_rollback:
        raise UpgradePreconditionError(
            "Both --confirm-maintenance and --confirm-rollback are required for rollback"
        )
    if not backup_file.is_file() or backup_file.stat().st_size == 0:
        raise UpgradePreconditionError(
            f"Verified non-empty pre-upgrade backup required at {backup_file}"
        )

    step = "rollback_reduce_init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            tables = _fetch_table_names(cur, db_cfg.database)
            if tables != set(V004_NEW_TABLES):
                raise UpgradePreconditionError(
                    f"V004 rollback requires exact 6 tab_* tables; found {sorted(tables)}"
                )
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            lock_row = cur.fetchone()
            if lock_row is None or str(lock_row[0]) != "RELEASED":
                raise UpgradePreconditionError("Daemon/worker still holds ONIX_GLOBAL_LOCK")
            cur.execute("SELECT COUNT(*) FROM tab_fto_files WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError("tab_fto_files has RUNNING row(s)")

            cur.execute(
                "SELECT TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
                "GROUP BY TABLE_NAME",
                (db_cfg.database, *V004_NEW_TABLES),
            )
            pre_col_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            if pre_col_counts != PRE_V005_EXPECTED_COLUMN_COUNTS:
                raise UpgradePreconditionError(
                    f"V004 rollback requires 75-column schema "
                    f"{PRE_V005_EXPECTED_COLUMN_COUNTS}, got {pre_col_counts}"
                )

            pre_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            pre_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")

            statements = split_sql_statements(rollback_sql_path.read_text(encoding="utf-8"))
            for idx, stmt in enumerate(statements, start=1):
                cur.execute(stmt)
                step = f"rollback_reduce_sql_stmt_{idx}_of_{len(statements)}"
            conn.commit()

            cur.execute(
                "SELECT TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
                "GROUP BY TABLE_NAME",
                (db_cfg.database, *V004_NEW_TABLES),
            )
            post_col_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            if post_col_counts != PRE_V004_EXPECTED_COLUMN_COUNTS:
                raise UpgradeExecutionError(
                    f"Column count mismatch after V004 rollback: "
                    f"expected={PRE_V004_EXPECTED_COLUMN_COUNTS}, actual={post_col_counts}"
                )

            post_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            if post_counts != pre_counts:
                raise UpgradeExecutionError(
                    f"Row count mismatch after V004 rollback: pre={pre_counts}, post={post_counts}"
                )
            post_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")
            step = "rollback_reduce_completed"
            return UpgradeResult(
                mode="rollback-reduce",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=0,
            )
        except UpgradePreconditionError:
            raise
        except Exception as exc:
            raise UpgradeExecutionError(
                f"V004 rollback failed after step={step!r}: {exc}. "
                f"Backup remains intact at {backup_file}."
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def run_v005_upgrade(
    db_cfg: DbConfig,
    *,
    backup_dir: Path,
    confirm_maintenance: bool,
    sql_path: Path = V005_SQL_PATH,
) -> UpgradeResult:
    """Apply V005 (tab_fto_files -> tab_ftp_files, FILE_STATUS SCHEDULED, scan counters)."""
    if not confirm_maintenance:
        raise UpgradePreconditionError(
            "Explicit maintenance-mode confirmation required (--confirm-maintenance)"
        )
    step = "v005_init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            tables = _fetch_table_names(cur, db_cfg.database)
            if tables != set(V004_NEW_TABLES):
                raise UpgradePreconditionError(
                    f"V005 upgrade requires exact 6 V004 tables; found {sorted(tables)}"
                )
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            lock_row = cur.fetchone()
            if lock_row is None or str(lock_row[0]) != "RELEASED":
                raise UpgradePreconditionError("Daemon/worker still holds ONIX_GLOBAL_LOCK")
            cur.execute("SELECT COUNT(*) FROM tab_scan WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError("tab_scan has RUNNING row(s)")
            cur.execute("SELECT COUNT(*) FROM tab_fto_files WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError("tab_fto_files has RUNNING row(s)")
            cur.execute(
                "SELECT TABLE_NAME, COUNT(*) FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME IN (%s, %s, %s, %s, %s, %s) "
                "GROUP BY TABLE_NAME",
                (db_cfg.database, *V004_NEW_TABLES),
            )
            pre_col_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
            if pre_col_counts != PRE_V005_EXPECTED_COLUMN_COUNTS:
                raise UpgradePreconditionError(
                    f"V005 requires 75-col V004 schema {PRE_V005_EXPECTED_COLUMN_COUNTS}, "
                    f"got {pre_col_counts}"
                )
            pre_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            pre_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")
            pre_file_status_counts = _capture_column_counts(cur, "tab_fto_files", "FILE_STATUS")
            step = "v005_prechecks_passed"
        finally:
            cur.close()
    finally:
        conn.close()

    backup_file = run_verified_backup(db_cfg, backup_dir)
    step = f"backup_verified:{backup_file}"
    statements = split_sql_statements(sql_path.read_text(encoding="utf-8"))
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            for idx, stmt in enumerate(statements, start=1):
                cur.execute(stmt)
                step = f"v005_sql_stmt_{idx}_of_{len(statements)}"
            conn.commit()
            v005_pre_map = {**TABLE_MAP}
            post_counts, post_status_counts = _verify_post_upgrade(
                cur,
                db_cfg.database,
                {
                    old_t: pre_counts["tab_fto_files" if new_t == "tab_ftp_files" else new_t]
                    for old_t, new_t in v005_pre_map.items()
                },
                {
                    "QUEUED": pre_status_counts.get("SCHEDULED", 0),
                    **{k: v for k, v in pre_status_counts.items() if k != "SCHEDULED"},
                },
                pre_file_status_counts,
                expect_v004_only=False,
            )
            step = "v005_completed"
            return UpgradeResult(
                mode="v005",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=pre_file_status_counts.get("QUEUED", 0),
            )
        except Exception as exc:
            raise UpgradeExecutionError(
                f"V005 failed after step={step!r}: {exc}. Backup preserved at {backup_file}."
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def run_v005_rollback(
    db_cfg: DbConfig,
    *,
    backup_file: Path,
    confirm_maintenance: bool,
    confirm_rollback: bool,
    rollback_sql_path: Path = V005_ROLLBACK_SQL_PATH,
) -> UpgradeResult:
    """Roll back V005 (74-col tab_ftp_files -> 75-col tab_fto_files)."""
    if not confirm_maintenance or not confirm_rollback:
        raise UpgradePreconditionError(
            "Both --confirm-maintenance and --confirm-rollback are required for rollback"
        )
    if not backup_file.is_file() or backup_file.stat().st_size == 0:
        raise UpgradePreconditionError(f"Verified backup required at {backup_file}")
    step = "rollback_v005_init"
    conn = create_direct_connection(db_cfg)
    try:
        cur = conn.cursor()
        try:
            tables = _fetch_table_names(cur, db_cfg.database)
            if tables != set(NEW_TABLES):
                raise UpgradePreconditionError(
                    f"V005 rollback requires exact 6 V005 tables; found {sorted(tables)}"
                )
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            lock_row = cur.fetchone()
            if lock_row is None or str(lock_row[0]) != "RELEASED":
                raise UpgradePreconditionError("Daemon/worker still holds ONIX_GLOBAL_LOCK")
            cur.execute("SELECT COUNT(*) FROM tab_ftp_files WHERE STATUS = 'RUNNING'")
            if int(cur.fetchone()[0]) > 0:
                raise UpgradePreconditionError("tab_ftp_files has RUNNING row(s)")
            pre_counts = _capture_row_counts(cur, NEW_TABLES)
            pre_status_counts = _capture_column_counts(cur, "tab_ftp_files", "STATUS")
            pre_fs_counts = _capture_column_counts(cur, "tab_ftp_files", "FILE_STATUS")
            for idx, stmt in enumerate(
                split_sql_statements(rollback_sql_path.read_text(encoding="utf-8")), start=1
            ):
                cur.execute(stmt)
                step = f"rollback_v005_stmt_{idx}"
            conn.commit()
            post_counts = _capture_row_counts(cur, V004_NEW_TABLES)
            post_status_counts = _capture_column_counts(cur, "tab_fto_files", "STATUS")
            step = "rollback_v005_completed"
            return UpgradeResult(
                mode="rollback-v005",
                database=db_cfg.database,
                backup_file=backup_file,
                pre_counts=pre_counts,
                post_counts=post_counts,
                last_completed_step=step,
                pre_status_counts=pre_status_counts,
                post_status_counts=post_status_counts,
                converted_rows=pre_fs_counts.get("SCHEDULED", 0),
            )
        except UpgradePreconditionError:
            raise
        except Exception as exc:
            raise UpgradeExecutionError(
                f"V005 rollback failed after step={step!r}: {exc}. "
                f"Backup preserved at {backup_file}."
            ) from exc
        finally:
            cur.close()
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    load_env()
    parser = argparse.ArgumentParser(
        description="Controlled schema upgrade, V004/V005 migrations, and rollback."
    )
    parser.add_argument("--confirm-maintenance", action="store_true")
    parser.add_argument("--backup-dir", type=Path, default=PROJECT_ROOT / "backups")
    parser.add_argument(
        "--mode",
        choices=("upgrade", "rollback", "reduce", "rollback-reduce", "v005", "rollback-v005"),
        default=None,
    )
    parser.add_argument("--rollback", action="store_true")
    parser.add_argument("--confirm-rollback", action="store_true")
    parser.add_argument("--legacy-no-migrations-table", action="store_true")
    parser.add_argument("--backup-file", type=Path, default=None)
    args = parser.parse_args(argv)

    mode = args.mode or ("rollback" if args.rollback else "upgrade")
    db_cfg = DbConfig.from_env(prefer_migrator=True)
    try:
        if mode == "rollback":
            if args.backup_file is None:
                raise UpgradePreconditionError(
                    "--backup-file pointing to verified pre-upgrade dump is required for rollback"
                )
            res = run_rollback(
                db_cfg,
                backup_file=args.backup_file,
                confirm_maintenance=args.confirm_maintenance,
                confirm_rollback=args.confirm_rollback,
            )
        elif mode == "reduce":
            res = run_column_reduction(
                db_cfg,
                backup_dir=args.backup_dir,
                confirm_maintenance=args.confirm_maintenance,
            )
        elif mode == "rollback-reduce":
            if args.backup_file is None:
                raise UpgradePreconditionError(
                    "--backup-file pointing to verified pre-upgrade dump is required for rollback"
                )
            res = run_column_reduction_rollback(
                db_cfg,
                backup_file=args.backup_file,
                confirm_maintenance=args.confirm_maintenance,
                confirm_rollback=args.confirm_rollback,
            )
        elif mode == "v005":
            res = run_v005_upgrade(
                db_cfg,
                backup_dir=args.backup_dir,
                confirm_maintenance=args.confirm_maintenance,
            )
        elif mode == "rollback-v005":
            if args.backup_file is None:
                raise UpgradePreconditionError(
                    "--backup-file pointing to verified pre-upgrade dump is required for rollback"
                )
            res = run_v005_rollback(
                db_cfg,
                backup_file=args.backup_file,
                confirm_maintenance=args.confirm_maintenance,
                confirm_rollback=args.confirm_rollback,
            )
        else:
            res = run_upgrade(
                db_cfg,
                backup_dir=args.backup_dir,
                confirm_maintenance=args.confirm_maintenance,
                legacy_no_migrations_table=args.legacy_no_migrations_table,
            )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        json.dumps(
            {
                "mode": res.mode,
                "database": res.database,
                "backup_file": str(res.backup_file),
                "pre_counts": res.pre_counts,
                "post_counts": res.post_counts,
                "pre_status_counts": res.pre_status_counts,
                "post_status_counts": res.post_status_counts,
                "converted_rows": res.converted_rows,
                "last_completed_step": res.last_completed_step,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
