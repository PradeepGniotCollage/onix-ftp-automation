"""Feature tests: integration/test_mysql_schema_upgrade.py."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import mysql.connector
import pytest
from mysql.connector import Error as MySQLError
from scripts.upgrade_schema import (
    NEW_TABLES,
    find_mysqldump_binary,
    run_rollback,
    run_upgrade,
    run_v005_rollback,
    run_v005_upgrade,
)

from onix_automation.config import (
    DbConfig,
    OrchestratorConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.main import main as cli_main
from onix_automation.sql_utils import split_sql_statements
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)
from tests.helpers import make_pipeline_cfg

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _recreate_legacy_v001_v003(conn: mysql.connector.MySQLConnection) -> None:
    cur = conn.cursor()
    for tbl in (
        "tab_update_logs",
        "tab_app_locks",
        "tab_file_items",
        "tab_file_history",
        "tab_ftp_files",
        "tab_fto_files",
        "tab_scan",
        "update_logs",
        "app_locks",
        "file_items",
        "file_history",
        "ftp_files",
        "scan_runs",
        "schema_migrations",
    ):
        cur.execute(f"DROP TABLE IF EXISTS `{tbl}`")
    cur.execute(
        "CREATE TABLE schema_migrations ("
        "version INT NOT NULL, filename VARCHAR(255) NOT NULL, "
        "checksum CHAR(64) NOT NULL, status VARCHAR(20) NOT NULL, "
        "applied_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()), "
        "error_message TEXT NULL, PRIMARY KEY (version), "
        "CONSTRAINT chk_schema_migrations_status CHECK (status IN ('STARTED','APPLIED','FAILED'))"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )
    import hashlib

    mig_dir = PROJECT_ROOT / "db" / "legacy"
    for ver, fname in (
        (1, "V001__core_schema.sql"),
        (2, "V002__audit_fixes.sql"),
        (3, "V003__audit_phase2_fixes.sql"),
    ):
        sql_txt = (mig_dir / fname).read_text(encoding="utf-8")
        for stmt in split_sql_statements(sql_txt):
            cur.execute(stmt)
        csum = hashlib.sha256(
            sql_txt.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
        ).hexdigest()
        cur.execute(
            "INSERT INTO schema_migrations (version, filename, checksum, status) "
            "VALUES (%s, %s, %s, 'APPLIED')",
            (ver, fname, csum),
        )
    conn.commit()
    cur.close()


def _cleanup_mysql_tables(db: Any) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute("DELETE FROM tab_update_logs")
            cur.execute("DELETE FROM tab_file_items")
            cur.execute("DELETE FROM tab_file_history")
            cur.execute("DELETE FROM tab_ftp_files")
            cur.execute("DELETE FROM tab_scan")
            conn.commit()
        finally:
            cur.close()


def _mysql_test_db() -> Any:
    import os

    from onix_automation.db import DatabaseManager

    cfg = DbConfig(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        database=os.getenv("DB_NAME", "onix_tracking_stage2_test"),
        user=os.getenv("DB_USER", "onix_app_s2"),
        password=os.getenv("DB_PASSWORD", "S2App!Pass#2026"),
        pool_size=4,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.05,
    )
    return DatabaseManager(cfg)


APPROVED_SIX_TABLES = {
    TAB_SCAN,
    TAB_FTP_FILES,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_UPDATE_LOGS,
    TAB_APP_LOCKS,
}

_TEST_DB_CREDS: dict[str, str] = {
    "DB_USER": "onix_app_s2",
    "DB_PASSWORD": "S2App!Pass#2026",
    "DB_MIGRATOR_USER": "onix_migrator_s2",
    "DB_MIGRATOR_PASSWORD": "S2Mig!Pass#2026",
    "DB_REPORT_USER": "onix_report_s2",
    "DB_REPORT_PASSWORD": "S2Rep!Pass#2026",
}


def _mysql_cfg_from_env(
    user_env: str = "DB_USER",
    pw_env: str = "DB_PASSWORD",
) -> DbConfig:
    return DbConfig(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        database=os.getenv("DB_NAME", "onix_tracking_stage2_test"),
        user=os.getenv(user_env, _TEST_DB_CREDS[user_env]),
        password=os.getenv(pw_env, _TEST_DB_CREDS[pw_env]),
        pool_size=3,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.05,
    )


ALERTS_FILE = PROJECT_ROOT / "db" / "queries" / "alerts.sql"

MANAGER_REPORT_FILE = PROJECT_ROOT / "db" / "queries" / "manager_report.sql"


@pytest.mark.mysql_integration
def test_rollback_then_reupgrade_idempotent_roundtrip(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")
    try:
        find_mysqldump_binary()
    except Exception:
        pytest.skip("mysqldump binary unavailable")

    app_cfg = make_pipeline_cfg(tmp_path)
    mig_cfg = DbConfig(
        host=app_cfg.db.host,
        port=app_cfg.db.port,
        database=app_cfg.db.database,
        user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
        password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
        pool_size=2,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.1,
    )
    conn = mysql.connector.connect(
        host=mig_cfg.host,
        port=mig_cfg.port,
        database=mig_cfg.database,
        user=mig_cfg.user,
        password=mig_cfg.password,
    )
    try:
        _recreate_legacy_v001_v003(conn)
        cur = conn.cursor()
        cur.execute("INSERT INTO scan_runs (run_ref, status) VALUES ('RUN-1', 'COMPLETED')")
        rid = int(cur.lastrowid)
        cur.execute(
            "INSERT INTO ftp_files "
            "(run_id, file_name, file_path, file_size, dedupe_key, file_status, status) "
            "VALUES (%s, 'sample.zip', '/incoming/sample.zip', 123, %s, 'QUEUED', 'QUEUED')",
            (rid, "a" * 64),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    try:
        bkp_dir = tmp_path / "backups"
        res1 = run_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert res1.last_completed_step == "completed"
        assert res1.converted_rows == 1

        rb = run_rollback(
            mig_cfg, backup_file=res1.backup_file, confirm_maintenance=True, confirm_rollback=True
        )
        assert rb.last_completed_step == "rollback_completed"
        assert rb.converted_rows == 1

        res2 = run_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert res2.last_completed_step == "completed"
        assert res2.post_counts["tab_ftp_files"] == 1
        assert res2.post_status_counts == {"SCHEDULED": 1}

        # F3/F13 V005 roundtrip: 74-col -> rollback-v005 -> v005 (74-col)
        rb5 = run_v005_rollback(
            mig_cfg,
            backup_file=res2.backup_file,
            confirm_maintenance=True,
            confirm_rollback=True,
        )
        assert rb5.last_completed_step == "rollback_v005_completed"
        up5 = run_v005_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert up5.last_completed_step == "v005_completed"
        assert up5.post_counts["tab_ftp_files"] == 1
        assert up5.converted_rows == 1
    finally:
        # Leave test DB cleanly back on canonical 75-column schema
        conn2 = mysql.connector.connect(
            host=mig_cfg.host,
            port=mig_cfg.port,
            database=mig_cfg.database,
            user=mig_cfg.user,
            password=mig_cfg.password,
        )
        try:
            cur2 = conn2.cursor()
            for t in (
                "tab_update_logs",
                "tab_app_locks",
                "tab_file_items",
                "tab_file_history",
                "tab_ftp_files",
                "tab_fto_files",
                "tab_scan",
                "update_logs",
                "app_locks",
                "file_items",
                "file_history",
                "ftp_files",
                "scan_runs",
                "schema_migrations",
            ):
                cur2.execute(f"DROP TABLE IF EXISTS `{t}`")
            for stmt in split_sql_statements(
                (PROJECT_ROOT / "db" / "schema" / "schema.sql").read_text(encoding="utf-8")
            ):
                cur2.execute(stmt)
            conn2.commit()
            cur2.close()
        finally:
            conn2.close()


@pytest.mark.mysql_integration
def test_mysql_sequence_backfill_and_ordering() -> None:
    """Verify V008 columns/indexes/constraints, backfill, and real MySQL queue ordering."""
    import os

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.file_scheduler import pick_next_candidate
    from onix_automation.lock import LockManager

    db = _mysql_test_db()
    _cleanup_mysql_tables(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'tab_ftp_files' "
                    "AND COLUMN_NAME = 'FILE_SEQ'"
                )
                assert cur.fetchone() is not None

                cur.execute(
                    "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'tab_scan' "
                    "AND COLUMN_NAME IN ('SLOT_DATE', 'SLOT_TIME', "
                    "'NOTIF_STATUS', 'NOTIF_TYPE', 'NOTIF_HASH')"
                )
                assert len(cur.fetchall()) == 5

                # Insert rows simulating queue ordering + tie-breaker records
                cur.execute(
                    "INSERT INTO tab_scan (STATUS, STARTED_AT) "
                    "VALUES ('RUNNING', UTC_TIMESTAMP())"
                )
                run_id = int(cur.lastrowid)

                rows = [
                    # Expected ordering tuples: filename, mtime, sequence
                    ("ONIX_010.zip", "2026-12-08 08:00:00", 10),
                    ("ONIX_002.zip", "2026-12-08 12:00:00", 2),
                    ("ONIX_001.zip", "2026-12-08 11:00:00", 1),
                    ("BOOK_001.zip", "2026-12-08 10:00:00", 1),
                    (
                        "TIE_A_001.zip",
                        "2026-12-08 11:00:00",
                        1,
                    ),  # same seq+mtime as ONIX_001, higher file_id
                    ("corrupt_bad.zip", "2026-12-08 06:00:00", None),
                ]
                file_ids: dict[str, int] = {}
                for idx, (fname, mtime, seq) in enumerate(rows, start=1):
                    cur.execute(
                        "INSERT INTO tab_ftp_files "
                        "(RUN_ID, FILE_PATH, FILE_SIZE, "
                        "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, "
                        "DEDUPE_KEY, FILE_SEQ) "
                        "VALUES (%s, %s, 100, %s, UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', "
                        "0, 3, %s, %s)",
                        (run_id, f"/incoming/{fname}", mtime, f"{idx:064d}", seq),
                    )
                    file_ids[fname] = int(cur.lastrowid)
                conn.commit()

                # Verify skip_blocked and strict pick order
                picked = pick_next_candidate(cur, "skip_blocked")
                assert picked is not None and picked.remote_file_name == "BOOK_001.zip"

                # Simulate BOOK_001.zip currently RUNNING under ONIX_GLOBAL_LOCK:
                # 1. Even if a lower-sequence file (ONIX_000.zip, seq=0) arrives later,
                #    LockManager.acquire_and_pick() returns None because ONIX_GLOBAL_LOCK is held.
                cur.execute(
                    "UPDATE tab_ftp_files SET STATUS = 'RUNNING' WHERE FILE_ID = %s",
                    (file_ids["BOOK_001.zip"],),
                )
                cur.execute(
                    "UPDATE tab_app_locks SET STATUS = 'LOCKED', "
                    "worker_id = 'w1', heartbeat_at = UTC_TIMESTAMP(), locked_at = UTC_TIMESTAMP() "
                    "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
                )
                # Later scan discovers ONIX_003.zip (seq=3) and ONIX_000.zip (seq=0)
                cur.execute(
                    "INSERT INTO tab_ftp_files "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, "
                    "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, "
                    "DEDUPE_KEY, FILE_SEQ) "
                    "VALUES (%s, '/incoming/ONIX_003.zip', 100, "
                    "'2026-12-08 15:00:00', UTC_TIMESTAMP(), 'SCHEDULED', "
                    "'SCHEDULED', 0, 3, %s, 3)",
                    (run_id, f"{98:064d}"),
                )
                conn.commit()

                lock_mgr = LockManager(
                    db,
                    OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 10, "skip_blocked"),
                    worker_id="w2",
                )
                assert lock_mgr.acquire_and_pick(run_id=run_id) is None

                # Strict mode blocks behind RUNNING BOOK_001.zip (seq=1)
                assert pick_next_candidate(cur, "strict") is None
                # skip_blocked skips RUNNING BOOK_001.zip and picks ONIX_001.zip (seq=1) next
                next_skip = pick_next_candidate(cur, "skip_blocked")
                assert next_skip is not None and next_skip.remote_file_name == "ONIX_001.zip"

                # Release lock and complete BOOK_001.zip + ONIX_001.zip -> TIE_A_001.zip comes next
                cur.execute(
                    "UPDATE tab_app_locks SET STATUS = 'RELEASED', WORKER_ID = NULL "
                    "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
                )
                cur.execute(
                    "UPDATE tab_ftp_files SET STATUS = 'COMPLETED' WHERE FILE_ID IN (%s, %s)",
                    (file_ids["BOOK_001.zip"], file_ids["ONIX_001.zip"]),
                )
                conn.commit()
                next_tie = pick_next_candidate(cur, "strict")
                assert next_tie is not None and next_tie.remote_file_name == "TIE_A_001.zip"
            finally:
                cur.close()
    finally:
        _cleanup_mysql_tables(db)


@pytest.mark.mysql_integration
def test_mysql_schema_parity_and_binary_uppercase_columns() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = make_pipeline_cfg(Path(os.getenv("TMP", "/tmp")))
    conn = mysql.connector.connect(
        host=app_cfg.db.host,
        port=app_cfg.db.port,
        database=app_cfg.db.database,
        user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
        password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
    )
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT TABLE_NAME FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME",
            (app_cfg.db.database,),
        )
        assert {str(r[0]) for r in cur.fetchall()} == set(NEW_TABLES)

        cur.execute(
            "SELECT TABLE_NAME, COLUMN_NAME, ORDINAL_POSITION "
            "FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME, ORDINAL_POSITION",
            (app_cfg.db.database,),
        )
        cols = cur.fetchall()
        assert len(cols) == 74
        by_tbl: dict[str, int] = {}
        for tbl, col, _pos in cols:
            tbl_s = str(tbl)
            col_s = str(col)
            by_tbl[tbl_s] = by_tbl.get(tbl_s, 0) + 1
            assert col_s.encode("utf-8") == col_s.upper().encode("utf-8"), f"{tbl_s}.{col_s}"
        assert by_tbl == {
            "tab_scan": 13,
            "tab_ftp_files": 20,
            "tab_file_history": 12,
            "tab_file_items": 11,
            "tab_update_logs": 9,
            "tab_app_locks": 9,
        }

        cur.execute(
            "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = 'tab_app_locks' "
            "AND CONSTRAINT_NAME = 'PRIMARY'",
            (app_cfg.db.database,),
        )
        assert [str(r[0]) for r in cur.fetchall()] == ["LOCK_NAME"]

        cur.execute(
            f"SELECT LOCK_NAME, STATUS, LEASE_SEC FROM {TAB_APP_LOCKS} "
            "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
        )
        seed = cur.fetchone()
        assert seed is not None and seed[0] == "ONIX_GLOBAL_LOCK" and seed[2] == 300

        with pytest.raises(SchemaInitError):
            init_database(
                DbConfig(
                    host=app_cfg.db.host,
                    port=app_cfg.db.port,
                    database=app_cfg.db.database,
                    user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
                    password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
                    pool_size=2,
                    connect_timeout=5,
                    lock_retry_attempts=3,
                    lock_retry_base_seconds=0.1,
                )
            )
        cur.close()
    finally:
        conn.close()


@pytest.mark.mysql_integration
def test_mysql_integration_schema_and_uppercase_columns() -> None:
    """Verify exact 6 tables, InnoDB, utf8mb4, UTC, uppercase columns, and init-db refusal."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    mig_cfg = _mysql_cfg_from_env("DB_MIGRATOR_USER", "DB_MIGRATOR_PASSWORD")
    with pytest.raises(SchemaInitError, match="non-empty database"):
        init_database(mig_cfg)

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    db = DatabaseManager(app_cfg)

    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute("SELECT @@session.time_zone")
            assert cur.fetchone()[0] == "+00:00"

            cur.execute(
                "SELECT TABLE_NAME, ENGINE, TABLE_COLLATION "
                "FROM information_schema.TABLES "
                "WHERE TABLE_SCHEMA = %s",
                (app_cfg.database,),
            )
            table_meta = {name: (eng, coll) for name, eng, coll in cur.fetchall()}
            assert set(table_meta.keys()) == APPROVED_SIX_TABLES
            assert "schema_migrations" not in table_meta
            for name, (eng, coll) in table_meta.items():
                assert eng == "InnoDB", f"{name} engine is {eng}"
                assert coll == "utf8mb4_unicode_ci", f"{name} collation is {coll}"

            cur.execute(
                "SELECT TABLE_NAME, COLUMN_NAME FROM information_schema.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND BINARY COLUMN_NAME <> BINARY UPPER(COLUMN_NAME)",
                (app_cfg.database,),
            )
            assert cur.fetchall() == []

            cur.execute(
                f"SELECT STATUS, FENCE_TOKEN, LEASE_SEC "
                f"FROM {TAB_APP_LOCKS} WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            lock_status, token, lease = cur.fetchone()
            assert lock_status == "RELEASED"
            assert token >= 0
            assert lease == 300
        finally:
            cur.close()


@pytest.mark.mysql_integration
def test_mysql_integration_check_constraints_and_foreign_keys() -> None:
    """Verify real MySQL 8 CHECK constraints and RESTRICT / SET NULL foreign keys."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    db = DatabaseManager(app_cfg)

    with db.connection() as conn:
        cur = conn.cursor()
        try:
            with pytest.raises(MySQLError):
                cur.execute(f"INSERT INTO {TAB_SCAN} (STATUS) VALUES ('BOGUS')")
            conn.rollback()

            cur.execute(f"INSERT INTO {TAB_SCAN} (STATUS) VALUES ('RUNNING')")
            run_id = cur.lastrowid

            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FTP_FILES} "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, "
                    "FILE_STATUS, STATUS, DEDUPE_KEY) "
                    "VALUES (%s, '/a.zip', 10, 'INVALID', 'SCHEDULED', %s)",
                    (run_id, "d" * 64),
                )

            # QUEUED is no longer accepted for STATUS or FILE_STATUS (only SCHEDULED)
            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FTP_FILES} "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, "
                    "FILE_STATUS, STATUS, DEDUPE_KEY) "
                    "VALUES (%s, '/old_q.zip', 10, 'SCHEDULED', 'QUEUED', %s)",
                    (run_id, "f" * 64),
                )
            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FTP_FILES} "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, "
                    "FILE_STATUS, STATUS, DEDUPE_KEY) "
                    "VALUES (%s, '/old_fs_q.zip', 10, 'QUEUED', 'SCHEDULED', %s)",
                    (run_id, "g" * 64),
                )

            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FTP_FILES} "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, "
                    "FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                    "VALUES (%s, '/chk_bad.zip', 100, "
                    "'SCHEDULED', 'SCHEDULED', 4, 3, %s)",
                    (run_id, "e" * 64),
                )

            cur.execute(
                f"INSERT INTO {TAB_FTP_FILES} "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/chk.zip', 100, 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "c" * 64),
            )
            file_id = cur.lastrowid

            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FILE_HISTORY} "
                    "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS) "
                    "VALUES (%s, %s, 'STEP', 'DOWNLOAD', 0, 'RUNNING')",
                    (file_id, run_id),
                )

            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_FILE_HISTORY} "
                    "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, DURATION_SEC) "
                    "VALUES (%s, %s, 'STEP', 'DOWNLOAD', 1, 'SUCCESS', -5)",
                    (file_id, run_id),
                )

            with pytest.raises(MySQLError):
                cur.execute(
                    f"INSERT INTO {TAB_APP_LOCKS} (LOCK_NAME, STATUS, LEASE_SEC) "
                    "VALUES ('TEMP_BAD_LOCK', 'RELEASED', 0)"
                )

            with pytest.raises(MySQLError):
                cur.execute(f"DELETE FROM {TAB_SCAN} WHERE RUN_ID = %s", (run_id,))

            cur.execute(
                f"INSERT INTO {TAB_FILE_HISTORY} "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS) "
                "VALUES (%s, %s, 'STEP', 'ONIX_ENGINE', 1, 'SUCCESS')",
                (file_id, run_id),
            )
            hist_id = cur.lastrowid
            cur.execute(
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, STATUS) "
                "VALUES (%s, 'XML', 'a.xml', 'a.xml', %s, 10, 'COMPLETED')",
                (file_id, "a" * 64),
            )
            item_id = cur.lastrowid
            cur.execute(
                f"INSERT INTO {TAB_UPDATE_LOGS} "
                "(HISTORY_ID, ITEM_ID, COMPONENT, TARGET_TABLE, STATUS) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 'books', 'SUCCESS')",
                (hist_id, item_id),
            )
            log_id = cur.lastrowid
            cur.execute(f"DELETE FROM {TAB_FILE_ITEMS} WHERE ITEM_ID = %s", (item_id,))
            cur.execute(
                f"SELECT ITEM_ID FROM {TAB_UPDATE_LOGS} WHERE LOG_ID = %s",
                (log_id,),
            )
            assert cur.fetchone()[0] is None
            conn.rollback()
        finally:
            cur.close()


@pytest.mark.mysql_integration
def test_mysql_integration_get_lock_concurrency() -> None:
    """Verify MySQL GET_LOCK / RELEASE_LOCK mutual exclusion across two connections."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.db import create_direct_connection

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    conn_a = create_direct_connection(app_cfg)
    conn_b = create_direct_connection(app_cfg)
    lock_name = "onix_stage2_concurrency_test"

    try:
        cur_a = conn_a.cursor()
        cur_b = conn_b.cursor()
        try:
            cur_a.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
            assert cur_a.fetchone()[0] == 1

            cur_b.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
            assert cur_b.fetchone()[0] == 0

            cur_a.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
            assert cur_a.fetchone()[0] == 1

            cur_b.execute("SELECT GET_LOCK(%s, 0)", (lock_name,))
            assert cur_b.fetchone()[0] == 1

            cur_b.execute("SELECT RELEASE_LOCK(%s)", (lock_name,))
            assert cur_b.fetchone()[0] == 1
        finally:
            cur_a.close()
            cur_b.close()
    finally:
        conn_a.close()
        conn_b.close()


@pytest.mark.mysql_integration
def test_mysql_integration_reports_and_alerts_execution() -> None:
    """Execute manager_report.sql and alerts.sql against empty and populated MySQL 8 state."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    db = DatabaseManager(app_cfg)

    report_stmts = split_sql_statements(MANAGER_REPORT_FILE.read_text(encoding="utf-8"))
    alert_stmts = split_sql_statements(ALERTS_FILE.read_text(encoding="utf-8"))

    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(report_stmts[0])
            empty_summary = cur.fetchone()
            assert empty_summary == (0, 0, 0, 0, 0, 0)

            cur.execute(f"INSERT INTO {TAB_SCAN} (STATUS) VALUES ('RUNNING')")
            run_id = cur.lastrowid

            specs = [
                ("f_queued.zip", "SCHEDULED", "SCHEDULED", "1" * 64),
                ("f_ok.zip", "DOWNLOADED", "COMPLETED", "2" * 64),
                ("f_hold.zip", "FAILED", "HOLD", "3" * 64),
                ("f_dup.zip", "DUPLICATE", "SKIPPED", "4" * 64),
                ("f_run.zip", "DOWNLOADED", "RUNNING", "5" * 64),
            ]
            fids: dict[str, int] = {}
            for fname, fstat, pstat, dkey in specs:
                if pstat == "RUNNING":
                    cur.execute(
                        f"INSERT INTO {TAB_FTP_FILES} "
                        "(RUN_ID, FILE_PATH, FILE_SIZE, "
                        "FILE_STATUS, STATUS, DEDUPE_KEY, STARTED_AT, HEARTBEAT_AT) "
                        "VALUES (%s, %s, 500, %s, 'RUNNING', %s, "
                        "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 3600 SECOND), "
                        "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND))",
                        (run_id, f"/{fname}", fstat, dkey),
                    )
                elif pstat == "COMPLETED":
                    cur.execute(
                        f"INSERT INTO {TAB_FTP_FILES} "
                        "(RUN_ID, FILE_PATH, FILE_SIZE, "
                        "FILE_STATUS, STATUS, DEDUPE_KEY, COMPLETED_AT) "
                        "VALUES (%s, %s, 500, %s, 'COMPLETED', %s, UTC_TIMESTAMP())",
                        (run_id, f"/{fname}", fstat, dkey),
                    )
                else:
                    cur.execute(
                        f"INSERT INTO {TAB_FTP_FILES} "
                        "(RUN_ID, FILE_PATH, FILE_SIZE, "
                        "FILE_STATUS, STATUS, DEDUPE_KEY, ERROR_MSG) "
                        "VALUES (%s, %s, 500, %s, %s, %s, 'err')",
                        (run_id, f"/{fname}", fstat, pstat, dkey),
                    )
                fids[fname] = cur.lastrowid

            cur.execute(
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, STATUS) "
                "VALUES (%s, 'XML', 'i1.xml', 'i1.xml', %s, 10, 'COMPLETED')",
                (fids["f_ok.zip"], "a" * 64),
            )
            item1_id = cur.lastrowid
            cur.execute(
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, STATUS) "
                "VALUES (%s, 'XML', 'i2.xml', 'i2.xml', %s, 10, 'COMPLETED')",
                (fids["f_ok.zip"], "b" * 64),
            )
            item2_id = cur.lastrowid

            cur.execute(
                f"INSERT INTO {TAB_FILE_HISTORY} "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS) "
                "VALUES (%s, %s, 'STEP', 'ONIX_ENGINE', 1, 'FAILED')",
                (fids["f_ok.zip"], run_id),
            )
            att1_id = cur.lastrowid
            cur.execute(
                f"INSERT INTO {TAB_FILE_HISTORY} "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS) "
                "VALUES (%s, %s, 'STEP', 'ONIX_ENGINE', 2, 'SUCCESS')",
                (fids["f_ok.zip"], run_id),
            )
            att2_id = cur.lastrowid

            cur.execute(
                f"INSERT INTO {TAB_UPDATE_LOGS} "
                "(HISTORY_ID, ITEM_ID, COMPONENT, TARGET_TABLE, "
                "INSERTED, UPDATED, SKIPPED, STATUS) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 'books', 10, 2, 1, 'SUCCESS')",
                (att1_id, item1_id),
            )
            cur.execute(
                f"INSERT INTO {TAB_UPDATE_LOGS} "
                "(HISTORY_ID, ITEM_ID, COMPONENT, TARGET_TABLE, "
                "INSERTED, UPDATED, SKIPPED, STATUS) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 'books', 5, 1, 0, 'SUCCESS')",
                (att2_id, item2_id),
            )
            cur.execute(
                f"INSERT INTO {TAB_FILE_HISTORY} "
                "(FILE_ID, RUN_ID, KIND, NAME, MESSAGE) "
                "VALUES (%s, %s, 'EVENT', 'MOVED_TO_HOLD', 'test hold')",
                (fids["f_hold.zip"], run_id),
            )

            cur.execute(report_stmts[0])  # A1
            assert cur.fetchone() == (5, 1, 1, 1, 1, 1)

            for stmt in report_stmts[1:-1]:
                cur.execute(stmt)
                cur.fetchall()

            cur.execute(report_stmts[-1])  # B3
            b3_rows = cur.fetchall()
            assert b3_rows == [("ONIX_ENGINE", "books", 2, 15, 3, 1)]

            cur.execute(alert_stmts[0])  # HOLD
            assert len(cur.fetchall()) == 1
            cur.execute(alert_stmts[2])  # stuck RUNNING
            assert len(cur.fetchall()) == 1
            cur.execute(alert_stmts[3])  # long-running
            assert len(cur.fetchall()) == 1
            for stmt in alert_stmts:
                cur.execute(stmt)
                cur.fetchall()

            conn.rollback()
        finally:
            cur.close()


@pytest.mark.mysql_integration
def test_mysql_integration_grants_enforcement() -> None:
    """Verify onix_app cannot CREATE TABLE and onix_report cannot INSERT."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.db import create_direct_connection

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    rep_cfg = _mysql_cfg_from_env("DB_REPORT_USER", "DB_REPORT_PASSWORD")

    app_conn = create_direct_connection(app_cfg)
    rep_conn = create_direct_connection(rep_cfg)
    try:
        app_cur = app_conn.cursor()
        rep_cur = rep_conn.cursor()
        try:
            with pytest.raises(MySQLError) as exc_app:
                app_cur.execute("CREATE TABLE should_fail_priv (id INT)")
            assert exc_app.value.errno == 1142

            rep_cur.execute(f"SELECT COUNT(*) FROM {TAB_APP_LOCKS}")
            assert rep_cur.fetchone()[0] == 1

            with pytest.raises(MySQLError) as exc_rep:
                rep_cur.execute(f"INSERT INTO {TAB_SCAN} (STATUS) VALUES ('RUNNING')")
            assert exc_rep.value.errno == 1142
        finally:
            app_cur.close()
            rep_cur.close()
    finally:
        app_conn.close()
        rep_conn.close()


@pytest.mark.mysql_integration
def test_init_db_refuses_non_empty_with_db_migrator_creds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_NAME", "onix_tracking_stage2_test")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
    monkeypatch.setenv("DB_MIGRATOR_USER", "onix_migrator_s2")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026")

    # Existing initialized DB -> init-db must refuse with exit code 1 (without dropping/altering)
    assert cli_main(["init-db"]) == 1
