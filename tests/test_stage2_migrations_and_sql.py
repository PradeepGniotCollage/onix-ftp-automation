"""Stage 2 tests: migration runner, DB manager, SQL schema/constraints, grants, and reports."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from mysql.connector import Error as MySQLError
from scripts.render_grants import render_grants_sql

from onix_automation.config import DbConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import ConfigError, DatabaseError, MigrationError
from onix_automation.migrations import (
    MigrationRunner,
    compute_sql_checksum,
    discover_migrations,
    split_sql_statements,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
MIGRATIONS_DIR = PROJECT_ROOT / "db" / "migrations"
GRANTS_FILE = PROJECT_ROOT / "db" / "grants.sql"
MANAGER_REPORT_FILE = PROJECT_ROOT / "db" / "queries" / "manager_report.sql"
ALERTS_FILE = PROJECT_ROOT / "db" / "queries" / "alerts.sql"

APPROVED_NINE_TABLES = {
    "automation_runs",
    "ftp_file_registry",
    "process_manager",
    "process_step_attempts",
    "file_artifacts",
    "file_processing_events",
    "extracted_file_items",
    "file_update_log",
    "automation_lock",
}


def test_db_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "secret")

    cfg = DbConfig.from_env()
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 3306
    assert cfg.database == "onix_tracking"

    monkeypatch.delenv("DB_HOST")
    with pytest.raises(ConfigError):
        DbConfig.from_env()


def test_discover_and_order_migrations(tmp_path: Path) -> None:
    real_migs = discover_migrations(MIGRATIONS_DIR)
    assert [m.version for m in real_migs] == [1, 2, 3, 4, 5, 6, 7]

    (tmp_path / "V010__tenth.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "V002__second.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "V001__first.sql").write_text("SELECT 1;", encoding="utf-8")
    ordered = discover_migrations(tmp_path)
    assert [m.version for m in ordered] == [1, 2, 10]

    (tmp_path / "V002__duplicate.sql").write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(MigrationError, match="Duplicate migration version 2"):
        discover_migrations(tmp_path)


def test_discover_rejects_invalid_filename(tmp_path: Path) -> None:
    (tmp_path / "001_bad_name.sql").write_text("SELECT 1;", encoding="utf-8")
    with pytest.raises(MigrationError, match="Invalid migration filename"):
        discover_migrations(tmp_path)


def test_checksum_normalization_lf_vs_crlf() -> None:
    lf = "CREATE TABLE t (id INT);\nINSERT INTO t VALUES (1);\n"
    crlf = "CREATE TABLE t (id INT);\r\nINSERT INTO t VALUES (1);\r\n"
    assert compute_sql_checksum(lf) == compute_sql_checksum(crlf)
    assert compute_sql_checksum(lf) != compute_sql_checksum(lf + "SELECT 1;\n")


def test_split_sql_statements_quotes_and_comments() -> None:
    sql = """
    -- Leading comment with ; semicolon
    INSERT INTO t (msg) VALUES ('hello; world'); # inline hash ; comment
    INSERT INTO t (msg) VALUES ("it's; escaped\\"; ok"); -- inline dash ; comment
    /* block comment
       with ; semicolons
       across lines */
    INSERT INTO t (msg) VALUES ('doubled ''quote;'' inside');
    SELECT `col;name` FROM t;
    """
    stmts = split_sql_statements(sql)
    assert len(stmts) == 4
    assert stmts[0] == "INSERT INTO t (msg) VALUES ('hello; world')"
    assert stmts[1] == 'INSERT INTO t (msg) VALUES ("it\'s; escaped\\"; ok")'
    assert stmts[2] == "INSERT INTO t (msg) VALUES ('doubled ''quote;'' inside')"
    assert stmts[3] == "SELECT `col;name` FROM t"


def _dummy_db_cfg() -> DbConfig:
    return DbConfig(
        host="127.0.0.1",
        port=3306,
        database="onix_tracking",
        user="onix_migrator",
        password="secret",
        pool_size=2,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.01,
        migration_lock_timeout=5,
    )


def _mock_conn_with_history(
    applied_rows: list[tuple[Any, ...]],
    get_lock_result: int = 1,
) -> tuple[MagicMock, MagicMock]:
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur
    cur.fetchone.return_value = (get_lock_result,)
    cur.fetchall.return_value = applied_rows
    return conn, cur


def test_migration_runner_started_to_applied_and_skip_on_rerun(tmp_path: Path) -> None:
    (tmp_path / "V001__init.sql").write_text("CREATE TABLE t1 (id INT);", "utf-8")
    mig1 = discover_migrations(tmp_path)[0]

    # First run: empty history -> STARTED -> APPLIED
    conn1, cur1 = _mock_conn_with_history([], get_lock_result=1)
    executed1: list[tuple[str, Any]] = []

    def exec1(sql: str, params: Any = None) -> None:
        executed1.append((sql, params))

    cur1.execute.side_effect = exec1

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn1):
        applied1 = MigrationRunner(_dummy_db_cfg(), tmp_path).run()

    assert applied1 == [1]
    assert any("VALUES (%s, %s, %s, 'STARTED'" in sql for sql, _ in executed1)
    assert any("SET status = 'APPLIED'" in sql for sql, _ in executed1)

    # Second run: V001 already APPLIED -> skipped
    history = [(1, mig1.filename, mig1.checksum, "APPLIED", None)]
    conn2, cur2 = _mock_conn_with_history(history, get_lock_result=1)
    executed2: list[str] = []
    cur2.execute.side_effect = lambda sql, params=None: executed2.append(sql)

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn2):
        applied2 = MigrationRunner(_dummy_db_cfg(), tmp_path).run()

    assert applied2 == []
    assert not any("CREATE TABLE t1" in sql for sql in executed2)


def test_migration_runner_aborts_on_modified_checksum() -> None:
    real_migs = discover_migrations(MIGRATIONS_DIR)
    first = real_migs[0]
    history = [(first.version, first.filename, "0" * 64, "APPLIED", None)]
    conn, _cur = _mock_conn_with_history(history, get_lock_result=1)

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn):
        runner = MigrationRunner(_dummy_db_cfg(), MIGRATIONS_DIR)
        with pytest.raises(MigrationError, match="Checksum mismatch"):
            runner.run()


@pytest.mark.parametrize("bad_status", ["STARTED", "FAILED"])
def test_migration_runner_aborts_on_half_applied(bad_status: str) -> None:
    real_migs = discover_migrations(MIGRATIONS_DIR)
    first = real_migs[0]
    history = [(first.version, first.filename, first.checksum, bad_status, "err")]
    conn, _cur = _mock_conn_with_history(history, get_lock_result=1)

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn):
        runner = MigrationRunner(_dummy_db_cfg(), MIGRATIONS_DIR)
        with pytest.raises(MigrationError, match="half-applied DDL detected"):
            runner.run()


@pytest.mark.parametrize("bad_status", ["STARTED", "FAILED"])
def test_migration_runner_aborts_on_orphan_half_applied_row(
    tmp_path: Path, bad_status: str
) -> None:
    (tmp_path / "V001__ok.sql").write_text("SELECT 1;", "utf-8")
    # Version 99 is in schema_migrations as STARTED/FAILED even though V099 file is missing
    history = [(99, "V099__deleted_or_renamed.sql", "a" * 64, bad_status, "crash")]
    conn, _cur = _mock_conn_with_history(history, get_lock_result=1)

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn):
        runner = MigrationRunner(_dummy_db_cfg(), tmp_path)
        with pytest.raises(MigrationError, match="V099"):
            runner.run()


def test_migration_runner_aborts_when_get_lock_fails() -> None:
    conn, _cur = _mock_conn_with_history([], get_lock_result=0)

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn):
        runner = MigrationRunner(_dummy_db_cfg(), MIGRATIONS_DIR)
        with pytest.raises(MigrationError, match="Timed out acquiring MySQL advisory lock"):
            runner.run()


def test_migration_runner_records_failed_and_stops_on_sql_error(tmp_path: Path) -> None:
    (tmp_path / "V001__ok.sql").write_text("CREATE TABLE IF NOT EXISTS t1 (id INT);", "utf-8")
    (tmp_path / "V002__boom.sql").write_text("CREATE TABLE bad_syntax (;", "utf-8")
    (tmp_path / "V003__never.sql").write_text("CREATE TABLE IF NOT EXISTS t3 (id INT);", "utf-8")

    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur
    cur.fetchone.return_value = (1,)
    cur.fetchall.return_value = []

    executed_sql: list[str] = []

    def execute_side_effect(sql: str, params: Any = None) -> None:
        executed_sql.append(sql)
        if "CREATE TABLE bad_syntax" in sql:
            raise RuntimeError("Simulated MySQL syntax error")

    cur.execute.side_effect = execute_side_effect

    with patch("onix_automation.migrations.create_direct_connection", return_value=conn):
        runner = MigrationRunner(_dummy_db_cfg(), tmp_path)
        with pytest.raises(MigrationError, match="V002"):
            runner.run()

    assert any("SET status = 'FAILED'" in s for s in executed_sql)
    assert not any("t3" in s for s in executed_sql)
    assert any("RELEASE_LOCK" in s for s in executed_sql)


def test_database_manager_ping_utc_reconnect_and_unique_pool_names() -> None:
    mock_pool = MagicMock()
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.is_connected.return_value = False
    mock_conn.cursor.return_value = mock_cur
    mock_cur.fetchone.return_value = (1,)
    mock_pool.get_connection.return_value = mock_conn

    with patch(
        "onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool
    ) as pool_cls:
        mgr1 = DatabaseManager(_dummy_db_cfg())
        mgr2 = DatabaseManager(_dummy_db_cfg())
        assert pool_cls.call_args_list[0].kwargs["pool_name"] != (
            pool_cls.call_args_list[1].kwargs["pool_name"]
        )
        assert mgr1.ping() is True
        assert mgr2 is not None

    mock_conn.reconnect.assert_called_once_with(attempts=1, delay=0)
    mock_cur.execute.assert_any_call("SET SESSION time_zone = '+00:00'")
    mock_cur.execute.assert_any_call("SELECT 1")


@pytest.mark.parametrize("errno", [1205, 1213])
def test_database_manager_retries_on_lock_timeout_and_deadlock(errno: int) -> None:
    mock_pool = MagicMock()
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.is_connected.return_value = True
    mock_conn.cursor.return_value = mock_cur
    mock_pool.get_connection.return_value = mock_conn

    attempts = {"count": 0}

    def op(conn: Any) -> str:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise MySQLError(msg="transient lock error", errno=errno)
        return "ok"

    with patch("onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool):
        mgr = DatabaseManager(_dummy_db_cfg())
        result = mgr.run_with_retry(op, operation_name="test_op")

    assert result == "ok"
    assert attempts["count"] == 3


def test_database_manager_no_blind_replay_on_commit_disconnect() -> None:
    mock_pool = MagicMock()
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.is_connected.return_value = True
    mock_conn.cursor.return_value = mock_cur
    mock_conn.commit.side_effect = MySQLError(msg="Lost connection", errno=2013)
    mock_pool.get_connection.return_value = mock_conn

    calls = {"count": 0}

    def op(conn: Any) -> str:
        calls["count"] += 1
        return "done"

    with patch("onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool):
        mgr = DatabaseManager(_dummy_db_cfg())
        with pytest.raises(DatabaseError, match="connection lost during COMMIT"):
            mgr.run_with_retry(op, operation_name="commit_op")

    assert calls["count"] == 1


def test_sql_migrations_define_exact_nine_tables_and_constraints() -> None:
    all_sql = "\n".join(m.sql_text for m in discover_migrations(MIGRATIONS_DIR))
    created_tables = set(
        re.findall(r"CREATE TABLE IF NOT EXISTS\s+([a-zA-Z0-9_]+)", all_sql, re.IGNORECASE)
    )
    assert created_tables == APPROVED_NINE_TABLES

    for mig in discover_migrations(MIGRATIONS_DIR):
        stmts = split_sql_statements(mig.sql_text)
        assert len(stmts) >= 1
        for stmt in stmts:
            if stmt.upper().startswith("CREATE TABLE"):
                assert "ENGINE=InnoDB" in stmt
                assert "CHARSET=utf8mb4" in stmt
                assert "CHECK (" in stmt

    assert "chk_step_attempts_attempt_number" in all_sql
    assert "chk_step_attempts_duration_nonneg" in all_sql
    assert "chk_automation_lock_lease_positive" in all_sql
    assert "ONIX_GLOBAL_LOCK" in all_sql
    assert "UTC_TIMESTAMP()" in all_sql


def test_grants_template_validation_and_least_privilege() -> None:
    # Rejects missing DB_ALLOWED_HOST or placeholder passwords
    bad_env = {
        "DB_NAME": "onix_tracking",
        "DB_ALLOWED_HOST": "10.0.%",
        "DB_MIGRATOR_PASSWORD": "CHANGE_ME_MIGRATOR",
        "DB_PASSWORD": "valid_app_password_123",
        "DB_REPORT_PASSWORD": "valid_rep_password_123",
    }
    with pytest.raises(ConfigError, match="forbidden placeholder token"):
        render_grants_sql(GRANTS_FILE, env=bad_env)

    bad_host_env = dict(bad_env, DB_MIGRATOR_PASSWORD="valid_mig_password_123", DB_ALLOWED_HOST="")
    with pytest.raises(ConfigError, match="DB_ALLOWED_HOST is required"):
        render_grants_sql(GRANTS_FILE, env=bad_host_env)

    good_env = {
        "DB_NAME": "onix_tracking",
        "DB_ALLOWED_HOST": "10.0.%",
        "DB_MIGRATOR_USER": "onix_migrator",
        "DB_MIGRATOR_PASSWORD": "StrongMigratorPassword!1",
        "DB_USER": "onix_app",
        "DB_PASSWORD": "StrongAppPassword!2",
        "DB_REPORT_USER": "onix_report",
        "DB_REPORT_PASSWORD": "StrongReportPassword!3",
    }
    rendered = render_grants_sql(GRANTS_FILE, env=good_env)
    assert "'onix_app'@'10.0.%'" in rendered
    assert "GRANT ALL" not in rendered.upper()
    assert "${" not in rendered

    app_grant = re.search(
        r"GRANT\s+([^;]*?)\s+ON\s+`onix_tracking`\.\*\s+TO\s+'onix_app'@'10\.0\.%'",
        rendered,
        re.S,
    )
    assert app_grant is not None
    privs = app_grant.group(1).upper()
    for forbidden in ("CREATE", "ALTER", "DROP", "GRANT"):
        assert forbidden not in privs


def test_report_and_alert_queries_structure_and_b3_resume_semantics() -> None:
    report_sql = MANAGER_REPORT_FILE.read_text(encoding="utf-8")
    alerts_sql = ALERTS_FILE.read_text(encoding="utf-8")

    assert "(A) CURRENT STATE" in report_sql
    assert "(B) HISTORY" in report_sql
    assert "COALESCE(SUM(" in report_sql
    assert "UTC_TIMESTAMP()" in report_sql
    assert "UTC_TIMESTAMP()" in alerts_sql
    assert "schema_migrations" in alerts_sql
    assert "ONIX_GLOBAL_LOCK" in report_sql
    assert "al.lease_timeout_seconds" in alerts_sql
    assert "MISSING_OR_INVALID_GLOBAL_LOCK" in alerts_sql

    # B3 must NOT require parent step_attempt to be SUCCESS (preserves item-level resume counts)
    b3_section = report_sql[report_sql.index("-- B3.") :]
    assert "psa_inner.step_status = 'SUCCESS'" not in b3_section
    assert "ful_inner.update_status IN ('SUCCESS', 'PARTIAL')" in b3_section

    for tbl in APPROVED_NINE_TABLES:
        assert tbl in report_sql or tbl in alerts_sql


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
        migration_lock_timeout=5,
    )


@pytest.mark.mysql_integration
def test_mysql_integration_migrations_and_schema() -> None:
    """Apply V001..V005 on real MySQL 8 and verify 9 tables, InnoDB, utf8mb4, UTC, FKs."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    mig_cfg = _mysql_cfg_from_env("DB_MIGRATOR_USER", "DB_MIGRATOR_PASSWORD")
    runner = MigrationRunner(db_cfg=mig_cfg, migrations_dir=MIGRATIONS_DIR)
    runner.run()
    # Second run must be idempotent (0 newly applied)
    assert runner.run() == []

    app_cfg = _mysql_cfg_from_env("DB_USER", "DB_PASSWORD")
    db = DatabaseManager(app_cfg)
    assert db.ping() is True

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
            assert set(table_meta.keys()) == APPROVED_NINE_TABLES | {"schema_migrations"}
            for name, (eng, coll) in table_meta.items():
                assert eng == "InnoDB", f"{name} engine is {eng}"
                assert coll == "utf8mb4_unicode_ci", f"{name} collation is {coll}"

            cur.execute("SELECT version, status FROM schema_migrations ORDER BY version ASC")
            assert cur.fetchall() == [
                (1, "APPLIED"),
                (2, "APPLIED"),
                (3, "APPLIED"),
                (4, "APPLIED"),
                (5, "APPLIED"),
                (6, "APPLIED"),
                (7, "APPLIED"),
            ]

            cur.execute(
                "SELECT lock_status, fencing_token, lease_timeout_seconds "
                "FROM automation_lock WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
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
            # 1. Invalid statuses/types rejected by CHECK constraints
            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO automation_runs (run_reference, run_status) "
                    "VALUES ('RUN-BAD-STATUS', 'BOGUS')"
                )
            conn.rollback()

            # Insert valid run -> file -> process
            cur.execute(
                "INSERT INTO automation_runs (run_reference, run_status) "
                "VALUES ('RUN-CHK-TEST', 'RUNNING')"
            )
            run_id = cur.lastrowid

            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO ftp_file_registry "
                    "(run_id, remote_file_name, remote_file_path, file_size, "
                    "file_status, dedupe_key) "
                    "VALUES (%s, 'a.zip', '/a.zip', 10, 'INVALID', %s)",
                    (run_id, "d" * 64),
                )

            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'chk.zip', '/chk.zip', 100, 'QUEUED', %s)",
                (run_id, "c" * 64),
            )
            file_id = cur.lastrowid

            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO process_manager "
                    "(file_id, process_status, retry_count, max_retries) "
                    "VALUES (%s, 'QUEUED', 4, 3)",
                    (file_id,),
                )

            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (file_id,),
            )
            process_id = cur.lastrowid

            # V005 CHECK constraints: attempt_number >= 1, duration_seconds >= 0, lease > 0
            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO process_step_attempts "
                    "(process_id, run_id, step_name, attempt_number, step_status) "
                    "VALUES (%s, %s, 'DOWNLOAD', 0, 'RUNNING')",
                    (process_id, run_id),
                )

            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO process_step_attempts "
                    "(process_id, run_id, step_name, attempt_number, "
                    "step_status, duration_seconds) "
                    "VALUES (%s, %s, 'DOWNLOAD', 1, 'SUCCESS', -5)",
                    (process_id, run_id),
                )

            with pytest.raises(MySQLError):
                cur.execute(
                    "INSERT INTO automation_lock (lock_name, lock_status, lease_timeout_seconds) "
                    "VALUES ('TEMP_BAD_LOCK', 'RELEASED', 0)"
                )

            # ON DELETE RESTRICT: cannot delete run referenced by ftp_file_registry
            with pytest.raises(MySQLError):
                cur.execute("DELETE FROM automation_runs WHERE run_id = %s", (run_id,))

            # ON DELETE SET NULL: deleting process_manager sets event.process_id to NULL
            cur.execute(
                "INSERT INTO file_processing_events "
                "(file_id, process_id, run_id, event_type, event_message) "
                "VALUES (%s, %s, %s, 'QUEUED', 'fk set null check')",
                (file_id, process_id, run_id),
            )
            event_id = cur.lastrowid
            cur.execute("DELETE FROM process_manager WHERE process_id = %s", (process_id,))
            cur.execute(
                "SELECT process_id FROM file_processing_events WHERE event_id = %s",
                (event_id,),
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
            # 1. Empty registry returns 0 (not NULL) in A1
            cur.execute(report_stmts[0])
            empty_summary = cur.fetchone()
            assert empty_summary == (0, 0, 0, 0, 0, 0)

            # 2. Controlled test data covering all statuses + B3 item-level resume
            cur.execute(
                "INSERT INTO automation_runs (run_reference, run_status) "
                "VALUES ('RUN-RPT-1', 'RUNNING')"
            )
            run_id = cur.lastrowid

            specs = [
                ("f_queued.zip", "QUEUED", "QUEUED", "1" * 64),
                ("f_ok.zip", "DOWNLOADED", "COMPLETED", "2" * 64),
                ("f_hold.zip", "FAILED", "HOLD", "3" * 64),
                ("f_dup.zip", "DUPLICATE", "SKIPPED", "4" * 64),
                ("f_run.zip", "DOWNLOADED", "RUNNING", "5" * 64),
            ]
            pids: dict[str, int] = {}
            fids: dict[str, int] = {}
            for fname, fstat, pstat, dkey in specs:
                cur.execute(
                    "INSERT INTO ftp_file_registry "
                    "(run_id, remote_file_name, remote_file_path, file_size, "
                    "file_status, dedupe_key) "
                    "VALUES (%s, %s, %s, 500, %s, %s)",
                    (run_id, fname, f"/{fname}", fstat, dkey),
                )
                fid = cur.lastrowid
                fids[fname] = fid
                if pstat == "RUNNING":
                    cur.execute(
                        "INSERT INTO process_manager "
                        "(file_id, process_status, started_at, last_heartbeat_at) "
                        "VALUES (%s, 'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 3600 SECOND), "
                        "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND))",
                        (fid,),
                    )
                elif pstat == "COMPLETED":
                    cur.execute(
                        "INSERT INTO process_manager "
                        "(file_id, process_status, completed_at) "
                        "VALUES (%s, 'COMPLETED', UTC_TIMESTAMP())",
                        (fid,),
                    )
                else:
                    cur.execute(
                        "INSERT INTO process_manager (file_id, process_status, error_message) "
                        "VALUES (%s, %s, 'err')",
                        (fid, pstat),
                    )
                pids[fname] = cur.lastrowid

            # B3 item-level resume scenario on f_ok.zip:
            # Attempt 1 (FAILED) succeeded on item_1, Attempt 2 (SUCCESS) succeeded on item_2
            cur.execute(
                "INSERT INTO extracted_file_items "
                "(file_id, process_id, item_name, item_type, storage_path, "
                "item_path_hash, file_size, item_status) "
                "VALUES (%s, %s, 'i1.xml', 'XML', 'i1.xml', %s, 10, 'COMPLETED')",
                (fids["f_ok.zip"], pids["f_ok.zip"], "a" * 64),
            )
            item1_id = cur.lastrowid
            cur.execute(
                "INSERT INTO extracted_file_items "
                "(file_id, process_id, item_name, item_type, storage_path, "
                "item_path_hash, file_size, item_status) "
                "VALUES (%s, %s, 'i2.xml', 'XML', 'i2.xml', %s, 10, 'COMPLETED')",
                (fids["f_ok.zip"], pids["f_ok.zip"], "b" * 64),
            )
            item2_id = cur.lastrowid

            cur.execute(
                "INSERT INTO process_step_attempts "
                "(process_id, run_id, step_name, attempt_number, step_status) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 1, 'FAILED')",
                (pids["f_ok.zip"], run_id),
            )
            att1_id = cur.lastrowid
            cur.execute(
                "INSERT INTO process_step_attempts "
                "(process_id, run_id, step_name, attempt_number, step_status) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 2, 'SUCCESS')",
                (pids["f_ok.zip"], run_id),
            )
            att2_id = cur.lastrowid

            cur.execute(
                "INSERT INTO file_update_log "
                "(process_id, file_id, step_attempt_id, item_id, component_name, target_table, "
                "records_inserted, records_updated, records_skipped, update_status) "
                "VALUES (%s, %s, %s, %s, 'ONIX_ENGINE', 'books', 10, 2, 1, 'SUCCESS')",
                (pids["f_ok.zip"], fids["f_ok.zip"], att1_id, item1_id),
            )
            cur.execute(
                "INSERT INTO file_update_log "
                "(process_id, file_id, step_attempt_id, item_id, component_name, target_table, "
                "records_inserted, records_updated, records_skipped, update_status) "
                "VALUES (%s, %s, %s, %s, 'ONIX_ENGINE', 'books', 5, 1, 0, 'SUCCESS')",
                (pids["f_ok.zip"], fids["f_ok.zip"], att2_id, item2_id),
            )
            cur.execute(
                "INSERT INTO file_processing_events "
                "(file_id, process_id, run_id, event_type, event_message) "
                "VALUES (%s, %s, %s, 'MOVED_TO_HOLD', 'test hold')",
                (fids["f_hold.zip"], pids["f_hold.zip"], run_id),
            )

            # Execute all manager_report.sql queries
            cur.execute(report_stmts[0])  # A1
            assert cur.fetchone() == (5, 1, 1, 1, 1, 1)

            for stmt in report_stmts[1:-1]:
                cur.execute(stmt)
                cur.fetchall()

            cur.execute(report_stmts[-1])  # B3
            b3_rows = cur.fetchall()
            assert b3_rows == [("ONIX_ENGINE", "books", 2, 15, 3, 1)]

            # Execute all alerts.sql queries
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

            rep_cur.execute("SELECT COUNT(*) FROM automation_lock")
            assert rep_cur.fetchone()[0] == 1

            with pytest.raises(MySQLError) as exc_rep:
                rep_cur.execute(
                    "INSERT INTO automation_runs (run_reference, run_status) "
                    "VALUES ('RUN-DENIED', 'RUNNING')"
                )
            assert exc_rep.value.errno == 1142
        finally:
            app_cur.close()
            rep_cur.close()
    finally:
        app_conn.close()
        rep_conn.close()
