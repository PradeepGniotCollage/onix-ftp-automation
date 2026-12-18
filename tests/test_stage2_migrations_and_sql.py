"""Stage 2 tests: schema initialization, DB manager, SQL constraints, grants, and reports."""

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
from onix_automation.errors import ConfigError, DatabaseError
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.sql_utils import split_sql_statements
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCHEMA_FILE = PROJECT_ROOT / "db" / "schema" / "schema.sql"
GRANTS_FILE = PROJECT_ROOT / "db" / "grants.sql"
MANAGER_REPORT_FILE = PROJECT_ROOT / "db" / "queries" / "manager_report.sql"
ALERTS_FILE = PROJECT_ROOT / "db" / "queries" / "alerts.sql"

APPROVED_SIX_TABLES = {
    TAB_SCAN,
    TAB_FTP_FILES,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_UPDATE_LOGS,
    TAB_APP_LOCKS,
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
    )


def test_init_database_applies_schema_on_empty_and_refuses_non_empty() -> None:
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur

    # Empty DB -> no existing tables -> runs schema.sql & verifies 6 tables + seed row
    cur.fetchall.side_effect = [
        [],  # _fetch_existing_tables before init
        [(t,) for t in sorted(APPROVED_SIX_TABLES)],  # _fetch_existing_tables after init
        [(TAB_SCAN, "RUN_ID"), (TAB_FTP_FILES, "FILE_ID")],  # information_schema.COLUMNS check
    ]
    cur.fetchone.return_value = (1,)

    with patch("onix_automation.init_db.create_direct_connection", return_value=conn):
        created = init_database(_dummy_db_cfg())
    assert set(created) == APPROVED_SIX_TABLES
    conn.commit.assert_called_once()

    # Non-empty DB -> refuses with SchemaInitError and never runs DDL
    conn2 = MagicMock()
    cur2 = MagicMock()
    conn2.cursor.return_value = cur2
    cur2.fetchall.return_value = [(TAB_SCAN,)]

    with (
        patch("onix_automation.init_db.create_direct_connection", return_value=conn2),
        pytest.raises(SchemaInitError, match="non-empty database"),
    ):
        init_database(_dummy_db_cfg())
    assert cur2.execute.call_count == 1
    conn2.commit.assert_not_called()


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
        assert (
            pool_cls.call_args_list[0].kwargs["pool_name"]
            != (pool_cls.call_args_list[1].kwargs["pool_name"])
        )
        with mgr1.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute("SELECT 1")
                assert cur.fetchone() == (1,)
            finally:
                cur.close()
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

    def op(_conn: Any) -> str:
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

    def op(_conn: Any) -> str:
        calls["count"] += 1
        return "done"

    with patch("onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool):
        mgr = DatabaseManager(_dummy_db_cfg())
        with pytest.raises(DatabaseError, match="connection lost during COMMIT"):
            mgr.run_with_retry(op, operation_name="commit_op")

    assert calls["count"] == 1


def test_sql_schema_defines_exact_six_tables_and_constraints() -> None:
    schema_sql = SCHEMA_FILE.read_text(encoding="utf-8")
    created_tables = set(
        re.findall(
            r"CREATE TABLE(?:\s+IF NOT EXISTS)?\s+([a-zA-Z0-9_]+)",
            schema_sql,
            re.IGNORECASE,
        )
    )
    assert created_tables == APPROVED_SIX_TABLES
    assert "schema_migrations" not in schema_sql

    stmts = split_sql_statements(schema_sql)
    assert len(stmts) >= 7
    for stmt in stmts:
        if stmt.upper().startswith("CREATE TABLE"):
            assert "ENGINE=InnoDB" in stmt
            assert "CHARSET=utf8mb4" in stmt
            assert "CHECK (" in stmt

    assert "chk_tab_file_history_attempt_positive" in schema_sql
    assert "chk_tab_file_history_duration_nonneg" in schema_sql
    assert "chk_tab_app_locks_lease_positive" in schema_sql
    assert "ONIX_GLOBAL_LOCK" in schema_sql
    assert "UTC_TIMESTAMP()" in schema_sql


def test_grants_template_validation_and_least_privilege() -> None:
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
    assert "schema_migrations" not in alerts_sql
    assert "ONIX_GLOBAL_LOCK" in report_sql
    assert "LEASE_SEC" in alerts_sql
    assert "MISSING_OR_INVALID_GLOBAL_LOCK" in alerts_sql

    b3_section = report_sql[report_sql.index("-- B3.") :]
    assert "STATUS = 'SUCCESS'" not in b3_section
    assert "ul_inner.STATUS IN ('SUCCESS', 'PARTIAL')" in b3_section

    for tbl in APPROVED_SIX_TABLES:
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
    )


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
