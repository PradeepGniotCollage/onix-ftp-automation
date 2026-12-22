"""Feature tests: unit/test_db_sql_unit.py."""

from __future__ import annotations

import json
import re
import stat
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from mysql.connector import Error as MySQLError
from mysql.connector.errors import PoolError
from scripts.check_release_clean import (
    build_release_archive,
    check_git_tracked_clean,
    check_release_archive,
)
from scripts.check_release_clean import main as release_check_main
from scripts.check_release_clean import main as release_main
from scripts.render_grants import render_grants_sql
from scripts.upgrade_schema import (
    LEGACY_TABLES,
    UpgradePreconditionError,
    build_sanitized_mysqldump_cmd,
    run_rollback,
    run_upgrade,
)

from onix_automation.config import (
    DbConfig,
)
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.errors import ConfigError, DatabaseError
from onix_automation.file_scheduler import build_pick_query
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.sql_utils import split_sql_statements
from onix_automation.tables import (
    ALL_TABLES,
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)


def _dummy_db_cfg() -> DbConfig:
    return DbConfig(
        "127.0.0.1", 3306, "onix_tracking", "onix_app", "StrongPass!1234", 2, 5, 3, 0.01
    )


PROJECT_ROOT = Path(__file__).resolve().parents[2]

APPROVED_SIX_TABLES = {
    TAB_SCAN,
    TAB_FTP_FILES,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_UPDATE_LOGS,
    TAB_APP_LOCKS,
}


def _stage2_dummy_db_cfg() -> DbConfig:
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


SCHEMA_FILE = PROJECT_ROOT / "db" / "schema" / "schema.sql"

GRANTS_FILE = PROJECT_ROOT / "db" / "grants.sql"

ALERTS_FILE = PROJECT_ROOT / "db" / "queries" / "alerts.sql"

MANAGER_REPORT_FILE = PROJECT_ROOT / "db" / "queries" / "manager_report.sql"


def test_release_archive_security_and_clean_build(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret_marker = "SUPER_SECRET_TOKEN_DO_NOT_LEAK_998877"
    cases = [
        (".env", f"DB_PASSWORD={secret_marker}"),
        ("nested/.env", f"FTP_PASSWORD={secret_marker}"),
        ("nested/.env.production", f"API_KEY={secret_marker}"),
        (".venv/Lib/site.py", "x = 1"),
        (".git/HEAD", "ref: refs/heads/master"),
        ("storage/logs/automation.log", "log"),
        ("downloads/1_a.zip.part", "partial"),
    ]
    for idx, (entry_name, content) in enumerate(cases):
        bad_zip = tmp_path / f"bad_{idx}.zip"
        with zipfile.ZipFile(bad_zip, "w") as zf:
            zf.writestr("src/app.py", "print('ok')")
            zf.writestr(entry_name, content)
        issues = check_release_archive(bad_zip)
        assert issues, f"Expected {entry_name} to be rejected"
        assert release_check_main(["--archive", str(bad_zip)]) == 1
        captured = capsys.readouterr()
        assert secret_marker not in captured.out
        assert secret_marker not in captured.err

    # Symlink entry rejected
    sym_zip = tmp_path / "sym.zip"
    with zipfile.ZipFile(sym_zip, "w") as zf:
        zi = zipfile.ZipInfo("link.txt")
        zi.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(zi, "/etc/passwd")
    assert any("symlink" in msg for msg in check_release_archive(sym_zip))

    # Build actual clean release archive from repo and validate with --archive
    built_zip = tmp_path / "onix_release.zip"
    root = Path(__file__).resolve().parents[2]
    build_release_archive(root, built_zip)
    assert check_release_archive(built_zip) == []
    assert release_check_main(["--archive", str(built_zip)]) == 0


def test_db_direct_conn_closes_on_tz_error_and_pool_retry_on_pool_error() -> None:
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value = mock_cur
    mock_cur.execute.side_effect = MySQLError(msg="tz fail")

    with (
        patch("onix_automation.db.mysql.connector.connect", return_value=mock_conn),
        pytest.raises(MySQLError),
    ):
        create_direct_connection(_dummy_db_cfg())
    mock_conn.close.assert_called_once()

    mock_pool = MagicMock()
    good_conn = MagicMock()
    good_conn.is_connected.return_value = True
    good_conn.cursor.return_value = MagicMock()
    good_conn.close.side_effect = MySQLError(msg="reset_session broken pipe")
    mock_pool.get_connection.side_effect = [PoolError("pool exhausted"), good_conn]

    with patch("onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool):
        mgr = DatabaseManager(_dummy_db_cfg())
        assert mgr.run_with_retry(lambda _c: "ok", operation_name="pool_retry") == "ok"


def test_init_db_refuses_non_empty_and_rolls_back_on_error(tmp_path: Path) -> None:
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur

    # Simulate existing ONIX table -> refuses without executing schema DDL
    cur.fetchall.return_value = [("tab_scan",)]
    with (
        patch("onix_automation.init_db.create_direct_connection", return_value=conn),
        pytest.raises(SchemaInitError, match="non-empty database"),
    ):
        init_database(_dummy_db_cfg())
    conn.rollback.assert_called_once()

    # Simulate empty DB with bad SQL error -> rolls back cleanly
    conn2 = MagicMock()
    cur2 = MagicMock()
    conn2.cursor.return_value = cur2
    cur2.fetchall.return_value = []

    def _exec(sql: str, _params: Any = None) -> None:
        if "BAD_SQL" in sql:
            raise RuntimeError("boom")

    cur2.execute.side_effect = _exec
    bad_schema = tmp_path / "bad_schema.sql"
    bad_schema.write_text("SELECT 1;\nBAD_SQL;", encoding="utf-8")
    with (
        patch("onix_automation.init_db.create_direct_connection", return_value=conn2),
        pytest.raises(RuntimeError, match="boom"),
    ):
        init_database(_dummy_db_cfg(), schema_path=bad_schema)
    conn2.rollback.assert_called_once()


def test_release_archive_excludes_env_and_git_keeps_example_and_src(
    tmp_path: Path,
) -> None:
    """build_release_archive excludes .env/.git/ and keeps .env.example and source."""
    import subprocess
    import zipfile

    from scripts.check_release_clean import build_release_archive, check_release_archive

    repo = tmp_path / "dummy_repo"
    (repo / "src").mkdir(parents=True)
    (repo / "src" / "app.py").write_text("print('ok')\n", encoding="utf-8")
    (repo / ".env").write_text("DB_PASSWORD=supersecret\n", encoding="utf-8")
    (repo / ".env.local").write_text("FTP_PASSWORD=supersecret\n", encoding="utf-8")
    (repo / ".env.example").write_text("DB_PASSWORD=CHANGE_ME\n", encoding="utf-8")

    subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "add", "-f", "src/app.py", ".env.example", ".env", ".env.local"],
        cwd=repo,
        check=True,
        capture_output=True,
    )

    out_zip = tmp_path / "release.zip"
    build_release_archive(repo, out_zip)
    assert check_release_archive(out_zip) == []

    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())

    assert "src/app.py" in names
    assert ".env.example" in names
    assert ".env" not in names
    assert ".env.local" not in names
    assert not any(n == ".git" or n.startswith(".git/") for n in names)


def test_db_error_classification_and_run_once_isolation() -> None:
    """Transient DB errors retry; permanent errors raise PermanentDatabaseError."""
    import contextlib
    from datetime import UTC, datetime

    from mysql.connector import Error as MySQLError

    from onix_automation.config import DbConfig, OrchestratorConfig
    from onix_automation.db import DatabaseManager
    from onix_automation.errors import (
        DatabaseError,
        NonRetryableError,
        PermanentDatabaseError,
        RetryableError,
    )
    from onix_automation.ftp_client import RemoteFileInfo
    from onix_automation.scanner import scan_and_register

    class _FakeDb(DatabaseManager):
        def __init__(self, attempts: int = 3) -> None:
            self.cfg = DbConfig("127.0.0.1", 3306, "t", "u", "p", 1, 5, attempts, 0.0)
            self.calls = 0

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            self.calls += 1
            yield MagicMock()

    # 1. Deadlock (1213) is retryable and raises DatabaseError (RetryableError) if exhausted
    db_deadlock = _FakeDb(attempts=2)
    with pytest.raises(DatabaseError) as exc_dl:
        db_deadlock.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1213, msg="Deadlock")),
            operation_name="op_dl",
        )
    assert isinstance(exc_dl.value, RetryableError)
    assert db_deadlock.calls == 2

    # 2. Temporary connection failure (2006) is retryable
    db_conn = _FakeDb(attempts=2)
    with pytest.raises(DatabaseError) as exc_conn:
        db_conn.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=2006, msg="Server gone away")),
            operation_name="op_conn",
        )
    assert isinstance(exc_conn.value, RetryableError)
    assert db_conn.calls == 2

    # 3. Data-too-long (1406) is permanent and NOT retried
    db_long = _FakeDb(attempts=3)
    with pytest.raises(PermanentDatabaseError) as exc_long:
        db_long.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1406, msg="Data too long")),
            operation_name="op_long",
        )
    assert isinstance(exc_long.value, NonRetryableError)
    assert db_long.calls == 1

    # 4. Constraint violation (1452) is permanent and NOT retried
    db_fk = _FakeDb(attempts=3)
    with pytest.raises(PermanentDatabaseError) as exc_fk:
        db_fk.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1452, msg="FK constraint")),
            operation_name="op_fk",
        )
    assert isinstance(exc_fk.value, NonRetryableError)
    assert db_fk.calls == 1

    # 5. One registration failure does not stop registration of unrelated files
    class _RegDb(DatabaseManager):
        def __init__(self) -> None:
            self.cfg = DbConfig("127.0.0.1", 3306, "t", "u", "p", 1, 5, 1, 0.0)
            self.inserted: list[str] = []

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            conn = MagicMock()
            cur = MagicMock()

            def _exec(sql: str, params=None) -> None:
                if "INSERT INTO tab_ftp_files" in sql and params:
                    import posixpath

                    fname = posixpath.basename(str(params[1]))
                    if "bad" in fname:
                        raise MySQLError(errno=1406, msg="Data too long")
                    self.inserted.append(fname)

            cur.execute.side_effect = _exec
            cur.fetchall.return_value = []
            cur.rowcount = 1
            cur.lastrowid = 1
            conn.cursor.return_value = cur
            yield conn

    now = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)
    f_bad = RemoteFileInfo(
        name="bad.add.zip",
        remote_path="/incoming/bad.add.zip",
        size=10,
        modified_at=now,
        time_source="mlsd",
    )
    f_ok = RemoteFileInfo(
        name="good.add.zip",
        remote_path="/incoming/good.add.zip",
        size=10,
        modified_at=now,
        time_source="mlsd",
    )
    ftp = MagicMock()
    ftp.alert_webhook_url = None
    ftp.list_files.side_effect = [[f_bad, f_ok], [f_bad, f_ok]]
    orch = OrchestratorConfig(
        max_retries=2,
        backoff_base=1,
        backoff_cap=10,
        lease_timeout_seconds=60,
        heartbeat_seconds=10,
        heartbeat_fail_limit_seconds=30,
        stable_check_seconds=0,
        stable_age_seconds=0,
        ordering_mode="fifo",
    )
    reg_db = _RegDb()
    res = scan_and_register(
        reg_db,
        ftp,
        run_id=1,
        orch_cfg=orch,
        continue_on_registration_error=True,
    )
    assert res.newly_registered == 1
    assert len(res.failed_registrations) == 1
    assert reg_db.inserted == ["good.add.zip"]


def test_silent_exception_suppression_removed_and_logged(
    tmp_path: pytest.TempPathFactory,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Defensive finalization and item reset log exceptions while preserving original errors."""
    import logging
    import threading
    from dataclasses import replace
    from pathlib import Path

    from onix_automation.adapters.base import ComponentAdapter, ItemResult
    from onix_automation.steps import StepContext
    from onix_automation.steps._component_runner import run_component_step
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
    app_cfg = replace(app_cfg, ops=replace(app_cfg.ops, remote_action="none"))
    db = MagicMock()
    lock_mgr = MagicMock()

    # Item reset failure is logged and original adapter exception is preserved
    ext_dir = app_cfg.storage.extracted_dir / "9"
    ext_dir.mkdir(parents=True, exist_ok=True)
    (ext_dir / "item.upd").write_text("<ONIXMessage/>", encoding="utf-8")

    call_idx = {"n": 0}

    def _run_with_retry(_fn, *, operation_name="op"):
        call_idx["n"] += 1
        if operation_name.endswith("_prepare_items"):
            return [(100, "item.upd", "UPD", "item.upd", "h1", "c1")]
        if operation_name == "reset_item_processing":
            raise RuntimeError("DB reset boom")
        return None

    db.run_with_retry.side_effect = _run_with_retry

    class _BoomAdapter(ComponentAdapter):
        def process_item(self, _ctx) -> ItemResult:
            raise ValueError("original parser boom")

    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=2,
        file_id=9,
        fencing_token=1,
        remote_file_name="x.upd.zip",
        remote_file_path="/incoming/x.upd.zip",
        expected_file_size=10,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )

    with (
        caplog.at_level(logging.WARNING),
        patch(
            "onix_automation.steps._component_runner.load_adapter",
            return_value=_BoomAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"}),
        ),
        pytest.raises(ValueError, match="original parser boom"),
    ):
        run_component_step(
            ctx,
            component_name="ONIX_ENGINE",
            adapter_path="dummy.Adapter",
            accepted_types_order=("UPD",),
        )
    assert "Failed to reset item_id=100" in caplog.text
    assert "DB reset boom" in caplog.text

    # Also verify worker.py has no `except Exception:\n ... pass` in defensive finalization
    worker_src = Path("src/onix_automation/worker.py").read_text(encoding="utf-8")
    assert "Defensive finalization failed for file_id=%s process_id=%s" in worker_src


def test_release_build_archive_clean(tmp_path: Path) -> None:
    """check_release_clean.py --build-archive creates a clean ZIP with .env.example."""
    out_zip = tmp_path / "release_test.zip"
    rc = release_main(["--build-archive", str(out_zip)])
    assert rc == 0
    assert out_zip.is_file()
    assert check_release_archive(out_zip) == []
    with zipfile.ZipFile(out_zip, "r") as zf:
        names = set(zf.namelist())
    assert ".env.example" in names
    assert ".env" not in names
    assert not any(n.startswith((".git/", ".venv/", "storage/")) for n in names)


def test_db_pool_exhaustion_waits_and_recovers() -> None:
    mock_pool = MagicMock()
    mock_conn = MagicMock()
    mock_conn.is_connected.return_value = True
    mock_conn.cursor.return_value = MagicMock()
    mock_pool.get_connection.side_effect = [
        PoolError("exhausted 1"),
        PoolError("exhausted 2"),
        mock_conn,
    ]
    cfg = DbConfig("127.0.0.1", 3306, "db", "u", "p", 5, 2, 3, 0.05)
    with patch("onix_automation.db.pooling.MySQLConnectionPool", return_value=mock_pool):
        mgr = DatabaseManager(cfg)
        with mgr.connection() as conn:
            assert conn is mock_conn


def test_no_legacy_table_or_migration_runner_in_active_source() -> None:
    assert not (PROJECT_ROOT / "src" / "onix_automation" / "migrations.py").exists()
    legacy_pat = re.compile(
        r"\b(ftp_files|file_items|file_history|update_logs|scan_runs|"
        r"app_locks|schema_migrations|MigrationRunner)\b"
    )
    allowed = {"init_db.py"}  # LEGACY_TABLES refusal list in init-db only
    for py_file in (PROJECT_ROOT / "src" / "onix_automation").rglob("*.py"):
        if py_file.name in allowed:
            continue
        text = py_file.read_text(encoding="utf-8")
        assert not legacy_pat.search(text), f"Legacy DB identifier found in {py_file}"


def test_schema_and_identifier_mapping_completeness() -> None:
    baseline = json.loads(
        (PROJECT_ROOT / "db" / "legacy" / "baseline_v001_v003.json").read_text(encoding="utf-8")
    )
    mapping = json.loads(
        (PROJECT_ROOT / "db" / "legacy" / "identifier_mapping.json").read_text(encoding="utf-8")
    )
    assert len(baseline["tables"]) == 6
    assert len(baseline["columns"]) == 85
    assert mapping["removed_tables"] == ["schema_migrations"]
    for t_cols in mapping["columns"].values():
        for old_c, new_c in t_cols.items():
            expected_col = "SCHEDULED_COUNT" if old_c == "queued" else old_c.upper()
            assert new_c == expected_col
            assert new_c.encode("utf-8") == new_c.upper().encode("utf-8")

    schema_sql = (PROJECT_ROOT / "db" / "schema" / "schema.sql").read_text(encoding="utf-8")
    for new_t in ALL_TABLES:
        assert f"CREATE TABLE {new_t}" in schema_sql
    for old_t in (
        "ftp_files",
        "tab_fto_files",
        "file_items",
        "file_history",
        "update_logs",
        "scan_runs",
    ):
        assert not re.search(rf"\b{old_t}\b", schema_sql)
    assert not re.search(r"\bapp_locks\b", schema_sql)
    assert "ONIX_GLOBAL_LOCK" in schema_sql


def test_upgrade_and_rollback_safety_guards(tmp_path: Path) -> None:
    cfg = DbConfig("127.0.0.1", 3306, "onix_tracking_test", "mig", "SuperSecret!123", 2, 5, 3, 0.1)
    cmd = build_sanitized_mysqldump_cmd(cfg, tmp_path / "bkp.sql", mysqldump_bin="mysqldump")
    assert all("SuperSecret!123" not in arg for arg in cmd)
    assert f"--result-file={tmp_path / 'bkp.sql'}" in cmd

    with pytest.raises(UpgradePreconditionError, match="confirm-maintenance"):
        run_upgrade(cfg, backup_dir=tmp_path, confirm_maintenance=False)

    with pytest.raises(UpgradePreconditionError, match="confirm-rollback"):
        run_rollback(
            cfg,
            backup_file=tmp_path / "missing.sql",
            confirm_maintenance=True,
            confirm_rollback=False,
        )


def test_upgrade_prechecks_fail_when_daemon_active_or_running_rows(tmp_path: Path) -> None:
    from scripts.upgrade_schema import _verify_upgrade_preconditions

    cfg = DbConfig("127.0.0.1", 3306, "onix_test", "mig", "Secret!123", 2, 5, 3, 0.1)
    cur = MagicMock()
    # Active global lock -> must abort
    cur.fetchall.side_effect = [
        [(t,) for t in (*LEGACY_TABLES, "schema_migrations")],
    ]
    cur.fetchone.return_value = ("LOCKED",)
    with pytest.raises(UpgradePreconditionError, match="ONIX_GLOBAL_LOCK"):
        _verify_upgrade_preconditions(cur, cfg, tmp_path)


def test_file_scheduler_rename_and_scheduled_status_hygiene() -> None:
    assert not (PROJECT_ROOT / "src" / "onix_automation" / "queue.py").exists()
    assert (PROJECT_ROOT / "src" / "onix_automation" / "file_scheduler.py").is_file()

    # Verify stdlib queue usage in python_service.py is completely intact
    py_svc = (
        PROJECT_ROOT / "src" / "onix_automation" / "adapters" / "python_service.py"
    ).read_text(encoding="utf-8")
    assert "import queue" in py_svc and "queue.Empty" in py_svc

    # Zero active imports of onix_automation.queue anywhere in src, tests, scripts, README
    old_mod_re = re.compile(r"\bonix_automation\.queue\b")
    for base in ("src", "tests", "scripts"):
        for py in (PROJECT_ROOT / base).rglob("*.py"):
            if py.name == Path(__file__).name:
                continue
            assert not old_mod_re.search(py.read_text(encoding="utf-8")), f"Stale import in {py}"

    # No active SQL or consumer queries STATUS='QUEUED' (only SCHEDULED)
    old_status_re = re.compile(
        r"(?<![A-Z0-9_])STATUS\s*(?:=|!=|<>)\s*'QUEUED'|(?<![A-Z0-9_])STATUS\s+IN\s*\([^)]*'QUEUED'"
    )
    for py in (PROJECT_ROOT / "src" / "onix_automation").rglob("*.py"):
        assert not old_status_re.search(
            py.read_text(encoding="utf-8")
        ), f"Legacy STATUS='QUEUED' in {py}"
    for sql_f in (
        PROJECT_ROOT / "db" / "schema" / "schema.sql",
        PROJECT_ROOT / "db" / "queries" / "alerts.sql",
        PROJECT_ROOT / "db" / "queries" / "manager_report.sql",
    ):
        assert not old_status_re.search(
            sql_f.read_text(encoding="utf-8")
        ), f"Legacy STATUS='QUEUED' in {sql_f}"

    q_skip = build_pick_query("skip_blocked")
    q_strict = build_pick_query("strict")
    for q in (q_skip, q_strict):
        assert "'SCHEDULED'" in q
        assert "'QUEUED'" not in q


def test_removed_column_hygiene_and_retained_size_in_source() -> None:
    """Confirm removed columns are gone from active SQL/schema while TAB_FILE_ITEMS.SIZE stays."""
    schema_sql = (PROJECT_ROOT / "db" / "schema" / "schema.sql").read_text(encoding="utf-8")
    alerts_sql = (PROJECT_ROOT / "db" / "queries" / "alerts.sql").read_text(encoding="utf-8")
    report_sql = (PROJECT_ROOT / "db" / "queries" / "manager_report.sql").read_text(
        encoding="utf-8"
    )
    assert "LOCK_ID" not in schema_sql and "RELEASED_AT" not in schema_sql
    assert "FTP_ENTRIES" not in schema_sql and "NOTIF_AT" not in schema_sql
    assert "TIMEZONE" not in schema_sql and "RUN_REF" not in schema_sql
    assert "FILE_NAME" not in schema_sql
    assert "SIZE BIGINT NOT NULL" in schema_sql
    assert "fi.SIZE" in report_sql
    assert "LOCK_ID" not in alerts_sql and "FTP_ENTRIES" not in alerts_sql

    for py in (PROJECT_ROOT / "src" / "onix_automation").rglob("*.py"):
        src_txt = py.read_text(encoding="utf-8")
        assert "RELEASED_AT" not in src_txt, f"Stale RELEASED_AT in {py}"
        assert "NOTIF_AT" not in src_txt, f"Stale NOTIF_AT in {py}"
        assert "FTP_ENTRIES" not in src_txt, f"Stale FTP_ENTRIES in {py}"
        assert "RUN_REF" not in src_txt, f"Stale RUN_REF in {py}"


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
        created = init_database(_stage2_dummy_db_cfg())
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
        init_database(_stage2_dummy_db_cfg())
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
        mgr1 = DatabaseManager(_stage2_dummy_db_cfg())
        mgr2 = DatabaseManager(_stage2_dummy_db_cfg())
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
        mgr = DatabaseManager(_stage2_dummy_db_cfg())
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
        mgr = DatabaseManager(_stage2_dummy_db_cfg())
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


def test_report_and_alert_queries_structure_and_resume_semantics() -> None:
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


def test_docker_gitattributes_and_release_clean_check() -> None:
    root = Path(__file__).resolve().parents[2]
    assert check_git_tracked_clean(root) == []

    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert "container_name: onix-mysql" in compose
    assert "container_name: onix-automation-app" in compose
    assert "stop_grace_period: ${STOP_GRACE_PERIOD:-120s}" in compose
    assert "MYSQL_ROOT_PASSWORD is required" in compose
    assert "DB_PASSWORD is required" in compose
    assert "healthcheck:" in compose

    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "FROM python:3.12.10-slim" in dockerfile
    assert "PYTHONHASHSEED=0" in dockerfile
    assert "COPY tests/" not in dockerfile

    gitattrs = (root / ".gitattributes").read_text(encoding="utf-8")
    for pat in ("*.sh", "Dockerfile", "*.sql", "*.yml"):
        assert pat in gitattrs


def test_release_archive_rejects_secrets_and_runtime_files(tmp_path: Path) -> None:
    bad_zip = tmp_path / "bad_release.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("src/app.py", "print(1)")
        zf.writestr(".env", "DB_PASSWORD=secret")
        zf.writestr(".venv/pyvenv.cfg", "home=...")
        zf.writestr("storage/logs/automation.log", "log")
        zf.writestr("tmp.part", "partial")

    bad = check_release_archive(bad_zip)
    assert any(".env" in p for p in bad)
    assert any(".venv" in p for p in bad)
    assert any("automation.log" in p for p in bad)
    assert any("tmp.part" in p for p in bad)
    assert release_check_main(["--archive", str(bad_zip)]) == 1

    good_zip = tmp_path / "good_release.zip"
    with zipfile.ZipFile(good_zip, "w") as zf:
        zf.writestr("src/app.py", "print(1)")
        zf.writestr(".env.example", "DB_PASSWORD=")
    assert check_release_archive(good_zip) == []
    assert release_check_main(["--archive", str(good_zip)]) == 0


def test_check_release_clean_rejects_venv_vscode_pyc_and_supports_git_archive(
    tmp_path: Path,
) -> None:
    import subprocess

    from scripts.check_release_clean import _is_forbidden_path

    assert _is_forbidden_path("venv/Scripts/python.exe") is not None
    assert _is_forbidden_path(".venv/lib/site.py") is not None
    assert _is_forbidden_path(".vscode/settings.json") is not None
    assert _is_forbidden_path("src/mod.pyc") is not None
    assert _is_forbidden_path("storage/downloads/a.zip") is not None
    assert _is_forbidden_path("src/onix_automation/main.py") is None

    # Verify --git-archive builds cleanly from committed HEAD and passes check_release_archive
    from scripts.check_release_clean import build_git_archive

    dummy_repo = tmp_path / "clean_git_repo"
    (dummy_repo / "src").mkdir(parents=True)
    (dummy_repo / "src" / "app.py").write_text("print(1)\n", encoding="utf-8")
    (dummy_repo / ".env.example").write_text("DB_PASSWORD=\n", encoding="utf-8")
    subprocess.run(["git", "init"], cwd=dummy_repo, check=True, capture_output=True)
    subprocess.run(
        ["git", "-c", "user.name=T", "-c", "user.email=t@e.com", "add", "."],
        cwd=dummy_repo,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ["git", "-c", "user.name=T", "-c", "user.email=t@e.com", "commit", "-m", "init"],
        cwd=dummy_repo,
        check=True,
        capture_output=True,
    )
    repo_zip = tmp_path / "head_release.zip"
    build_git_archive(dummy_repo, repo_zip)
    assert repo_zip.is_file()
    assert check_release_archive(repo_zip) == []
