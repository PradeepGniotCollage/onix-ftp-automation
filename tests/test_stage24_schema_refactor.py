"""Stage 24 tests: DB identifier refactoring, init-db, parity, upgrade/rollback, and 3-worker."""

from __future__ import annotations

import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import mysql.connector
import pytest
from scripts.dummy_ftp_server import build_ftp_server
from scripts.upgrade_schema import (
    LEGACY_TABLES,
    NEW_TABLES,
    UpgradePreconditionError,
    build_sanitized_mysqldump_cmd,
    run_rollback,
    run_upgrade,
)

from onix_automation.config import DbConfig, DummyFtpConfig, OperationalConfig
from onix_automation.db import DatabaseManager
from onix_automation.file_scheduler import build_pick_query
from onix_automation.ftp_client import FtpClient
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.lock import LockManager
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.tables import (
    ALL_TABLES,
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)
from onix_automation.worker import Worker
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_table_constants_and_default_poll_interval_1800(monkeypatch: pytest.MonkeyPatch) -> None:
    assert TAB_FTP_FILES == "tab_ftp_files"
    assert TAB_FILE_ITEMS == "tab_file_items"
    assert TAB_FILE_HISTORY == "tab_file_history"
    assert TAB_UPDATE_LOGS == "tab_update_logs"
    assert TAB_SCAN == "tab_scan"
    assert TAB_APP_LOCKS == "tab_app_locks"
    assert set(ALL_TABLES) == {
        "tab_ftp_files",
        "tab_file_items",
        "tab_file_history",
        "tab_update_logs",
        "tab_scan",
        "tab_app_locks",
    }
    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800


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
        (PROJECT_ROOT / "db" / "schema" / "baseline_v001_v003.json").read_text(encoding="utf-8")
    )
    mapping = json.loads(
        (PROJECT_ROOT / "db" / "schema" / "identifier_mapping.json").read_text(encoding="utf-8")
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
    cfg = DbConfig(
        "127.0.0.1", 3306, "onix_tracking_test", "mig", "SuperSecret!123", 2, 5, 3, 0.1, 5
    )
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

    cfg = DbConfig("127.0.0.1", 3306, "onix_test", "mig", "Secret!123", 2, 5, 3, 0.1, 5)
    cur = MagicMock()
    # Active global lock -> must abort
    cur.fetchall.side_effect = [
        [(t,) for t in (*LEGACY_TABLES, "schema_migrations")],
    ]
    cur.fetchone.return_value = ("LOCKED",)
    with pytest.raises(UpgradePreconditionError, match="ONIX_GLOBAL_LOCK"):
        _verify_upgrade_preconditions(cur, cfg, tmp_path)


@pytest.mark.mysql_integration
def test_mysql_schema_parity_and_binary_uppercase_columns() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _make_app_cfg(Path(os.getenv("TMP", "/tmp")))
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
                    migration_lock_timeout=5,
                )
            )
        cur.close()
    finally:
        conn.close()


@pytest.mark.mysql_integration
def test_mysql_three_concurrent_workers_and_daemon_smoke(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    for i in range(1, 4):
        z = ftp_root / "incoming" / f"ONIX_CONC_{i:03d}.zip"
        with zipfile.ZipFile(z, "w") as zf:
            zf.writestr("001.add", f"ADD|ISBN|{i}\n")
            zf.writestr(
                "001.xml",
                '<?xml version="1.0"?><ONIXMessage release="3.0">'
                "<Header><Sender><SenderName>T</SenderName></Sender>"
                "<SentDateTime>20261217</SentDateTime></Header>"
                f"<Product><RecordReference>R{i}</RecordReference>"
                "<NotificationType>03</NotificationType></Product></ONIXMessage>",
            )
        ts = datetime.now(UTC).timestamp() - 300
        os.utime(z, (ts, ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=0,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(60140, 60160),
            use_ftps=False,
            cert_file=None,
            key_file=None,
        )
    )
    ftp_port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    app_cfg = _make_app_cfg(tmp_path, ftp_port=ftp_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # 1. Three concurrent workers racing under global lock
        run_id, _ = create_automation_run(db)
        with FtpClient(app_cfg.ftp) as scan_fc:
            scan_res = scan_and_register(db, scan_fc, run_id=run_id, orch_cfg=app_cfg.orch)
            assert scan_res.newly_registered == 3

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT DISTINCT STATUS, FILE_STATUS FROM {TAB_FTP_FILES}")
            assert cur.fetchall() == [("SCHEDULED", "SCHEDULED")]
            cur.close()

        barrier = threading.Barrier(3)

        def _worker_run(idx: int) -> int:
            barrier.wait(timeout=5)
            w = Worker(app_cfg, db)
            w.lock_manager = LockManager(db, app_cfg.orch, worker_id=f"conc-worker-{idx}")
            with FtpClient(app_cfg.ftp) as fc:
                processed, _ = w.process_queued_files(run_id=run_id, ftp_client=fc)
            return processed

        with ThreadPoolExecutor(max_workers=3) as pool:
            counts = [f.result() for f in [pool.submit(_worker_run, i) for i in range(1, 4)]]
        assert sum(counts) == 3

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS = 'COMPLETED'")
            assert int(cur.fetchone()[0]) == 3
            cur.close()

        # 2. Real daemon subprocess starts cleanly and stops on terminate
        env = dict(os.environ)
        env.update(
            {
                "APP_ENV": "test",
                "ONIX_SKIP_DOTENV": "1",
                "PYTHONPATH": str(PROJECT_ROOT / "src"),
                "DB_HOST": app_cfg.db.host,
                "DB_PORT": str(app_cfg.db.port),
                "DB_NAME": app_cfg.db.database,
                "DB_USER": app_cfg.db.user,
                "DB_PASSWORD": app_cfg.db.password,
                "FTP_HOST": "127.0.0.1",
                "FTP_PORT": str(ftp_port),
                "FTP_USER": "onix",
                "FTP_PASSWORD": "onix_secret",
                "FTP_REMOTE_DIR": "/incoming",
                "STORAGE_DOWNLOAD_DIR": str(tmp_path / "dl2"),
                "STORAGE_EXTRACTED_DIR": str(tmp_path / "ext2"),
                "STORAGE_ARCHIVE_DIR": str(tmp_path / "arch2"),
                "STORAGE_LOG_DIR": str(tmp_path / "logs2"),
                "DOWNLOAD_POLL_INTERVAL_SECONDS": "1800",
            }
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "onix_automation.main", "daemon", "--interval", "2"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(2.5)
        assert proc.poll() is None, proc.stderr.read() if proc.stderr else ""
        proc.terminate()
        rc = proc.wait(timeout=10)
        assert rc is not None
    finally:
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)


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
            if py.name == "test_stage24_schema_refactor.py":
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


@pytest.mark.mysql_integration
def test_mysql_reduced_schema_scan_worker_and_a6_size_preserved(tmp_path: Path) -> None:
    """Verify scan vs worker without RUN_REF, A6 SIZE intact, and update_logs via HISTORY_ID."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.main import get_status_snapshot, maybe_run_download_worker
    from onix_automation.sql_utils import split_sql_statements

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    z = ftp_root / "incoming" / "ONIX_RED_001.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("001.add", "ADD|ISBN|1\n")
        zf.writestr(
            "001.xml",
            '<?xml version="1.0"?><ONIXMessage release="3.0">'
            "<Header><Sender><SenderName>T</SenderName></Sender>"
            "<SentDateTime>20261217</SentDateTime></Header>"
            "<Product><RecordReference>R1</RecordReference>"
            "<NotificationType>03</NotificationType></Product></ONIXMessage>",
        )
    ts = datetime.now(UTC).timestamp() - 300
    os.utime(z, (ts, ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            0,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (60170, 60190),
            False,
            None,
            None,
        )
    )
    ftp_port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    app_cfg = _make_app_cfg(tmp_path, ftp_port=ftp_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Create a scan row without RUN_REF / TIMEZONE / FAILED / FTP_ENTRIES / NOTIF_AT
        scan_id, scan_ref = create_automation_run(db)
        assert scan_ref == f"RUN-{scan_id}"
        with FtpClient(app_cfg.ftp) as fc:
            scan_res = scan_and_register(db, fc, run_id=scan_id, orch_cfg=app_cfg.orch)
        assert scan_res.newly_registered == 1

        # Download-worker poll creates zero worker-only tab_scan rows and processes the file
        maybe_run_download_worker(app_cfg, db, Worker(app_cfg, db), last_poll_at=None)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {TAB_SCAN}")
            assert int(cur.fetchone()[0]) == 1

            # Verify TAB_UPDATE_LOGS parent FILE_ID resolves cleanly via HISTORY_ID
            cur.execute(
                f"SELECT fh.FILE_ID, ul.COMPONENT, ul.STATUS FROM {TAB_UPDATE_LOGS} ul "
                f"JOIN {TAB_FILE_HISTORY} fh ON fh.HISTORY_ID = ul.HISTORY_ID"
            )
            ul_rows = cur.fetchall()
            assert len(ul_rows) >= 1 and all(r[0] is not None for r in ul_rows)
            cur.close()

        # Verify A6 artifact-size report still returns byte SIZE > 0
        report_stmts = split_sql_statements(
            (PROJECT_ROOT / "db" / "queries" / "manager_report.sql").read_text(encoding="utf-8")
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(report_stmts[5])  # A6
            a6_rows = cur.fetchall()
            assert len(a6_rows) >= 1
            assert all(int(r[6]) > 0 for r in a6_rows)
            cur.close()

        snap = get_status_snapshot(db)
        assert snap["last_run"] is not None
        assert snap["last_run"]["run_reference"] == f"RUN-{scan_id}"
        assert snap["last_run"]["files_completed"] == 1
        assert snap["last_run"]["files_failed"] == 0
    finally:
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)
