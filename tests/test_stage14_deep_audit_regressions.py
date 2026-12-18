"""Stage 14 regression tests for deep-audit bug fixes and breakpoints."""

from __future__ import annotations

import ftplib
import logging
import os
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from mysql.connector import Error as MySQLError
from mysql.connector.errors import PoolError

from onix_automation.adapters.cli import parse_cli_json_output
from onix_automation.alerts import send_alert_webhook
from onix_automation.cleanup import run_cleanup
from onix_automation.config import (
    AppConfig,
    DbConfig,
    FtpConfig,
    OperationalConfig,
    validate_production_config,
)
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.errors import ConfigError, RetryableError
from onix_automation.ftp_client import FtpClient, parse_list_line
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.lock import HeartbeatThread
from onix_automation.main import configure_logging, maybe_run_download_worker
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.steps import StepContext
from onix_automation.steps.verify import run_verify


def _dummy_db_cfg() -> DbConfig:
    return DbConfig(
        "127.0.0.1", 3306, "onix_tracking", "onix_app", "StrongPass!1234", 2, 5, 3, 0.01, 5
    )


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


def test_config_and_alerts_validation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert (
        send_alert_webhook(
            "file:///etc/passwd",
            event_type="MOVED_TO_HOLD",
            file_id=1,
            file_name="a.zip",
            error_summary="err",
        )
        is False
    )

    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix")
    monkeypatch.setenv("DB_USER", "u")
    monkeypatch.setenv("DB_PASSWORD", "StrongPass!1234")
    monkeypatch.setenv("DB_PORT", "70000")
    with pytest.raises(ConfigError, match="<= 65535"):
        DbConfig.from_env()

    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_MIGRATOR_USER", "mig")
    monkeypatch.delenv("DB_MIGRATOR_PASSWORD", raising=False)
    with pytest.raises(ConfigError, match="DB_MIGRATOR_PASSWORD is required"):
        DbConfig.from_env(prefer_migrator=True)

    monkeypatch.setenv("DB_MIGRATION_LOCK_TIMEOUT", "45")
    assert DbConfig.from_env().migration_lock_timeout == 45

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "ftp://bad.example/hook")
    with pytest.raises(ConfigError, match="ALERT_WEBHOOK_URL"):
        OperationalConfig.from_env()
    monkeypatch.delenv("ALERT_WEBHOOK_URL")

    monkeypatch.setenv("LOG_LEVEL", "VERBOSE")
    with pytest.raises(ConfigError, match="LOG_LEVEL"):
        OperationalConfig.from_env()
    monkeypatch.delenv("LOG_LEVEL")

    monkeypatch.setenv("FTP_HOST", "ftp.test")
    monkeypatch.setenv("FTP_USER", "u")
    monkeypatch.setenv("FTP_PASSWORD", "StrongPass!1234")
    monkeypatch.setenv("FTP_TLS_CA_FILE", str(tmp_path / "missing_ca.pem"))
    with pytest.raises(ConfigError, match="FTP_TLS_CA_FILE"):
        FtpConfig.from_env()


def test_validate_production_config_blocks_weak_business_db_password(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("ONIX_SKIP_DOTENV", raising=False)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongAppPass!1234")
    monkeypatch.setenv("FTP_HOST", "ftp.test")
    monkeypatch.setenv("FTP_USER", "ftp_u")
    monkeypatch.setenv("FTP_PASSWORD", "StrongFtpPass!1234")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("CODE_UPDATER_CLI_CMD", "echo ok")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", "echo ok")
    monkeypatch.setenv("BUSINESS_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("BUSINESS_DB_NAME", "biz")
    monkeypatch.setenv("BUSINESS_DB_USER", "biz_u")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "short")
    monkeypatch.setenv("DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("EXTRACTED_DIR", str(tmp_path / "ext"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    with pytest.raises(ConfigError, match="BUSINESS_DB_PASSWORD"):
        cfg = AppConfig.from_env()
        validate_production_config(cfg)


def test_ftp_client_connect_leak_list_feb29_mlsd_mdtm_and_stat_file() -> None:
    # 1. Feb 29 in leap-year fallback (2025 -> 2024-02-29) and non-leap fallback (2026 -> None)
    parsed_2025 = parse_list_line(
        "-rw-r--r-- 1 ftp ftp 1234 Feb 29 10:00 leap.zip",
        "UTC",
        datetime(2025, 3, 1, 12, 0, tzinfo=UTC),
    )
    assert parsed_2025 == ("leap.zip", 1234, datetime(2024, 2, 29, 10, 0, tzinfo=UTC))
    parsed_2026 = parse_list_line(
        "-rw-r--r-- 1 ftp ftp 1234 Feb 29 10:00 leap.zip",
        "UTC",
        datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
    )
    assert parsed_2026 == ("leap.zip", 1234, None)

    # 2. Failed connect closes local ftp socket
    mock_ftp = MagicMock()
    mock_ftp.login.side_effect = ftplib.error_perm("530 Login incorrect")
    cfg = FtpConfig(
        "ftp.test", 21, "u", "p", "/incoming", True, False, True, None, 5, "auto", "UTC"
    )
    client = FtpClient(cfg)
    with (
        patch("onix_automation.ftp_client.ftplib.FTP", return_value=mock_ftp),
        pytest.raises(RetryableError),
    ):
        client.connect()
    mock_ftp.close.assert_called_once()

    # 3. _list_via_mdtm treats 550 No files found as empty list
    mock_ftp2 = MagicMock()
    mock_ftp2.nlst.side_effect = ftplib.error_perm("550 No files found")
    assert client._list_via_mdtm(mock_ftp2, "/incoming") == []

    # 4. _list_via_mlsd raises RetryableError when size fact missing
    mock_ftp3 = MagicMock()
    mock_ftp3.mlsd.return_value = [("a.zip", {"type": "file"})]
    with pytest.raises(RetryableError, match="missing 'size'"):
        client._list_via_mlsd(mock_ftp3, "/incoming")

    # 5. stat_file in mlsd fallback calls cwd(remote_dir)
    mlsd_cfg = FtpConfig(
        "ftp.test", 21, "u", "p", "/incoming", True, False, True, None, 5, "mlsd", "UTC"
    )
    mlsd_client = FtpClient(mlsd_cfg)
    mock_ftp4 = MagicMock()
    mock_ftp4.sock = object()
    mock_ftp4.sendcmd.side_effect = ftplib.error_perm("502 MLST not implemented")
    mock_ftp4.mlsd.return_value = [("target.zip", {"type": "file", "size": "42"})]
    mlsd_client._ftp = mock_ftp4
    res = mlsd_client.stat_file("/incoming/target.zip")
    assert res is not None and res.size == 42
    mock_ftp4.cwd.assert_called_once_with("/incoming")


def test_cli_json_rejects_bool_and_verify_requires_all_rows() -> None:
    res_bool_rp = parse_cli_json_output('{"status":"SUCCESS","records_processed":true}')
    assert res_bool_rp.status == "FAILED"

    res_bad_cnt = parse_cli_json_output(
        '{"status":"SUCCESS","counts":[{"target_table":"books","inserted":true}]}'
    )
    assert res_bad_cnt.status == "FAILED"

    # run_verify rejects when one update_log row is FAILED alongside a SUCCESS row
    cur = MagicMock()
    cur.fetchall.side_effect = [
        [("ONIX_ENGINE", "SUCCESS")],
        [(10, "a.xml", "XML", "COMPLETED")],
        [("SUCCESS",), ("FAILED",)],
    ]
    conn = MagicMock()
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, operation_name="": fn(conn)

    from onix_automation.config import ComponentConfig

    app_cfg = MagicMock()
    app_cfg.components = ComponentConfig(
        ("*.dd",),
        ("*.upd",),
        ("ADD", "XML"),
        "s",
        "s",
        ("ADD",),
        ("XML",),
        False,
        60,
        True,
        True,
        False,
    )
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(unsafe=True),
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="a.zip",
        remote_file_path="/a.zip",
        expected_file_size=10,
        existing_checksum="abc",
        lock_lost_event=threading.Event(),
    )
    with pytest.raises(RetryableError, match="VERIFY failed"):
        run_verify(ctx)


def test_cleanup_protects_queued_and_checks_actual_deletion(tmp_path: Path) -> None:
    dl = tmp_path / "dl"
    ext = tmp_path / "ext"
    arch = tmp_path / "arch"
    logs = tmp_path / "logs"
    for d in (dl, ext, arch, logs):
        d.mkdir()
    q_arch = arch / "7_queued.zip"
    q_arch.write_bytes(b"zip")
    old_ts = 1_000_000.0
    os.utime(q_arch, (old_ts, old_ts))

    conn = MagicMock()
    cur = MagicMock()
    cur.fetchall.return_value = [(7, "SCHEDULED")]
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, operation_name="": fn(conn)

    app_cfg = MagicMock()
    app_cfg.storage.download_dir = dl
    app_cfg.storage.extracted_dir = ext
    app_cfg.storage.archive_dir = arch
    app_cfg.storage.log_dir = logs
    app_cfg.ops.archive_retention_days = 1
    app_cfg.ops.event_retention_days = 0

    rep = run_cleanup(app_cfg, db, dry_run=False)
    assert q_arch.exists()
    assert str(q_arch) not in rep.deleted_paths


def test_main_download_worker_finalizes_failed_run_and_closes_log_handlers(tmp_path: Path) -> None:
    from logging.handlers import RotatingFileHandler

    log_dir = tmp_path / "logs"
    configure_logging(log_dir, "INFO", "text")
    first_handlers = [h for h in logging.getLogger().handlers if isinstance(h, RotatingFileHandler)]
    assert len(first_handlers) == 1
    configure_logging(log_dir, "INFO", "text")
    for h in first_handlers:
        assert h.stream is None or h.stream.closed
    for h in list(logging.getLogger().handlers):
        logging.getLogger().removeHandler(h)
        h.close()

    worker = MagicMock()
    worker.shutdown_event = threading.Event()
    worker.process_queued_files.side_effect = RuntimeError("ftp boom")
    db = MagicMock()
    app_cfg = MagicMock()
    app_cfg.ops.download_poll_interval_seconds = 1800
    app_cfg.orch.ordering_mode = "skip_blocked"
    app_cfg.ops.alert_webhook_url = None

    with (
        patch("onix_automation.main._has_eligible_queued_files", return_value=True),
        patch("onix_automation.main.create_automation_run") as scan_create_mock,
        patch("onix_automation.main.FtpClient") as ftp_cls,
    ):
        ftp_cls.return_value.__enter__.return_value = MagicMock()
        ftp_cls.return_value.__exit__.return_value = False
        with pytest.raises(RuntimeError, match="ftp boom"):
            maybe_run_download_worker(app_cfg, db, worker, last_poll_at=None)
    scan_create_mock.assert_not_called()
    worker.process_queued_files.assert_called_once()
    assert worker.process_queued_files.call_args.kwargs["run_id"] is None


def test_heartbeat_request_stop_suppresses_spurious_self_fence() -> None:
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.rowcount = 0
    mock_conn.cursor.return_value = mock_cur
    hb = HeartbeatThread(
        db_cfg=_dummy_db_cfg(),
        worker_id="w1",
        fencing_token=1,
        process_id=1,
        heartbeat_seconds=0.05,
        heartbeat_fail_limit_seconds=1.0,
    )
    hb.request_stop()
    with patch("onix_automation.lock.create_direct_connection", return_value=mock_conn):
        hb._run()
    assert not hb.lock_lost.is_set()


def test_scheduler_midnight_grace_and_get_lock_null_fail_closed(tmp_path: Path) -> None:
    from onix_automation.config import EmailConfig, ScanScheduleConfig

    app_cfg = MagicMock()
    app_cfg.scan_schedule = ScanScheduleConfig(("23:50",), "Asia/Kolkata", 10, 30)
    app_cfg.ftp.scan_max_seconds = 60
    app_cfg.ftp.remote_dir = "/incoming"
    app_cfg.email = EmailConfig(
        False,
        True,
        "mail.bookswagon.in",
        587,
        "",
        "",
        "",
        (),
        (),
        (),
        30,
        True,
    )

    from zoneinfo import ZoneInfo

    ist = ZoneInfo("Asia/Kolkata")
    db = MagicMock()
    with patch("onix_automation.scheduler.is_slot_already_handled", return_value=False):
        sched = ScheduledFtpScanner(app_cfg, db)
        due = sched.find_due_slot(datetime(2026, 12, 9, 0, 10, tzinfo=ist))
        assert due is not None and due[1] == "23:50"

    # GET_LOCK returning NULL fails closed
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_cur.fetchone.return_value = (None,)
    mock_conn.cursor.return_value = mock_cur
    db.connection.return_value.__enter__.return_value = mock_conn
    db.connection.return_value.__exit__.return_value = False
    out = sched.run_slot(slot_date=due[0], slot_time="23:50")
    assert out.scan_status == "FAILED"
    assert "NULL" in (out.error or "")


@pytest.mark.mysql_integration
def test_mysql_soak_script_bounded_cycles_and_fault_recovery(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.soak_test import run_soak

    from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        metrics = run_soak(
            duration_seconds=1.5,
            cycle_sleep_seconds=0.05,
            fault_every=2,
            work_dir=tmp_path / "soak",
            db_host=app_cfg.db.host,
            db_port=app_cfg.db.port,
            db_name=app_cfg.db.database,
            db_user=app_cfg.db.user,
            db_password=app_cfg.db.password,
            run_migrations=False,
        )
        assert metrics.cycles_completed >= 2
        assert metrics.unexpected_errors == 0
        assert metrics.stuck_running_files == 0
        assert metrics.stuck_running_runs == 0
    finally:
        _cleanup_db(db)
