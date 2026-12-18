"""Regression and coverage tests for Stage 23: B10, B14, B28-B43."""

from __future__ import annotations

import ftplib
import os
import threading
import time
import zipfile
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from mysql.connector.errors import PoolError
from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

from onix_automation.adapters.base import ItemContext
from onix_automation.adapters.python_service import PythonServiceAdapter
from onix_automation.alerts import send_event_alert_email
from onix_automation.cleanup import run_cleanup
from onix_automation.config import (
    AppConfig,
    DbConfig,
    EmailConfig,
    FtpConfig,
    OrchestratorConfig,
    StorageConfig,
    validate_storage_writable,
)
from onix_automation.db import DatabaseManager, _conn_kwargs
from onix_automation.errors import ConfigError, NonRetryableError, RetryableError
from onix_automation.ftp_client import FtpClient, is_safe_remote_filename, parse_list_line
from onix_automation.main import _compute_daemon_wait_seconds
from onix_automation.main import main as cli_main
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.steps.onix_validate import (
    detect_onix_xml_file,
    identify_and_validate_onix_zip,
)
from onix_automation.worker import Worker
from tests.helpers import clear_alert_dedupe_cache, validate_onix_xml_bytes
from tests.test_stage18_bugfixes import _cleanup_db, _free_port, _make_cfg


def _write_zip(path: Path, members: dict[str, bytes | str]) -> None:
    with zipfile.ZipFile(path, "w") as zf:
        for name, content in members.items():
            zf.writestr(name, content)


def _age_file(path: Path, minutes: int = 3) -> None:
    ts = (datetime.now(UTC) - timedelta(minutes=minutes)).timestamp()
    os.utime(path, (ts, ts))


def _failing_py_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> dict[str, Any]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    raise RuntimeError("boom from child parser")


def _slow_py_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> dict[str, Any]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    time.sleep(10)
    return {"status": "SUCCESS", "records_processed": 1}


# ---------------------------------------------------------------------------
# B10, B30, B31, B32, B33, B34, B37, B38, B39, B40, B42, B43 Unit Tests
# ---------------------------------------------------------------------------


def test_b10_poll_default_and_retry_at_wake_window() -> None:
    db = MagicMock()
    db.run_with_retry.return_value = 12
    assert _compute_daemon_wait_seconds(db, 60) == 12.0
    db.run_with_retry.return_value = 0
    assert _compute_daemon_wait_seconds(db, 60) == 0.1
    db.run_with_retry.return_value = 180
    assert _compute_daemon_wait_seconds(db, 60) == 60.0


def test_b30_clock_skew_sends_email_and_auto_offset() -> None:
    clear_alert_dedupe_cache()
    future_dt = datetime.now(UTC) + timedelta(minutes=10)
    ftp_cfg = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="UTC",
        clock_offset_auto=True,
    )
    ftp_mock = MagicMock(spec=FtpClient)
    ftp_mock.cfg = ftp_cfg
    ftp_mock.alert_webhook_url = "https://hooks.example.com/alert"
    ftp_mock.last_ignored_dirs = []
    ftp_mock.detect_clock_offset_seconds.return_value = 0

    from onix_automation.ftp_client import RemoteFileInfo

    entry = RemoteFileInfo(
        name="001.add.zip",
        remote_path="/incoming/001.add.zip",
        size=100,
        modified_at=future_dt,
        time_source="mlsd",
    )
    ftp_mock.list_files.return_value = [entry]
    db = MagicMock()
    orch = OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 0, "skip_blocked")
    email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.example.com",
        internal_email_user="a@example.com",
        internal_email_pass="StrongPass#1234",
        email_from="a@example.com",
        email_to=("ops@example.com",),
    )

    with (
        patch("onix_automation.scanner.send_alert_webhook") as mock_wh,
        patch("onix_automation.scanner.send_event_alert_email") as mock_em,
    ):
        res = scan_and_register(
            db,
            ftp_mock,
            run_id=1,
            orch_cfg=orch,
            ftp_clock_offset_auto=True,
            email_cfg=email_cfg,
        )

    assert res.clock_skew_count == 1
    ftp_mock.detect_clock_offset_seconds.assert_called_once()
    mock_wh.assert_called_once()
    assert mock_wh.call_args.kwargs["event_type"] == "FTP_CLOCK_SKEW"
    mock_em.assert_called_once()
    assert mock_em.call_args.kwargs["event_type"] == "FTP_CLOCK_SKEW"


def test_b31_unexpected_files_ignored_and_alerted_with_recursive_dirs() -> None:
    clear_alert_dedupe_cache()
    from onix_automation.ftp_client import RemoteFileInfo

    ftp_cfg = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="UTC",
        allowed_extensions=(".zip",),
        recursive_dirs=("partner_a",),
    )
    ftp_mock = MagicMock(spec=FtpClient)
    ftp_mock.cfg = ftp_cfg
    ftp_mock.alert_webhook_url = "https://hooks.example.com/alert"
    ftp_mock.last_ignored_dirs = ["/incoming/unexpected_sub"]
    past_dt = datetime.now(UTC) - timedelta(minutes=10)
    entries = [
        RemoteFileInfo(
            name="bad.7z",
            remote_path="/incoming/bad.7z",
            size=50,
            modified_at=past_dt,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="empty.zip",
            remote_path="/incoming/empty.zip",
            size=0,
            modified_at=past_dt,
            time_source="mlsd",
        ),
    ]
    ftp_mock.list_files.return_value = entries
    db = MagicMock()
    orch = OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 0, "skip_blocked")
    email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.example.com",
        internal_email_user="a@example.com",
        internal_email_pass="StrongPass#1234",
        email_from="a@example.com",
        email_to=("ops@example.com",),
    )

    with (
        patch("onix_automation.scanner.send_alert_webhook") as mock_wh,
        patch("onix_automation.scanner.send_event_alert_email") as mock_em,
    ):
        res = scan_and_register(db, ftp_mock, run_id=5, orch_cfg=orch, email_cfg=email_cfg)

    assert res.total_zip_seen == 0
    assert set(res.ignored_entries) == {
        "non_zip:/incoming/bad.7z",
        "subfolder:/incoming/unexpected_sub",
        "zero_byte:/incoming/empty.zip",
    }
    mock_wh.assert_called_once()
    assert mock_wh.call_args.kwargs["event_type"] == "FTP_UNEXPECTED_ENTRY"
    mock_em.assert_called_once()
    assert mock_em.call_args.kwargs["event_type"] == "FTP_UNEXPECTED_ENTRY"


def test_b31_ftp_recursive_dirs_scans_configured_subfolders(tmp_path: Path) -> None:
    ftp_root = tmp_path / "ftp_root"
    inc = ftp_root / "incoming"
    sub_a = inc / "partner_a"
    sub_ignored = inc / "other_sub"
    sub_a.mkdir(parents=True)
    sub_ignored.mkdir(parents=True)
    sample_xml = "<ONIXMessage><Header/><Product/></ONIXMessage>"
    _write_zip(inc / "root_001.upd.zip", {"a.upd": sample_xml})
    _write_zip(sub_a / "sub_002.upd.zip", {"b.upd": sample_xml})
    _write_zip(
        sub_ignored / "ignored_003.upd.zip",
        {"c.upd": "<ONIXMessage><Header/><Product/></ONIXMessage>"},
    )

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (30000, 30009),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        cfg = FtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=False,
            tls_ca_file=None,
            timeout=10,
            time_source="auto",
            list_timezone="UTC",
            recursive_dirs=("partner_a",),
        )
        with FtpClient(cfg) as client:
            found = client.list_files()
        assert sorted(e.remote_path for e in found) == [
            "/incoming/partner_a/sub_002.upd.zip",
            "/incoming/root_001.upd.zip",
        ]
        assert client.last_ignored_dirs == ["/incoming/other_sub"]
    finally:
        server.close_all()
        thread.join(timeout=2)


def test_b32_db_ssl_ca_and_production_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ca_file = tmp_path / "rds-ca.pem"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", "utf-8")

    db_cfg = DbConfig(
        host="rds.example.com",
        port=3306,
        database="onix",
        user="onix_app",
        password="StrongPassword#2026",
        pool_size=5,
        connect_timeout=10,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.1,
        ssl_ca=str(ca_file),
        ssl_verify_identity=True,
    )
    kw = _conn_kwargs(db_cfg)
    assert kw["ssl_ca"] == str(ca_file)
    assert kw["ssl_verify_cert"] is True
    assert kw["ssl_verify_identity"] is True

    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "rds.example.com")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.delenv("DB_SSL_CA", raising=False)

    with pytest.raises(ConfigError, match="DB_SSL_CA"):
        AppConfig.from_env()

    monkeypatch.setenv("DB_SSL_CA", str(ca_file))
    monkeypatch.setenv("DB_SSL_VERIFY_IDENTITY", "false")
    with pytest.raises(ConfigError, match="DB_SSL_VERIFY_IDENTITY"):
        AppConfig.from_env()

    monkeypatch.setenv("DB_SSL_VERIFY_IDENTITY", "true")
    cfg = AppConfig.from_env()
    assert cfg.db.ssl_ca == str(ca_file)


def test_b33_storage_writable_check_and_docker_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    storage_cfg = StorageConfig(
        download_dir=tmp_path / "dl",
        extracted_dir=tmp_path / "ext",
        archive_dir=tmp_path / "arch",
        log_dir=tmp_path / "logs",
        min_free_disk_bytes=0,
    )
    validate_storage_writable(storage_cfg)

    with patch.object(Path, "write_bytes", side_effect=PermissionError("read-only volume")):
        with pytest.raises(ConfigError, match="not writable"):
            validate_storage_writable(storage_cfg)

        monkeypatch.setenv("APP_ENV", "development")
        monkeypatch.setenv("DB_HOST", "127.0.0.1")
        monkeypatch.setenv("DB_NAME", "onix_tracking")
        monkeypatch.setenv("DB_USER", "onix_app")
        monkeypatch.setenv("DB_PASSWORD", "test_pass")
        monkeypatch.setenv("FTP_HOST", "127.0.0.1")
        monkeypatch.setenv("FTP_USER", "onix")
        monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
        monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
        monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ext"))
        monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
        monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
        rc = cli_main(["run-once"])
        assert rc == 2
        assert "Storage permission error" in capsys.readouterr().err

    entrypoint = Path("scripts/docker_entrypoint.sh").read_text(encoding="utf-8")
    assert "chown -R 10001:10001" in entrypoint
    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    assert "docker_entrypoint.sh" in dockerfile
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "app_storage:/app/storage" in compose


def test_b34_email_no_new_files_modes(tmp_path: Path) -> None:
    from onix_automation.scanner import ScanResult
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    ist = ZoneInfo("Asia/Kolkata")
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    ftp_factory = MagicMock(return_value=MagicMock())

    def _run_with_mode(mode: str, slot_time: str) -> list[dict[str, Any]]:
        cfg = _make_app_cfg(tmp_path)
        cfg = replace(cfg, email=replace(cfg.email, email_no_new_files=mode))
        sink: list[dict[str, Any]] = []
        with (
            patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
            patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(1, "R1")),
            patch(
                "onix_automation.scheduler.scan_and_register",
                return_value=ScanResult(0, 0, 0, 0, 0),
            ),
            patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
            patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
        ):
            sched = ScheduledFtpScanner(
                cfg,
                db,
                now_fn=lambda: datetime(2026, 12, 8, 10, 0, tzinfo=ist),
                ftp_client_factory=ftp_factory,
                captured_email_sink=sink,
            )
            sched.run_slot(slot_date=date(2026, 12, 8), slot_time=slot_time)
        return sink

    assert _run_with_mode("never", "18:00") == []
    assert _run_with_mode("daily_summary", "10:00") == []
    assert _run_with_mode("daily_summary", "14:00") == []
    assert len(_run_with_mode("daily_summary", "18:00")) == 1
    assert len(_run_with_mode("every_scan", "10:00")) == 1


def test_b37_mlsd_and_list_skip_bad_entries_keep_good_entries() -> None:
    cfg = FtpConfig(
        host="127.0.0.1",
        port=21,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="UTC",
    )
    client = FtpClient(cfg)
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.return_value = [
        ("good1.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("missing_size.zip", {"type": "file", "modify": "20261201100000"}),
        ("bad_size.zip", {"type": "file", "size": "N/A", "modify": "20261201100000"}),
        ("bad_mod.zip", {"type": "file", "size": "100", "modify": "garbage"}),
        ("good2.zip", {"type": "file", "size": "200", "modify": "20261201100500"}),
    ]
    client._ftp = mock_ftp
    res = client.list_files()
    assert [r.name for r in res] == ["good1.zip", "good2.zip"]
    assert len(client.last_invalid_entries) == 3


def test_b38_listing_rejects_unsafe_names_and_symlinks() -> None:
    assert is_safe_remote_filename("good_001.zip") is True
    for bad in ("../../etc/evil.zip", "sub/x.zip", "bad\\x.zip", "evil\x00.zip", "bad\nname.zip"):
        assert is_safe_remote_filename(bad) is False

    assert (
        parse_list_line("lrwxrwxrwx 1 user group 12 Dec 01 10:00 link.zip -> /etc/passwd", "UTC")
        is None
    )

    cfg = FtpConfig(
        host="127.0.0.1",
        port=21,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="mlsd",
        list_timezone="UTC",
    )
    client = FtpClient(cfg)
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.return_value = [
        ("../../etc/evil.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("sub/x.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("nl\nname.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("valid.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
    ]
    client._ftp = mock_ftp
    res = client.list_files()
    assert [r.name for r in res] == ["valid.zip"]


def test_b39_storage_dir_safety_and_cleanup_preserves_unrelated_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "same"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "same"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    with pytest.raises(ConfigError, match="must not be the same"):
        StorageConfig.from_env()

    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "parent"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "parent" / "child"))
    with pytest.raises(ConfigError, match="overlap or nest"):
        StorageConfig.from_env()

    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ext"))
    monkeypatch.setenv("ARCHIVE_DIR", "/")
    with pytest.raises(ConfigError, match="root, home, or system"):
        StorageConfig.from_env()

    # Cleanup preserves unrelated manual files even if older than retention
    cfg = _make_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, archive_retention_days=1, event_retention_days=0))
    cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)

    old_ts = (datetime.now(UTC) - timedelta(days=10)).timestamp()
    manual_arch = cfg.storage.archive_dir / "IMPORTANT_manual_backup.sql"
    manual_arch.write_text("-- backup", encoding="utf-8")
    os.utime(manual_arch, (old_ts, old_ts))

    app_arch = cfg.storage.archive_dir / "10_old_processed.zip"
    app_arch.write_bytes(b"zip")
    os.utime(app_arch, (old_ts, old_ts))

    manual_log = cfg.storage.log_dir / "operator_notes.txt"
    manual_log.write_text("keep me", encoding="utf-8")
    os.utime(manual_log, (old_ts, old_ts))

    app_log = cfg.storage.log_dir / "10_10.log"
    app_log.write_text("log", encoding="utf-8")
    os.utime(app_log, (old_ts, old_ts))

    db = MagicMock()
    db.run_with_retry.return_value = (set(), {10})
    rep = run_cleanup(cfg, db, dry_run=False)
    assert manual_arch.exists()
    assert manual_log.exists()
    assert not app_arch.exists()
    assert not app_log.exists()
    assert len(rep.deleted_paths) == 2


def test_b40_email_subject_newline_sanitized() -> None:
    clear_alert_dedupe_cache()
    sink: list[dict[str, Any]] = []
    cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.example.com",
        internal_email_user="a@example.com",
        internal_email_pass="StrongPass#1234",
        email_from="a@example.com",
        email_to=("ops@example.com",),
    )
    ok = send_event_alert_email(
        cfg,
        event_type="MOVED_TO_HOLD",
        file_id=7,
        file_name="bad\r\nInjected: header.zip",
        error_summary="corrupt",
        captured_sink=sink,
    )
    assert ok is True
    assert "\r" not in sink[0]["subject"]
    assert "\n" not in sink[0]["subject"]
    assert "'bad\\r\\nInjected: header.zip'" in sink[0]["body"]


def test_b42_db_pool_exhaustion_waits_and_recovers() -> None:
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


def test_b43_coverage_adapters_cleanup_and_onix_validate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. PythonServiceAdapter crash and abort_active
    item = tmp_path / "x.xml"
    item.write_text("<ONIXMessage/>", encoding="utf-8")
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{_failing_py_parser.__module__}.{_failing_py_parser.__qualname__}",
    )
    py_err = PythonServiceAdapter(
        name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=5
    )
    res_err = py_err.process_item(ItemContext(1, 1, 1, item, "XML", "k", 1, None))
    assert res_err.status == "FAILED" and "boom from child parser" in (res_err.error_message or "")

    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{_slow_py_parser.__module__}.{_slow_py_parser.__qualname__}",
    )
    py_slow = PythonServiceAdapter(
        name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=10
    )
    res_list = []
    t = threading.Thread(
        target=lambda: res_list.append(
            py_slow.process_item(ItemContext(1, 1, 2, item, "XML", "k", 1, None))
        )
    )
    t.start()
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and py_slow._active_proc is None:
        time.sleep(0.05)
    py_slow.abort_active()
    t.join(timeout=12)
    assert len(res_list) == 1 and res_list[0].status == "FAILED"

    # 2. onix_validate branches (UTF-16BE, UTF-32LE, empty bytes, disallowed ENTITY, missing zip)
    xml_body = '<?xml version="1.0"?><ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    u16be = tmp_path / "be.upd"
    u16be.write_bytes(xml_body.encode("utf-16"))
    assert detect_onix_xml_file(u16be).is_valid_onix_xml is True

    u32le = tmp_path / "le.upd"
    u32le.write_bytes(xml_body.encode("utf-32"))
    assert detect_onix_xml_file(u32le).is_valid_onix_xml is True

    with pytest.raises(NonRetryableError, match="empty"):
        validate_onix_xml_bytes(b"   ", entry_name="e.upd")
    with pytest.raises(NonRetryableError, match="DOCTYPE/ENTITY"):
        validate_onix_xml_bytes(
            b'<!DOCTYPE ONIXMessage [<!ENTITY x "1">]>'
            b"<ONIXMessage><Header/><Product/></ONIXMessage>",
            entry_name="xxe.upd",
        )
    with pytest.raises(NonRetryableError, match="Validated ZIP not found"):
        identify_and_validate_onix_zip(tmp_path / "missing.zip", max_uncompressed_bytes=1024)
    no_add = tmp_path / "no_add.zip"
    _write_zip(no_add, {"readme.txt": "hello"})
    with pytest.raises(NonRetryableError, match="No .add or .upd"):
        identify_and_validate_onix_zip(no_add, max_uncompressed_bytes=1024)


# ---------------------------------------------------------------------------
# MySQL + Dummy FTP Integration Regression Tests (B14, B28, B29, B35, B36)
# ---------------------------------------------------------------------------


@pytest.mark.mysql_integration
def test_b14_rollback_identical_file_after_other_completed_not_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B14: Uploading A -> B -> A (rollback) processes the second A instead of skipping it."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    payload_a = (
        '<ONIXMessage release="3.0"><Header/><Product><Title>A</Title></Product></ONIXMessage>'
    )
    payload_b = (
        '<ONIXMessage release="3.0"><Header/><Product><Title>B</Title></Product></ONIXMessage>'
    )
    _write_zip(incoming / "001_a.upd.zip", {"a.upd": payload_a})
    _age_file(incoming / "001_a.upd.zip", minutes=5)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (30000, 30009),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    monkeypatch.setenv("DEDUPE_BY_CONTENT", "true")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        r1, ref1 = create_automation_run(db)
        assert Worker(cfg, db).run_once(run_id=r1, run_reference=ref1).files_completed == 1

        _write_zip(incoming / "002_b.upd.zip", {"b.upd": payload_b})
        _age_file(incoming / "002_b.upd.zip", minutes=4)
        r2, ref2 = create_automation_run(db)
        assert Worker(cfg, db).run_once(run_id=r2, run_reference=ref2).files_completed == 1

        _write_zip(incoming / "003_a_rollback.upd.zip", {"a.upd": payload_a})
        _age_file(incoming / "003_a_rollback.upd.zip", minutes=3)
        r3, ref3 = create_automation_run(db)
        s3 = Worker(cfg, db).run_once(run_id=r3, run_reference=ref3)
        assert s3.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            assert cur.fetchall() == [
                ("001_a.upd.zip", "COMPLETED"),
                ("002_b.upd.zip", "COMPLETED"),
                ("003_a_rollback.upd.zip", "COMPLETED"),
            ]
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_b28_network_retry_budget_12_attempts_then_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B28: Network errors get 12 retries (FAILED through attempt 12, HOLD on 13th)."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_zip(
        incoming / "001_net.upd.zip",
        {"a.upd": '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'},
    )
    _age_file(incoming / "001_net.upd.zip", minutes=5)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (30000, 30009),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(
        cfg,
        orch=replace(cfg.orch, max_retries=3, network_max_retries=12),
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with patch.object(
            FtpClient, "download_file", side_effect=RetryableError("transient socket reset")
        ):
            for attempt in range(1, 13):
                rid, ref = create_automation_run(db)
                Worker(cfg, db).run_once(run_id=rid, run_reference=ref)
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute("SELECT STATUS, NETWORK_RETRIES FROM tab_ftp_files")
                    st, nr = cur.fetchone()
                    assert st == "FAILED", f"expected FAILED on attempt {attempt}, got {st}"
                    assert nr == attempt
                    cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
                    conn.commit()
                    cur.close()

            # 13th failure exhausts NETWORK_MAX_RETRIES=12 -> HOLD
            rid13, ref13 = create_automation_run(db)
            Worker(cfg, db).run_once(run_id=rid13, run_reference=ref13)
            with db.connection() as conn:
                cur = conn.cursor()
                cur.execute("SELECT STATUS, NETWORK_RETRIES FROM tab_ftp_files")
                assert cur.fetchone() == ("HOLD", 12)
                cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_b29_missing_remote_file_retries_then_skipped_not_hold_strict_unblocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B29: Missing remote file retries 3x then SKIPPED (REMOTE_GONE); strict continues."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    f1 = incoming / "001_vanish.upd.zip"
    f2 = incoming / "002_second.upd.zip"
    valid_xml = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    _write_zip(f1, {"a.upd": valid_xml})
    _write_zip(f2, {"b.upd": valid_xml})
    _age_file(f1, minutes=5)
    _age_file(f2, minutes=5)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (30000, 30009),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(cfg, orch=replace(cfg.orch, max_retries=3, ordering_mode="strict"))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with FtpClient(cfg.ftp) as ftp:
            r0, _ = create_automation_run(db)
            scan_and_register(db, ftp, run_id=r0, orch_cfg=cfg.orch)

            # Remove 001_vanish.upd.zip from FTP before download
            f1.unlink()
            worker = Worker(cfg, db)
            for _ in range(3):
                rid, _ = create_automation_run(db)
                worker.process_queued_files(run_id=rid, ftp_client=ftp)
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT STATUS FROM tab_ftp_files "
                        "WHERE SUBSTRING_INDEX(FILE_PATH, '/', -1) = '001_vanish.upd.zip'"
                    )
                    assert cur.fetchone()[0] == "FAILED"
                    cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
                    conn.commit()
                    cur.close()

            # 4th attempt skips 001_vanish.upd.zip (REMOTE_GONE) and strict mode proceeds
            rid4, _ = create_automation_run(db)
            with patch("onix_automation.worker.send_alert_webhook") as mock_wh:
                worker.process_queued_files(run_id=rid4, ftp_client=ftp)
            assert any(c.kwargs.get("event_type") == "REMOTE_GONE" for c in mock_wh.call_args_list)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            assert cur.fetchall() == [
                ("001_vanish.upd.zip", "SKIPPED"),
                ("002_second.upd.zip", "COMPLETED"),
            ]
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_b35_b36_empty_binary_html_onix_items_hold_and_valid_tsv_skipped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B35/B36: empty/binary/HTML ONIX-extension items -> HOLD; valid TSV -> SKIPPED, no alert."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    valid_xml = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'

    _write_zip(incoming / "001_mixed_empty.upd.zip", {"good.xml": valid_xml, "b.upd": b""})
    _write_zip(incoming / "002_single_empty.add.zip", {"a.add": b""})
    _write_zip(
        incoming / "003_html_error.add.zip",
        {"err.add": "<html><body><h1>502 Bad Gateway</h1></body></html>"},
    )
    _write_zip(incoming / "004_binary.upd.zip", {"bin.upd": b"\x00\x01\x02\xff\xfe\xfd"})
    _write_zip(incoming / "005_valid_tsv.add.zip", {"ok.add": "ORGID\tORGN\n1\tBW\n"})
    for p in incoming.glob("*.zip"):
        _age_file(p, minutes=5)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (30000, 30009),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(
        cfg,
        orch=replace(cfg.orch, max_retries=0),
        ops=replace(cfg.ops, content_detect_onix_xml=True),
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        rid, ref = create_automation_run(db)
        with patch("onix_automation.worker.send_alert_webhook") as mock_wh:
            Worker(cfg, db).run_once(run_id=rid, run_reference=ref)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            statuses = dict(cur.fetchall())
            cur.close()

        assert statuses == {
            "001_mixed_empty.upd.zip": "HOLD",
            "002_single_empty.add.zip": "HOLD",
            "003_html_error.add.zip": "HOLD",
            "004_binary.upd.zip": "HOLD",
            "005_valid_tsv.add.zip": "SKIPPED",
        }
        # TSV SKIPPED must NOT emit UNEXPECTED_SKIPPED alert; the 4 HOLDs emit MOVED_TO_HOLD
        assert all(
            c.kwargs.get("event_type") != "UNEXPECTED_SKIPPED" for c in mock_wh.call_args_list
        )
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
