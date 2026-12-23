"""Feature tests: integration/test_mysql_worker_pipeline.py."""

from __future__ import annotations

import errno
import io
import os
import shutil
import socket
import sys
import threading
import time
import zipfile
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
)
from onix_automation.adapters.stubs import SimulatedOnixEngineAdapter, StubCodeUpdaterAdapter
from onix_automation.cleanup import run_cleanup
from onix_automation.config import (
    AppConfig,
    ComponentConfig,
    DbConfig,
    EmailConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    ScanScheduleConfig,
    StorageConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.errors import LockLostError, RetryableError
from onix_automation.ftp_client import (
    FtpClient,
)
from onix_automation.lock import LockManager
from onix_automation.main import (
    evaluate_healthcheck,
    requeue_hold_file,
    skip_hold_file,
)
from onix_automation.scanner import compute_dedupe_key, create_automation_run, scan_and_register
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.steps import StepContext
from onix_automation.steps.onix_validate import (
    SKIPPED_MALFORMED_XML,
    SKIPPED_NON_XML_FORMAT,
    SKIPPED_UNEXPECTED_XML_ROOT,
)
from onix_automation.worker import (
    UNSUPPORTED_FILE_TYPE_REASON,
    Worker,
)
from tests.helpers import (
    DummyFtpConfig,
    build_ftp_server,
    generate_dummy_files,
    make_env_cfg,
    make_pipeline_cfg,
)
from tests.helpers import cleanup_db as _cleanup_db
from tests.helpers import free_port as _free_port
from tests.helpers import write_zip_entries as _write_zip

_VALID_ONIX_21_SHORT = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXmessage release="2.1">\n'
    "  <header><m174>Bookswagon</m174></header>\n"
    "  <product><a001>BOOK-002</a001></product>\n"
    "</ONIXmessage>\n"
)

_VALID_ONIX_30 = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">\n'
    "  <Header><Sender><SenderName>Bookswagon</SenderName></Sender></Header>\n"
    "  <Product><RecordReference>BOOK-001</RecordReference></Product>\n"
    "</ONIXMessage>\n"
)


def _make_cfg(
    tmp_path: Path,
    *,
    ftp_port: int = 2121,
    validate_add_upd_xml: bool = True,
    require_archive_before_complete: bool = True,
    download_poll_interval_seconds: int = 1800,
    cu_adapter: str = "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
    oe_adapter: str = "onix_automation.adapters.stubs.StubOnixEngineAdapter",
) -> AppConfig:
    return AppConfig(
        db=DbConfig(
            host=os.getenv("DB_HOST", "127.0.0.1"),
            port=int(os.getenv("DB_PORT", "3306")),
            database=os.getenv("DB_NAME", "onix_tracking_stage2_test"),
            user=os.getenv("DB_USER", "onix_app_s2"),
            password=os.getenv("DB_PASSWORD", "S2App!Pass#2026"),
            pool_size=4,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
        ),
        ftp=FtpConfig(
            "127.0.0.1",
            ftp_port,
            "onix",
            "onix_secret",
            "/incoming",
            True,
            False,
            True,
            None,
            10,
            "auto",
            "UTC",
        ),
        orch=OrchestratorConfig(3, 1, 5, 300, 30, 90, 0, 0, "skip_blocked"),
        storage=StorageConfig(
            tmp_path / "downloads",
            tmp_path / "extracted",
            tmp_path / "archive",
            tmp_path / "logs",
            0,
        ),
        zip_val=ZipValidationConfig(10_000_000, 512, 255, 500, 50_000_000, 100.0, 1024),
        components=ComponentConfig(
            ("*.dd",),
            ("*.upd",),
            ("ADD", "XML", "DD", "UPD"),
            cu_adapter,
            oe_adapter,
            ("ADD",),
            ("XML", "DD", "UPD"),
            False,
            60,
            True,
            True,
            False,
            validate_add_upd_xml=validate_add_upd_xml,
        ),
        ops=OperationalConfig(
            max_files_per_run=100,
            remote_action="none",
            remote_archive_dir="/archive",
            archive_retention_days=30,
            event_retention_days=0,
            clean_extracted_on_success=True,
            health_max_idle_hours=24,
            alert_webhook_url=None,
            log_level="INFO",
            log_format="text",
            download_poll_interval_seconds=download_poll_interval_seconds,
            require_archive_before_complete=require_archive_before_complete,
        ),
        business_db=None,
        scan_schedule=ScanScheduleConfig(("10:00", "14:00", "18:00"), "Asia/Kolkata", 10, 60),
        email=EmailConfig(),
    )


def _make_stage15_cfg(
    tmp_path: Path,
    *,
    ftp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str = "none",
    remote_archive_dir: str = "/archive",
) -> AppConfig:
    monkeypatch.setenv("DB_HOST", os.getenv("DB_HOST", "127.0.0.1"))
    monkeypatch.setenv("DB_PORT", os.getenv("DB_PORT", "3306"))
    monkeypatch.setenv("DB_NAME", os.getenv("DB_NAME", "onix_tracking_stage2_test"))
    monkeypatch.setenv("DB_USER", os.getenv("DB_USER", "onix_app_s2"))
    monkeypatch.setenv("DB_PASSWORD", os.getenv("DB_PASSWORD", "S2App!Pass#2026"))
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_PORT", str(ftp_port))
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    monkeypatch.setenv("FTP_TLS_VERIFY", "false")
    monkeypatch.setenv("REMOTE_ACTION", remote_action)
    monkeypatch.setenv("REMOTE_ACTION_ON_SKIPPED", "true")
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", remote_archive_dir)
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "downloads"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "extracted"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "archive"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MIN_FREE_DISK_BYTES", "0")
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "60")
    monkeypatch.setenv("BACKOFF_CAP", "300")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


def _write_onix_zip(path: Path, inner_name: str, body: str) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(inner_name, body)


def _make_stage16_cfg(
    tmp_path: Path,
    *,
    ftp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str = "none",
    remote_archive_dir: str = "/archive",
    max_file_bytes: int = 104_857_600,
    max_uncompressed_bytes: int = 524_288_000,
) -> AppConfig:
    monkeypatch.setenv("DB_HOST", os.getenv("DB_HOST", "127.0.0.1"))
    monkeypatch.setenv("DB_PORT", os.getenv("DB_PORT", "3306"))
    monkeypatch.setenv("DB_NAME", os.getenv("DB_NAME", "onix_tracking_stage2_test"))
    monkeypatch.setenv("DB_USER", os.getenv("DB_USER", "onix_app_s2"))
    monkeypatch.setenv("DB_PASSWORD", os.getenv("DB_PASSWORD", "S2App!Pass#2026"))
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_PORT", str(ftp_port))
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    monkeypatch.setenv("FTP_TLS_VERIFY", "false")
    monkeypatch.setenv("REMOTE_ACTION", remote_action)
    monkeypatch.setenv("REMOTE_ACTION_ON_SKIPPED", "true")
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", remote_archive_dir)
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "downloads"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "extracted"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "archive"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MIN_FREE_DISK_BYTES", "0")
    monkeypatch.setenv("MAX_FILE_BYTES", str(max_file_bytes))
    monkeypatch.setenv("MAX_UNCOMPRESSED_BYTES", str(max_uncompressed_bytes))
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "60")
    monkeypatch.setenv("BACKOFF_CAP", "300")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv("DD_FILE_PATTERNS", "*.dd,*_dd.xml,*_dd.txt,*.del")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


def _stage17_make_cfg(
    tmp_path: Path,
    *,
    ftp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str = "none",
    remote_action_on_skipped: bool = False,
) -> AppConfig:
    monkeypatch.setenv("DB_HOST", os.getenv("DB_HOST", "127.0.0.1"))
    monkeypatch.setenv("DB_PORT", os.getenv("DB_PORT", "3306"))
    monkeypatch.setenv("DB_NAME", os.getenv("DB_NAME", "onix_tracking_stage2_test"))
    monkeypatch.setenv("DB_USER", os.getenv("DB_USER", "onix_app_s2"))
    monkeypatch.setenv("DB_PASSWORD", os.getenv("DB_PASSWORD", "S2App!Pass#2026"))
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_PORT", str(ftp_port))
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    monkeypatch.setenv("FTP_TLS_VERIFY", "false")
    monkeypatch.setenv("REMOTE_ACTION", remote_action)
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", "/archive")
    monkeypatch.setenv("REMOTE_ACTION_ON_SKIPPED", "true" if remote_action_on_skipped else "false")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "downloads"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "extracted"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "archive"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MIN_FREE_DISK_BYTES", "0")
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("HEARTBEAT_SECONDS", "1")
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "2")
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "5")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "1")
    monkeypatch.setenv("BACKOFF_CAP", "10")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv("DOWNLOAD_POLL_INTERVAL_SECONDS", "1")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


def _age_file(path: Path, minutes: int = 2) -> None:
    ts = (datetime.now(UTC) - timedelta(minutes=minutes)).timestamp()
    os.utime(path, (ts, ts))


def _stage23_age_file(path: Path, minutes: int = 3) -> None:
    ts = (datetime.now(UTC) - timedelta(minutes=minutes)).timestamp()
    os.utime(path, (ts, ts))


class FlakyOnceOnixAdapter(ComponentAdapter):
    """Fails once on ONIX_001.dd, succeeds on retry (for item-level resume test)."""

    failed_once = False

    def process_item(self, ctx: ItemContext) -> ItemResult:
        if ctx.item_path.name == "ONIX_001.dd" and not FlakyOnceOnixAdapter.failed_once:
            FlakyOnceOnixAdapter.failed_once = True
            return ItemResult(status="FAILED", error_message="transient dd failure")
        return ItemResult(
            status="SUCCESS",
            counts=[TargetTableCount("books", inserted=2, updated=1, skipped=0)],
            records_processed=3,
        )


class InterruptingOnixAdapter(ComponentAdapter):
    """Triggers shutdown_event on first item to test SIGTERM handling."""

    worker_ref: Worker | None = None

    def process_item(self, _ctx: ItemContext) -> ItemResult:
        if InterruptingOnixAdapter.worker_ref is not None:
            InterruptingOnixAdapter.worker_ref.request_shutdown()
        return ItemResult(status="SUCCESS", counts=[], records_processed=0)


@pytest.mark.mysql_integration
def test_mysql_dedupe_different_filename_and_interrupted_first_download(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("book.xml", "<ONIXMessage/>")
        zf.writestr("book.add", "ADD")
        zf.writestr("book.dd", "DD")
        zf.writestr("book.upd", "UPD")
    zip_bytes = buf.getvalue()

    (incoming / "first.zip").write_bytes(zip_bytes)
    (incoming / "second_renamed.zip").write_bytes(zip_bytes)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31600, 31620),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    object.__setattr__(cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(cfg.orch, "stable_check_seconds", 0)
    object.__setattr__(cfg.orch, "backoff_base", 60)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # 4 & 5. Identical content with different filename -> 1 COMPLETED, 1 DUPLICATE SKIPPED
        r1, ref1 = create_automation_run(db)
        s1 = Worker(cfg, db).run_once(run_id=r1, run_reference=ref1)
        assert s1.files_completed == 1
        assert s1.files_failed == 0

        # Re-scan existing COMPLETED file -> 0 newly registered
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT FILE_STATUS, STATUS " "FROM tab_ftp_files " "ORDER BY FILE_ID ASC")
            statuses = cur.fetchall()
            cur.close()
        assert {tuple(r) for r in statuses} == {
            ("DOWNLOADED", "COMPLETED"),
            ("DUPLICATE", "SKIPPED"),
        }

        # 6. Interrupted first download (checksum remains NULL) -> subsequent retry completes
        (incoming / "third.zip").write_bytes(zip_bytes + b"")
        # Make third.zip distinct content
        with zipfile.ZipFile(incoming / "third.zip", "w") as zf:
            zf.writestr("book3.xml", "<ONIXMessage>3</ONIXMessage>")
            zf.writestr("book3.add", "ADD3")
            zf.writestr("book3.dd", "DD3")
            zf.writestr("book3.upd", "UPD3")

        r2, ref2 = create_automation_run(db)
        with patch(
            "onix_automation.ftp_client.FtpClient.download_file",
            side_effect=RetryableError("interrupted first download"),
        ):
            s2 = Worker(cfg, db).run_once(run_id=r2, run_reference=ref2)
        assert s2.files_failed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT CHECKSUM, STATUS FROM tab_ftp_files "
                "WHERE SUBSTRING_INDEX(FILE_PATH, '/', -1) = 'third.zip'"
            )
            csum, pstat = cur.fetchone()
            assert csum is None and pstat == "FAILED"
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        r3, ref3 = create_automation_run(db)
        s3 = Worker(cfg, db).run_once(run_id=r3, run_reference=ref3)
        assert s3.files_completed == 1
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_disk_full_retry_recovers_without_duplicate_audit_logs(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "disk_test.zip", "w") as zf:
        zf.writestr("a.add", "ADD")
        zf.writestr("b.xml", "<xml/>")

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31621, 31640),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    object.__setattr__(cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(cfg.orch, "stable_check_seconds", 0)
    object.__setattr__(cfg.orch, "backoff_base", 60)
    object.__setattr__(cfg.components, "require_items_per_component", False)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Run 1: ENOSPC during EXTRACT -> FAILED (not COMPLETED), original ZIP preserved
        r1, ref1 = create_automation_run(db)
        with patch(
            "onix_automation.steps.extract._copy_bounded",
            side_effect=OSError(errno.ENOSPC, "No space left on device"),
        ):
            s1 = Worker(cfg, db).run_once(run_id=r1, run_reference=ref1)
        assert s1.files_failed == 1
        assert s1.files_completed == 0
        assert len(list(cfg.storage.download_dir.glob("*_disk_test.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Run 2: disk space available -> retries from clean staging and COMPLETES with 0 dup logs
        r2, ref2 = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=r2, run_reference=ref2)
        assert s2.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone()[0] == "COMPLETED"
            cur.execute("SELECT COUNT(*) FROM tab_update_logs")
            assert int(cur.fetchone()[0]) == 2  # 1 for a.add, 1 for b.xml (no duplicates)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_crash_after_archive_before_completed_no_reextraction(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Crash after archive before COMPLETED resumes straight to COMPLETED without re-extraction."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    parser_script = tmp_path / "ext_onix_crash_cli.py"
    marker_log = tmp_path / "ext_crash_calls.log"
    parser_script.write_text(
        "import json, sys\n"
        f"with open({str(marker_log)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(' '.join(sys.argv[1:]) + '\\n')\n"
        "print(json.dumps({'status': 'SUCCESS', "
        "'counts': [{'target_table': 'onix_titles', 'inserted': 1, 'updated': 0, 'skipped': 0}], "
        "'records_processed': 1}))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CODE_UPDATER_CLI_CMD", f'"{sys.executable}" "{parser_script}"')
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{parser_script}"')

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    p = incoming / "ONIX_CRASH_001.zip"
    with zipfile.ZipFile(p, "w") as zf:
        zf.writestr("items.add", _VALID_ONIX_30)
        zf.writestr("delta.upd", _VALID_ONIX_21_SHORT)
    old_ts = time.time() - 120
    os.utime(p, (old_ts, old_ts))

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        ftp_port = int(s.getsockname()[1])

    dummy_cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=ftp_port,
        user="onix",
        password="onix_secret",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(31621, 31640),
        use_ftps=False,
        cert_file=tmp_path / "c.pem",
        key_file=tmp_path / "k.pem",
    )
    server = build_ftp_server(dummy_cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = _make_cfg(
        tmp_path,
        ftp_port=ftp_port,
        validate_add_upd_xml=True,
        require_archive_before_complete=True,
        cu_adapter="onix_automation.adapters.cli.CliAdapter",
        oe_adapter="onix_automation.adapters.cli.CliAdapter",
    )
    cfg = replace(cfg, orch=replace(cfg.orch, backoff_base=60, backoff_cap=300))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        worker1 = Worker(cfg, db)

        # Simulate crash right after archival, before _complete commits COMPLETED
        orig_archive = worker1._archive_local_zip
        archived_paths: list[Path] = []

        def _archive_then_crash(ctx: StepContext) -> Path | None:
            res = orig_archive(ctx)
            if res is not None:
                archived_paths.append(res)
            raise RuntimeError("Simulated crash after archive before COMPLETED commit")

        with patch.object(worker1, "_archive_local_zip", side_effect=_archive_then_crash):
            summary1 = worker1.run_once(run_id=run_id, run_reference=run_ref)

        assert summary1.files_completed == 0
        assert summary1.files_failed == 1
        assert len(archived_paths) == 1 and archived_paths[0].is_file()
        assert len(marker_log.read_text(encoding="utf-8").splitlines()) == 2

        # Make retry immediately eligible and recover on restart
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        worker2 = Worker(cfg, db)
        run2_id, _ = create_automation_run(db)
        processed, interrupted = worker2.process_queued_files(run_id=run2_id, ftp_client=None)
        assert processed == 1 and interrupted is False

        # External extraction MUST NOT have executed again!
        assert len(marker_log.read_text(encoding="utf-8").splitlines()) == 2

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchall() == [("COMPLETED",)]
            cur.execute("SELECT PATH FROM tab_file_items WHERE KIND = 'SOURCE_ZIP'")
            assert str(archived_paths[0]) == str(cur.fetchone()[0])
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_e2e_post_download_filter_eligible_and_excluded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    _write_onix_zip(
        incoming / "001.add.zip",
        "001.add",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    _write_onix_zip(
        incoming / "002.UPD.ZIP",
        "002.upd",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    _write_onix_zip(
        incoming / "003.del.zip",
        "003.del",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    _write_onix_zip(
        incoming / "004.xml.zip",
        "004.xml",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    _write_onix_zip(incoming / "005.txt.zip", "005.txt", "plain text")
    _write_onix_zip(
        incoming / "006.DEL.ZIP",
        "006.del",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*"):
        os.utime(p, (old_ts, old_ts))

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

    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    cfg = _make_stage15_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_discovered == 6
        assert summary.files_completed == 4
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME, "
                "FILE_STATUS, STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = cur.fetchall()
            by_name = {r[1]: r for r in rows}

            assert by_name["001.add.zip"][2:4] == ("DOWNLOADED", "COMPLETED")
            assert by_name["002.UPD.ZIP"][2:4] == ("DOWNLOADED", "COMPLETED")
            assert by_name["003.del.zip"][2:4] == ("DOWNLOADED", "COMPLETED")
            assert by_name["006.DEL.ZIP"][2:4] == ("DOWNLOADED", "COMPLETED")

            for excluded in ("004.xml.zip", "005.txt.zip"):
                fid, _fn, fstat, pstat, emsg = by_name[excluded]
                assert fstat == "DOWNLOADED"
                assert pstat == "SKIPPED"
                assert emsg == UNSUPPORTED_FILE_TYPE_REASON

                # Excluded files must ONLY have DOWNLOAD step (no ZIP_VALIDATE..VERIFY)
                cur.execute(
                    "SELECT NAME, STATUS FROM tab_file_history "
                    "WHERE FILE_ID = %s AND KIND = 'STEP' ORDER BY HISTORY_ID ASC",
                    (fid,),
                )
                assert cur.fetchall() == [("DOWNLOAD", "SUCCESS")]

                # Excluded files must be archived in archive_dir
                cur.execute(
                    "SELECT PATH FROM tab_file_items " "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                    (fid,),
                )
                arch_path = Path(str(cur.fetchone()[0]))
                assert arch_path.parent.resolve() == cfg.storage.archive_dir.resolve()
                assert arch_path.is_file()

            # Global lock must be released
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_excluded_file_archive_failure_retries_and_releases_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_onix_zip(incoming / "retry_arch.txt.zip", "retry_arch.txt", "plain text")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "retry_arch.txt.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: simulate archive move failure (PermissionError)
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(shutil, "move", side_effect=PermissionError("archive permission denied")):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Local ZIP must still exist in download_dir (no data loss) & lock must be RELEASED
        dl_files = list(cfg.storage.download_dir.glob("*_retry_arch.txt.zip"))
        assert len(dl_files) == 1
        assert list(cfg.storage.archive_dir.glob("*")) == []

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: archive succeeds -> SKIPPED, archived, lock released, no ZIP_VALIDATE
        run2_id, run2_ref = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0

        assert list(cfg.storage.download_dir.glob("*_retry_arch.txt.zip")) == []
        arch_files = list(cfg.storage.archive_dir.glob("*_retry_arch.txt.zip"))
        assert len(arch_files) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
@pytest.mark.parametrize("remote_action", ["none", "move", "delete"])
def test_mysql_excluded_remote_action_none_move_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    # using shared DummyFtpConfig, build_ftp_server
    from onix_automation.db import DatabaseManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "excluded.txt.zip", "excluded.txt", "plain text")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "excluded.txt.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action=remote_action,
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with patch.object(shutil, "rmtree", wraps=shutil.rmtree) as rmtree_spy:
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_failed == 0
        # Extracted directory cleanup must NOT run for skipped files
        rmtree_spy.assert_not_called()

        # Local archive must contain the excluded ZIP
        assert len(list(cfg.storage.archive_dir.glob("*_excluded.txt.zip"))) == 1
        assert list(cfg.storage.download_dir.glob("*_excluded.txt.zip")) == []

        # Verify remote FTP incoming/archive state matches REMOTE_ACTION
        if remote_action == "none":
            assert (incoming / "excluded.txt.zip").is_file()
            assert not (remote_archive / "excluded.txt.zip").exists()
        elif remote_action == "move":
            assert not (incoming / "excluded.txt.zip").exists()
            assert (remote_archive / "excluded.txt.zip").is_file()
        elif remote_action == "delete":
            assert not (incoming / "excluded.txt.zip").exists()
            assert not (remote_archive / "excluded.txt.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_excluded_remote_action_failure_and_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    # using shared DummyFtpConfig, build_ftp_server
    from onix_automation.db import DatabaseManager
    from onix_automation.ftp_client import FtpClient
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "retry_remote.txt.zip", "retry_remote.txt", "plain text")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "retry_remote.txt.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: local archive succeeds, remote FTP move fails -> must NOT mark SKIPPED
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(
            FtpClient, "apply_remote_action", side_effect=OSError("FTP rename failed")
        ):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Local archive exists (1 copy), remote file in incoming, DB FAILED, lock RELEASED
        assert len(list(cfg.storage.archive_dir.glob("*_retry_remote.txt.zip"))) == 1
        assert (incoming / "retry_remote.txt.zip").is_file()
        assert not (remote_archive / "retry_remote.txt.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: remote move succeeds -> no duplicate archive, SKIPPED, lock RELEASED
        run2_id, run2_ref = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0

        assert len(list(cfg.storage.archive_dir.glob("*_retry_remote.txt.zip"))) == 1
        assert not (incoming / "retry_remote.txt.zip").exists()
        assert (remote_archive / "retry_remote.txt.zip").is_file()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_excluded_crash_recovery_after_local_archive_and_remote_action(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    # using shared DummyFtpConfig, build_ftp_server
    from onix_automation.db import DatabaseManager
    from onix_automation.lock import LockManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "crash_rec.txt.zip", "crash_rec.txt", "plain text")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "crash_rec.txt.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: remote move succeeds, then simulate crash before SKIPPED commit
        run1_id, run1_ref = create_automation_run(db)
        orig_release = LockManager.release_lock

        def _crash_on_skip(_self_lm: LockManager, _conn: object, _token: int) -> bool:
            raise RuntimeError("simulated crash before SKIPPED commit")

        with (
            patch.object(LockManager, "release_lock", new=_crash_on_skip),
            pytest.raises(RuntimeError, match="simulated crash"),
        ):
            Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)

        # Remote move already happened, local archive already exists, DB not yet SKIPPED
        assert not (incoming / "crash_rec.txt.zip").exists()
        assert (remote_archive / "crash_rec.txt.zip").is_file()
        assert len(list(cfg.storage.archive_dir.glob("*_crash_rec.txt.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_ftp_files SET STATUS = 'FAILED', RETRY_AT = UTC_TIMESTAMP(), "
                "heartbeat_at = NULL"
            )
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        # Attempt 2: recovery must NOT re-download or fail on missing incoming file,
        # must NOT duplicate archive, must mark SKIPPED and release lock.
        run2_id, run2_ref = create_automation_run(db)
        with patch.object(LockManager, "release_lock", new=orig_release):
            s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_crash_rec.txt.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_excluded_fencing_loss_prevents_skip_and_lock_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    # using shared DummyFtpConfig, build_ftp_server
    from onix_automation.db import DatabaseManager
    from onix_automation.errors import LockLostError
    from onix_automation.lock import LockManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_onix_zip(incoming / "fenced.txt.zip", "fenced.txt", "plain text")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "fenced.txt.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="delete",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        orig_assert = LockManager.assert_fenced
        calls = 0

        def _lose_lock_on_remote_record(self_lm: LockManager, conn: object, token: int) -> None:
            nonlocal calls
            calls += 1
            # Simulate lock stolen by another worker right before recording remote action done
            if calls >= 5:
                raise LockLostError("simulated lock stolen")
            orig_assert(self_lm, conn, token)

        with patch.object(LockManager, "assert_fenced", new=_lose_lock_on_remote_record):
            s = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert s.files_completed == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() != ("SKIPPED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_content_detection_routes_xml_vs_non_xml(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_xml = (
        b'\xef\xbb\xbf <?xml version="1.0" encoding="UTF-8"?>\n'
        b'<ONIXMessage release="3.0"><Header/><Product><RecordReference>1</RecordReference>'
        b"</Product></ONIXMessage>"
    )
    _write_zip(incoming / "001_valid.add.zip", {"001.add": valid_xml})
    _write_zip(incoming / "002_valid.upd.zip", {"002.upd": valid_xml})
    _write_zip(incoming / "003_valid.del.zip", {"003.del": valid_xml})
    _write_zip(incoming / "004_tsv.add.zip", {"004.add": "ORGID\tORGN\n1\tBW\n"})
    _write_zip(incoming / "005_tsv.upd.zip", {"005.upd": "ORGID\tORGN\n2\tBW\n"})
    _write_zip(incoming / "006_bad.upd.zip", {"006.upd": "<ONIXMessage><Product></ONIXMessage>"})
    _write_zip(incoming / "007_root.add.zip", {"007.add": "<Catalog><Book/></Catalog>"})
    _write_zip(incoming / "008_bad_tsv.add.zip", {"008.add": "123\t456\n1\t2\n"})
    _write_zip(incoming / "009_unknown.add.zip", {"009.add": "plain non-onix text\nline 2\n"})

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*.zip"):
        os.utime(p, (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        from onix_automation.adapters.stubs import (
            SimulatedOnixEngineAdapter,
            StubCodeUpdaterAdapter,
        )

        run_id, run_ref = create_automation_run(db)
        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ) as cu_spy,
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 9
        assert summary.files_completed == 3
        assert summary.files_failed == 1
        # Content-based routing: 3 ONIX XMLs (.add/.upd/.del) -> ONIX_ENGINE; all TSV/text skipped
        assert cu_spy.call_count == 0
        assert oe_spy.call_count == 3

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = cur.fetchall()
            status_map = {r[0]: (r[1], r[2]) for r in rows}
            assert status_map["001_valid.add.zip"][0] == "COMPLETED"
            assert status_map["002_valid.upd.zip"][0] == "COMPLETED"
            assert status_map["003_valid.del.zip"][0] == "COMPLETED"
            assert status_map["004_tsv.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["004_tsv.add.zip"][1] or "")
            assert "not a valid XML file" in (status_map["004_tsv.add.zip"][1] or "")
            assert status_map["005_tsv.upd.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["005_tsv.upd.zip"][1] or "")
            assert status_map["006_bad.upd.zip"][0] == "HOLD"
            assert SKIPPED_MALFORMED_XML in (status_map["006_bad.upd.zip"][1] or "")
            assert status_map["007_root.add.zip"][0] == "SKIPPED"
            assert SKIPPED_UNEXPECTED_XML_ROOT in (status_map["007_root.add.zip"][1] or "")
            assert status_map["008_bad_tsv.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["008_bad_tsv.add.zip"][1] or "")
            assert status_map["009_unknown.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["009_unknown.add.zip"][1] or "")

            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()

        # 8 non-HOLD ZIPs archived in archive_dir (006_bad.upd.zip moved to HOLD)
        assert len(list(cfg.storage.archive_dir.glob("*.zip"))) == 8
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_mixed_zip_processes_xml_and_excludes_tsv(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    _write_zip(
        incoming / "mixed.upd.zip",
        {
            "valid.upd": '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>',
            "notes.add": "ORGID\tORGN\n1\tBW\n",
        },
    )
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "mixed.upd.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with (
            patch("onix_automation.worker.send_alert_webhook") as mock_wh,
            patch("onix_automation.worker.send_event_alert_email") as mock_em,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 0
        assert summary.files_failed == 0
        mock_wh.assert_not_called()
        mock_em.assert_not_called()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, FILE_STATUS, ERROR_MSG FROM tab_ftp_files "
                "WHERE SUBSTRING_INDEX(FILE_PATH, '/', -1) = 'mixed.upd.zip'"
            )
            f_row = cur.fetchone()
            assert f_row is not None
            assert f_row[0] == "SKIPPED"
            assert f_row[1] == "DOWNLOADED"
            assert SKIPPED_NON_XML_FORMAT in (f_row[2] or "")
            assert "not a valid XML file" in (f_row[2] or "")

            cur.execute(
                "SELECT NAME, KIND, STATUS, ERROR_MSG FROM tab_file_items "
                "WHERE NAME IN ('valid.upd', 'notes.add') ORDER BY NAME ASC"
            )
            items = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}
            assert items["valid.upd"][0] == "UPD"
            assert items["notes.add"][0] == "OTHER"
            assert SKIPPED_NON_XML_FORMAT in (items["notes.add"][2] or "")

            cur.execute(
                "SELECT COUNT(*) FROM tab_file_history "
                "WHERE KIND = 'STEP' AND NAME IN ('CODE_UPDATER', 'ONIX_ENGINE')"
            )
            assert int(cur.fetchone()[0]) == 0
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
@pytest.mark.parametrize("remote_action", ["none", "move", "delete"])
def test_mysql_non_xml_remote_action_none_move_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_zip(incoming / "tsv_only.add.zip", {"tsv_only.add": "unknown plain text\nline2\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "tsv_only.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action=remote_action,
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_only.add.zip"))) == 1

        if remote_action == "none":
            assert (incoming / "tsv_only.add.zip").is_file()
        elif remote_action == "move":
            assert not (incoming / "tsv_only.add.zip").exists()
            assert (remote_archive / "tsv_only.add.zip").is_file()
        elif remote_action == "delete":
            assert not (incoming / "tsv_only.add.zip").exists()
            assert not (remote_archive / "tsv_only.add.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_non_xml_ftp_failure_retry_and_crash_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_zip(incoming / "tsv_retry.add.zip", {"tsv_retry.add": "unknown plain text\nline2\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "tsv_retry.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: remote FTP move fails -> local archive kept, DB FAILED, lock RELEASED
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(FtpClient, "apply_remote_action", side_effect=OSError("FTP timeout")):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1
        assert (incoming / "tsv_retry.add.zip").is_file()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: remote move succeeds, simulate crash before SKIPPED commit
        run2_id, run2_ref = create_automation_run(db)
        orig_release = LockManager.release_lock

        def _crash_on_skip(_self_lm: LockManager, _conn: object, _token: int) -> bool:
            raise RuntimeError("crash before SKIPPED commit")

        with (
            patch.object(LockManager, "release_lock", new=_crash_on_skip),
            pytest.raises(RuntimeError, match="crash before SKIPPED commit"),
        ):
            Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)

        assert not (incoming / "tsv_retry.add.zip").exists()
        assert (remote_archive / "tsv_retry.add.zip").is_file()
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_ftp_files SET STATUS = 'FAILED', RETRY_AT = UTC_TIMESTAMP(), "
                "heartbeat_at = NULL"
            )
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        # Attempt 3: crash recovery completes SKIPPED without duplicate archive or re-download
        run3_id, run3_ref = create_automation_run(db)
        with patch.object(LockManager, "release_lock", new=orig_release):
            s3 = Worker(cfg, db).run_once(run_id=run3_id, run_reference=run3_ref)
        assert s3.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_non_xml_fencing_loss_prevents_skip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_zip(incoming / "fenced_tsv.add.zip", {"fenced_tsv.add": "unknown plain text\nline2\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "fenced_tsv.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        orig_assert = LockManager.assert_fenced
        calls = 0

        def _lose_lock(self_lm: LockManager, conn: object, token: int) -> None:
            nonlocal calls
            calls += 1
            if calls >= 8:
                raise LockLostError("simulated lock stolen")
            orig_assert(self_lm, conn, token)

        with patch.object(LockManager, "assert_fenced", new=_lose_lock):
            s = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert s.files_completed == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() != ("SKIPPED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_txt_csv_binary_and_validate_flag_compatibility(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from onix_automation.adapters.stubs import SimulatedOnixEngineAdapter, StubCodeUpdaterAdapter

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_xml = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    _write_zip(incoming / "001_notes.txt.zip", {"notes.txt": "plain text content"})
    _write_zip(incoming / "002_sheet.csv.zip", {"sheet.csv": "col1,col2\n1,2\n"})
    _write_zip(incoming / "003_bin.dat.zip", {"blob.dat": b"\x00\x01\x02\xff\xfe"})
    _write_zip(incoming / "004_tsv.add.zip", {"tsv.add": "ORGID\tORGN\n1\tBW\n"})
    _write_zip(incoming / "005_valid.upd.zip", {"valid.upd": valid_xml})

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*.zip"):
        os.utime(p, (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    # Explicitly enable ONIX_VALIDATE_ADD_UPD_XML=true to verify content_detect_onix_xml
    # prevents pre-EXTRACT HOLD on TSV/TXT/CSV files.
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "true")
    cfg = AppConfig.from_env()
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ) as cu_spy,
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 5
        assert summary.files_completed == 1
        assert summary.files_failed == 0
        # Only 005_valid.upd -> ONIX_ENGINE; txt/csv/bin/tsv skip cleanly
        assert cu_spy.call_count == 0
        assert oe_spy.call_count == 1
        assert oe_spy.call_args[0][1].item_path.name == "valid.upd"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            for name in (
                "001_notes.txt.zip",
                "002_sheet.csv.zip",
                "003_bin.dat.zip",
                "004_tsv.add.zip",
            ):
                assert rows[name][0] == "SKIPPED"
                assert SKIPPED_NON_XML_FORMAT in (rows[name][1] or "")
            assert rows["005_valid.upd.zip"][0] == "COMPLETED"
            cur.close()

        assert len(list(cfg.storage.archive_dir.glob("*.zip"))) == 5
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.slow
@pytest.mark.mysql_integration
def test_mysql_nine_sample_zips_content_detection_e2e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    sample_dir = Path("storage/ftp_root/incoming")
    expected_names = (
        "385122_13682_20260304_00004.add.zip",
        "385122_13682_20260304_00005.add.zip",
        "760725_14192_20260513_00084.upd.zip",
        "760725_14192_20260513_00097.upd.zip",
        "760725_14192_20260513_00098.upd.zip",
        "760725_14204_20260514_00000.add.zip",
        "760725_14204_20260514_00000.del.zip",
        "760725_14204_20260514_00000.upd.zip",
        "760725_14204_20260514_00001.upd.zip",
    )
    sample_zips = [sample_dir / name for name in expected_names]
    if not all(p.is_file() for p in sample_zips):
        pytest.skip("9 sample ZIP files not present in storage/ftp_root/incoming")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for src_zip in sample_zips:
        dst_zip = incoming / src_zip.name
        shutil.copy2(src_zip, dst_zip)
        os.utime(dst_zip, (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        max_file_bytes=250_000_000,
        max_uncompressed_bytes=250_000_000,
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_discovered == 9
        assert summary.files_completed == 7
        assert summary.files_failed == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            assert rows["385122_13682_20260304_00004.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (rows["385122_13682_20260304_00004.add.zip"][1] or "")
            assert rows["385122_13682_20260304_00005.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (rows["385122_13682_20260304_00005.add.zip"][1] or "")
            for name in expected_names:
                if name.startswith("760725_"):
                    assert rows[name][0] == "COMPLETED"
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_sigterm_does_not_increment_retry_count(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "sig.upd.zip", "w") as zf:
        zf.writestr("sig.upd", '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>')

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

    cfg = _stage17_make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        worker = Worker(cfg, db)

        def _aborting_download(*_args: object, **_kwargs: object) -> None:
            worker.request_shutdown()
            raise RetryableError("aborted by shutdown")

        with patch.object(FtpClient, "download_file", side_effect=_aborting_download):
            summary = worker.run_once(run_id=run_id, run_reference=run_ref)

        assert summary.interrupted is True
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 0)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_remote_action_skipped_safe_default_and_auto_skip_event(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "tsv_keep.add.zip", "w") as zf:
        zf.writestr("tsv_keep.add", "unsupported plain text\nline 2\n")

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

    # REMOTE_ACTION=move, but REMOTE_ACTION_ON_SKIPPED=false (safe default)
    cfg = _stage17_make_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_action_on_skipped=False,
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        assert OperationalConfig.from_env().remote_action_on_skipped is False
        run_id, run_ref = create_automation_run(db)
        Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        # Remote file must NOT be moved/deleted when REMOTE_ACTION_ON_SKIPPED=false
        assert (incoming / "tsv_keep.add.zip").is_file()
        assert not (remote_archive / "tsv_keep.add.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            # Issue 13: automatic skip uses STEP_SKIPPED, NOT SKIPPED_BY_OPERATOR
            cur.execute(
                "SELECT NAME FROM tab_file_history WHERE KIND = 'EVENT' AND NAME = 'STEP_SKIPPED' "
                "AND message LIKE 'SKIPPED_NON_XML_FORMAT:%'"
            )
            assert cur.fetchone() == ("STEP_SKIPPED",)
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_history WHERE KIND = 'EVENT' "
                "AND name = 'SKIPPED_BY_OPERATOR'"
            )
            assert cur.fetchone() == (0,)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_pipeline_atomicity_resume_and_alerts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "001_mix.upd.zip", "w") as zf:
        zf.writestr("001.add", '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>')
        zf.writestr("001.upd", '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>')
    with zipfile.ZipFile(incoming / "002_tsv.add.zip", "w") as zf:
        zf.writestr("002.add", "ORGID\tORGN\n1\tBW\n")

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

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Item 12: FOUND_ROWS allows same-second UPDATE to report rowcount == 1
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED' WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()
        dconn = create_direct_connection(cfg.db)
        try:
            dcur = dconn.cursor()
            dcur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED' WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            assert dcur.rowcount == 1
            dcur.close()
        finally:
            dconn.close()

        # Run normal scan + process (001_mix completes; 002_tsv -> SKIPPED & extracted/<id> deleted)
        run1_id, run1_ref = create_automation_run(db)
        Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            rows = cur.fetchall()
            by_name = {r[1]: (r[0], r[2]) for r in rows}
            fid_mix, status_mix = by_name["001_mix.upd.zip"]
            fid_tsv, status_tsv = by_name["002_tsv.add.zip"]
            assert status_mix == "COMPLETED"
            assert status_tsv == "SKIPPED"
            # Item 14: extracted/<file_id> removed for SKIPPED
            assert not (cfg.storage.extracted_dir / str(fid_tsv)).exists()

            # Item 1: Requeue --from-download simulation & step resume check
            cur.execute("UPDATE tab_ftp_files SET STATUS = 'HOLD' WHERE FILE_ID = %s", (fid_mix,))
            conn.commit()
            cur.close()

        # Item 8: requeue --from-download deletes local files before commit
        dl_dummy = cfg.storage.download_dir / f"{fid_mix}_dummy.zip"
        cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
        dl_dummy.write_text("x", encoding="utf-8")
        assert requeue_hold_file(cfg, db, file_id=fid_mix, from_download=True) is True
        assert not dl_dummy.exists()

        # Item 1: DOWNLOAD(SUCCESS) after old ONIX_ENGINE(SUCCESS), then ONIX_ENGINE(FAILED)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT) "
                "VALUES (%s, %s, 'STEP', 'DOWNLOAD', 2, 'SUCCESS', UTC_TIMESTAMP())",
                (fid_mix, run1_id),
            )
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT) "
                "VALUES (%s, %s, 'STEP', 'ONIX_ENGINE', 2, 'FAILED', UTC_TIMESTAMP())",
                (fid_mix, run1_id),
            )
            conn.commit()
            cur.close()

        # Item 6: Permanent failure (retryable=False) moves directly to HOLD without retries
        from onix_automation.adapters.stubs import SimulatedOnixEngineAdapter

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_file_items SET STATUS = 'EXTRACTED' WHERE FILE_ID = %s",
                (fid_mix,),
            )
            conn.commit()
            cur.close()

        with (
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                return_value=ItemResult(status="FAILED", error_message="perm", retryable=False),
            ),
            FtpClient(cfg.ftp) as ftp,
        ):
            Worker(cfg, db).process_queued_files(run_id=run1_id, ftp_client=ftp)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files WHERE FILE_ID = %s", (fid_mix,))
            assert cur.fetchone() == ("HOLD", 0)
            cur.close()

        # Item 10: scanner INSERT fails loudly on over-long file_name
        ftp_bad = MagicMock()
        from onix_automation.ftp_client import RemoteFileInfo

        long_name = ("A" * 300) + ".upd.zip"
        ftp_bad.list_files.return_value = [
            RemoteFileInfo(
                name=long_name,
                remote_path=f"/incoming/{long_name}",
                size=10,
                modified_at=datetime.now(UTC) - timedelta(minutes=5),
                time_source="mdtm",
            )
        ]
        res_bad = scan_and_register(
            db, ftp_bad, run_id=run1_id, orch_cfg=cfg.orch, continue_on_registration_error=True
        )
        assert len(res_bad.failed_registrations) == 1

        # Item 11: Notification retry preserves original error_msg, uses backoff, drops payload
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan "
                "(STATUS, STARTED_AT, COMPLETED_AT, DISCOVERED, "
                "SLOT_DATE, SLOT_TIME, NOTIF_STATUS, NOTIF_TYPE, NOTIF_HASH, ERROR_MSG) "
                "VALUES ('PARTIAL', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 0, "
                "UTC_DATE(), '10:00', 'FAILED', 'NO_NEW_FILES', 'h11', 'orig partial err')"
            )
            s_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        sched = ScheduledFtpScanner(cfg, db)
        sched._pending_notif_payloads[s_id] = MagicMock(
            subject="s", body="b", notification_type="NO_NEW_FILES", fingerprint="h11"
        )
        with patch(
            "onix_automation.scheduler.send_alert_email", return_value=MagicMock(status="FAILED")
        ):
            assert sched.retry_pending_notifications(max_retries=1) == 1
            # Immediate second call in same poll window respects backoff (0 retried)
            assert sched.retry_pending_notifications(max_retries=1) == 0
        assert s_id not in sched._pending_notif_payloads

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT ERROR_MSG FROM tab_scan WHERE RUN_ID = %s", (s_id,))
            err_after = cur.fetchone()[0]
            assert "orig partial err" in err_after
            assert "notif_retries=1" in err_after
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_housekeeping_failure_recorded_recovered_and_remote_action_none(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """HOUSEKEEPING_FAILED is recovered locally without any FTP mutation when REMOTE_ACTION=none."""
    import contextlib
    from dataclasses import replace

    from onix_automation.cleanup import recover_failed_local_housekeeping
    from onix_automation.db import DatabaseManager
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
    app_cfg = replace(app_cfg, ops=replace(app_cfg.ops, remote_action="none"))
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.extracted_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)

    leftover_zip = app_cfg.storage.download_dir / "42_sample.add.zip"
    leftover_zip.write_bytes(b"zipbytes")
    leftover_ext = app_cfg.storage.extracted_dir / "42"
    leftover_ext.mkdir()
    (leftover_ext / "a.xml").write_text("<ONIXMessage/>", encoding="utf-8")

    events_recorded: list[str] = []

    class _HkDb(DatabaseManager):
        def __init__(self) -> None:
            pass

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            conn = MagicMock()
            cur = MagicMock()
            cur.fetchall.return_value = [(42, "sample.add.zip")]
            conn.cursor.return_value = cur
            yield conn

        def run_with_retry(self, operation, *, operation_name="db_operation"):  # type: ignore[override]
            if operation_name == "mark_housekeeping_recovered":
                events_recorded.append("HOUSEKEEPING_RECOVERED")
                return None
            with self.connection() as conn:
                return operation(conn)

    recovered = recover_failed_local_housekeeping(app_cfg, _HkDb())
    assert recovered == 1
    assert events_recorded == ["HOUSEKEEPING_RECOVERED"]
    assert not leftover_zip.exists()
    assert (app_cfg.storage.archive_dir / "42_sample.add.zip").is_file()
    assert not leftover_ext.exists()
    assert app_cfg.ops.remote_action == "none"


@pytest.mark.mysql_integration
def test_mysql_mixed_zip_dtd_dd_and_onix_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify B1 (mixed corrupt->HOLD), B2a (truncated->HOLD), B2b (UTF-16->COMPLETED),
    B2c (ONIX 2.1 DTD + &eacute;->COMPLETED), B2d (0 products->HOLD), B3a (x_dd.txt->DD),
    and B3b (.onix->XML)."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_onix3 = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    utf16_onix = ('<?xml version="1.0" encoding="UTF-16"?>' + valid_onix3).encode("utf-16")
    onix21_dtd_entity = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<!DOCTYPE ONIXMessage SYSTEM "
        '"http://www.editeur.org/onix/2.1/reference/onix-international.dtd">\n'
        '<ONIXMessage release="2.1"><Header/>'
        "<Product><Title>Caf&eacute;</Title></Product></ONIXMessage>"
    )

    # B1: mixed good + corrupt .upd -> HOLD
    _write_zip(
        incoming / "001_mixed_corrupt.upd.zip",
        {"a.xml": valid_onix3, "b.upd": "<ONIXMessage><Product><Broken"},
    )
    # B2a: truncated .add -> HOLD
    _write_zip(
        incoming / "002_truncated.add.zip",
        {"t.add": "<ONIXMessage><Header/><Product><Unclosed"},
    )
    # B2b: valid UTF-16 ONIX -> COMPLETED
    _write_zip(incoming / "003_utf16.upd.zip", {"u16.upd": utf16_onix})
    # B2c: ONIX 2.1 DTD + &eacute; -> COMPLETED
    _write_zip(incoming / "004_onix21.upd.zip", {"v21.upd": onix21_dtd_entity})
    # B2d: missing <Header> (even with <Product>) OR 0 <Product> (even with <Header>) -> HOLD
    _write_zip(
        incoming / "005_zero_prod.upd.zip",
        {"empty_prod.upd": '<ONIXMessage release="3.0"><Header/></ONIXMessage>'},
    )
    _write_zip(
        incoming / "005b_no_header.upd.zip",
        {"no_header.upd": '<ONIXMessage release="3.0"><Product/></ONIXMessage>'},
    )
    # B3a: .xml + x_dd.txt -> DD item processed, COMPLETED
    _write_zip(
        incoming / "006_with_dd.upd.zip",
        {"main.xml": valid_onix3, "x_dd.txt": "9780123456789\n9780987654321\n"},
    )
    # B3b: .onix extension -> processed, COMPLETED
    _write_zip(incoming / "007_onix_ext.add.zip", {"second.onix": valid_onix3})

    for p in incoming.glob("*.zip"):
        _age_file(p)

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

    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("MAX_RETRIES", "0")
    from dataclasses import replace

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, remote_action="delete"))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ),
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            Worker(cfg, db).run_once(run_id=run_id, run_reference="RUN-B1-B3")

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS FROM tab_ftp_files")
            status_map = {r[0]: r[1] for r in cur.fetchall()}
            assert status_map["001_mixed_corrupt.upd.zip"] == "HOLD"
            assert status_map["002_truncated.add.zip"] == "HOLD"
            assert status_map["003_utf16.upd.zip"] == "COMPLETED"
            assert status_map["004_onix21.upd.zip"] == "COMPLETED"
            assert status_map["005_zero_prod.upd.zip"] == "HOLD"
            assert status_map["005b_no_header.upd.zip"] == "HOLD"
            assert status_map["006_with_dd.upd.zip"] == "COMPLETED"
            assert status_map["007_onix_ext.add.zip"] == "COMPLETED"

            # Verify x_dd.txt was classified as DD and completed
            cur.execute(
                "SELECT fi.KIND, fi.STATUS FROM tab_file_items fi "
                "JOIN tab_ftp_files ff ON ff.FILE_ID = fi.FILE_ID "
                "WHERE SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) = '006_with_dd.upd.zip' "
                "AND fi.NAME = 'x_dd.txt'"
            )
            assert cur.fetchone() == ("DD", "COMPLETED")
            cur.close()

        # 003 (1) + 004 (1) + 006 (2) + 007 (1) = 5 ONIX_ENGINE items
        assert oe_spy.call_count == 5
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_remote_action_delete_preserves_reuploaded_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B4: Re-upload mid-processing causes REMOTE_ACTION=delete to skip deletion."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    target = incoming / "001_reup.upd.zip"
    _write_zip(target, {"a.upd": '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'})
    _age_file(target, minutes=5)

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

    monkeypatch.setenv("REMOTE_ACTION", "delete")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    from dataclasses import replace

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, remote_action="delete"))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        orig_process = SimulatedOnixEngineAdapter.process_item

        def _reupload_during_parse(self, ctx):
            # Simulate vendor uploading a newer, larger file with the same name mid-processing
            _write_zip(
                target,
                {
                    "a.upd": (
                        '<ONIXMessage release="3.0"><Header/>'
                        "<Product><Title>Newer</Title></Product></ONIXMessage>"
                    )
                },
            )
            return orig_process(self, ctx)

        with patch.object(SimulatedOnixEngineAdapter, "process_item", new=_reupload_during_parse):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference="RUN-B4")

        assert summary.files_completed == 1
        assert target.exists()  # New re-uploaded file MUST still exist on FTP!

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_history "
                "WHERE KIND = 'EVENT' AND NAME = 'REMOTE_ACTION_SKIPPED_CHANGED'"
            )
            assert int(cur.fetchone()[0]) == 1
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_rollback_identical_file_after_other_completed_not_skipped(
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
    _stage23_age_file(incoming / "001_a.upd.zip", minutes=5)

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
    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        r1, ref1 = create_automation_run(db)
        assert Worker(cfg, db).run_once(run_id=r1, run_reference=ref1).files_completed == 1

        _write_zip(incoming / "002_b.upd.zip", {"b.upd": payload_b})
        _stage23_age_file(incoming / "002_b.upd.zip", minutes=4)
        r2, ref2 = create_automation_run(db)
        assert Worker(cfg, db).run_once(run_id=r2, run_reference=ref2).files_completed == 1

        _write_zip(incoming / "003_a_rollback.upd.zip", {"a.upd": payload_a})
        _stage23_age_file(incoming / "003_a_rollback.upd.zip", minutes=3)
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
def test_mysql_network_retry_budget_12_attempts_then_hold(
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
    _stage23_age_file(incoming / "001_net.upd.zip", minutes=5)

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

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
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
def test_mysql_missing_remote_file_retries_then_skipped_not_hold_strict_unblocked(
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
    _stage23_age_file(f1, minutes=5)
    _stage23_age_file(f2, minutes=5)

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

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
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
def test_mysql_empty_binary_html_onix_items_hold_and_valid_tsv_skipped(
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
    _write_zip(incoming / "006_bad_tsv_headers.add.zip", {"bad.add": "123\t456\n1\t2\n"})
    for p in incoming.glob("*.zip"):
        _stage23_age_file(p, minutes=5)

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

    cfg = make_env_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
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
            "006_bad_tsv_headers.add.zip": "SKIPPED",
        }
        # Invalid TSV SKIPPED must NOT emit UNEXPECTED_SKIPPED alert; the 4 HOLDs emit MOVED_TO_HOLD
        assert all(
            c.kwargs.get("event_type") != "UNEXPECTED_SKIPPED" for c in mock_wh.call_args_list
        )
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_happy_path_duplicate_and_corrupt_hold(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)
    # Keep only ONIX_Daily_001.zip, content_duplicate_001.zip, corrupt_bad.zip, still_uploading.zip
    keep = {
        "ONIX_Daily_001.zip",
        "content_duplicate_001.zip",
        "corrupt_bad.zip",
        "still_uploading.zip",
    }
    for p in list(incoming.iterdir()):
        if p.name not in keep:
            p.unlink()

    port = _free_port()
    ftp_cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=port,
        user="onix",
        password="onix_secret",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(31200, 31220),
        use_ftps=False,
        cert_file=tmp_path / "c.pem",
        key_file=tmp_path / "k.pem",
    )
    server = build_ftp_server(ftp_cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        worker = Worker(app_cfg, db)
        summary = worker.run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 3  # still_uploading.zip skipped
        assert summary.files_completed == 1  # ONIX_Daily_001.zip
        assert summary.files_failed == 1  # corrupt_bad.zip -> HOLD (dup excluded)
        assert summary.run_status == "PARTIAL"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), FILE_STATUS, STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            assert {rows["ONIX_Daily_001.zip"], rows["content_duplicate_001.zip"]} == {
                ("DOWNLOADED", "COMPLETED"),
                ("DUPLICATE", "SKIPPED"),
            }
            assert rows["corrupt_bad.zip"] == ("FAILED", "HOLD")
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_item_resume_missing_extract_and_verify(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)
    for p in list(incoming.iterdir()):
        if p.name != "ONIX_Daily_001.zip":
            p.unlink()

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31221, 31240),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    FlakyOnceOnixAdapter.failed_once = False
    oe_path = f"{FlakyOnceOnixAdapter.__module__}.{FlakyOnceOnixAdapter.__qualname__}"
    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=port, oe_adapter=oe_path)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # Run 1: fails on ONIX_001.dd after completing onix_001.xml
        run1_id, run1_ref = create_automation_run(db)
        worker = Worker(app_cfg, db)
        s1 = worker.run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Make retry_at due immediately and run again (item-level resume!)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            cur.execute("SELECT FILE_ID FROM tab_ftp_files LIMIT 1")
            fid = int(cur.fetchone()[0])
            cur.execute(
                "SELECT ITEM_ID FROM tab_file_items "
                "WHERE KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER') "
                "ORDER BY ITEM_ID ASC"
            )
            item_ids_before = [int(r[0]) for r in cur.fetchall()]
            conn.commit()
            cur.close()

        run2_id, run2_ref = create_automation_run(db)
        s2 = worker.run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT ITEM_ID FROM tab_file_items "
                "WHERE KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER') "
                "ORDER BY ITEM_ID ASC"
            )
            assert [int(r[0]) for r in cur.fetchall()] == item_ids_before

            # Now simulate missing extracted dir -> force restart from DOWNLOAD on requeue
            cur.execute(
                "UPDATE tab_ftp_files SET STATUS = 'HOLD' WHERE FILE_ID = %s",
                (fid,),
            )
            conn.commit()
            cur.close()

        assert requeue_hold_file(app_cfg, db, file_id=fid, from_download=False) is True
        run3_id, run3_ref = create_automation_run(db)
        s3 = worker.run_once(run_id=run3_id, run_reference=run3_ref)
        assert s3.files_completed == 1

        # Verify DOWNLOAD got a NEW SUCCESS attempt (not SKIPPED) because extracted dir was cleaned
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' AND NAME = 'DOWNLOAD' "
                "ORDER BY ATTEMPT_NO DESC LIMIT 1"
            )
            assert cur.fetchone()[0] == "SUCCESS"
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_requeue_skip_cleanup_healthcheck_and_sigterm(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = make_pipeline_cfg(tmp_path, ordering_mode="strict")
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/hold_me.zip', 100, 'FAILED', 'HOLD', "
                "3, 3, %s)",
                (run_id, "h" * 64),
            )
            f_hold = int(cur.lastrowid)
            conn.commit()
            cur.close()

        # Healthcheck warns (1) on HOLD + strict block
        code, payload = evaluate_healthcheck(app_cfg, db)
        assert code == 1
        assert any("strict_mode_blocked" in w for w in payload["warnings"])

        # Cleanup dry-run and real cleanup NEVER touch HOLD file's local artifacts
        app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
        hold_zip = app_cfg.storage.download_dir / f"{f_hold}_hold_me.zip"
        hold_zip.write_bytes(b"keep-me")
        orphan_staging = app_cfg.storage.extracted_dir / "999.staging-orphan"
        orphan_staging.mkdir(parents=True, exist_ok=True)

        dry_rep = run_cleanup(app_cfg, db, dry_run=True)
        assert str(orphan_staging) in dry_rep.deleted_paths
        assert orphan_staging.exists()

        run_cleanup(app_cfg, db, dry_run=False)
        assert not orphan_staging.exists()
        assert hold_zip.exists()

        # Skip unblocks strict mode -> healthcheck becomes 0
        assert skip_hold_file(db, file_id=f_hold, reason="bad vendor file") is True
        code_ok, _ = evaluate_healthcheck(app_cfg, db)
        assert code_ok == 0

        # SIGTERM interruption does not increment retry_count
        ftp_root = tmp_path / "ftp_root2"
        incoming = ftp_root / "incoming"
        generate_dummy_files(incoming, clean=True)
        for p in list(incoming.iterdir()):
            if p.name != "ONIX_Daily_001.zip":
                p.unlink()

        port = _free_port()
        server = build_ftp_server(
            DummyFtpConfig(
                host="127.0.0.1",
                port=port,
                user="onix",
                password="onix_secret",
                root_dir=ftp_root,
                remote_dir="/incoming",
                passive_ports=(31241, 31260),
                use_ftps=False,
                cert_file=tmp_path / "c2.pem",
                key_file=tmp_path / "k2.pem",
            )
        )
        thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
        thread.start()
        time.sleep(0.2)
        try:
            int_path = (
                f"{InterruptingOnixAdapter.__module__}.{InterruptingOnixAdapter.__qualname__}"
            )
            cfg_int = make_pipeline_cfg(tmp_path / "int", ftp_port=port, oe_adapter=int_path)
            worker = Worker(cfg_int, db)
            InterruptingOnixAdapter.worker_ref = worker
            r2_id, r2_ref = create_automation_run(db)
            summary = worker.run_once(run_id=r2_id, run_reference=r2_ref)
            assert summary.interrupted is True

            with db.connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    "SELECT STATUS, RETRIES, RETRY_AT " "FROM tab_ftp_files WHERE FILE_ID <> %s",
                    (f_hold,),
                )
                pst, rc, nra = cur.fetchone()
                assert pst == "FAILED" and rc == 0 and nra is not None
                cur.close()
        finally:
            InterruptingOnixAdapter.worker_ref = None
            server.close_all()
            thread.join(timeout=2)
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_healthcheck_null_retry_and_extract_no_dup_xml(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.steps import StepContext
    from onix_automation.steps.extract import run_extract

    app_cfg = make_pipeline_cfg(tmp_path, ordering_mode="strict")
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, RETRY_AT, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/null_retry.zip', 100, 'SCHEDULED', "
                "'FAILED', 1, 3, NULL, %s)",
                (run_id, "z" * 64),
            )
            fid = int(cur.lastrowid)
            pid = fid
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = 'w-ext', "
                "fence_token = fence_token + 1, "
                "locked_at = UTC_TIMESTAMP(), heartbeat_at = UTC_TIMESTAMP() "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                (fid,),
            )
            cur.execute(
                "SELECT FENCE_TOKEN FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            token = int(cur.fetchone()[0])
            conn.commit()
            cur.close()

        code, payload = evaluate_healthcheck(app_cfg, db)
        assert code == 1
        assert f"strict_mode_blocked_by_file_id:{fid}" in payload["warnings"]

        # Run EXTRACT twice on the same (file_id, process_id) -> no duplicate EXTRACTED_XML rows
        incoming = tmp_path / "src_zips"
        generate_dummy_files(incoming, clean=True)
        from onix_automation.lock import LockManager

        lm = LockManager(db, app_cfg.orch, worker_id="w-ext")
        ctx = StepContext(
            app_cfg=app_cfg,
            db=db,
            lock_manager=lm,
            ftp_client=None,
            run_id=run_id,
            process_id=pid,
            file_id=fid,
            fencing_token=token,
            remote_file_name="ONIX_Daily_001.zip",
            remote_file_path="/incoming/ONIX_Daily_001.zip",
            expected_file_size=(incoming / "ONIX_Daily_001.zip").stat().st_size,
            existing_checksum="abc",
            lock_lost_event=threading.Event(),
            local_zip_path=incoming / "ONIX_Daily_001.zip",
        )
        run_extract(ctx)
        run_extract(ctx)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_items "
                "WHERE FILE_ID = %s AND KIND = 'EXTRACTED_XML'",
                (fid,),
            )
            assert int(cur.fetchone()[0]) == 1
            cur.close()
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_superseded_source_changed_and_requeue_from_download(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)
    for p in list(incoming.iterdir()):
        if p.name != "ONIX_Daily_001.zip":
            p.unlink()

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31300, 31320),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 1. Source file changed on FTP after checksum stored -> HOLD -> requeue --from-download
        run1_id, _ = create_automation_run(db)
        zip_path = incoming / "ONIX_Daily_001.zip"
        from datetime import UTC, datetime

        mtime_dt = datetime.fromtimestamp(int(zip_path.stat().st_mtime), tz=UTC)
        real_dedupe = compute_dedupe_key(
            "/incoming/ONIX_Daily_001.zip",
            "ONIX_Daily_001.zip",
            zip_path.stat().st_size,
            mtime_dt,
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "REMOTE_MTIME, CHECKSUM, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/ONIX_Daily_001.zip', %s, "
                "%s, %s, 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (
                    run1_id,
                    zip_path.stat().st_size,
                    mtime_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "0" * 64,  # stale/different stored checksum
                    real_dedupe,
                ),
            )
            fid = int(cur.lastrowid)
            conn.commit()
            cur.close()

        worker = Worker(app_cfg, db)
        s1 = worker.run_once(run_id=run1_id, run_reference="RUN-SRC-CHG")
        assert s1.files_failed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files WHERE FILE_ID = %s", (fid,))
            assert cur.fetchone()[0] == "HOLD"
            cur.close()

        assert requeue_hold_file(app_cfg, db, file_id=fid, from_download=True) is True
        run2_id, run2_ref = create_automation_run(db)
        s2 = worker.run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_completed == 1

        # 2. Remote file replaced after registration -> SUPERSEDED + new version registered
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/ONIX_Daily_001.zip', 123, "
                "'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run2_id, "m" * 64),
            )
            f_sup = int(cur.lastrowid)
            conn.commit()
            cur.close()

        acq = worker.lock_manager.acquire_and_pick(run_id=run2_id)
        assert acq is not None and acq.file_id == f_sup
        from onix_automation.ftp_client import FtpClient

        with FtpClient(app_cfg.ftp) as fc:
            outcome = worker.process_acquired_file(acq, run_id=run2_id, ftp_client=fc)
        assert outcome == "SKIPPED"
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_housekeeping_failure_does_not_crash_run_or_block_next_file(
    tmp_path: Path,
) -> None:
    """Unusable ARCHIVE_DIR logs HOUSEKEEPING_FAILED but completes all 5 files with exit 0."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    for i in range(1, 6):
        with zipfile.ZipFile(incoming / f"ok_{i}.zip", "w") as zf:
            zf.writestr(f"a_{i}.add", f"ADD {i}")
            zf.writestr(f"b_{i}.xml", f"<xml>{i}</xml>")
            zf.writestr(f"c_{i}.dd", f"DD {i}")
            zf.writestr(f"d_{i}.upd", f"UPD {i}")

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31541, 31560),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    # Make ARCHIVE_DIR a regular file so archive_dir.mkdir / shutil.move fails!
    bad_archive = tmp_path / "unusable_archive_file"
    bad_archive.write_text("not a directory", encoding="utf-8")

    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    object.__setattr__(base_cfg.storage, "archive_dir", bad_archive)
    object.__setattr__(base_cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(base_cfg.orch, "stable_check_seconds", 0)
    db = DatabaseManager(base_cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(base_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 5
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM tab_ftp_files WHERE STATUS = 'COMPLETED'")
            assert int(cur.fetchone()[0]) == 5

            cur.execute(
                "SELECT COUNT(*) FROM tab_file_history "
                "WHERE KIND = 'EVENT' AND NAME = 'HOUSEKEEPING_FAILED'"
            )
            assert int(cur.fetchone()[0]) == 5
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_interrupted_download_recovery_and_per_file_logs(tmp_path: Path) -> None:
    """Issues 1, 9, 10: verified local ZIP reused on DOWNLOAD FAILED; corrupt/partial redownloads;

    SIGBREAK / errno 10054 written to per-file logs without losing lock release.
    """
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    import hashlib

    from onix_automation.errors import NetworkRetryableError, TransferAbortedError

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    xml_bytes = b"<ONIXMessage><Header/><Product/></ONIXMessage>"
    _write_onix_zip(incoming / "001_reusable.upd.zip", "book_a.xml", xml_bytes.decode("utf-8"))
    _write_onix_zip(incoming / "002_corrupt.upd.zip", "book_b.xml", xml_bytes.decode("utf-8"))
    _write_onix_zip(incoming / "003_abort_me.upd.zip", "book_c.xml", xml_bytes.decode("utf-8"))

    reusable_bytes = (incoming / "001_reusable.upd.zip").read_bytes()
    reusable_sha = hashlib.sha256(reusable_bytes).hexdigest()
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*"):
        os.utime(p, (old_ts, old_ts))

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (31561, 31580),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    cfg = replace(
        base_cfg,
        orch=replace(base_cfg.orch, stable_age_seconds=0),
        components=replace(base_cfg.components, require_items_per_component=False),
        ops=replace(base_cfg.ops, content_detect_onix_xml=True),
    )
    cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run1_id, _ = create_automation_run(db)
        with FtpClient(cfg.ftp) as fc:
            scan_and_register(db, fc, run_id=run1_id, orch_cfg=cfg.orch)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1) "
                "FROM tab_ftp_files ORDER BY FILE_ID"
            )
            by_name = {name: int(fid) for fid, name in cur.fetchall()}
            fid_reuse = by_name["001_reusable.upd.zip"]
            fid_corrupt = by_name["002_corrupt.upd.zip"]
            fid_abort = by_name["003_abort_me.upd.zip"]

            # Simulate file 173 audit state: valid ZIP on disk + FILE_STATUS='DOWNLOADED' +
            # CHECKSUM populated, yet DOWNLOAD step marked FAILED from interruption.
            (cfg.storage.download_dir / f"{fid_reuse}_001_reusable.upd.zip").write_bytes(
                reusable_bytes
            )
            cur.execute(
                "UPDATE tab_ftp_files SET FILE_STATUS = 'DOWNLOADED', CHECKSUM = %s "
                "WHERE FILE_ID = %s",
                (reusable_sha, fid_reuse),
            )
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT, COMPLETED_AT, "
                "DURATION_SEC, MESSAGE) "
                "VALUES (%s, %s, 'STEP', 'DOWNLOAD', 1, 'FAILED', UTC_TIMESTAMP(), "
                "UTC_TIMESTAMP(), 5, 'interrupted')",
                (fid_reuse, run1_id),
            )
            # Corrupt local file for fid_corrupt even with matching filename/checksum stored
            corrupt_bytes = (incoming / "002_corrupt.upd.zip").read_bytes()
            corrupt_sha = hashlib.sha256(corrupt_bytes).hexdigest()
            (cfg.storage.download_dir / f"{fid_corrupt}_002_corrupt.upd.zip").write_bytes(
                b"BAD" + corrupt_bytes[3:]
            )
            cur.execute(
                "UPDATE tab_ftp_files SET FILE_STATUS = 'DOWNLOADED', CHECKSUM = %s "
                "WHERE FILE_ID = %s",
                (corrupt_sha, fid_corrupt),
            )
            conn.commit()
            cur.close()

        worker = Worker(cfg, db)
        # Process fid_reuse -> must NOT download over network, must reconcile and complete!
        with patch.object(
            FtpClient, "download_file", side_effect=AssertionError("Should reuse verified ZIP")
        ):
            acq1 = worker.lock_manager.acquire_and_pick(run_id=run1_id)
            assert acq1 is not None and acq1.file_id == fid_reuse
            with FtpClient(cfg.ftp) as fc:
                assert (
                    worker.process_acquired_file(acq1, run_id=run1_id, ftp_client=fc) == "COMPLETED"
                )

        # Process fid_corrupt -> rejects bad checksum and downloads real ZIP from Dummy FTP
        acq2 = worker.lock_manager.acquire_and_pick(run_id=run1_id)
        assert acq2 is not None and acq2.file_id == fid_corrupt
        with FtpClient(cfg.ftp) as fc:
            assert worker.process_acquired_file(acq2, run_id=run1_id, ftp_client=fc) == "COMPLETED"

        # Process fid_abort -> simulate WinError 10054 retry log, then SIGBREAK shutdown abort
        acq3 = worker.lock_manager.acquire_and_pick(run_id=run1_id)
        assert acq3 is not None and acq3.file_id == fid_abort
        net_err = NetworkRetryableError("SFTP read failed: 10054")
        net_err.__cause__ = OSError(10054, "Connection reset by peer")
        with (
            patch.object(FtpClient, "download_file", side_effect=net_err),
            FtpClient(cfg.ftp) as fc,
        ):
            out3 = worker.process_acquired_file(acq3, run_id=run1_id, ftp_client=fc)
        assert out3 == "FAILED"
        log_txt = (cfg.storage.log_dir / f"{fid_abort}_{fid_abort}.log").read_text(encoding="utf-8")
        assert f"file_id={fid_abort}" in log_txt
        assert "errno=10054" in log_txt
        assert "retries=1" in log_txt

        # Clear RETRY_AT so fid_abort runs again, then trigger shutdown abort during download
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_ftp_files SET RETRY_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 SECOND) "
                "WHERE FILE_ID = %s",
                (fid_abort,),
            )
            conn.commit()
            cur.close()
        acq4 = worker.lock_manager.acquire_and_pick(run_id=run1_id)
        assert acq4 is not None and acq4.file_id == fid_abort
        worker.shutdown_event.set()
        with (
            patch.object(
                FtpClient,
                "download_file",
                side_effect=TransferAbortedError("Transfer aborted on shutdown"),
            ),
            FtpClient(cfg.ftp) as fc,
        ):
            out4 = worker.process_acquired_file(acq4, run_id=run1_id, ftp_client=fc)
        assert out4 == "INTERRUPTED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute(
                "SELECT STATUS, RETRIES FROM tab_ftp_files WHERE FILE_ID = %s", (fid_abort,)
            )
            # Interrupted shutdown never increments retries (stays 1 from 10054)
            assert cur.fetchone() == ("FAILED", 1)
            cur.close()
        sig_txt = (cfg.storage.log_dir / f"{fid_abort}_{fid_abort}.log").read_text(encoding="utf-8")
        assert "shutdown_interrupted=true" in sig_txt
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_tsv_skip_del_zip_exclusion_alerts_and_scan_timing(tmp_path: Path) -> None:
    """Issues 4, 5, 7, 8 & TSV rule: TSV skipped as non-XML, .del.zip skipped quietly,

    ALERT_DEDUPE excluded from scan metrics, and scan COMPLETED_AT reflects scan end.
    """
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    import json

    from onix_automation.main import get_status_snapshot, write_metrics_snapshot

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_onix_zip(
        incoming / "760725_001.add.zip",
        "760725_001.add",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    _write_onix_zip(
        incoming / "385122_002.add.zip",
        "385122_002.add",
        "ORG\tCODE\tNAME\n100\tA\tAlpha\n",
    )
    _write_onix_zip(
        incoming / "760725_003.del.zip",
        "760725_003.del",
        "<ONIXMessage><Header/><Product/></ONIXMessage>",
    )
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*"):
        os.utime(p, (old_ts, old_ts))

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (31581, 31600),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    cfg = replace(
        base_cfg,
        orch=replace(base_cfg.orch, stable_age_seconds=0),
        components=replace(base_cfg.components, require_items_per_component=False),
        ops=replace(
            base_cfg.ops,
            filter_eligible_zip_extensions=True,
            eligible_zip_extensions=(".add.zip", ".upd.zip"),
            content_detect_onix_xml=True,
        ),
    )
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with (
            patch("onix_automation.worker.send_alert_webhook") as mock_wh,
            patch("onix_automation.worker.send_event_alert_email") as mock_em,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 3
        assert summary.files_completed == 1
        assert summary.files_failed == 0
        # Neither intentional .del.zip skip nor TSV non-XML skip fires UNEXPECTED_SKIPPED alert
        mock_wh.assert_not_called()
        mock_em.assert_not_called()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            by_name = {name: (st, msg or "") for name, st, msg in cur.fetchall()}
            assert by_name["760725_001.add.zip"][0] == "COMPLETED"
            assert by_name["385122_002.add.zip"][0] == "SKIPPED"
            assert "not a valid XML file" in by_name["385122_002.add.zip"][1]
            assert by_name["760725_003.del.zip"][0] == "SKIPPED"
            assert "UNSUPPORTED_FILE_TYPE" in by_name["760725_003.del.zip"][1]

            # Issue 5: tab_scan.COMPLETED_AT was stamped right after scan_and_register, BEFORE
            # the last file finished processing!
            cur.execute(
                "SELECT COMPLETED_AT FROM tab_scan WHERE RUN_ID = %s",
                (run_id,),
            )
            scan_completed_at = cur.fetchone()[0]
            cur.execute("SELECT MAX(COMPLETED_AT) FROM tab_ftp_files")
            last_file_completed_at = cur.fetchone()[0]
            assert scan_completed_at is not None
            assert scan_completed_at <= last_file_completed_at

            # Issue 4: Insert ALERT_DEDUPE rows (same shape as alerts._record_db_alert_sent)
            # and verify reporting ignores them completely
            cur.execute(
                "INSERT INTO tab_scan "
                "(STATUS, STARTED_AT, COMPLETED_AT, DISCOVERED, SCHEDULED_COUNT, "
                "NOTIF_TYPE, NOTIF_STATUS, NOTIF_HASH) "
                "VALUES ('COMPLETED', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 0, 0, "
                "'ALERT_DEDUPE', 'SENT', %s)",
                ("d" * 64,),
            )
            conn.commit()
            cur.close()

        snap = get_status_snapshot(db)
        assert snap["last_run"] is not None
        assert snap["last_run"]["run_reference"] == f"RUN-{run_id}"
        assert snap["last_run"]["files_discovered"] == 3

        metrics_file = write_metrics_snapshot(cfg, db)
        assert metrics_file is not None
        metrics = json.loads(metrics_file.read_text(encoding="utf-8"))
        assert metrics["total_scans"] == 1
        code, hc = evaluate_healthcheck(cfg, db)
        assert code in (0, 1)
        assert hc["criticals"] == []
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_reprocess_completed_file_and_older_guard(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """MySQL integration: reprocess resets COMPLETED items, uses archive, guards older files."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.main import reprocess_completed_file
    from onix_automation.tables import TAB_FILE_HISTORY, TAB_FTP_FILES

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    older_name = "760725_20261201_00001.upd.zip"
    newer_name = "760725_20261202_00001.upd.zip"
    _write_zip(incoming / older_name, {"old.upd": _VALID_ONIX_21_SHORT})
    _write_zip(incoming / newer_name, {"new.upd": _VALID_ONIX_21_SHORT})
    old_ts = time.time() - 120
    os.utime(incoming / older_name, (old_ts, old_ts))
    os.utime(incoming / newer_name, (old_ts, old_ts))

    ftp_port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=ftp_port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31721, 31740),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    cfg = make_env_cfg(tmp_path, ftp_port=ftp_port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    try:
        from onix_automation.scanner import create_automation_run

        worker = Worker(cfg, db)
        run_id, run_ref = create_automation_run(db)
        summary = worker.run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 2

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT FILE_ID, FILE_PATH, STATUS FROM {TAB_FTP_FILES} ORDER BY FILE_ID")
            frows = cur.fetchall()
            older_id = next(int(r[0]) for r in frows if older_name in str(r[1]))
            assert all(str(r[2]) == "COMPLETED" for r in frows)
            cur.close()

        # 1. Reprocessing older file while newer file is COMPLETED is REFUSED by default
        assert (
            reprocess_completed_file(cfg, db, file_id=older_id, reason="Test older block") is False
        )

        # 2. Explicit allow_older=True schedules full reprocess & restores archive ZIP
        arch_zip = cfg.storage.archive_dir / f"{older_id}_{older_name}"
        assert arch_zip.is_file()
        for stale in cfg.storage.download_dir.glob(f"{older_id}_*"):
            stale.unlink(missing_ok=True)

        assert (
            reprocess_completed_file(
                cfg,
                db,
                file_id=older_id,
                reason="Approved historical reload",
                allow_older=True,
            )
            is True
        )
        assert (cfg.storage.download_dir / f"{older_id}_{older_name}").is_file()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                f"SELECT STATUS, CHECKSUM FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
                (older_id,),
            )
            assert cur.fetchone() == ("SCHEDULED", None)
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_FILE_HISTORY} "
                "WHERE FILE_ID = %s AND KIND = 'EVENT' AND NAME = 'REQUEUED' "
                "AND MESSAGE LIKE 'Reprocessed by operator:%'",
                (older_id,),
            )
            assert int(cur.fetchone()[0]) == 1
            cur.close()

        # 3. Worker picks up & re-completes all items without stale-retry guard blocking it
        with FtpClient(cfg.ftp) as ftp:
            re_processed, _ = worker.process_queued_files(run_id=None, ftp_client=ftp)
            assert re_processed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                f"SELECT STATUS FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
                (older_id,),
            )
            assert str(cur.fetchone()[0]) == "COMPLETED"
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_FILE_HISTORY} "
                "WHERE FILE_ID = %s AND KIND = 'EVENT' AND NAME = 'COMPLETED'",
                (older_id,),
            )
            assert int(cur.fetchone()[0]) == 2
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
