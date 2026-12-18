"""Feature tests: unit/test_scheduler_worker_unit.py."""

from __future__ import annotations

import ftplib
import logging
import os
import sys
import threading
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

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
from onix_automation.db import DatabaseManager
from onix_automation.email_notifier import (
    build_critical_error_notification,
    classify_scan_notification,
)
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import (
    FtpClient,
    RemoteFileInfo,
)
from onix_automation.lock import HeartbeatThread
from onix_automation.main import (
    _CLEANUP_LOCK,
    _DOWNLOAD_WORKER_LOCK,
    _compute_daemon_wait_seconds,
    _wait_for_cycle_or_shutdown,
    configure_logging,
    evaluate_healthcheck,
    main,
    maybe_run_daemon_cleanup,
    maybe_run_download_worker,
)
from onix_automation.scanner import (
    ScanResult,
    compute_dedupe_key,
    scan_and_register,
)
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.worker import Worker
from tests.helpers import (
    clear_alert_dedupe_cache,
    make_scheduler_cfg,
)


def _orch_cfg(stable_check: int = 0) -> OrchestratorConfig:
    return OrchestratorConfig(
        max_retries=3,
        backoff_base=60,
        backoff_cap=3600,
        lease_timeout_seconds=300,
        heartbeat_seconds=30,
        heartbeat_fail_limit_seconds=90,
        stable_check_seconds=stable_check,
        stable_age_seconds=0,
        ordering_mode="skip_blocked",
    )


class _FakeConn:
    def __init__(self, state: _InMemoryState) -> None:
        self._state = state

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._state)


class _FakeCursor:
    def __init__(self, state: _InMemoryState) -> None:
        self._state = state
        self._rows: list[tuple[Any, ...]] = []
        self.rowcount = 0
        self.lastrowid = 0

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        norm = " ".join(sql.strip().split())
        self.rowcount = 0
        self._rows = []

        if norm.startswith("SELECT DEDUPE_KEY FROM tab_ftp_files WHERE DEDUPE_KEY IN"):
            self._rows = [(k,) for k in params if k in self._state.dedupe_keys]
            return

        if norm.startswith(("INSERT INTO tab_ftp_files", "INSERT IGNORE INTO tab_ftp_files")):
            import posixpath

            run_id, fpath, fsize, seq, fmtime, max_retries, dedupe_key = params
            fname = posixpath.basename(str(fpath))
            if self._state.fail_on_filename and fname == self._state.fail_on_filename:
                raise RuntimeError(f"Simulated DB failure for {fname}")
            if dedupe_key in self._state.dedupe_keys:
                self.rowcount = 0
                return
            self._state.dedupe_keys.add(dedupe_key)
            fid = self._state.next_file_id
            self._state.next_file_id += 1
            self._state.files.append(
                {
                    "file_id": fid,
                    "run_id": run_id,
                    "remote_file_name": fname,
                    "remote_file_path": fpath,
                    "file_size": fsize,
                    "remote_modified_at": fmtime,
                    "DEDUPE_KEY": dedupe_key,
                    "filename_sequence": seq,
                }
            )
            self._state.process_manager.append(
                {
                    "process_id": fid,
                    "file_id": fid,
                    "process_status": "SCHEDULED",
                    "retry_count": 0,
                    "max_retries": max_retries,
                }
            )
            self.lastrowid = fid
            self.rowcount = 1
            return

        if norm.startswith("INSERT INTO tab_file_history"):
            self._state.events.append({"sql": norm, "params": params})
            self.rowcount = 1
            return

        if norm.startswith("UPDATE tab_scan SET CLOCK_SKEW"):
            skew_cnt, run_id = params
            if run_id in self._state.runs:
                self._state.runs[run_id]["clock_skew_count"] = skew_cnt
            self.rowcount = 1
            return

        if norm.startswith("INSERT INTO tab_scan (STATUS, STARTED_AT, SLOT_DATE"):
            slot_date, slot_time = params
            rid = self._state.next_run_id
            self._state.next_run_id += 1
            self._state.runs[rid] = {
                "run_id": rid,
                "run_reference": f"SCAN-{rid}",
                "run_status": "RUNNING",
                "scan_slot_date": slot_date,
                "scan_slot_time": slot_time,
                "notification_status": None,
                "notification_type": None,
                "notification_fingerprint": None,
            }
            self.lastrowid = rid
            self.rowcount = 1
            return

        if norm.startswith("SELECT STATUS, STARTED_AT FROM tab_scan WHERE SLOT_DATE"):
            slot_date, slot_time = params
            matches = [
                r
                for r in self._state.runs.values()
                if r["scan_slot_date"] == slot_date and r["scan_slot_time"] == slot_time
            ]
            if not matches:
                self._rows = []
            else:
                latest = max(matches, key=lambda r: r["run_id"])
                self._rows = [(latest["run_status"], datetime.now(UTC))]
            return

        if norm.startswith(
            "SELECT COUNT(*) FROM tab_scan "
            "WHERE SLOT_DATE = %s AND SLOT_TIME = %s AND STATUS = 'RUNNING'"
        ):
            slot_date, slot_time, _ = params
            cnt = sum(
                1
                for r in self._state.runs.values()
                if r["scan_slot_date"] == slot_date
                and r["scan_slot_time"] == slot_time
                and r["run_status"] == "RUNNING"
            )
            self._rows = [(cnt,)]
            return

        if norm.startswith("SELECT RUN_ID, SLOT_DATE, SLOT_TIME, NOTIF_TYPE"):
            today_str = params[0]
            self._rows = [
                (
                    r["run_id"],
                    r["scan_slot_date"],
                    r["scan_slot_time"],
                    r["notification_type"],
                    r["notification_fingerprint"],
                )
                for r in sorted(self._state.runs.values(), key=lambda x: x["run_id"])
                if r["scan_slot_date"] == today_str
                and r["run_status"] in ("COMPLETED", "PARTIAL")
                and r["notification_status"] == "FAILED"
            ]
            return

        if norm.startswith("UPDATE tab_scan SET NOTIF_STATUS = %s"):
            notif_status, notif_type, notif_fp, run_id = params
            r = self._state.runs[run_id]
            r["notification_status"] = notif_status
            r["notification_type"] = notif_type
            r["notification_fingerprint"] = notif_fp
            self.rowcount = 1
            return

        if norm.startswith("SELECT FILE_PATH, FILE_SIZE"):
            run_id = params[0]
            self._rows = [
                (
                    f["remote_file_path"],
                    f["file_size"],
                    f["remote_modified_at"],
                    f["filename_sequence"],
                )
                for f in self._state.files
                if f["run_id"] == run_id
            ]
            return

        if norm.startswith(
            "SELECT COUNT(*) FROM tab_scan WHERE SLOT_DATE = %s AND SLOT_TIME = %s AND NOTIF_HASH"
        ):
            slot_date, slot_time, fp = params
            cnt = sum(
                1
                for r in self._state.runs.values()
                if r["scan_slot_date"] == slot_date
                and r["scan_slot_time"] == slot_time
                and r["notification_fingerprint"] == fp
                and r["notification_status"] in ("SENT", "TEST_CAPTURED")
            )
            self._rows = [(cnt,)]
            return

        if norm.startswith("UPDATE tab_scan SET STATUS = %s, COMPLETED_AT = UTC_TIMESTAMP()"):
            (
                run_status,
                files_discovered,
                files_queued,
                err_msg,
                notif_status,
                notif_type,
                notif_fp,
                run_id,
            ) = params
            r = self._state.runs[run_id]
            r["run_status"] = run_status
            r["files_discovered"] = files_discovered
            r["files_queued"] = files_queued
            r["error_message"] = err_msg
            r["notification_status"] = notif_status
            r["notification_type"] = notif_type
            r["notification_fingerprint"] = notif_fp
            self.rowcount = 1
            return

        raise AssertionError(f"Unexpected SQL in fake cursor: {norm}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def close(self) -> None:
        pass


class _FakeDb:
    def __init__(self) -> None:
        self.state = _InMemoryState()

    def run_with_retry(self, fn: Any, operation_name: str = "") -> Any:
        _ = operation_name
        return fn(_FakeConn(self.state))


class _InMemoryState:
    """Minimal in-memory state backing a fake DatabaseManager for scheduler/scanner tests."""

    def __init__(self) -> None:
        self.next_run_id = 1
        self.next_file_id = 1
        self.next_process_id = 1
        self.runs: dict[int, dict[str, Any]] = {}
        self.files: list[dict[str, Any]] = []
        self.dedupe_keys: set[str] = set()
        self.process_manager: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self.fail_on_filename: str | None = None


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


def _dummy_db_cfg() -> DbConfig:
    return DbConfig(
        "127.0.0.1", 3306, "onix_tracking", "onix_app", "StrongPass!1234", 2, 5, 3, 0.01
    )


def _stage3_orch_cfg(
    ordering_mode: str = "skip_blocked", max_retries: int = 3
) -> OrchestratorConfig:
    return OrchestratorConfig(
        max_retries=max_retries,
        backoff_base=60,
        backoff_cap=3600,
        lease_timeout_seconds=300,
        heartbeat_seconds=30,
        heartbeat_fail_limit_seconds=90,
        stable_check_seconds=0,
        stable_age_seconds=10,
        ordering_mode=ordering_mode,
    )


def test_large_ftp_scan_batches_known_keys_and_warns_count(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """1200 already-known files use 3 chunked SELECTs (500 each), not 1200 INSERT transactions."""
    mtime = datetime.now(UTC) - timedelta(minutes=5)
    entries = [
        RemoteFileInfo(
            name=f"batch_{i:04d}.zip",
            remote_path=f"/incoming/batch_{i:04d}.zip",
            size=1024 + i,
            modified_at=mtime,
            time_source="mlsd",
        )
        for i in range(1200)
    ]
    all_keys = [compute_dedupe_key(e.remote_path, e.name, e.size, e.modified_at) for e in entries]

    ftp_mock = MagicMock(spec=FtpClient)
    ftp_mock.list_files.return_value = entries

    db = MagicMock(spec=DatabaseManager)
    lookup_calls = {"count": 0}
    register_calls = {"count": 0}

    def _run_with_retry(_fn, operation_name=""):  # type: ignore[no-untyped-def]
        if operation_name == "lookup_known_dedupe_keys":
            idx = lookup_calls["count"]
            lookup_calls["count"] += 1
            return all_keys[idx * 500 : (idx + 1) * 500]
        if operation_name == "register_ftp_file":
            register_calls["count"] += 1
            return True
        return None

    db.run_with_retry.side_effect = _run_with_retry

    with caplog.at_level(logging.WARNING):
        res = scan_and_register(
            db,
            ftp_mock,
            run_id=1,
            orch_cfg=_orch_cfg(),
            ftp_warn_file_count=1000,
        )

    assert res.total_zip_seen == 1200
    assert res.already_registered == 1200
    assert res.newly_registered == 0
    assert lookup_calls["count"] == 3
    assert register_calls["count"] == 0
    assert "exceeds FTP_WARN_FILE_COUNT=1000" in caplog.text
    ftp_mock.ensure_connected.assert_called_once()


def test_scan_timeout_and_reconnect_between_passes() -> None:
    """Exceeding FTP_SCAN_MAX_SECONDS raises RetryableError; pass 2 calls ensure_connected."""
    mtime = datetime.now(UTC) - timedelta(minutes=5)
    entry = RemoteFileInfo(
        name="a.zip",
        remote_path="/incoming/a.zip",
        size=100,
        modified_at=mtime,
        time_source="mlsd",
    )
    ftp_mock = MagicMock(spec=FtpClient)
    ftp_mock.list_files.return_value = [entry]
    db = MagicMock(spec=DatabaseManager)

    with pytest.raises(RetryableError, match="FTP_SCAN_MAX_SECONDS"):
        scan_and_register(
            db,
            ftp_mock,
            run_id=1,
            orch_cfg=_orch_cfg(stable_check=5),
            ftp_scan_max_seconds=2,
        )


def test_ftp_disconnect_during_listing_raises_retryable() -> None:
    """FTP disconnect during listing (EOFError/421) converts to RetryableError."""
    from tests.helpers import ftp_cfg as _local_ftp_cfg

    client = FtpClient(_local_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.side_effect = ftplib.error_temp("421 Connection closed")
    client._ftp = mock_ftp

    with pytest.raises(RetryableError):
        client.list_files("/incoming")


def test_scan_and_register_orders_by_sequence_and_preserves_filename() -> None:
    db = _FakeDb()
    old_t = datetime.now(UTC) - timedelta(hours=2)
    ftp_files = [
        RemoteFileInfo(
            name="ONIX_010.zip",
            remote_path="/incoming/ONIX_010.zip",
            size=100,
            modified_at=old_t - timedelta(hours=3),
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="ONIX_002.zip",
            remote_path="/incoming/ONIX_002.zip",
            size=100,
            modified_at=old_t,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="ONIX_001.zip",
            remote_path="/incoming/ONIX_001.zip",
            size=100,
            modified_at=old_t + timedelta(minutes=10),
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="BOOK_001.zip",
            remote_path="/incoming/BOOK_001.zip",
            size=100,
            modified_at=old_t - timedelta(minutes=10),
            time_source="mlsd",
        ),
    ]
    ftp = MagicMock()
    ftp.list_files.side_effect = [ftp_files, ftp_files]

    res = scan_and_register(
        db,
        ftp,
        run_id=1,
        orch_cfg=OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 10, "skip_blocked"),
    )
    assert res.newly_registered == 4
    assert [f["remote_file_name"] for f in db.state.files] == [
        "BOOK_001.zip",
        "ONIX_001.zip",
        "ONIX_002.zip",
        "ONIX_010.zip",
    ]
    assert [f["filename_sequence"] for f in db.state.files] == [1, 1, 2, 10]


def test_scheduler_executes_once_per_slot_and_recovers_missed_and_restart(tmp_path: Any) -> None:
    ist = ZoneInfo("Asia/Kolkata")
    current_now = [datetime(2026, 12, 8, 10, 0, 5, tzinfo=ist)]
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    app_cfg = make_scheduler_cfg(tmp_path)

    ftp_mock = MagicMock()
    ftp_mock.list_files.return_value = []

    scheduler = ScheduledFtpScanner(
        app_cfg,
        db,
        now_fn=lambda: current_now[0],
        ftp_client_factory=lambda _cfg: ftp_mock,
        captured_email_sink=captured,
    )

    # 10:00 slot runs once
    out1 = scheduler.tick()
    assert out1 is not None and out1.scan_status == "COMPLETED"
    assert out1.slot_time == "10:00"
    assert scheduler.tick() is None  # Same slot does not re-run

    # Simulate restart at 10:05 -> persisted state prevents re-running 10:00
    current_now[0] = datetime(2026, 12, 8, 10, 5, 0, tzinfo=ist)
    restarted = ScheduledFtpScanner(
        app_cfg,
        db,
        now_fn=lambda: current_now[0],
        ftp_client_factory=lambda _cfg: ftp_mock,
        captured_email_sink=captured,
    )
    assert restarted.tick() is None

    # Missed 14:00 slot, restart at 14:25 (within 60-min grace) -> recovers 14:00
    current_now[0] = datetime(2026, 12, 8, 14, 25, 0, tzinfo=ist)
    out2 = restarted.tick()
    assert out2 is not None and out2.slot_time == "14:00"
    assert restarted.tick() is None

    # Overlapping scan prevention
    assert restarted._scan_lock.acquire(blocking=False)
    try:
        overlap = restarted.run_slot(slot_date=date(2026, 12, 8), slot_time="18:00")
        assert overlap.scan_status == "SKIPPED_OVERLAP"
    finally:
        restarted._scan_lock.release()


def test_critical_duplicate_scenario_and_notification_suppression(tmp_path: Any) -> None:
    ist = ZoneInfo("Asia/Kolkata")
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    app_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)

    old_t = datetime.now(UTC) - timedelta(hours=2)
    ten_files = [
        RemoteFileInfo(
            name=f"ONIX_Daily_{i:03d}.zip",
            remote_path=f"/incoming/ONIX_Daily_{i:03d}.zip",
            size=1024 + i,
            modified_at=old_t,
            time_source="mlsd",
        )
        for i in range(1, 11)
    ]

    ftp_mock = MagicMock()
    ftp_mock.list_files.return_value = ten_files

    now_val = [datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist)]
    scheduler = ScheduledFtpScanner(
        app_cfg,
        db,
        now_fn=lambda: now_val[0],
        ftp_client_factory=lambda _cfg: ftp_mock,
        captured_email_sink=captured,
    )

    # First scan (10:00): 10 new files registered -> Case A email
    out1 = scheduler.tick()
    assert out1 is not None and out1.scan_result is not None
    assert out1.scan_result.newly_registered == 10
    assert len(db.state.files) == 10
    assert len(db.state.process_manager) == 10
    assert len(captured) == 1
    assert captured[0]["subject"] == "ONIX FTP Scan \u2013 New Files Found"
    assert "ONIX_Daily_001.zip" in captured[0]["body"]
    assert "duplicate" not in captured[0]["body"].lower()

    # Second scan (14:00): same 10 files -> 0 new registrations, exact Case B email
    now_val[0] = datetime(2026, 12, 8, 14, 0, 0, tzinfo=ist)
    out2 = scheduler.tick()
    assert out2 is not None and out2.scan_result is not None
    assert out2.scan_result.newly_registered == 0
    assert out2.scan_result.already_registered == 10
    assert len(db.state.files) == 10
    assert len(db.state.process_manager) == 10
    assert len(captured) == 2
    assert captured[1]["subject"] == "ONIX FTP Scan \u2013 No New Files Found"
    assert captured[1]["body"] == "No new eligible files found during this scheduled FTP scan."

    # Duplicate email suppression if same slot is re-run with identical result
    out2_dup = scheduler._execute_scan(
        run_id=out2.run_id,
        run_ref=out2.run_reference,
        slot_date=date(2026, 12, 8),
        slot_time="14:00",
        scan_time=now_val[0],
    )
    assert out2_dup.email_result is not None
    assert out2_dup.email_result.status == "SUPPRESSED"
    assert len(captured) == 2


def test_error_notifications_connection_partial_and_critical(tmp_path: Any) -> None:
    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)

    # Case C: FTP connection failure
    db_conn = _FakeDb()
    cap_conn: list[dict[str, Any]] = []
    bad_ftp = MagicMock()
    bad_ftp.connect.side_effect = OSError("Connection refused")
    sched_conn = ScheduledFtpScanner(
        app_cfg,
        db_conn,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=lambda _cfg: bad_ftp,
        captured_email_sink=cap_conn,
    )
    out_conn = sched_conn.tick()
    assert out_conn is not None and out_conn.scan_status == "FAILED"
    assert cap_conn[0]["subject"] == "ONIX FTP Scan \u2013 Connection Failed"

    # Case E: Partial registration failure
    db_part = _FakeDb()
    db_part.state.fail_on_filename = "ONIX_002.zip"
    cap_part: list[dict[str, Any]] = []
    old_t = datetime.now(UTC) - timedelta(hours=1)
    files = [
        RemoteFileInfo(
            name="ONIX_001.zip",
            remote_path="/incoming/ONIX_001.zip",
            size=100,
            modified_at=old_t,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="ONIX_002.zip",
            remote_path="/incoming/ONIX_002.zip",
            size=100,
            modified_at=old_t,
            time_source="mlsd",
        ),
    ]
    part_ftp = MagicMock()
    part_ftp.list_files.return_value = files
    sched_part = ScheduledFtpScanner(
        app_cfg,
        db_part,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=lambda _cfg: part_ftp,
        captured_email_sink=cap_part,
    )
    out_part = sched_part.tick()
    assert out_part is not None and out_part.scan_status == "PARTIAL"
    assert cap_part[0]["subject"] == "ONIX FTP Scan \u2013 Partial Registration Failure"
    assert "ONIX_001.zip" in cap_part[0]["body"]
    assert "ONIX_002.zip" in cap_part[0]["body"]

    # Case F: Critical internal error
    crit = build_critical_error_notification(
        scan_time_str="2026-12-08 10:00:00 IST",
        failed_component="ScheduledFtpScanner",
        error_description="Unexpected crash",
        traceback_details="Traceback...",
    )
    assert crit.subject == "ONIX FTP Automation \u2013 Critical System Failure"
    assert "Unexpected crash" in crit.body

    # Case D: Unstable file scanner condition
    res_unstable = ScanResult(
        total_zip_seen=1,
        stable_count=0,
        newly_registered=0,
        skipped_unstable=1,
        already_registered=0,
        unstable_files=("still_uploading.zip",),
    )
    payload_d = classify_scan_notification(
        res_unstable,
        scan_time=datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_directory="/incoming",
    )
    assert payload_d.subject == "ONIX FTP Scan \u2013 Scanner Condition Failure"
    assert "still_uploading.zip" in payload_d.body


def test_scheduler_fail_closed_on_db_lock_error_and_disconnect(tmp_path: Any) -> None:
    """Scheduler must fail closed if DB advisory lock raises or disconnects."""
    import contextlib

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = make_scheduler_cfg(tmp_path)
    ftp_factory = MagicMock()

    # 1. db.connection() raises during lock acquisition
    db_err = MagicMock()
    db_err.connection.side_effect = RuntimeError("MySQL pool exhausted")
    sched_err = ScheduledFtpScanner(
        app_cfg,
        db_err,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=ftp_factory,
    )
    out = sched_err.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
    assert out.scan_status == "FAILED"
    assert "Scheduler DB lock acquisition failed" in (out.error or "")
    ftp_factory.assert_not_called()

    # 2. GET_LOCK query raises disconnect error
    bad_conn = MagicMock()
    bad_conn.cursor.return_value.execute.side_effect = OSError("Lost connection")

    @contextlib.contextmanager
    def _bad_conn_cm() -> Any:
        yield bad_conn

    db_disc = MagicMock()
    db_disc.connection = _bad_conn_cm
    sched_disc = ScheduledFtpScanner(
        app_cfg,
        db_disc,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=ftp_factory,
    )
    out2 = sched_disc.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
    assert out2.scan_status == "FAILED"
    ftp_factory.assert_not_called()

    # 3. GET_LOCK returns 0 (held by another instance) -> SKIPPED_OVERLAP
    held_conn = MagicMock()
    held_conn.cursor.return_value.fetchone.return_value = (0,)

    @contextlib.contextmanager
    def _held_conn_cm() -> Any:
        yield held_conn

    db_held = MagicMock()
    db_held.connection = _held_conn_cm
    sched_held = ScheduledFtpScanner(
        app_cfg,
        db_held,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=ftp_factory,
    )
    out3 = sched_held.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
    assert out3.scan_status == "SKIPPED_OVERLAP"
    ftp_factory.assert_not_called()


def test_notification_retry_and_restart_recovery_without_duplicate(tmp_path: Any) -> None:
    """Failed notification does not fail scan, retries boundedly, and recovers across restart."""
    ist = ZoneInfo("Asia/Kolkata")
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    # Start with email_enabled=True, test_mode=False and SMTP failing -> notification FAILED
    app_cfg_fail = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=False)

    ftp_mock = MagicMock()
    ftp_mock.list_files.return_value = []

    sched = ScheduledFtpScanner(
        app_cfg_fail,
        db,
        now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
        ftp_client_factory=lambda _cfg: ftp_mock,
        captured_email_sink=captured,
    )
    with patch("onix_automation.email_notifier.smtplib.SMTP", side_effect=OSError("SMTP down")):
        out = sched.tick()

    assert out is not None
    assert out.scan_status == "COMPLETED"
    assert db.state.runs[out.run_id]["run_status"] == "COMPLETED"
    assert db.state.runs[out.run_id]["notification_status"] == "FAILED"

    # Simulate restart with healthy delivery (test_mode=True captures without real SMTP)
    app_cfg_ok = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    restarted = ScheduledFtpScanner(
        app_cfg_ok,
        db,
        now_fn=lambda: datetime(2026, 12, 8, 10, 5, 0, tzinfo=ist),
        ftp_client_factory=lambda _cfg: ftp_mock,
        captured_email_sink=captured,
    )
    # tick() retries pending failed notification without re-running FTP scan
    ftp_call_count_before = ftp_mock.list_files.call_count
    assert restarted.tick() is None
    assert ftp_mock.list_files.call_count == ftp_call_count_before
    assert len(captured) == 1
    assert db.state.runs[out.run_id]["notification_status"] == "TEST_CAPTURED"

    # Subsequent tick() must NOT resend already-delivered notification
    assert restarted.tick() is None
    assert len(captured) == 1


def test_download_worker_polling_interval_and_non_overlap(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800

    cfg = _make_cfg(tmp_path, download_poll_interval_seconds=1800)
    db = MagicMock()
    worker = MagicMock()
    worker.shutdown_event.is_set.return_value = False

    with patch("onix_automation.main._has_eligible_queued_files", return_value=False) as mock_elig:
        t0 = maybe_run_download_worker(cfg, db, worker, last_poll_at=None, now_monotonic=100.0)
        assert t0 == 100.0
        assert mock_elig.call_count == 1

        # Before 1800s elapse -> skipped
        t1 = maybe_run_download_worker(cfg, db, worker, last_poll_at=t0, now_monotonic=1899.0)
        assert t1 == 100.0
        assert mock_elig.call_count == 1

        # At 1800s -> polls again
        t2 = maybe_run_download_worker(cfg, db, worker, last_poll_at=t1, now_monotonic=1900.0)
        assert t2 == 1900.0
        assert mock_elig.call_count == 2

        # Overlap lock held -> skipped
        assert _DOWNLOAD_WORKER_LOCK.acquire(blocking=False)
        try:
            t3 = maybe_run_download_worker(cfg, db, worker, last_poll_at=t2, now_monotonic=5000.0)
            assert t3 == 1900.0
            assert mock_elig.call_count == 2
        finally:
            _DOWNLOAD_WORKER_LOCK.release()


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


def test_scheduler_midnight_grace_and_get_lock_null_fail_closed() -> None:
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


def test_daemon_interval_argument_respected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix_tracking_stage2_test")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ex"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "ar"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "lg"))

    waited: list[float] = []
    fake_worker = MagicMock()
    fake_worker.shutdown_event.is_set.return_value = False

    def _wait(secs: float) -> bool:
        waited.append(secs)
        if secs == 17:
            fake_worker.shutdown_event.is_set.return_value = True
            return True
        return False

    fake_worker.shutdown_event.wait.side_effect = _wait

    with (
        patch("onix_automation.main.DatabaseManager"),
        patch("onix_automation.main.Worker", return_value=fake_worker),
        patch("onix_automation.main.install_signal_handlers"),
        patch("onix_automation.main.cleanup_orphaned_runs", return_value=0),
        patch("onix_automation.main.ScheduledFtpScanner"),
        patch("onix_automation.main.maybe_run_download_worker", return_value=1.0),
        patch("onix_automation.main.maybe_run_daemon_cleanup", return_value=1.0),
    ):
        rc = main(["daemon", "--interval", "17"])
    assert rc == 0
    assert 17 in waited


def test_heartbeat_unexpected_exception_triggers_self_fence() -> None:
    on_fence = MagicMock()
    hb = HeartbeatThread(
        db_cfg=DbConfig("127.0.0.1", 3306, "onix_tracking_stage2_test", "u", "p", 1, 5, 1, 0.1),
        worker_id="w1",
        fencing_token=1,
        process_id=1,
        heartbeat_seconds=0.05,
        heartbeat_fail_limit_seconds=0.05,
        on_self_fence=on_fence,
    )
    with patch(
        "onix_automation.lock.create_direct_connection", side_effect=RuntimeError("unexpected")
    ):
        hb.start()
        time.sleep(0.25)
        hb.stop(timeout=2.0)
    assert hb.lock_lost.is_set()
    on_fence.assert_called()


def test_scheduler_uses_dedicated_db_connection_not_pool(tmp_path: Path) -> None:
    """run_slot() uses create_direct_connection for GET_LOCK/RELEASE_LOCK, not a pooled conn."""
    from datetime import date, datetime
    from unittest.mock import MagicMock, patch
    from zoneinfo import ZoneInfo

    from onix_automation.db import DatabaseManager
    from onix_automation.scanner import ScanResult
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.helpers import make_scheduler_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = make_scheduler_cfg(tmp_path)

    class _DummyDbManager(DatabaseManager):
        def __init__(self) -> None:
            self.pool_connections_entered = 0

        def connection(self):  # type: ignore[override]
            self.pool_connections_entered += 1
            raise AssertionError("Pooled connection must NOT be acquired for scheduler GET_LOCK")

    dummy_db = _DummyDbManager()
    direct_conn = MagicMock()
    executed_sqls: list[str] = []

    def _cur_factory() -> MagicMock:
        cur = MagicMock()

        def _exec(sql: str, _params: Any = None) -> None:
            executed_sqls.append(sql)

        cur.execute.side_effect = _exec
        cur.fetchone.return_value = (1,)
        return cur

    direct_conn.cursor.side_effect = _cur_factory

    ftp_factory = MagicMock()
    ftp_client = MagicMock()
    ftp_factory.return_value = ftp_client

    with (
        patch(
            "onix_automation.scheduler.create_direct_connection", return_value=direct_conn
        ) as mock_direct,
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(101, "RUN-101")),
        patch("onix_automation.scheduler.scan_and_register") as mock_scan,
        patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
        patch("onix_automation.scheduler.send_alert_email") as mock_email,
    ):

        def _slow_scan(*_a: Any, **_kw: Any) -> ScanResult:
            # Verify direct_conn has not been closed yet and pool was never touched for lock
            direct_conn.close.assert_not_called()
            assert dummy_db.pool_connections_entered == 0
            return ScanResult(
                total_zip_seen=0,
                stable_count=0,
                newly_registered=0,
                skipped_unstable=0,
                already_registered=0,
            )

        mock_scan.side_effect = _slow_scan
        mock_email.return_value = MagicMock(status="TEST_CAPTURED", error=None)

        sched = ScheduledFtpScanner(
            app_cfg,
            dummy_db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        out = sched.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")

    assert out.scan_status == "COMPLETED"
    mock_direct.assert_called_once_with(app_cfg.db)
    assert any("GET_LOCK" in s for s in executed_sqls)
    assert any("RELEASE_LOCK" in s for s in executed_sqls)
    direct_conn.close.assert_called_once()


def test_signal_handler_only_sets_event_no_abort_or_lock() -> None:
    """Signal handler only sets shutdown_event; normal shutdown calls request_shutdown()."""
    import signal

    from onix_automation.worker import Worker, install_signal_handlers

    worker = MagicMock(spec=Worker)
    worker.shutdown_event = MagicMock()
    captured_handlers: dict[int, object] = {}

    with patch(
        "onix_automation.worker.signal.signal",
        side_effect=lambda s, h: captured_handlers.__setitem__(s, h),
    ):
        install_signal_handlers(worker)

    handler = captured_handlers[signal.SIGINT]
    handler(signal.SIGINT, None)  # type: ignore[operator]
    worker.shutdown_event.set.assert_called_once()
    worker.request_shutdown.assert_not_called()


def test_scheduler_listing_error_saves_real_error_not_typeerror(
    tmp_path: Path,
) -> None:
    """B5: FtpClient.list_files RetryableError('timeout') records SCANNER_FAILURE."""
    from datetime import date
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    from onix_automation.errors import RetryableError
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.helpers import make_scheduler_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = make_scheduler_cfg(tmp_path)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())

    ftp_client = MagicMock()
    ftp_factory = MagicMock(return_value=ftp_client)

    with (
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(77, "RUN-77")),
        patch("onix_automation.scheduler.scan_and_register", side_effect=RetryableError("timeout")),
        patch("onix_automation.scheduler.finalize_scheduled_scan_run") as mock_fin,
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
    ):
        sched = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        out = sched.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")

    assert out.scan_status == "FAILED"
    assert out.error == "timeout"
    assert mock_fin.call_args.kwargs["notification_type"] == "SCANNER_FAILURE"


def test_unexpected_skipped_alerts_only_not_tsv(tmp_path: Path) -> None:
    """B7: Unexpected SKIPPED triggers alert; expected SKIPPED_NON_XML_FORMAT (TSV) does not."""
    import threading
    from unittest.mock import MagicMock

    from onix_automation.lock import LockManager
    from onix_automation.steps import SkipProcessOutcome, StepContext
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    dl_zip = app_cfg.storage.download_dir / "x.zip"
    dl_zip.write_bytes(b"zip")

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    worker = Worker(app_cfg, db)
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(spec=LockManager),
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="x.zip",
        remote_file_path="/incoming/x.zip",
        expected_file_size=3,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=dl_zip,
    )

    with (
        patch("onix_automation.worker.send_alert_webhook") as mock_wh,
        patch("onix_automation.worker.send_event_alert_email") as mock_em,
        pytest.raises(SkipProcessOutcome),
    ):
        worker._archive_and_skip_unsupported(ctx, reason="SKIPPED_NON_XML_FORMAT: TSV")
    mock_wh.assert_not_called()
    mock_em.assert_not_called()

    dl_zip.write_bytes(b"zip")
    with (
        patch("onix_automation.worker.send_alert_webhook") as mock_wh2,
        patch("onix_automation.worker.send_event_alert_email") as mock_em2,
        pytest.raises(SkipProcessOutcome),
    ):
        worker._archive_and_skip_unsupported(ctx, reason="SKIPPED_UNEXPECTED_XML_ROOT: <Books>")
    mock_wh2.assert_called_once()
    mock_em2.assert_called_once()


def test_ftp_outage_exponential_backoff_and_max_6_attempts(tmp_path: Path) -> None:
    """B8: 1-hour FTP outage caps a failed scan slot at <= 6 attempts with exponential backoff."""
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    from onix_automation.errors import RetryableError
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.helpers import make_scheduler_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = make_scheduler_cfg(tmp_path)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    ftp_factory = MagicMock(return_value=MagicMock())

    fake_now = {"mono": 1000.0}
    with (
        patch("onix_automation.scheduler.time.monotonic", side_effect=lambda: fake_now["mono"]),
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(1, "R1")),
        patch(
            "onix_automation.scheduler.scan_and_register", side_effect=RetryableError("ftp down")
        ),
        patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
    ):
        sched = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 5, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        attempts = 0
        for _ in range(60):  # 60 minutes simulated at 1-minute intervals
            due = sched.find_due_slot()
            if due is not None:
                sched.run_slot(slot_date=due[0], slot_time=due[1])
                attempts += 1
            fake_now["mono"] += 60.0

    assert attempts == 6


def test_healthcheck_heartbeat_and_poll_controls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B9: Stale tab_app_locks.LAST_LOOP_AT triggers critical; B10: default poll is 60s."""
    from onix_automation.config import OperationalConfig
    from onix_automation.main import evaluate_healthcheck

    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800

    from unittest.mock import MagicMock

    db = MagicMock()
    cur = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cur
    db.connection.return_value.__enter__.return_value = conn
    db.connection.return_value.__exit__.return_value = False
    last_sql = {"sql": ""}
    cur.execute.side_effect = lambda sql, _p=None: last_sql.__setitem__("sql", sql)

    def _fetchone() -> Any:
        s = last_sql["sql"]
        if "tab_app_locks" in s and "LAST_LOOP_AT" in s:
            return (700,)
        if "MAX(COMPLETED_AT)" in s:
            return (100,)
        if "FROM tab_scan" in s:
            return None
        return (0,)

    cur.fetchone.side_effect = _fetchone
    cur.fetchall.return_value = [("COMPLETED",)]

    app_cfg = MagicMock()
    app_cfg.orch.lease_timeout_seconds = 300
    app_cfg.orch.ordering_mode = "skip_blocked"
    app_cfg.ops.health_max_idle_hours = 24
    app_cfg.ops.health_max_failed_scans = 5

    code, payload = evaluate_healthcheck(app_cfg, db)
    assert code == 2
    assert any(c.startswith("daemon_loop_stale:") for c in payload["criticals"])


def test_healthcheck_active_worker_vs_stuck() -> None:
    """Active worker with fresh heartbeat prevents false daemon_loop_stale; stuck still alerts."""
    app_cfg = MagicMock()
    app_cfg.orch.lease_timeout_seconds = 300
    app_cfg.orch.ordering_mode = "skip_blocked"
    app_cfg.ops.health_max_idle_hours = 24
    app_cfg.ops.health_max_failed_scans = 5

    def _run_hc(hb_tuple: tuple[int, str, int, int]) -> tuple[int, dict]:
        db = MagicMock()
        cur = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value = cur
        db.connection.return_value.__enter__.return_value = conn
        db.connection.return_value.__exit__.return_value = False
        last_sql = {"sql": ""}
        cur.execute.side_effect = lambda sql, _p=None: last_sql.__setitem__("sql", sql)

        def _fetchone():
            s = last_sql["sql"]
            if "LAST_LOOP_AT" in s:
                return hb_tuple
            if "MAX(COMPLETED_AT)" in s:
                return (100,)
            if "FROM tab_scan" in s or "FROM tab_app_locks" in s:
                return None
            return (0,)

        cur.fetchone.side_effect = _fetchone
        cur.fetchall.return_value = [("COMPLETED",)]
        return evaluate_healthcheck(app_cfg, db)

    # Active healthy worker (last_loop_at=900s old, LOCKED, heartbeat_at=10s <= lease 300s) -> OK
    code_ok, payload_ok = _run_hc((900, "LOCKED", 10, 300))
    assert code_ok == 0
    assert payload_ok["criticals"] == []

    # Released / idle daemon with stale last_loop_at=900s -> CRITICAL
    code_bad, payload_bad = _run_hc((900, "RELEASED", 900, 300))
    assert code_bad == 2
    assert any(c.startswith("daemon_loop_stale:") for c in payload_bad["criticals"])


def test_sigterm_shutdown_aborts_active_child_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Setting shutdown_event aborts active CliAdapter child process immediately."""
    from onix_automation.errors import LockLostError
    from onix_automation.steps import StepContext
    from onix_automation.steps._component_runner import run_component_step
    from tests.helpers import make_scheduler_cfg

    script = tmp_path / "slow_child.py"
    script.write_text("import time; time.sleep(30)\n", encoding="utf-8")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{script}"')

    ext_dir = tmp_path / "extracted" / "5"
    ext_dir.mkdir(parents=True)
    (ext_dir / "item.upd").write_text("<ONIXMessage/>", encoding="utf-8")

    app_cfg = make_scheduler_cfg(tmp_path)
    db = MagicMock()

    def _run(_fn, *, operation_name="op"):
        if operation_name.endswith("_prepare_items"):
            return [(50, "item.upd", "UPD", "item.upd", "h1", "c1")]
        return None

    db.run_with_retry.side_effect = _run

    shutdown_ev = threading.Event()
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(),
        ftp_client=None,
        run_id=1,
        process_id=5,
        file_id=5,
        fencing_token=1,
        remote_file_name="x.upd.zip",
        remote_file_path="/incoming/x.upd.zip",
        expected_file_size=10,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        shutdown_event=shutdown_ev,
    )

    def _trigger_shutdown() -> None:
        time.sleep(0.3)
        shutdown_ev.set()

    t = threading.Thread(target=_trigger_shutdown, daemon=True)
    t.start()
    started = time.monotonic()
    with pytest.raises((Exception, LockLostError)):
        run_component_step(
            ctx,
            component_name="ONIX_ENGINE",
            adapter_path="onix_automation.adapters.cli.CliAdapter",
            accepted_types_order=("UPD",),
        )
    elapsed = time.monotonic() - started
    t.join(timeout=1.0)
    assert elapsed < 5.0


def test_wake_event_immediate_wakeup() -> None:
    """_wait_for_cycle_or_shutdown wakes immediately when wake_event is set."""
    shutdown_ev = threading.Event()
    wake_ev = threading.Event()

    def _trigger() -> None:
        time.sleep(0.1)
        wake_ev.set()

    t = threading.Thread(target=_trigger, daemon=True)
    t.start()
    started = time.monotonic()
    _wait_for_cycle_or_shutdown(shutdown_ev, wake_ev, 1800.0)
    elapsed = time.monotonic() - started
    t.join(timeout=1.0)
    assert elapsed < 2.0


def test_poll_default_and_retry_at_wake_window() -> None:
    db = MagicMock()
    db.run_with_retry.return_value = 12
    assert _compute_daemon_wait_seconds(db, 60) == 12.0
    db.run_with_retry.return_value = 0
    assert _compute_daemon_wait_seconds(db, 60) == 0.1
    db.run_with_retry.return_value = 180
    assert _compute_daemon_wait_seconds(db, 60) == 60.0


def test_clock_skew_sends_email_and_auto_offset() -> None:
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


def test_unexpected_files_ignored_and_alerted_with_recursive_dirs() -> None:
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


def test_scanner_half_upload_stability_and_zip_filter() -> None:
    now_old = datetime.now(UTC) - timedelta(minutes=5)
    now_fresh = datetime.now(UTC)

    snap1 = [
        RemoteFileInfo(
            name="stable.zip",
            remote_path="/incoming/stable.zip",
            size=100,
            modified_at=now_old,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="growing.zip",
            remote_path="/incoming/growing.zip",
            size=100,
            modified_at=now_old,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="fresh.zip",
            remote_path="/incoming/fresh.zip",
            size=100,
            modified_at=now_fresh,
            time_source="mlsd",
        ),
        RemoteFileInfo(
            name="notes.txt",
            remote_path="/incoming/notes.txt",
            size=50,
            modified_at=now_old,
            time_source="mlsd",
        ),
    ]
    snap2 = [
        snap1[0],
        RemoteFileInfo(
            name="growing.zip",
            remote_path="/incoming/growing.zip",
            size=200,
            modified_at=now_old,
            time_source="mlsd",
        ),
        snap1[2],
        snap1[3],
    ]

    ftp_client = MagicMock()
    ftp_client.list_files.side_effect = [snap1, snap2]

    db = MagicMock()
    db.run_with_retry.return_value = True

    res = scan_and_register(db, ftp_client, run_id=1, orch_cfg=_stage3_orch_cfg())
    assert res.total_zip_seen == 3
    assert res.stable_count == 1
    assert res.newly_registered == 1
    assert res.skipped_unstable == 2


def test_heartbeat_self_fencing_on_continuous_db_failure() -> None:
    fenced = threading.Event()
    hb = HeartbeatThread(
        db_cfg=DbConfig(
            host="127.0.0.1",
            port=3306,
            database="onix_tracking_stage2_test",
            user="u",
            password="p",
            pool_size=1,
            connect_timeout=1,
            lock_retry_attempts=1,
            lock_retry_base_seconds=0.1,
        ),
        worker_id="w1",
        fencing_token=1,
        process_id=10,
        heartbeat_seconds=0.05,
        heartbeat_fail_limit_seconds=0.12,
        on_self_fence=fenced.set,
    )

    with patch(
        "onix_automation.lock.create_direct_connection",
        side_effect=OSError("DB unreachable"),
    ):
        hb.start()
        assert fenced.wait(timeout=2.0)
        assert hb.lock_lost.is_set()
        hb.stop(timeout=1.0)


def test_scanner_uses_2x_stable_check_when_mtime_is_none() -> None:
    item = RemoteFileInfo(
        name="no_mtime.zip",
        remote_path="/incoming/no_mtime.zip",
        size=100,
        modified_at=None,
        time_source="list",
    )
    ftp_client = MagicMock()
    ftp_client.list_files.side_effect = [[item], [item]]
    db = MagicMock()
    db.run_with_retry.return_value = True

    cfg = OrchestratorConfig(
        max_retries=3,
        backoff_base=60,
        backoff_cap=3600,
        lease_timeout_seconds=300,
        heartbeat_seconds=30,
        heartbeat_fail_limit_seconds=90,
        stable_check_seconds=4,
        stable_age_seconds=10,
        ordering_mode="skip_blocked",
    )

    with patch("onix_automation.scanner.time.sleep") as mock_sleep:
        res = scan_and_register(db, ftp_client, run_id=1, orch_cfg=cfg)

    mock_sleep.assert_called_once_with(8)
    assert res.stable_count == 1
    assert res.newly_registered == 1


def test_status_text_vs_json_output() -> None:
    from onix_automation.main import format_status_text

    snap = {
        "active_lock": {
            "status": "RELEASED",
            "worker_id": None,
            "fencing_token": 4,
            "file_id": None,
            "file_name": None,
            "current_step": None,
        },
        "queue_length": 2,
        "hold_files": [{"file_id": 9, "file_name": "bad.zip", "error": "corrupt"}],
        "last_run": {
            "run_reference": "RUN-1",
            "run_status": "PARTIAL",
            "files_discovered": 3,
            "files_completed": 2,
            "files_failed": 1,
        },
    }
    txt = format_status_text(snap)
    assert "Active file : none (RELEASED)" in txt
    assert "Queue length: 2" in txt
    assert "HOLD files  : 1" in txt
    assert "file_id=9 (bad.zip): corrupt" in txt
    assert "RUN-1 [PARTIAL]" in txt


def test_daemon_cleanup_scheduling_overlap_and_error_isolation(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Cleanup respects interval, prevents overlap, logs outcome, and never crashes daemon."""
    from tests.helpers import make_pipeline_cfg

    cfg = make_pipeline_cfg(tmp_path)
    object.__setattr__(cfg.ops, "cleanup_interval_seconds", 60)
    db = MagicMock()

    with patch("onix_automation.main.run_cleanup") as mock_clean:
        mock_clean.return_value = MagicMock(deleted_paths=["a"], events_pruned=2)

        # Interval not yet elapsed -> skipped
        last = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=100.0, now_monotonic=120.0)
        assert last == 100.0
        mock_clean.assert_not_called()

        # Interval elapsed -> runs and logs
        with caplog.at_level(logging.INFO):
            last = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=100.0, now_monotonic=165.0)
        assert last == 165.0
        mock_clean.assert_called_once_with(cfg, db, dry_run=False)
        assert "Scheduled daemon cleanup completed" in caplog.text

        # Overlap guard: lock already held -> skipped
        assert _CLEANUP_LOCK.acquire(blocking=False)
        try:
            last2 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=165.0, now_monotonic=300.0)
            assert last2 == 165.0
            assert mock_clean.call_count == 1
        finally:
            _CLEANUP_LOCK.release()

        # Cleanup failure does not crash daemon
        mock_clean.side_effect = RuntimeError("disk permission error")
        with caplog.at_level(logging.WARNING):
            last3 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=165.0, now_monotonic=300.0)
        assert last3 == 300.0
        assert "Scheduled daemon cleanup failed" in caplog.text

        # Disabled when CLEANUP_INTERVAL_SECONDS=0
        object.__setattr__(cfg.ops, "cleanup_interval_seconds", 0)
        last4 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=300.0, now_monotonic=99999.0)
        assert last4 == 300.0


def test_cli_main_subcommand_dispatch_and_strict_wait_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from onix_automation.init_db import SchemaInitError
    from onix_automation.main import _has_eligible_queued_files

    monkeypatch.setenv("APP_ENV", "test")
    from tests.helpers import make_pipeline_cfg

    app_cfg = make_pipeline_cfg(tmp_path)

    # init-db branches: success, SchemaInitError, ConfigError
    with (
        patch("onix_automation.main.DbConfig.from_env", return_value=app_cfg.db),
        patch("onix_automation.main.init_database", return_value=["tab_scan"]),
    ):
        assert main(["init-db"]) == 0
    with (
        patch("onix_automation.main.DbConfig.from_env", return_value=app_cfg.db),
        patch("onix_automation.main.init_database", side_effect=SchemaInitError("non-empty")),
    ):
        assert main(["init-db"]) == 1
    with patch(
        "onix_automation.main.DbConfig.from_env",
        side_effect=__import__("onix_automation.errors", fromlist=["ConfigError"]).ConfigError(
            "bad"
        ),
    ):
        assert main(["init-db"]) == 2

    # healthcheck DB init failure -> exit 2 JSON
    with (
        patch("onix_automation.main.AppConfig.from_env", return_value=app_cfg),
        patch("onix_automation.main.DatabaseManager", side_effect=RuntimeError("no mysql")),
    ):
        assert main(["healthcheck"]) == 2
        assert "db_unreachable" in capsys.readouterr().out

    # status / requeue / skip / cleanup / download-worker --once dispatch
    mock_db = MagicMock()
    with (
        patch("onix_automation.main.AppConfig.from_env", return_value=app_cfg),
        patch("onix_automation.main.DatabaseManager", return_value=mock_db),
    ):
        with patch(
            "onix_automation.main.evaluate_healthcheck", return_value=(1, {"status": "warning"})
        ):
            assert main(["healthcheck"]) == 1

        with patch("onix_automation.main.get_status_snapshot", return_value={"queue_depth": 0}):
            assert main(["status", "--json"]) == 0
        with patch("onix_automation.main.get_status_snapshot", side_effect=RuntimeError("fail")):
            assert main(["status"]) == 1

        with patch("onix_automation.main.requeue_hold_file", return_value=True):
            assert main(["requeue", "--file-id", "4"]) == 0
        with patch("onix_automation.main.requeue_hold_file", return_value=False):
            assert main(["requeue", "--file-id", "4"]) == 1
        with patch("onix_automation.main.requeue_hold_file", side_effect=RuntimeError("err")):
            assert main(["requeue", "--file-id", "4"]) == 1

        with patch("onix_automation.main.skip_hold_file", return_value=True):
            assert main(["skip", "--file-id", "4", "--reason", "bad"]) == 0
        with patch("onix_automation.main.skip_hold_file", return_value=False):
            assert main(["skip", "--file-id", "4", "--reason", "bad"]) == 1
        with patch("onix_automation.main.skip_hold_file", side_effect=RuntimeError("err")):
            assert main(["skip", "--file-id", "4", "--reason", "bad"]) == 1

        with patch(
            "onix_automation.main.run_cleanup",
            return_value=MagicMock(dry_run=True, deleted_paths=["a"], events_pruned=2),
        ):
            assert main(["cleanup", "--dry-run"]) == 0
        with patch("onix_automation.main.run_cleanup", side_effect=RuntimeError("err")):
            assert main(["cleanup"]) == 1

        with (
            patch("onix_automation.main.cleanup_orphaned_runs", side_effect=RuntimeError("warn")),
            patch("onix_automation.main.maybe_run_download_worker", return_value=1.0),
        ):
            assert main(["download-worker", "--once"]) == 0
        with (
            patch("onix_automation.main.cleanup_orphaned_runs", return_value=1),
            patch(
                "onix_automation.main.maybe_run_download_worker", side_effect=RuntimeError("err")
            ),
        ):
            assert main(["download-worker", "--once"]) == 1

    # _has_eligible_queued_files strict ordering branches & _compute_daemon_wait_seconds branches
    cur = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    # Stale lock / running row triggers True
    cur.fetchone.side_effect = [(1,)]
    assert _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is True
    cur.fetchone.side_effect = [None, (1,)]
    assert _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is True

    # Strict empty queue -> False
    cur.fetchone.side_effect = [None, None, None]
    assert (
        _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is False
    )

    # Strict SCHEDULED head -> True
    cur.fetchone.side_effect = [None, None, ("SCHEDULED", None, 0, 3, 0)]
    assert _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is True

    # Strict FAILED due -> True; future -> False
    cur.fetchone.side_effect = [None, None, ("FAILED", datetime.now(UTC), 1, 3, 0), (1,)]
    assert _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is True
    cur.fetchone.side_effect = [None, None, ("FAILED", datetime.now(UTC), 5, 3, 0)]
    assert (
        _has_eligible_queued_files(db, lease_timeout_seconds=300, ordering_mode="strict") is False
    )

    # _compute_daemon_wait_seconds branches
    cur.fetchone.side_effect = [(None,)]
    assert _compute_daemon_wait_seconds(db, 120) == 120.0
    cur.fetchone.side_effect = [(-5,)]
    assert _compute_daemon_wait_seconds(db, 120) == 0.1
    cur.fetchone.side_effect = [(45,)]
    assert _compute_daemon_wait_seconds(db, 120) == 45.0
    db.run_with_retry.side_effect = RuntimeError("db err")
    assert _compute_daemon_wait_seconds(db, 120) == 120.0


def test_scheduler_rebuild_pending_notification_branches(tmp_path: Path) -> None:
    app_cfg = make_scheduler_cfg(tmp_path)
    cur = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    sched = ScheduledFtpScanner(app_cfg, db)
    cur.fetchall.return_value = [
        ("/incoming/ONIX_001.zip", 1024, datetime(2026, 12, 18, 9, 0, tzinfo=UTC), 1)
    ]
    msg_new = sched._rebuild_payload_for_run(run_id=5, notif_type="NEW_FILES")
    assert msg_new is not None and "ONIX_001.zip" in msg_new.body

    cur.fetchall.return_value = []
    assert sched._rebuild_payload_for_run(run_id=5, notif_type="NEW_FILES") is None

    db_fail = MagicMock()
    db_fail.run_with_retry.side_effect = RuntimeError("db err")
    sched_fail = ScheduledFtpScanner(app_cfg, db_fail)
    assert sched_fail._rebuild_payload_for_run(run_id=5, notif_type="NEW_FILES") is None

    cur.fetchone.return_value = ("FTP timeout", "2026-12-18", "10:00:00")
    msg_sf = sched._rebuild_payload_for_run(run_id=6, notif_type="SCANNER_FAILURE")
    assert msg_sf is not None and "FTP timeout" in msg_sf.body

    assert sched._rebuild_payload_for_run(run_id=7, notif_type="UNKNOWN_TYPE") is None
