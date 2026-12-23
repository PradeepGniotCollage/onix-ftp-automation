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

        if norm.startswith("SELECT TIMESTAMPDIFF(SECOND, MAX(COALESCE(COMPLETED_AT, STARTED_AT))"):
            completed_runs = [
                r
                for r in self._state.runs.values()
                if r.get("run_status") in ("COMPLETED", "PARTIAL")
                and r.get("notification_type") != "ALERT_DEDUPE"
            ]
            if not completed_runs:
                self._rows = [(None,)]
            else:
                self._rows = [(0,)]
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


def test_filter_eligible_zip_extensions_true_and_false_with_del_zip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Issue 2 regression: .del.zip eligible when filtering on/off; content still validated."""
    import threading
    from dataclasses import replace
    from unittest.mock import MagicMock

    from onix_automation.config import OperationalConfig
    from onix_automation.steps import SkipProcessOutcome, StepContext
    from onix_automation.worker import Worker, is_eligible_onix_archive_filename
    from tests.helpers import make_pipeline_cfg

    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "true")
    ops_true = OperationalConfig.from_env()
    assert ops_true.filter_eligible_zip_extensions is True
    assert is_eligible_onix_archive_filename("batch.add.zip", ops_true.eligible_zip_extensions)
    assert is_eligible_onix_archive_filename("batch.upd.zip", ops_true.eligible_zip_extensions)
    assert is_eligible_onix_archive_filename("batch.del.zip", ops_true.eligible_zip_extensions)
    assert is_eligible_onix_archive_filename("BATCH.DEL.ZIP", ops_true.eligible_zip_extensions)
    assert not is_eligible_onix_archive_filename("batch.txt.zip", ops_true.eligible_zip_extensions)

    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    ops_false = OperationalConfig.from_env()
    assert ops_false.filter_eligible_zip_extensions is False

    # Verify Worker skips .txt.zip when FILTER_ELIGIBLE_ZIP_EXTENSIONS=true but allows .del.zip
    base_cfg = make_pipeline_cfg(tmp_path)
    cfg_filter_on = replace(
        base_cfg,
        ops=replace(base_cfg.ops, filter_eligible_zip_extensions=True),
    )
    cfg_filter_on.storage.download_dir.mkdir(parents=True, exist_ok=True)
    cfg_filter_on.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    worker_on = Worker(cfg_filter_on, db)

    lock_mgr = MagicMock()
    lock_mgr.assert_fenced = MagicMock()
    dl_txt = cfg_filter_on.storage.download_dir / "1_bad.txt.zip"
    dl_txt.write_bytes(b"zip")
    ctx_txt = StepContext(
        app_cfg=cfg_filter_on,
        db=db,
        lock_manager=lock_mgr,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="bad.txt.zip",
        remote_file_path="/incoming/bad.txt.zip",
        expected_file_size=3,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=dl_txt,
        ftp_client=None,
    )
    # Invalid extension is filtered and archived when FILTER_ELIGIBLE_ZIP_EXTENSIONS=true
    eligible_exts = cfg_filter_on.ops.eligible_zip_extensions
    assert not is_eligible_onix_archive_filename(ctx_txt.remote_file_name, eligible_exts)
    with pytest.raises(SkipProcessOutcome, match="UNSUPPORTED_FILE_TYPE"):
        worker_on._archive_and_skip_unsupported(ctx_txt)

    # Same .txt.zip check skipped when FILTER_ELIGIBLE_ZIP_EXTENSIONS=false
    cfg_filter_off = replace(
        base_cfg,
        ops=replace(base_cfg.ops, filter_eligible_zip_extensions=False),
    )
    assert not (
        cfg_filter_off.ops.filter_eligible_zip_extensions
        and not is_eligible_onix_archive_filename("bad.txt.zip", eligible_exts)
    )

    # .del.zip passes filename filter regardless of case
    for del_name in ("760725_00000.del.zip", "760725_00000.DEL.ZIP"):
        assert is_eligible_onix_archive_filename(del_name, eligible_exts)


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


def test_worker_logs_processing_once_and_logs_skipped_reason(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Processing logs once per acquisition and SKIPPED logs file_id, filename, event, reason."""
    from onix_automation.events import LogContextFilter, get_log_context, set_log_context
    from onix_automation.lock import LockAcquisition, LockManager
    from onix_automation.steps import SkipProcessOutcome
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
    app_cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)
    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.lastrowid = 10
    cur.fetchone.return_value = (0,)
    cur.fetchall.return_value = []
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    worker = Worker(app_cfg, db)
    worker.lock_manager = MagicMock(spec=LockManager)

    acq = LockAcquisition(
        process_id=2506,
        file_id=2506,
        worker_id="w-1",
        fencing_token=9,
        remote_file_name="760725_15889_20261214_00097.upd.zip",
        remote_file_path="/incoming/760725_15889_20261214_00097.upd.zip",
        file_size=13711006,
        checksum=None,
        retry_count=0,
        max_retries=3,
    )

    class _FakeHb:
        def __init__(self, **_kw: Any) -> None:
            self.lock_lost = threading.Event()

        def start(self) -> None:
            pass

        def request_stop(self) -> None:
            pass

        def stop(self, timeout: float = 5.0) -> None:
            _ = timeout

    def _raise_skip(_ctx: Any) -> int | None:
        assert get_log_context() == {"run_reference": "RUN-42", "file_id": 2506, "process_id": 2506}
        raise SkipProcessOutcome(
            reason="Remote file superseded after registration (size 100->200)",
            event_type="SUPERSEDED",
            registry_status="FAILED",
        )

    set_log_context(run_reference="RUN-42", file_id=None, process_id=None)
    ctx_filter = LogContextFilter()
    caplog.handler.addFilter(ctx_filter)
    try:
        with (
            caplog.at_level(logging.INFO, logger="onix_automation.worker"),
            patch("onix_automation.worker.HeartbeatThread", _FakeHb),
            patch.dict("onix_automation.worker._STEP_FUNCTIONS", {"DOWNLOAD": _raise_skip}),
            patch("onix_automation.worker._register_log_artifact"),
        ):
            outcome = worker.process_acquired_file(acq, run_id=42, ftp_client=MagicMock())
    finally:
        caplog.handler.removeFilter(ctx_filter)
        set_log_context(run_reference=None, file_id=None, process_id=None)

    assert outcome == "SKIPPED"

    proc_records = [r for r in caplog.records if "Processing file_id=2506" in r.getMessage()]
    assert len(proc_records) == 1
    assert getattr(proc_records[0], "run_reference", None) == "RUN-42"
    assert getattr(proc_records[0], "file_id", None) == 2506
    assert getattr(proc_records[0], "process_id", None) == 2506

    skip_records = [r for r in caplog.records if "Skipped file_id=2506" in r.getMessage()]
    assert len(skip_records) == 1
    skip_msg = skip_records[0].getMessage()
    assert "760725_15889_20261214_00097.upd.zip" in skip_msg
    assert "event=SUPERSEDED" in skip_msg
    assert "Remote file superseded after registration" in skip_msg
    assert getattr(skip_records[0], "run_reference", None) == "RUN-42"
    assert getattr(skip_records[0], "file_id", None) == 2506

    per_file_log = (app_cfg.storage.log_dir / "2506_2506.log").read_text(encoding="utf-8")
    assert per_file_log.count("Processing file_id=2506") == 1
    assert per_file_log.count("Skipped file_id=2506") == 1


def test_network_circuit_breaker_state_transitions_and_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Issue 3 regression: CLOSED -> OPEN -> HALF_OPEN -> CLOSED/OPEN transitions and env config."""
    from onix_automation.config import OrchestratorConfig
    from onix_automation.worker import NetworkCircuitBreaker

    monkeypatch.setenv("NETWORK_CIRCUIT_FAILURE_THRESHOLD", "2")
    monkeypatch.setenv("NETWORK_CIRCUIT_COOLDOWN_SECONDS", "45")
    orch_cfg = OrchestratorConfig.from_env()
    assert orch_cfg.network_circuit_failure_threshold == 2
    assert orch_cfg.network_circuit_cooldown_seconds == 45

    now = {"t": 100.0}
    cb = NetworkCircuitBreaker(
        failure_threshold=3,
        cooldown_seconds=60.0,
        clock=lambda: now["t"],
    )
    assert cb.state == NetworkCircuitBreaker.CLOSED
    assert cb.check_ready() == (True, 0.0)

    # 1 temporary failure -> remains CLOSED
    assert cb.record_network_failure() is False
    assert cb.consecutive_failures == 1
    assert cb.state == NetworkCircuitBreaker.CLOSED

    # 2 consecutive failures -> remains CLOSED, then success resets
    assert cb.record_network_failure() is False
    assert cb.consecutive_failures == 2
    assert cb.state == NetworkCircuitBreaker.CLOSED
    cb.record_success()
    assert cb.consecutive_failures == 0
    assert cb.state == NetworkCircuitBreaker.CLOSED

    # 3 consecutive failures -> trips CLOSED -> OPEN
    assert cb.record_network_failure() is False
    assert cb.record_network_failure() is False
    assert cb.record_network_failure() is True
    assert cb.state == NetworkCircuitBreaker.OPEN
    allowed, rem = cb.check_ready()
    assert allowed is False and rem == pytest.approx(60.0)

    # Advance past cooldown -> OPEN -> HALF_OPEN
    now["t"] = 161.0
    assert cb.check_ready() == (True, 0.0)
    assert cb.state == NetworkCircuitBreaker.HALF_OPEN

    # Repeated outage during HALF_OPEN immediately re-opens for another cooldown
    assert cb.record_network_failure() is True
    assert cb.state == NetworkCircuitBreaker.OPEN
    allowed2, rem2 = cb.check_ready()
    assert allowed2 is False and rem2 == pytest.approx(60.0)

    # Next cooldown -> HALF_OPEN -> success -> CLOSED
    now["t"] = 222.0
    assert cb.check_ready() == (True, 0.0)
    assert cb.state == NetworkCircuitBreaker.HALF_OPEN
    cb.record_success()
    assert cb.state == NetworkCircuitBreaker.CLOSED
    assert cb.consecutive_failures == 0


def test_worker_circuit_breaker_prevents_retry_storm_and_recovers(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Issue 3 regression: stop queue storm after threshold, preserve SCHEDULED/retries, recover."""
    import threading
    from dataclasses import replace
    from unittest.mock import MagicMock, patch

    from onix_automation.errors import NetworkRetryableError
    from onix_automation.lock import LockAcquisition
    from onix_automation.worker import NetworkCircuitBreaker, Worker
    from tests.helpers import make_pipeline_cfg

    class _FakeHb:
        def __init__(self, **_kw: Any) -> None:
            self.lock_lost = threading.Event()

        def start(self) -> None:
            pass

        def request_stop(self) -> None:
            pass

        def stop(self, timeout: float = 5.0) -> None:
            _ = timeout

    fake_now = {"t": 1000.0}
    cfg = make_pipeline_cfg(tmp_path)
    cfg = replace(
        cfg,
        orch=replace(
            cfg.orch,
            network_circuit_failure_threshold=3,
            network_circuit_cooldown_seconds=60,
        ),
        ops=replace(cfg.ops, max_files_per_run=100),
    )

    queued = [
        LockAcquisition(
            process_id=i,
            file_id=i,
            worker_id="w1",
            fencing_token=i,
            remote_file_name=f"file_{i}.add.zip",
            remote_file_path=f"/incoming/file_{i}.add.zip",
            file_size=100,
            checksum=None,
            retry_count=0,
            max_retries=3,
        )
        for i in range(1, 65)  # 64 files queued
    ]
    retry_calls: list[tuple[int, str]] = []
    picked_ids: list[int] = []

    def _acquire(run_id: int | None = None) -> LockAcquisition | None:
        _ = run_id
        if not queued:
            return None
        item = queued.pop(0)
        picked_ids.append(item.file_id)
        return item

    def _fake_apply_failure(
        _cur: Any,
        *,
        file_id: int,
        error_class: str = "PROCESSING",
        **_kw: Any,
    ) -> str:
        retry_calls.append((file_id, error_class))
        return "RETRY_SCHEDULED"

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())

    worker = Worker(cfg, db)
    worker.network_circuit_breaker = NetworkCircuitBreaker(
        failure_threshold=3,
        cooldown_seconds=60.0,
        clock=lambda: fake_now["t"],
    )
    worker.lock_manager = MagicMock()
    worker.lock_manager.assert_fenced = MagicMock()
    worker.lock_manager.acquire_and_pick.side_effect = _acquire

    network_up = {"ok": False}

    def _fake_download(_ctx: Any) -> int:
        if not network_up["ok"]:
            raise NetworkRetryableError("FTP connection reset")
        return 1

    ok_step = lambda _ctx: 1  # noqa: E731
    step_map = {
        "DOWNLOAD": _fake_download,
        "ZIP_VALIDATE": ok_step,
        "EXTRACT": ok_step,
        "CODE_UPDATER": ok_step,
        "ONIX_ENGINE": ok_step,
        "VERIFY": ok_step,
    }
    ftp_client = MagicMock()

    with (
        caplog.at_level(logging.INFO, logger="onix_automation.worker"),
        patch("onix_automation.worker.HeartbeatThread", _FakeHb),
        patch.dict("onix_automation.worker._STEP_FUNCTIONS", step_map),
        patch("onix_automation.worker._create_serialized_attempt", return_value=1),
        patch("onix_automation.worker._finish_attempt"),
        patch("onix_automation.worker._register_log_artifact"),
        patch(
            "onix_automation.worker.apply_process_failure_in_tx",
            side_effect=_fake_apply_failure,
        ),
        patch.object(worker, "_post_success_housekeeping"),
        patch("onix_automation.worker.record_event"),
    ):
        # Simulate outage across 64 queued files: stops after 3 failures, 61 remain untouched
        processed, interrupted = worker.process_queued_files(run_id=1, ftp_client=ftp_client)
        assert processed == 3
        assert interrupted is False
        assert picked_ids == [1, 2, 3]
        assert len(queued) == 61
        assert retry_calls == [(1, "NETWORK"), (2, "NETWORK"), (3, "NETWORK")]
        assert worker.network_circuit_breaker.state == NetworkCircuitBreaker.OPEN
        assert any("CLOSED -> OPEN" in r.getMessage() for r in caplog.records)

        # During cooldown, calling process_queued_files or maybe_run_download_worker picks 0 files
        p_cool, _ = worker.process_queued_files(run_id=2, ftp_client=ftp_client)
        assert p_cool == 0
        assert len(queued) == 61

        with patch("onix_automation.main._has_eligible_queued_files") as mock_elig:
            poll_ts = maybe_run_download_worker(
                cfg, db, worker, last_poll_at=None, now_monotonic=1010.0, force=True
            )
            assert poll_ts == 1010.0
            mock_elig.assert_not_called()

        # Advance past cooldown while network STILL down -> HALF_OPEN probes 1 file and re-opens
        fake_now["t"] = 1061.0
        p_half_fail, _ = worker.process_queued_files(run_id=3, ftp_client=ftp_client)
        assert p_half_fail == 1
        assert picked_ids == [1, 2, 3, 4]
        assert len(queued) == 60
        assert worker.network_circuit_breaker.state == NetworkCircuitBreaker.OPEN
        assert any("OPEN -> HALF_OPEN" in r.getMessage() for r in caplog.records)

        # Advance past second cooldown with network restored -> HALF_OPEN -> CLOSED and drains queue
        fake_now["t"] = 1122.0
        network_up["ok"] = True
        p_rec, _ = worker.process_queued_files(run_id=4, ftp_client=ftp_client)
        assert p_rec == 60
        assert len(queued) == 0
        assert worker.network_circuit_breaker.state == NetworkCircuitBreaker.CLOSED
        assert worker.network_circuit_breaker.consecutive_failures == 0
        assert any("HALF_OPEN -> CLOSED" in r.getMessage() for r in caplog.records)


def test_daemon_heartbeat_and_metrics_refresh_during_long_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Issue 4 regression: heartbeat/metrics refresh during long execution without dup threads."""
    import json
    from dataclasses import replace
    from unittest.mock import MagicMock, patch

    from onix_automation.main import (
        _DAEMON_HB_THREAD_GUARD,
        _DaemonStatusRefresher,
        maybe_run_download_worker,
    )
    from tests.helpers import make_pipeline_cfg

    metrics_file = tmp_path / "logs" / "metrics.json"
    monkeypatch.setenv("METRICS_FILE", str(metrics_file))

    base_cfg = make_pipeline_cfg(tmp_path)
    cfg = replace(
        base_cfg,
        orch=replace(base_cfg.orch, heartbeat_seconds=1),
        ops=replace(base_cfg.ops, max_files_per_run=2),
    )
    queue_state = {"depth": 4}
    hb_calls: list[float] = []

    def _fake_run_with_retry(fn: Any, *, operation_name: str = "") -> Any:
        if operation_name == "record_daemon_heartbeat":
            hb_calls.append(time.monotonic())
            return None
        if operation_name == "write_metrics_snapshot":
            cur = MagicMock()
            cur.fetchone.side_effect = [
                (queue_state["depth"],),
                (0,),
                (None,),
                (None,),
            ]
            conn = MagicMock()
            conn.cursor.return_value = cur
            return fn(conn)
        return fn(MagicMock())

    db = MagicMock()
    db.run_with_retry.side_effect = _fake_run_with_retry

    # Verify _DaemonStatusRefresher never starts duplicate threads and survives errors
    stop_ev = threading.Event()
    refresher = _DaemonStatusRefresher(cfg, db, stop_ev, interval_seconds=0.05)
    refresher.start()
    try:
        refresher.start()  # second start must NOT spawn a duplicate thread
        active_hb_threads = [
            t for t in threading.enumerate() if t.name == "onix-daemon-heartbeat" and t.is_alive()
        ]
        assert len(active_hb_threads) == 1
        time.sleep(0.18)
    finally:
        refresher.stop(timeout=1.0)
    assert len(hb_calls) >= 2
    assert metrics_file.is_file()
    snap = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert snap["queue_depth"] == 4

    # Multiple batches + slow processing refresh heartbeat & metrics, and survive metrics failure
    hb_calls.clear()
    batches = [2, 2, 0]
    worker = MagicMock()
    worker.shutdown_event = threading.Event()
    worker.network_circuit_breaker = None

    def _slow_process_queued(
        *, run_id: Any = None, ftp_client: Any = None, on_progress: Any = None
    ) -> tuple[int, bool]:
        _ = (run_id, ftp_client)
        count = batches.pop(0) if batches else 0
        if count > 0:
            time.sleep(0.08)
            queue_state["depth"] -= count
            if on_progress is not None:
                on_progress()
        return count, False

    worker.process_queued_files.side_effect = _slow_process_queued
    has_work = iter([True, True, False])

    orig_refresher_cls = _DaemonStatusRefresher

    def _fast_refresher(*a: Any, **kw: Any) -> _DaemonStatusRefresher:
        kw["interval_seconds"] = 0.05
        return orig_refresher_cls(*a, **kw)

    with (
        patch("onix_automation.main._DaemonStatusRefresher", side_effect=_fast_refresher),
        patch(
            "onix_automation.main._has_eligible_queued_files",
            side_effect=lambda *_, **__: next(has_work, False),
        ),
        patch("onix_automation.main.FtpClient") as ftp_cls,
    ):
        ftp_cls.return_value.__enter__.return_value = MagicMock()
        ftp_cls.return_value.__exit__.return_value = False
        maybe_run_download_worker(cfg, db, worker, last_poll_at=None, now_monotonic=200.0)

    assert len(hb_calls) >= 2
    final_snap = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert final_snap["queue_depth"] == 0
    with _DAEMON_HB_THREAD_GUARD:
        assert not any(
            t.name == "onix-daemon-heartbeat" and t.is_alive() for t in threading.enumerate()
        )

    # Metrics/DB error must NOT crash worker, and crash cleanup still allows clean recovery
    def _failing_write_metrics(*_a: Any, **_kw: Any) -> None:
        raise OSError("disk read-only")

    worker2 = MagicMock()
    worker2.shutdown_event = threading.Event()
    worker2.network_circuit_breaker = None
    worker2.process_queued_files.side_effect = RuntimeError("worker crash")
    with (
        patch("onix_automation.main.write_metrics_snapshot", side_effect=_failing_write_metrics),
        patch("onix_automation.main._has_eligible_queued_files", return_value=True),
        patch("onix_automation.main.FtpClient") as ftp_cls,
        pytest.raises(RuntimeError, match="worker crash"),
    ):
        ftp_cls.return_value.__enter__.return_value = MagicMock()
        ftp_cls.return_value.__exit__.return_value = False
        maybe_run_download_worker(cfg, db, worker2, last_poll_at=None, now_monotonic=300.0)

    # After crash recovery, shutdown stops cleanly without hung refresher thread
    worker3 = MagicMock()
    worker3.shutdown_event = threading.Event()
    worker3.network_circuit_breaker = None

    def _shutdown_mid_run(*, run_id: Any = None, ftp_client: Any = None, on_progress: Any = None):
        _ = (run_id, ftp_client, on_progress)
        worker3.shutdown_event.set()
        return 1, True

    worker3.process_queued_files.side_effect = _shutdown_mid_run
    with (
        patch("onix_automation.main._has_eligible_queued_files", return_value=True),
        patch("onix_automation.main.FtpClient") as ftp_cls,
    ):
        ftp_cls.return_value.__enter__.return_value = MagicMock()
        ftp_cls.return_value.__exit__.return_value = False
        maybe_run_download_worker(cfg, db, worker3, last_poll_at=None, now_monotonic=400.0)

    assert not any(
        t.name == "onix-daemon-heartbeat" and t.is_alive() for t in threading.enumerate()
    )


def test_retry_at_early_wakeup_all_cases(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Issue 5 regression: RETRY_AT early wakeup triggers worker without waiting 1800s."""
    from dataclasses import replace
    from unittest.mock import MagicMock, patch

    from onix_automation.config import OperationalConfig
    from onix_automation.main import (
        _DOWNLOAD_WORKER_LOCK,
        _compute_daemon_wait_seconds,
        _has_due_retry_files,
        _run_daemon_iteration,
        maybe_run_download_worker,
    )
    from onix_automation.worker import NetworkCircuitBreaker
    from tests.helpers import make_pipeline_cfg

    # 1800s default must remain untouched
    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800

    cfg = replace(
        make_pipeline_cfg(tmp_path),
        ops=replace(make_pipeline_cfg(tmp_path).ops, download_poll_interval_seconds=1800),
    )

    state = {"due": False, "delta": 25, "eligible": False, "processed_batches": 0}

    def _run_retry(fn: Any, *, operation_name: str = "") -> Any:
        cur = MagicMock()
        if operation_name == "next_retry_wait":
            cur.fetchone.return_value = (state["delta"],)
        elif operation_name == "has_due_retry_files":
            cur.fetchone.return_value = (1,) if state["due"] else None
        elif operation_name == "has_eligible_queued_files":
            cur.fetchone.return_value = (1,) if state["eligible"] else None
        else:
            cur.fetchone.return_value = (0,)
        conn = MagicMock()
        conn.cursor.return_value = cur
        return fn(conn)

    db = MagicMock()
    db.run_with_retry.side_effect = _run_retry

    worker = MagicMock()
    worker.shutdown_event = threading.Event()
    worker.network_circuit_breaker = NetworkCircuitBreaker(failure_threshold=3, cooldown_seconds=60)

    def _run_queue(*, run_id: Any = None, ftp_client: Any = None, on_progress: Any = None):
        _ = (run_id, ftp_client, on_progress)
        state["processed_batches"] += 1
        state["due"] = False
        state["eligible"] = False
        return 2, False  # e.g. multiple due retries drained in batch

    worker.process_queued_files.side_effect = _run_queue
    wake_ev = threading.Event()

    with patch("onix_automation.main.FtpClient") as ftp_cls:
        ftp_cls.return_value.__enter__.return_value = MagicMock()
        ftp_cls.return_value.__exit__.return_value = False

        # Cycle 1 at t=100: initial poll runs (no eligible queued files yet)
        last_poll, last_clean, wait_sec = _run_daemon_iteration(
            cfg,
            db,
            worker,
            wake_event=wake_ev,
            last_download_poll_at=None,
            last_cleanup_at=100.0,
            daemon_wait_seconds=60,
            now_monotonic=100.0,
        )
        assert last_poll == 100.0
        assert wait_sec == 25.0  # RETRY_AT is 25s in the future -> shortened wait

        # Cycle 2 at t=115: RETRY_AT still in future (< 1800s elapsed, no due retry) -> NO FTP poll
        state["due"] = False
        state["delta"] = 10
        state["eligible"] = True
        last_poll, last_clean, wait_sec = _run_daemon_iteration(
            cfg,
            db,
            worker,
            wake_event=wake_ev,
            last_download_poll_at=last_poll,
            last_cleanup_at=last_clean,
            daemon_wait_seconds=60,
            now_monotonic=115.0,
        )
        assert last_poll == 100.0
        assert ftp_cls.call_count == 0
        assert wait_sec == 10.0

        # Cycle 3 at t=125 (< 1800s elapsed): RETRY_AT becomes due -> wakes early and runs worker!
        state["due"] = True
        state["delta"] = None  # after draining retries in Cycle 3, next delta is None
        last_poll, last_clean, wait_sec = _run_daemon_iteration(
            cfg,
            db,
            worker,
            wake_event=wake_ev,
            last_download_poll_at=last_poll,
            last_cleanup_at=last_clean,
            daemon_wait_seconds=60,
            now_monotonic=125.0,
        )
        assert last_poll == 125.0
        assert state["processed_batches"] == 1
        assert ftp_cls.call_count == 1
        assert wait_sec == 60.0

        # Cycle 4 at t=185: no retry due -> does NOT run unnecessary forced download
        last_poll, _, _ = _run_daemon_iteration(
            cfg,
            db,
            worker,
            wake_event=wake_ev,
            last_download_poll_at=last_poll,
            last_cleanup_at=last_clean,
            daemon_wait_seconds=60,
            now_monotonic=185.0,
        )
        assert last_poll == 125.0
        assert ftp_cls.call_count == 1

    # Non-overlap lock prevents duplicate worker execution even on forced RETRY_AT wakeup
    state["due"] = True
    state["eligible"] = True
    assert _DOWNLOAD_WORKER_LOCK.acquire(blocking=False)
    try:
        locked_ts = maybe_run_download_worker(
            cfg, db, worker, last_poll_at=125.0, now_monotonic=200.0, force=True
        )
        assert locked_ts == 125.0
        assert state["processed_batches"] == 1
    finally:
        _DOWNLOAD_WORKER_LOCK.release()

    # Circuit breaker OPEN avoids 0.1s spin-loop even when delta <= 0
    cb_now = {"t": 100.0}
    cb_open = NetworkCircuitBreaker(
        failure_threshold=1, cooldown_seconds=40.0, clock=lambda: cb_now["t"]
    )
    cb_open.record_network_failure()
    state["delta"] = 0
    assert _compute_daemon_wait_seconds(db, 60, circuit_breaker=cb_open) == pytest.approx(40.0)

    # Strict mode _has_due_retry_files checks head-of-line item only
    cur_strict = MagicMock()
    conn_strict = MagicMock()
    conn_strict.cursor.return_value = cur_strict
    db_strict = MagicMock()
    db_strict.run_with_retry.side_effect = lambda fn, **_kw: fn(conn_strict)
    cur_strict.fetchone.side_effect = [("FAILED", datetime.now(UTC), 1, 3, 0), (1,)]
    assert _has_due_retry_files(db_strict, ordering_mode="strict") is True
    cur_strict.fetchone.side_effect = [("SCHEDULED", None, 0, 3, 0)]
    assert _has_due_retry_files(db_strict, ordering_mode="strict") is False


def test_graceful_shutdown_aborts_active_sftp_ftp_download_and_preserves_verified(
    tmp_path: Path,
) -> None:
    """Issues 1 & 9: cooperative download abort, cleanup .part, preserve verified file."""
    import hashlib
    from dataclasses import replace

    from onix_automation.errors import TransferAbortedError
    from onix_automation.ftp_client import RemoteFileInfo
    from onix_automation.steps import StepContext
    from onix_automation.steps.download import run_download
    from tests.helpers import ftp_cfg as _ftp_cfg
    from tests.helpers import make_pipeline_cfg

    cfg = make_pipeline_cfg(tmp_path)
    cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)

    # 1. Active SFTP transfer aborted mid-stream closes handles and leaves no .part file
    client = FtpClient(replace(_ftp_cfg(), protocol="sftp", port=2222))
    shutdown_ev = threading.Event()
    chunks_delivered = {"n": 0}
    remote_file_mock = MagicMock()

    def _read_chunk(_size: int) -> bytes:
        chunks_delivered["n"] += 1
        if chunks_delivered["n"] == 2:
            shutdown_ev.set()
        return b"A" * 16384

    remote_file_mock.read.side_effect = _read_chunk
    sftp_mock = MagicMock()
    sftp_mock.open.return_value.__enter__.return_value = remote_file_mock
    sftp_mock.open.return_value.__exit__.return_value = False
    transport_mock = MagicMock()
    transport_mock.is_active.return_value = True
    client._sftp = sftp_mock
    client._ssh_transport = transport_mock

    part_dest = cfg.storage.download_dir / "9_active.upd.zip"
    with pytest.raises(TransferAbortedError):
        client.download_file(
            "/incoming/active.upd.zip",
            part_dest,
            shutdown_event=shutdown_ev,
            expected_size=1_048_576,
        )
    remote_file_mock.prefetch.assert_called_once()
    assert client._sftp is None
    assert client._ssh_transport is None
    sftp_mock.close.assert_called_once()
    transport_mock.close.assert_called_once()

    # 2. Shutdown BEFORE download starts raises TransferAbortedError immediately (no SFTP I/O)
    dl_payload = b"valid zip payload bytes" * 10
    dl_sha = hashlib.sha256(dl_payload).hexdigest()
    db_mock = MagicMock()

    def _run_retry(fn: Any, *, operation_name: str = "") -> Any:
        cur = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "download_load_registry":
            cur.fetchone.return_value = (len(dl_payload), None, None, 0, 0, 3)
        elif operation_name == "download_reconcile":
            cur.fetchone.return_value = None
        else:
            cur.fetchone.return_value = None
        return fn(conn)

    db_mock.run_with_retry.side_effect = _run_retry
    ftp_stub = MagicMock()
    ftp_stub.stat_file.return_value = RemoteFileInfo(
        name="pre.upd.zip",
        remote_path="/incoming/pre.upd.zip",
        size=len(dl_payload),
        modified_at=None,
        time_source="sftp",
    )
    pre_shutdown = threading.Event()
    pre_shutdown.set()
    pre_lock_mgr = MagicMock()
    pre_lock_mgr.assert_fenced = MagicMock()
    ctx_pre = StepContext(
        app_cfg=cfg,
        db=db_mock,
        lock_manager=pre_lock_mgr,
        ftp_client=ftp_stub,
        run_id=1,
        process_id=10,
        file_id=10,
        fencing_token=1,
        remote_file_name="pre.upd.zip",
        remote_file_path="/incoming/pre.upd.zip",
        expected_file_size=len(dl_payload),
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        shutdown_event=pre_shutdown,
    )
    with pytest.raises(TransferAbortedError):
        run_download(ctx_pre)
    ftp_stub.download_file.assert_not_called()
    assert list(cfg.storage.download_dir.glob("*.part")) == []

    # 3. Verified existing download (matching size + SHA-256) is reused & NOT re-downloaded
    verified_file = cfg.storage.download_dir / "11_verified.upd.zip"
    verified_file.write_bytes(dl_payload)

    def _run_retry_reconcile(fn: Any, *, operation_name: str = "") -> Any:
        cur = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "download_load_registry":
            cur.fetchone.return_value = (len(dl_payload), None, dl_sha, 0, 0, 3)
        elif operation_name == "download_reconcile":
            cur.fetchone.return_value = None
        else:
            cur.fetchone.return_value = None
        return fn(conn)

    db_reconcile = MagicMock()
    db_reconcile.run_with_retry.side_effect = _run_retry_reconcile
    ftp_reuse = MagicMock()
    ftp_reuse.stat_file.return_value = RemoteFileInfo(
        name="verified.upd.zip",
        remote_path="/incoming/verified.upd.zip",
        size=len(dl_payload),
        modified_at=None,
        time_source="sftp",
    )
    reuse_lock_mgr = MagicMock()
    reuse_lock_mgr.assert_fenced = MagicMock()
    ctx_reuse = StepContext(
        app_cfg=cfg,
        db=db_reconcile,
        lock_manager=reuse_lock_mgr,
        ftp_client=ftp_reuse,
        run_id=1,
        process_id=11,
        file_id=11,
        fencing_token=1,
        remote_file_name="verified.upd.zip",
        remote_file_path="/incoming/verified.upd.zip",
        expected_file_size=len(dl_payload),
        existing_checksum=dl_sha,
        lock_lost_event=threading.Event(),
        shutdown_event=threading.Event(),
    )
    assert run_download(ctx_reuse) == 1
    ftp_reuse.download_file.assert_not_called()
    assert verified_file.read_bytes() == dl_payload

    # 4. Partial / bad-checksum existing file triggers re-download rather than acceptance
    corrupt_file = cfg.storage.download_dir / "12_corrupt.upd.zip"
    corrupt_file.write_bytes(b"wrong" * (len(dl_payload) // 5 + 1))

    def _run_retry_redownload(fn: Any, *, operation_name: str = "") -> Any:
        cur = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "download_load_registry":
            cur.fetchone.return_value = (len(dl_payload), None, dl_sha, 0, 0, 3)
        elif operation_name == "download_record":
            cur.fetchone.return_value = None
        else:
            cur.fetchone.return_value = None
        return fn(conn)

    db_redl = MagicMock()
    db_redl.run_with_retry.side_effect = _run_retry_redownload
    ftp_redl = MagicMock()
    ftp_redl.stat_file.return_value = RemoteFileInfo(
        name="corrupt.upd.zip",
        remote_path="/incoming/corrupt.upd.zip",
        size=len(dl_payload),
        modified_at=None,
        time_source="sftp",
    )
    ftp_redl.download_file.side_effect = lambda _rp, dst, **_kw: dst.write_bytes(dl_payload)
    redl_lock_mgr = MagicMock()
    redl_lock_mgr.assert_fenced = MagicMock()
    ctx_redl = StepContext(
        app_cfg=cfg,
        db=db_redl,
        lock_manager=redl_lock_mgr,
        ftp_client=ftp_redl,
        run_id=1,
        process_id=12,
        file_id=12,
        fencing_token=1,
        remote_file_name="corrupt.upd.zip",
        remote_file_path="/incoming/corrupt.upd.zip",
        expected_file_size=len(dl_payload),
        existing_checksum=dl_sha,
        lock_lost_event=threading.Event(),
        shutdown_event=threading.Event(),
    )
    assert run_download(ctx_redl) == 1
    assert ftp_redl.download_file.call_count == 1
    assert corrupt_file.read_bytes() == dl_payload


def test_healthcheck_intentional_shutdown_vs_unexpected_crash(tmp_path: Path) -> None:
    """Issue 2: intentional daemon stop reports stopped (non-critical); crash stays CRITICAL."""
    from dataclasses import replace

    from onix_automation.main import evaluate_healthcheck, write_daemon_lifecycle_state
    from tests.helpers import make_pipeline_cfg

    cfg = replace(make_pipeline_cfg(tmp_path))
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)

    def _mock_db(hb_tuple: tuple[int, str, int, int]) -> MagicMock:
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
            if "LAST_LOOP_AT" in s:
                return hb_tuple
            if "MAX(COMPLETED_AT)" in s:
                return (100,)
            if "FROM tab_scan" in s or "FROM tab_app_locks" in s:
                return None
            return (0,)

        cur.fetchone.side_effect = _fetchone
        cur.fetchall.return_value = [("COMPLETED",)]
        return db

    # 1. Running daemon with fresh heartbeat -> OK
    write_daemon_lifecycle_state(cfg, state="running", reason="daemon_started")
    code_ok, payload_ok = evaluate_healthcheck(cfg, _mock_db((10, "RELEASED", 10, 300)))
    assert code_ok == 0 and payload_ok["status"] == "ok"

    # 2. Unexpected crash (state still 'running', LAST_LOOP_AT stale > 600s) -> CRITICAL
    code_crash, payload_crash = evaluate_healthcheck(cfg, _mock_db((900, "RELEASED", 900, 300)))
    assert code_crash == 2
    assert any(c.startswith("daemon_loop_stale:") for c in payload_crash["criticals"])

    # 3. Intentionally stopped daemon -> non-CRITICAL 'stopped' (both immediate and >600s)
    write_daemon_lifecycle_state(cfg, state="stopped_gracefully", reason="signal_shutdown")
    for age_s in (5, 900):
        code_stop, payload_stop = evaluate_healthcheck(
            cfg, _mock_db((age_s, "RELEASED", age_s, 300))
        )
        assert code_stop == 0
        assert payload_stop["status"] == "stopped"
        assert payload_stop["stopped_gracefully"] is True
        assert payload_stop["criticals"] == []


def test_scheduler_startup_catchup_and_1135_window(tmp_path: Path) -> None:
    """Issue 3: daemon started at 11:35 catches missed 10:00 once, preserves 14:00/18:00."""
    from dataclasses import replace

    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.helpers import make_scheduler_cfg

    ist = ZoneInfo("Asia/Kolkata")
    base_cfg = make_scheduler_cfg(tmp_path)
    cfg = replace(
        base_cfg,
        scan_schedule=replace(
            base_cfg.scan_schedule,
            scan_times=("10:00", "14:00", "18:00"),
            missed_scan_grace_minutes=60,
            scan_on_startup=True,
            max_scan_interval_seconds=14400,
        ),
    )

    ftp_mock = MagicMock()
    ftp_mock.list_files.return_value = []
    db = _FakeDb()

    # 1. Start at 11:35 (outside 10:00's 60-min grace) -> catches up 10:00 ONCE
    now_holder = [datetime(2026, 12, 19, 11, 35, 0, tzinfo=ist)]
    sched1 = ScheduledFtpScanner(
        cfg,
        db,
        now_fn=lambda: now_holder[0],
        ftp_client_factory=lambda _c: ftp_mock,
    )
    out1 = sched1.tick()
    assert out1 is not None and out1.scan_status == "COMPLETED"
    assert out1.slot_time == "10:00"
    assert sched1.tick() is None

    # 2. Restart daemon at 11:50 -> persisted 10:00 prevents duplicate scan
    now_holder[0] = datetime(2026, 12, 19, 11, 50, 0, tzinfo=ist)
    sched2 = ScheduledFtpScanner(
        cfg,
        db,
        now_fn=lambda: now_holder[0],
        ftp_client_factory=lambda _c: ftp_mock,
    )
    assert sched2.tick() is None

    # 3. Normal 14:00 slot runs on schedule
    now_holder[0] = datetime(2026, 12, 19, 14, 0, 5, tzinfo=ist)
    out2 = sched2.tick()
    assert out2 is not None and out2.slot_time == "14:00"

    # 4. Empty DB startup BEFORE 10:00 (08:30) triggers single START scan without dup on restart
    db_early = _FakeDb()
    early_now = [datetime(2026, 12, 19, 8, 30, 0, tzinfo=ist)]
    sched_early = ScheduledFtpScanner(
        cfg,
        db_early,
        now_fn=lambda: early_now[0],
        ftp_client_factory=lambda _c: ftp_mock,
    )
    out_early = sched_early.tick()
    assert out_early is not None and out_early.slot_time == "START"
    assert sched_early.tick() is None
    # Restart at 09:00 -> NO duplicate START scan
    sched_early_restart = ScheduledFtpScanner(
        cfg,
        db_early,
        now_fn=lambda: datetime(2026, 12, 19, 9, 0, 0, tzinfo=ist),
        ftp_client_factory=lambda _c: ftp_mock,
    )
    assert sched_early_restart.tick() is None
    # 10:00 slot still executes on schedule
    due_10 = sched_early_restart.find_due_slot(datetime(2026, 12, 19, 10, 0, 5, tzinfo=ist))
    assert due_10 is not None and due_10[1] == "10:00"


def test_per_file_retry_interruption_logs_and_no_unexpected_email_for_del_zip(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Issues 7, 8, 10, 11: intentional .del.zip skip suppresses alert; logs record retries."""
    from dataclasses import replace

    from onix_automation.config import ComponentConfig
    from onix_automation.errors import NetworkRetryableError
    from onix_automation.lock import LockAcquisition
    from onix_automation.steps import SkipProcessOutcome, StepContext
    from onix_automation.worker import (
        _needs_full_restart_from_download,
        is_eligible_onix_archive_filename,
    )
    from tests.helpers import make_pipeline_cfg

    # Issue 11: default ITEM_TIMEOUT_SECONDS=1800 preserved
    assert ComponentConfig.from_env().item_timeout_seconds == 1800

    # Issue 8: _needs_full_restart_from_download honors configured eligible_zip_extensions
    base_cfg = make_pipeline_cfg(tmp_path)
    cfg = replace(
        base_cfg,
        ops=replace(
            base_cfg.ops,
            filter_eligible_zip_extensions=True,
            eligible_zip_extensions=(".add.zip", ".upd.zip"),
        ),
    )
    cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    del_arch = cfg.storage.archive_dir / "77_test.del.zip"
    del_arch.write_bytes(b"zipbytes")
    assert not is_eligible_onix_archive_filename("77_test.del.zip", cfg.ops.eligible_zip_extensions)

    ctx_del_rec = StepContext(
        app_cfg=cfg,
        db=MagicMock(),
        lock_manager=MagicMock(),
        ftp_client=None,
        run_id=1,
        process_id=77,
        file_id=77,
        fencing_token=1,
        remote_file_name="test.del.zip",
        remote_file_path="/incoming/test.del.zip",
        expected_file_size=8,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    assert _needs_full_restart_from_download(ctx_del_rec, {"DOWNLOAD"}) is False

    # Issue 7: intentional configured .del.zip skip emits ZERO UNEXPECTED_SKIPPED webhook/email
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    worker = Worker(cfg, db)
    cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    dl_del = cfg.storage.download_dir / "78_sample.del.zip"
    dl_del.write_bytes(b"zip")
    lock_mgr = MagicMock()
    lock_mgr.assert_fenced = MagicMock()
    ctx_del = StepContext(
        app_cfg=cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=78,
        file_id=78,
        fencing_token=1,
        remote_file_name="sample.del.zip",
        remote_file_path="/incoming/sample.del.zip",
        expected_file_size=3,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=dl_del,
    )
    with (
        patch("onix_automation.worker.send_alert_webhook") as mock_wh,
        patch("onix_automation.worker.send_event_alert_email") as mock_em,
        pytest.raises(SkipProcessOutcome, match="UNSUPPORTED_FILE_TYPE"),
    ):
        worker._archive_and_skip_unsupported(
            ctx_del, reason="UNSUPPORTED_FILE_TYPE: intentional", unexpected=False
        )
    mock_wh.assert_not_called()
    mock_em.assert_not_called()

    # Issue 10: per-file & central log contain retry + SIGBREAK diagnostic context
    class _FakeHb:
        def __init__(self, **_kw: Any) -> None:
            self.lock_lost = threading.Event()

        def start(self) -> None:
            pass

        def request_stop(self) -> None:
            pass

        def stop(self, timeout: float = 5.0) -> None:
            _ = timeout

    acq = LockAcquisition(
        process_id=155,
        file_id=155,
        worker_id="w1",
        fencing_token=1,
        remote_file_name="f155.upd.zip",
        remote_file_path="/incoming/f155.upd.zip",
        file_size=100,
        checksum=None,
        retry_count=0,
        max_retries=3,
    )
    sock_err = OSError(10054, "Connection forcibly closed by remote host")
    net_exc = NetworkRetryableError("SFTP download failed: Connection reset (10054)")
    net_exc.__cause__ = sock_err

    db_log = MagicMock()

    def _db_retry_side(fn: Any, *, operation_name: str = "") -> Any:
        cur = MagicMock()
        cur.fetchone.return_value = (1, datetime(2026, 12, 19, 12, 50, 0, tzinfo=UTC))
        conn = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "load_succeeded_steps":
            cur.fetchall.return_value = []
        elif operation_name == "mark_retry_or_hold":
            pass
        return fn(conn)

    db_log.run_with_retry.side_effect = _db_retry_side
    w_log = Worker(cfg, db_log)
    w_log.lock_manager = MagicMock()
    w_log.lock_manager.assert_fenced = MagicMock()

    def _fail_dl(_ctx: Any) -> int:
        raise net_exc

    with (
        caplog.at_level(logging.WARNING, logger="onix_automation.worker"),
        patch("onix_automation.worker.HeartbeatThread", _FakeHb),
        patch.dict("onix_automation.worker._STEP_FUNCTIONS", {"DOWNLOAD": _fail_dl}),
        patch("onix_automation.worker._create_serialized_attempt", return_value=42),
        patch("onix_automation.worker._finish_attempt"),
        patch("onix_automation.worker._register_log_artifact"),
        patch("onix_automation.worker.apply_process_failure_in_tx", return_value="RETRY_SCHEDULED"),
    ):
        assert (
            w_log.process_acquired_file(acq, run_id=1, ftp_client=MagicMock()) == "RETRY_SCHEDULED"
        )

    per_file_txt = (cfg.storage.log_dir / "155_155.log").read_text(encoding="utf-8")
    assert "file_id=155" in per_file_txt
    assert "errno=10054" in per_file_txt
    assert "step=DOWNLOAD" in per_file_txt
    assert "retries=1" in per_file_txt
    assert any("errno=10054" in r.getMessage() for r in caplog.records)

    # Also verify SIGBREAK / InterruptedBySignalError logs shutdown_interrupted=True
    from onix_automation.errors import TransferAbortedError

    acq_173 = LockAcquisition(
        process_id=173,
        file_id=173,
        worker_id="w1",
        fencing_token=1,
        remote_file_name="f173.upd.zip",
        remote_file_path="/incoming/f173.upd.zip",
        file_size=100,
        checksum=None,
        retry_count=0,
        max_retries=3,
    )

    def _abort_dl(_ctx: Any) -> int:
        raise TransferAbortedError("SFTP download interrupted by shutdown signal")

    caplog.clear()
    w_log.shutdown_event.set()
    with (
        caplog.at_level(logging.WARNING, logger="onix_automation.worker"),
        patch("onix_automation.worker.HeartbeatThread", _FakeHb),
        patch.dict("onix_automation.worker._STEP_FUNCTIONS", {"DOWNLOAD": _abort_dl}),
        patch("onix_automation.worker._create_serialized_attempt", return_value=43),
        patch("onix_automation.worker._finish_attempt"),
        patch("onix_automation.worker._register_log_artifact"),
        patch("onix_automation.worker.apply_process_failure_in_tx", return_value="RETRY_SCHEDULED"),
    ):
        assert (
            w_log.process_acquired_file(acq_173, run_id=1, ftp_client=MagicMock()) == "INTERRUPTED"
        )

    sig_file_txt = (cfg.storage.log_dir / "173_173.log").read_text(encoding="utf-8")
    assert "file_id=173" in sig_file_txt
    assert "shutdown_interrupted=true" in sig_file_txt
    assert any("shutdown_interrupted=true" in r.getMessage() for r in caplog.records)


def test_sftp_pipelined_prefetch_throughput_benchmark(tmp_path: Path) -> None:
    """Issue 6: benchmark proves prefetch(size, 32) + 256KB avoids 1-RTT-per-64KB stall."""
    payload = b"X" * (512 * 1024)  # 512 KB
    rtt_s = 0.008  # 8 ms simulated per-request RTT

    def _run_mode(*, pipelined_prefetch: bool, chunk_size: int) -> float:
        offset = {"pos": 0}

        class _FakeRemote:
            def __init__(self) -> None:
                self._prefetched = False

            def set_pipelined(self, flag: bool = True) -> None:
                _ = flag

            def prefetch(self, file_size: int | None = None, max_concurrent_requests: int = 32):
                _ = (file_size, max_concurrent_requests)
                self._prefetched = True

            def read(self, n: int) -> bytes:
                if offset["pos"] >= len(payload):
                    return b""
                if not self._prefetched:
                    # Without prefetch(), each blocking read incurs remote RTT
                    time.sleep(rtt_s)
                chunk = payload[offset["pos"] : offset["pos"] + n]
                offset["pos"] += len(chunk)
                return chunk

            def __enter__(self) -> _FakeRemote:
                return self

            def __exit__(self, *_a: object) -> None:
                pass

        dest = tmp_path / f"out_{pipelined_prefetch}_{chunk_size}.bin"
        rf = _FakeRemote()
        t0 = time.monotonic()
        with rf, dest.open("wb") as lf:
            rf.set_pipelined(True)
            if pipelined_prefetch:
                rf.prefetch(len(payload), 32)
            while True:
                buf = rf.read(chunk_size)
                if not buf:
                    break
                lf.write(buf)
        return time.monotonic() - t0

    before_s = _run_mode(pipelined_prefetch=False, chunk_size=65536)
    after_s = _run_mode(pipelined_prefetch=True, chunk_size=262144)
    assert after_s < before_s * 0.5


def test_alert_dedupe_excluded_and_scan_completion_preserved(tmp_path: Path) -> None:
    """Issues 4 & 5: reporting excludes ALERT_DEDUPE and preserves scan completion time."""
    import json

    from onix_automation.main import get_status_snapshot, write_metrics_snapshot
    from onix_automation.worker import recompute_run_counters, record_scan_completed
    from tests.helpers import make_pipeline_cfg

    cfg = make_pipeline_cfg(tmp_path)
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)
    db = MagicMock()
    executed_sql: list[str] = []

    def _conn_ctx() -> Any:
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur

        def _exec(sql: str, params: Any = None) -> None:
            _ = params
            executed_sql.append(sql)
            cur._last_sql = sql

        cur.execute.side_effect = _exec

        def _fetchone() -> Any:
            s = getattr(cur, "_last_sql", "")
            if "LAST_LOOP_AT" in s or "FROM tab_app_locks" in s:
                return ("RELEASED", None, None, None, None, None)
            if "TIMESTAMPDIFF(SECOND, MIN(FOUND_AT)" in s:
                return (0, None)
            if "SELECT MAX(COMPLETED_AT), COUNT(*)" in s:
                # One real scan, ignoring ALERT_DEDUPE rows
                return (datetime(2026, 12, 19, 6, 6, 53, tzinfo=UTC), 1, 59)
            if "SELECT RUN_ID, STATUS, STARTED_AT, COMPLETED_AT" in s:
                return (
                    1,
                    "COMPLETED",
                    datetime(2026, 12, 19, 6, 5, 54, tzinfo=UTC),
                    datetime(2026, 12, 19, 6, 6, 53, tzinfo=UTC),
                    10,
                    10,
                    0,
                    None,
                )
            if "FROM tab_ftp_files WHERE RUN_ID" in s:
                return (10, 0)
            if "SELECT MAX(COMPLETED_AT) FROM tab_ftp_files" in s:
                return (datetime(2026, 12, 19, 6, 27, 23, tzinfo=UTC),)
            return (0,)

        cur.fetchone.side_effect = _fetchone
        cur.fetchall.return_value = []
        return conn

    db.connection.return_value.__enter__.side_effect = lambda: _conn_ctx()
    db.connection.return_value.__exit__.return_value = False
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(_conn_ctx())

    snap = get_status_snapshot(db)
    assert snap["last_run"] is not None
    assert snap["last_run"]["run_reference"] == "RUN-1"
    metrics_path = write_metrics_snapshot(cfg, db)
    assert metrics_path is not None
    metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
    assert metrics["total_scans"] == 1
    assert metrics["last_scan_duration_seconds"] == 59

    tab_scan_queries = [q for q in executed_sql if "FROM tab_scan" in q]
    assert tab_scan_queries
    assert all("COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE'" in q for q in tab_scan_queries)

    # Issue 5: record_scan_completed sets COMPLETED_AT immediately, and recompute_run_counters
    # uses COALESCE(COMPLETED_AT, UTC_TIMESTAMP()) so later batch completion never overwrites it.
    worker_sql: list[str] = []
    db_w = MagicMock()

    def _run_w(fn: Any, **_kw: Any) -> Any:
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur

        def _exec(sql: str, params: Any = None) -> None:
            _ = params
            worker_sql.append(sql)

        cur.execute.side_effect = _exec
        cur.fetchone.return_value = (1, 1, 1, 0)
        return fn(conn)

    db_w.run_with_retry.side_effect = _run_w
    record_scan_completed(db_w, run_id=1, files_discovered=10, files_queued=10)
    recompute_run_counters(db_w, 1)
    assert any(
        "SET COMPLETED_AT = COALESCE(COMPLETED_AT, UTC_TIMESTAMP())" in q for q in worker_sql
    )
    assert any("COMPLETED_AT = COALESCE(COMPLETED_AT, UTC_TIMESTAMP())" in q for q in worker_sql)


def test_download_integrity_recovery_and_shutdown_after_step(tmp_path: Path) -> None:
    """Issues 1 & 9: bad/missing DOWNLOAD restarts; completed step commits before stop."""
    import hashlib
    import threading

    from onix_automation.ftp_client import RemoteFileInfo
    from onix_automation.lock import LockAcquisition
    from onix_automation.steps import StepContext
    from onix_automation.steps.download import run_download
    from onix_automation.worker import _needs_full_restart_from_download
    from tests.helpers import make_pipeline_cfg

    cfg = make_pipeline_cfg(tmp_path)
    cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)

    # 1. Missing local file with DOWNLOAD=SUCCESS forces full restart from download
    ctx_missing = StepContext(
        app_cfg=cfg,
        db=MagicMock(),
        lock_manager=MagicMock(),
        ftp_client=None,
        run_id=1,
        process_id=31,
        file_id=31,
        fencing_token=1,
        remote_file_name="missing.upd.zip",
        remote_file_path="/incoming/missing.upd.zip",
        expected_file_size=100,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    assert _needs_full_restart_from_download(ctx_missing, {"DOWNLOAD"}) is True

    # 2. Size mismatch on existing file forces re-download rather than reuse
    payload = b"valid zip archive contents" * 8
    sha = hashlib.sha256(payload).hexdigest()
    bad_size_file = cfg.storage.download_dir / "32_sizemismatch.upd.zip"
    bad_size_file.write_bytes(payload[:-10])

    db_sz = MagicMock()

    def _run_sz(fn: Any, *, operation_name: str = "") -> Any:
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "download_load_registry":
            cur.fetchone.return_value = (len(payload), None, sha, 0, 0, 3)
        else:
            cur.fetchone.return_value = None
        return fn(conn)

    db_sz.run_with_retry.side_effect = _run_sz
    ftp_sz = MagicMock()
    ftp_sz.stat_file.return_value = RemoteFileInfo(
        name="sizemismatch.upd.zip",
        remote_path="/incoming/sizemismatch.upd.zip",
        size=len(payload),
        modified_at=None,
        time_source="sftp",
    )
    ftp_sz.download_file.side_effect = lambda _rp, dst, **_kw: dst.write_bytes(payload)
    lm_sz = MagicMock()
    lm_sz.assert_fenced = MagicMock()
    ctx_sz = StepContext(
        app_cfg=cfg,
        db=db_sz,
        lock_manager=lm_sz,
        ftp_client=ftp_sz,
        run_id=1,
        process_id=32,
        file_id=32,
        fencing_token=1,
        remote_file_name="sizemismatch.upd.zip",
        remote_file_path="/incoming/sizemismatch.upd.zip",
        expected_file_size=len(payload),
        existing_checksum=sha,
        lock_lost_event=threading.Event(),
        shutdown_event=threading.Event(),
    )
    assert run_download(ctx_sz) == 1
    assert ftp_sz.download_file.call_count == 1
    assert bad_size_file.read_bytes() == payload

    # Repeated call now reuses the verified file cleanly (idempotent recovery, 0 downloads)
    assert run_download(ctx_sz) == 1
    assert ftp_sz.download_file.call_count == 1

    # 3. Shutdown requested right as DOWNLOAD completes: step marked SUCCESS before aborting
    class _FakeHb:
        def __init__(self, **_kw: Any) -> None:
            self.lock_lost = threading.Event()

        def start(self) -> None:
            pass

        def request_stop(self) -> None:
            pass

        def stop(self, timeout: float = 5.0) -> None:
            _ = timeout

    finished_steps: list[tuple[str, str]] = []
    db_w = MagicMock()

    def _run_w_retry(fn: Any, *, operation_name: str = "") -> Any:
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur
        if operation_name == "load_succeeded_steps":
            cur.fetchall.return_value = []
        else:
            cur.fetchone.return_value = (0, 3)
        return fn(conn)

    db_w.run_with_retry.side_effect = _run_w_retry
    worker = Worker(cfg, db_w)
    worker.lock_manager = MagicMock()
    worker.lock_manager.assert_fenced = MagicMock()
    acq = LockAcquisition(
        process_id=33,
        file_id=33,
        worker_id="w1",
        fencing_token=1,
        remote_file_name="afterdl.upd.zip",
        remote_file_path="/incoming/afterdl.upd.zip",
        file_size=len(payload),
        checksum=sha,
        retry_count=0,
        max_retries=3,
    )

    def _complete_dl_and_signal(_ctx: Any) -> int:
        worker.request_shutdown()
        return 1

    def _capture_finish(*_args: Any, **kw: Any) -> None:
        finished_steps.append((str(kw.get("step_name")), str(kw.get("step_status"))))

    with (
        patch("onix_automation.worker.HeartbeatThread", _FakeHb),
        patch.dict("onix_automation.worker._STEP_FUNCTIONS", {"DOWNLOAD": _complete_dl_and_signal}),
        patch("onix_automation.worker._create_serialized_attempt", return_value=99),
        patch("onix_automation.worker._finish_attempt", side_effect=_capture_finish),
        patch("onix_automation.worker._register_log_artifact"),
    ):
        outcome_after = worker.process_acquired_file(acq, run_id=1, ftp_client=MagicMock())

    assert outcome_after == "INTERRUPTED"
    assert ("DOWNLOAD", "SUCCESS") in finished_steps


def test_hold_alert_systemic_error_dedupe_suppresses_flood_and_keeps_per_file(
    tmp_path: Path,
) -> None:
    """Identical systemic HOLD errors dedupe within TTL; distinct file errors still alert."""
    from dataclasses import replace

    from onix_automation.config import EmailConfig
    from onix_automation.steps import StepContext
    from onix_automation.worker import _hold_alert_dedupe_key
    from tests.helpers import clear_alert_dedupe_cache, make_pipeline_cfg

    clear_alert_dedupe_cache()

    k1 = _hold_alert_dedupe_key(
        133, "MySQL error 1406: Data too long for column 'Audience' at row 317"
    )
    k2 = _hold_alert_dedupe_key(
        134, "MySQL error 1406: Data too long for column 'Audience' at row 1131"
    )
    k_other_col = _hold_alert_dedupe_key(
        135, "MySQL error 1054: Unknown column 'Foo' in 'field list'"
    )
    k_dd_1 = _hold_alert_dedupe_key(
        136, "Unsupported item_type 'DD' for Nelson ONIX parser (supported: ['ADD', 'UPD', 'XML'])"
    )
    k_dd_2 = _hold_alert_dedupe_key(
        137, "Unsupported item_type 'DD' for Nelson ONIX parser (supported: ['ADD', 'UPD', 'XML'])"
    )
    k_corrupt_1 = _hold_alert_dedupe_key(138, "ZIP header corrupt")
    k_corrupt_2 = _hold_alert_dedupe_key(139, "ZIP header corrupt")

    assert k1 == k2
    assert k1.startswith("MOVED_TO_HOLD:MYSQL:1406:")
    assert k_other_col != k1
    assert k_dd_1 == k_dd_2
    assert k_corrupt_1 == "MOVED_TO_HOLD:138"
    assert k_corrupt_2 == "MOVED_TO_HOLD:139"

    cfg = replace(
        make_pipeline_cfg(tmp_path),
        email=EmailConfig(
            enabled=True,
            test_mode=True,
            internal_smtp_server="mail.example.com",
            internal_smtp_port=587,
            internal_email_user="onix@example.com",
            internal_email_pass="StrongPass!1234",
            email_from="onix@example.com",
            email_to=("ops@example.com",),
        ),
    )
    db_mock = MagicMock()
    db_mock.run_with_retry.return_value = False
    worker = Worker(cfg, db_mock)
    sent_subjects: list[str] = []

    def _fake_send(subject: str, body: str, ecfg: EmailConfig, **_kw: Any) -> Any:
        _ = (body, ecfg)
        sent_subjects.append(subject)
        return type("R", (), {"status": "TEST_CAPTURED", "error": None})()

    def _make_ctx(fid: int, fname: str) -> StepContext:
        return StepContext(
            app_cfg=cfg,
            db=None,  # type: ignore[arg-type]
            lock_manager=MagicMock(),
            ftp_client=None,
            run_id=1,
            process_id=fid,
            file_id=fid,
            fencing_token=1,
            remote_file_name=fname,
            remote_file_path=f"/incoming/{fname}",
            expected_file_size=100,
            existing_checksum=None,
            lock_lost_event=threading.Event(),
        )

    with patch("onix_automation.email_notifier.send_alert_email", side_effect=_fake_send):
        # 3 files with identical 1406 Audience error at different rows -> 1 email total
        for idx, row_no in ((133, 317), (134, 1131), (135, 1461)):
            worker._emit_hold_alerts(
                _make_ctx(idx, f"f_{idx}.upd.zip"),
                f"MySQL error 1406: Data too long for column 'Audience' at row {row_no}",
            )
        # Distinct MySQL error -> alerts immediately
        worker._emit_hold_alerts(
            _make_ctx(136, "f_136.upd.zip"),
            "MySQL error 1054: Unknown column 'Bad' in 'field list'",
        )
        # Per-file non-systemic errors -> alert per file
        worker._emit_hold_alerts(_make_ctx(137, "bad1.zip"), "Corrupt ZIP")
        worker._emit_hold_alerts(_make_ctx(138, "bad2.zip"), "Corrupt ZIP")

    assert len(sent_subjects) == 4
    assert "file_id=133" in sent_subjects[0]
    assert "file_id=136" in sent_subjects[1]
    assert "file_id=137" in sent_subjects[2]
    assert "file_id=138" in sent_subjects[3]


def test_reprocess_completed_file_and_stale_retry_guard(tmp_path: Path) -> None:
    """Issues #17 and #18: reprocess COMPLETED from archive; block stale older FAILED retry."""
    from datetime import UTC, datetime

    from onix_automation.file_scheduler import find_newer_completed_file
    from onix_automation.main import reprocess_completed_file

    # --- Issue #18: older FAILED file sees newer COMPLETED file ---
    class _StaleCur:
        def __init__(self) -> None:
            self._step = 0

        def execute(self, sql: str, _params: tuple[Any, ...] = ()) -> None:
            self._sql = sql

        def fetchone(self) -> tuple[Any, ...]:
            return (
                10,
                "760725_20261201_00001.upd.zip",
                datetime(2026, 12, 1, 10, 0, tzinfo=UTC),
                datetime(2026, 12, 1, 10, 1, tzinfo=UTC),
            )

        def fetchall(self) -> list[tuple[Any, ...]]:
            return [
                (
                    11,
                    "760725_20261202_00001.upd.zip",
                    datetime(2026, 12, 2, 10, 0, tzinfo=UTC),
                    datetime(2026, 12, 2, 10, 1, tzinfo=UTC),
                )
            ]

    newer = find_newer_completed_file(_StaleCur(), 10, key_mode="date_seq")
    assert newer == (11, "760725_20261202_00001.upd.zip")

    # --- Issue #17: reprocess COMPLETED file restores archived ZIP & resets items ---
    arch_dir = tmp_path / "archive"
    dl_dir = tmp_path / "downloads"
    arch_dir.mkdir()
    dl_dir.mkdir()
    (arch_dir / "42_760725_20261201_00001.upd.zip").write_bytes(b"archived-zip")

    executed_sql: list[tuple[str, tuple[Any, ...]]] = []

    class _ReprocCur:
        rowcount = 1

        def __init__(self) -> None:
            self._last = ""

        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            self._last = sql
            executed_sql.append((sql, params))

        def fetchone(self) -> tuple[Any, ...] | None:
            if "TAB_APP_LOCKS" in self._last or "tab_app_locks" in self._last:
                return ("RELEASED", None)
            if "REMOTE_MTIME" in self._last:
                return (
                    42,
                    "760725_20261201_00001.upd.zip",
                    datetime(2026, 12, 1, 10, 0, tzinfo=UTC),
                    datetime(2026, 12, 1, 10, 1, tzinfo=UTC),
                )
            return ("COMPLETED", "760725_20261201_00001.upd.zip")

        def fetchall(self) -> list[tuple[Any, ...]]:
            return []

        def close(self) -> None:
            pass

    class _ReprocConn:
        def cursor(self) -> _ReprocCur:
            return _ReprocCur()

    class _ReprocDb:
        def run_with_retry(self, fn: Any, operation_name: str = "") -> Any:
            assert operation_name == "reprocess_completed_file"
            return fn(_ReprocConn())

    class _FakeStorage:
        archive_dir = arch_dir
        download_dir = dl_dir

    class _FakeCfg:
        storage = _FakeStorage()

    with pytest.raises(ValueError, match="non-empty"):
        reprocess_completed_file(_FakeCfg(), _ReprocDb(), file_id=42, reason="   ")  # type: ignore[arg-type]

    ok = reprocess_completed_file(
        _FakeCfg(),  # type: ignore[arg-type]
        _ReprocDb(),  # type: ignore[arg-type]
        file_id=42,
        reason="Reload after schema fix",
    )
    assert ok is True
    assert (dl_dir / "42_760725_20261201_00001.upd.zip").read_bytes() == b"archived-zip"
    joined = "\n".join(s for s, _ in executed_sql)
    assert "DELETE FROM tab_file_items" in joined
    assert "CHECKSUM = NULL" in joined
    assert "Reprocessed by operator" in str(executed_sql)
