"""Stage 12 tests: 3x daily scheduler, sequence ordering, email notifications, and safety."""

from __future__ import annotations

import logging
import smtplib
import ssl
from datetime import UTC, date, datetime, timedelta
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
from onix_automation.email_notifier import (
    build_critical_error_notification,
    classify_scan_notification,
    is_internal_smtp_configured,
    send_alert_email,
    send_email_via_smtp,
)
from onix_automation.errors import ConfigError
from onix_automation.ftp_client import RemoteFileInfo
from onix_automation.ordering import extract_filename_sequence, file_ordering_key
from onix_automation.queue import build_pick_query
from onix_automation.scanner import ScanResult, scan_and_register
from onix_automation.scheduler import ScheduledFtpScanner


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

        if norm.startswith("SELECT dedupe_key FROM ftp_files WHERE dedupe_key IN"):
            self._rows = [(k,) for k in params if k in self._state.dedupe_keys]
            return

        if norm.startswith("INSERT IGNORE INTO ftp_files"):
            run_id, fname, fpath, fsize, seq, fmtime, max_retries, dedupe_key = params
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
                    "dedupe_key": dedupe_key,
                    "filename_sequence": seq,
                }
            )
            self._state.process_manager.append(
                {
                    "process_id": fid,
                    "file_id": fid,
                    "process_status": "QUEUED",
                    "retry_count": 0,
                    "max_retries": max_retries,
                }
            )
            self.lastrowid = fid
            self.rowcount = 1
            return

        if norm.startswith("INSERT INTO file_history"):
            self._state.events.append({"sql": norm, "params": params})
            self.rowcount = 1
            return

        if norm.startswith("UPDATE scan_runs SET ftp_entries"):
            entries_seen, skew_cnt, run_id = params
            if run_id in self._state.runs:
                self._state.runs[run_id]["ftp_entries_seen"] = entries_seen
                self._state.runs[run_id]["clock_skew_count"] = skew_cnt
            self.rowcount = 1
            return

        if norm.startswith("INSERT INTO scan_runs (run_ref, status, started_at, slot_date"):
            run_ref, slot_date, slot_time, tz_name = params
            rid = self._state.next_run_id
            self._state.next_run_id += 1
            self._state.runs[rid] = {
                "run_id": rid,
                "run_reference": run_ref,
                "run_status": "RUNNING",
                "scan_slot_date": slot_date,
                "scan_slot_time": slot_time,
                "scan_timezone": tz_name,
                "notification_status": None,
                "notification_type": None,
                "notification_fingerprint": None,
            }
            self.lastrowid = rid
            self.rowcount = 1
            return

        if norm.startswith("SELECT status, started_at FROM scan_runs WHERE slot_date"):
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
            "SELECT COUNT(*) FROM scan_runs "
            "WHERE slot_date = %s AND slot_time = %s AND status = 'RUNNING'"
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

        if norm.startswith("SELECT run_id, slot_date, slot_time, notif_type"):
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

        if norm.startswith("UPDATE scan_runs SET notif_status = %s"):
            notif_status, notif_type, _cmp, notif_fp, run_id = params
            r = self._state.runs[run_id]
            r["notification_status"] = notif_status
            r["notification_type"] = notif_type
            r["notification_fingerprint"] = notif_fp
            self.rowcount = 1
            return

        if norm.startswith("SELECT file_name, file_path, file_size"):
            run_id = params[0]
            self._rows = [
                (
                    f["remote_file_name"],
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
            "SELECT COUNT(*) FROM scan_runs WHERE slot_date = %s AND slot_time = %s AND notif_hash"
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

        if norm.startswith("UPDATE scan_runs SET status = %s, completed_at = UTC_TIMESTAMP()"):
            (
                run_status,
                files_discovered,
                files_queued,
                err_msg,
                notif_status,
                notif_type,
                _notif_status_cmp,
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


class _FakeConn:
    def __init__(self, state: _InMemoryState) -> None:
        self._state = state

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._state)


class _FakeDb:
    def __init__(self) -> None:
        self.state = _InMemoryState()

    def run_with_retry(self, fn: Any, operation_name: str = "") -> Any:
        return fn(_FakeConn(self.state))


def _make_app_cfg(
    tmp_path: Any,
    *,
    scan_times: tuple[str, ...] = ("10:00", "14:00", "18:00"),
    timezone_name: str = "Asia/Kolkata",
    missed_grace: int = 60,
    email_enabled: bool = True,
    email_test_mode: bool = True,
) -> AppConfig:
    return AppConfig(
        db=DbConfig(
            "127.0.0.1", 3306, "onix_tracking", "onix_app", "secret123456", 2, 5, 3, 0.01, 5
        ),
        ftp=FtpConfig(
            "ftp.test",
            21,
            "user",
            "pass123456",
            "/incoming",
            True,
            False,
            True,
            None,
            10,
            "auto",
            "UTC",
        ),
        orch=OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 10, "skip_blocked"),
        storage=StorageConfig(
            tmp_path / "dl", tmp_path / "ext", tmp_path / "arch", tmp_path / "logs", 0
        ),
        zip_val=ZipValidationConfig(1000000, 512, 255, 100, 1000000, 100.0, 1024),
        components=ComponentConfig(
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
        ),
        ops=OperationalConfig(
            "none", "/archive", 100, 30, 0, 86400, True, 24, 5, None, "INFO", "text"
        ),
        business_db=None,
        scan_schedule=ScanScheduleConfig(scan_times, timezone_name, 10, missed_grace),
        email=EmailConfig(
            enabled=email_enabled,
            test_mode=email_test_mode,
            gmail_smtp_server="smtp.gmail.com",
            gmail_smtp_port=587,
            gmail_email_user="sender@example.com",
            gmail_email_pass="app-pass",
            internal_smtp_server="mail.bookswagon.in",
            internal_smtp_port=587,
            internal_email_user="pradeep.jaiswal@bookswagon.in",
            internal_email_pass="internal-pass",
            email_from="pradeep.jaiswal@bookswagon.in",
            email_to=("to1@example.com",),
            email_cc=("cc1@example.com",),
            email_bcc=("bcc1@example.com",),
            smtp_timeout=15,
            smtp_use_tls=True,
        ),
    )


# ---------------------------------------------------------------------------
# 1. Filename Sequence Extraction & Ordering Tests
# ---------------------------------------------------------------------------


def test_extract_filename_sequence_valid_and_invalid(caplog: pytest.LogCaptureFixture) -> None:
    assert extract_filename_sequence("ONIX_Daily_001.zip") == 1
    assert extract_filename_sequence("ONIX_Daily_002.zip") == 2
    assert extract_filename_sequence("ONIX_Daily_010.zip") == 10
    assert extract_filename_sequence("BOOK_001.zip") == 1
    assert extract_filename_sequence("ONIX_20261208_003.zip") == 3
    assert extract_filename_sequence("/incoming/sub/ONIX_042.zip") == 42

    with caplog.at_level(logging.WARNING):
        assert extract_filename_sequence("ONIX_20261208.zip") is None
        assert extract_filename_sequence("ONIX_2026-12-08.zip") is None
        assert extract_filename_sequence("BOOK_9780123456789.zip") is None
        assert extract_filename_sequence("BOOK_0123456789.zip") is None
        assert extract_filename_sequence("corrupt_bad.zip") is None
    assert "not a sequence" in caplog.text or "No numeric sequence" in caplog.text


def test_ordering_priority_sequence_then_mtime_then_missing() -> None:
    def t(hh: int) -> datetime:
        return datetime(2026, 12, 8, hh, 0, tzinfo=UTC)

    items = [
        ("ONIX_003.zip", t(9), 1),
        ("ONIX_001.zip", t(11), 2),
        ("corrupt_bad.zip", t(7), 3),
        ("BOOK_001.zip", t(10), 4),
        ("ONIX_002.zip", t(12), 5),
        ("ONIX_010.zip", t(8), 6),
    ]
    ordered = sorted(items, key=lambda x: file_ordering_key(x[0], x[1], file_id=x[2]))
    assert [x[0] for x in ordered] == [
        "BOOK_001.zip",
        "ONIX_001.zip",
        "ONIX_002.zip",
        "ONIX_003.zip",
        "ONIX_010.zip",
        "corrupt_bad.zip",
    ]


def test_build_pick_query_includes_sequence_and_preserves_modes() -> None:
    for mode in ("skip_blocked", "strict"):
        q = build_pick_query(mode)
        assert "(ff.file_seq IS NULL) ASC, ff.file_seq ASC" in q
        assert "COALESCE(ff.remote_mtime, ff.found_at) ASC, ff.file_id ASC" in q
    assert "FOR UPDATE SKIP LOCKED" in build_pick_query("skip_blocked")
    assert "FOR UPDATE SKIP LOCKED" not in build_pick_query("strict")


def test_scan_and_register_orders_by_sequence_and_preserves_filename(tmp_path: Any) -> None:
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


# ---------------------------------------------------------------------------
# 2. Scheduler & Configuration Tests
# ---------------------------------------------------------------------------


def test_schedule_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FTP_SCAN_TIMES", "10:00,14:00,18:00")
    monkeypatch.setenv("FTP_SCAN_TIMEZONE", "Asia/Kolkata")
    cfg = ScanScheduleConfig.from_env()
    assert cfg.scan_times == ("10:00", "14:00", "18:00")

    for bad_times in (
        "10:00,14:00",
        "10:00,14:00,18:00,20:00",
        "10:00,10:00,18:00",
        "25:00,14:00,18:00",
    ):
        monkeypatch.setenv("FTP_SCAN_TIMES", bad_times)
        with pytest.raises(ConfigError):
            ScanScheduleConfig.from_env()

    monkeypatch.setenv("FTP_SCAN_TIMES", "10:00,14:00,18:00")
    monkeypatch.setenv("FTP_SCAN_TIMEZONE", "Invalid/Zone")
    with pytest.raises(ConfigError):
        ScanScheduleConfig.from_env()


def test_scheduler_executes_once_per_slot_and_recovers_missed_and_restart(tmp_path: Any) -> None:
    ist = ZoneInfo("Asia/Kolkata")
    current_now = [datetime(2026, 12, 8, 10, 0, 5, tzinfo=ist)]
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    app_cfg = _make_app_cfg(tmp_path)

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


# ---------------------------------------------------------------------------
# 3. Email Safety, SMTP Fallback, Recipients & Critical Duplicate Scenario
# ---------------------------------------------------------------------------


def test_email_safety_defaults_and_pytest_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    monkeypatch.delenv("EMAIL_ENABLED", raising=False)
    monkeypatch.delenv("EMAIL_TEST_MODE", raising=False)
    default_cfg = EmailConfig.from_env()
    assert default_cfg.enabled is False
    assert default_cfg.test_mode is True

    # Disabled email sends nothing
    res_disabled = send_alert_email("Subj", "Body", default_cfg)
    assert res_disabled.status == "SKIPPED"
    assert res_disabled.sent is False

    # Test mode captures without calling smtplib.SMTP
    captured: list[dict[str, Any]] = []
    app_cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
        res_test = send_alert_email("Subj", "Body", app_cfg.email, captured_sink=captured)
        mock_smtp.assert_not_called()
    assert res_test.status == "TEST_CAPTURED"
    assert len(captured) == 1

    # Even if test_mode=False in pytest, unmocked real SMTP is blocked
    unsafe_cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=False).email
    res_blocked = send_alert_email("Subj", "Body", unsafe_cfg)
    assert res_blocked.sent is False
    assert res_blocked.status == "FAILED"
    assert "Blocked real SMTP" in (res_blocked.error or "")


def test_smtp_internal_only_success_failure_and_recipients(tmp_path: Any) -> None:
    cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=False).email

    # 1. Internal SMTP succeeds exclusively (never connects to smtp.gmail.com) + TO/CC/BCC check
    smtp_inst = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_inst
    with patch("onix_automation.email_notifier.smtplib.SMTP", return_value=smtp_cm) as smtp_cls:
        res = send_alert_email("Test Subject", "Test Body", cfg)
    assert res.sent is True and res.provider == "internal"
    smtp_cls.assert_called_once_with("mail.bookswagon.in", 587, timeout=15)
    smtp_inst.starttls.assert_called_once()
    smtp_inst.login.assert_called_once_with("pradeep.jaiswal@bookswagon.in", "internal-pass")
    _, recipients, raw_msg = smtp_inst.sendmail.call_args[0]
    assert set(recipients) == {"to1@example.com", "cc1@example.com", "bcc1@example.com"}
    assert "Bcc:" not in raw_msg

    # 2. Internal SMTP fails -> returns FAILED with no fallback to Gmail or any other provider
    with patch(
        "onix_automation.email_notifier.smtplib.SMTP",
        side_effect=OSError("Internal down"),
    ) as smtp_cls2:
        res2 = send_alert_email("Fail Subject", "Fail Body", cfg)
    assert res2.sent is False and res2.status == "FAILED"
    smtp_cls2.assert_called_once_with("mail.bookswagon.in", 587, timeout=15)


def test_critical_duplicate_scenario_and_notification_suppression(tmp_path: Any) -> None:
    ist = ZoneInfo("Asia/Kolkata")
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    app_cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=True)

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
    app_cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=True)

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


# ---------------------------------------------------------------------------
# 4. Real MySQL 8 + Real Test FTP Server Integration Tests
# ---------------------------------------------------------------------------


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
        migration_lock_timeout=5,
    )
    return DatabaseManager(cfg)


def _cleanup_mysql_tables(db: Any) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE app_locks "
                "SET status = 'RELEASED', file_id = NULL, worker_id = NULL, "
                "locked_at = NULL, heartbeat_at = NULL, released_at = UTC_TIMESTAMP() "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute("DELETE FROM update_logs")
            cur.execute("DELETE FROM file_items")
            cur.execute("DELETE FROM file_history")
            cur.execute("DELETE FROM ftp_files")
            cur.execute("DELETE FROM scan_runs")
            conn.commit()
        finally:
            cur.close()


@pytest.mark.mysql_integration
def test_mysql_v008_schema_backfill_and_sequence_ordering(tmp_path: Any) -> None:
    """Verify V008 columns/indexes/constraints, backfill, and real MySQL queue ordering."""
    import os

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.lock import LockManager
    from onix_automation.queue import pick_next_candidate

    db = _mysql_test_db()
    _cleanup_mysql_tables(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'ftp_files' "
                    "AND COLUMN_NAME = 'file_seq'"
                )
                assert cur.fetchone() is not None

                cur.execute(
                    "SELECT COLUMN_NAME FROM information_schema.COLUMNS "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'scan_runs' "
                    "AND COLUMN_NAME IN ('slot_date', 'slot_time', 'timezone', "
                    "'notif_status', 'notif_type', 'notif_at', "
                    "'notif_hash')"
                )
                assert len(cur.fetchall()) == 7

                # Insert rows simulating queue ordering + tie-breaker records
                cur.execute(
                    "INSERT INTO scan_runs (run_ref, status, started_at) "
                    "VALUES ('RUN-ORD-1', 'RUNNING', UTC_TIMESTAMP())"
                )
                run_id = int(cur.lastrowid)

                rows = [
                    # (name, mtime, seq)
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
                        "INSERT INTO ftp_files "
                        "(run_id, file_name, file_path, file_size, "
                        "remote_mtime, found_at, file_status, status, retries, max_retries, "
                        "dedupe_key, file_seq) "
                        "VALUES (%s, %s, %s, 100, %s, UTC_TIMESTAMP(), 'QUEUED', 'QUEUED', "
                        "0, 3, %s, %s)",
                        (run_id, fname, f"/incoming/{fname}", mtime, f"{idx:064d}", seq),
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
                    "UPDATE ftp_files SET status = 'RUNNING' WHERE file_id = %s",
                    (file_ids["BOOK_001.zip"],),
                )
                cur.execute(
                    "UPDATE app_locks SET status = 'LOCKED', "
                    "worker_id = 'w1', heartbeat_at = UTC_TIMESTAMP(), locked_at = UTC_TIMESTAMP() "
                    "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
                )
                # Later scan discovers ONIX_003.zip (seq=3) and ONIX_000.zip (seq=0)
                cur.execute(
                    "INSERT INTO ftp_files "
                    "(run_id, file_name, file_path, file_size, "
                    "remote_mtime, found_at, file_status, status, retries, max_retries, "
                    "dedupe_key, file_seq) "
                    "VALUES (%s, 'ONIX_003.zip', '/incoming/ONIX_003.zip', 100, "
                    "'2026-12-08 15:00:00', UTC_TIMESTAMP(), 'QUEUED', 'QUEUED', 0, 3, %s, 3)",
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
                    "UPDATE app_locks SET status = 'RELEASED', worker_id = NULL "
                    "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
                )
                cur.execute(
                    "UPDATE ftp_files SET status = 'COMPLETED' WHERE file_id IN (%s, %s)",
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
def test_mysql_scheduler_with_real_ftp_concurrency_and_restart(tmp_path: Any) -> None:
    """Verify ScheduledFtpScanner against real MySQL 8 + real pyftpdlib server."""
    import os
    import socket
    import threading
    import time
    import zipfile

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.dummy_ftp_server import build_ftp_server

    from onix_automation.config import DummyFtpConfig

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        ftp_port = int(s.getsockname()[1])

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    for name in ("ONIX_Daily_010.zip", "ONIX_Daily_002.zip", "ONIX_Daily_001.zip"):
        p = incoming / name
        with zipfile.ZipFile(p, "w") as zf:
            zf.writestr("book.xml", "<ONIXMessage/>")
        old_ts = time.time() - 120
        os.utime(p, (old_ts, old_ts))

    dummy_cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=ftp_port,
        user="onix",
        password="onix_secret_test",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(30100, 30110),
        use_ftps=False,
        cert_file=tmp_path / "c.pem",
        key_file=tmp_path / "k.pem",
    )

    db = _mysql_test_db()
    _cleanup_mysql_tables(db)
    app_cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    app_cfg = AppConfig(
        db=db.cfg,
        ftp=FtpConfig(
            "127.0.0.1",
            ftp_port,
            "onix",
            "onix_secret_test",
            "/incoming",
            True,
            False,
            True,
            None,
            10,
            "auto",
            "UTC",
        ),
        orch=app_cfg.orch,
        storage=app_cfg.storage,
        zip_val=app_cfg.zip_val,
        components=app_cfg.components,
        ops=app_cfg.ops,
        business_db=None,
        scan_schedule=app_cfg.scan_schedule,
        email=app_cfg.email,
    )

    ist = ZoneInfo("Asia/Kolkata")
    captured: list[dict[str, Any]] = []
    server = build_ftp_server(dummy_cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)
    try:
        # Concurrent scheduler instances racing on the same 10:00 slot
        sched_a = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        sched_b = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        outcomes: list[str] = []

        def _run_a() -> None:
            o = sched_a.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
            outcomes.append(o.scan_status)

        def _run_b() -> None:
            o = sched_b.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
            outcomes.append(o.scan_status)

        t1 = threading.Thread(target=_run_a)
        t2 = threading.Thread(target=_run_b)
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)

        assert "COMPLETED" in outcomes
        assert any(s in {"SKIPPED_OVERLAP", "SKIPPED_ALREADY_DONE"} for s in outcomes)
        assert len(captured) == 1
        assert captured[0]["subject"] == "ONIX FTP Scan \u2013 New Files Found"

        # Verify DB registered files in sequence order 1, 2, 10
        with db.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute("SELECT file_name, file_seq " "FROM ftp_files ORDER BY file_id ASC")
                assert cur.fetchall() == [
                    ("ONIX_Daily_001.zip", 1),
                    ("ONIX_Daily_002.zip", 2),
                    ("ONIX_Daily_010.zip", 10),
                ]
            finally:
                cur.close()

        # Second scan (14:00) sees same 3 files -> Case B No New Files Found
        sched_14 = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 14, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        out_14 = sched_14.tick()
        assert out_14 is not None and out_14.scan_status == "COMPLETED"
        assert len(captured) == 2
        assert captured[1]["subject"] == "ONIX FTP Scan \u2013 No New Files Found"
        assert captured[1]["body"] == "No new eligible files found during this scheduled FTP scan."
    finally:
        server.close_all()
        _cleanup_mysql_tables(db)


@pytest.mark.parametrize(
    ("fail_at", "exc_factory", "expected_stage"),
    [
        ("connect", lambda: OSError("TCP refused"), "TCP_CONNECT"),
        (
            "ehlo_before",
            lambda: smtplib.SMTPResponseException(421, "Service not available"),
            "EHLO_BEFORE_TLS",
        ),
        (
            "starttls_cmd",
            lambda: smtplib.SMTPResponseException(454, "TLS not available"),
            "TLS_HANDSHAKE",
        ),
        (
            "tls_disconnect",
            lambda: smtplib.SMTPServerDisconnected("Connection unexpectedly closed"),
            "TLS_HANDSHAKE",
        ),
        (
            "tls_cert",
            lambda: ssl.SSLCertVerificationError("certificate verify failed"),
            "TLS_HANDSHAKE",
        ),
        (
            "ehlo_after",
            lambda: smtplib.SMTPServerDisconnected("Closed after TLS"),
            "EHLO_AFTER_TLS",
        ),
        (
            "auth",
            lambda: smtplib.SMTPAuthenticationError(535, b"Username and Password not accepted"),
            "SMTP_AUTH",
        ),
        (
            "sendmail",
            lambda: smtplib.SMTPRecipientsRefused({"to1@example.com": (550, b"User unknown")}),
            "SENDMAIL",
        ),
    ],
)
def test_smtp_stage_diagnostics_and_failures(
    tmp_path: Any,
    fail_at: str,
    exc_factory: Any,
    expected_stage: str,
) -> None:
    """Verify exact stage attribution for every SMTP/TLS/Auth/Sendmail failure."""
    import ssl as _ssl  # noqa: F401

    cfg = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=False).email

    if fail_at == "connect":
        with patch("onix_automation.email_notifier.smtplib.SMTP", side_effect=exc_factory()):
            res = send_email_via_smtp(
                cfg.gmail_smtp_server,
                cfg.gmail_smtp_port,
                cfg.gmail_email_user,
                cfg.gmail_email_pass,
                cfg.email_to,
                cfg.email_cc,
                MagicMock(),
                from_email=cfg.email_from,
            )
        assert res[0] is False
        assert f"[{expected_stage}]" in res[1]
        return

    smtp_inst = MagicMock()
    smtp_cm = MagicMock()
    smtp_cm.__enter__.return_value = smtp_inst

    ehlo_calls = {"count": 0}

    def _ehlo() -> tuple[int, bytes]:
        ehlo_calls["count"] += 1
        if fail_at == "ehlo_before" and ehlo_calls["count"] == 1:
            raise exc_factory()
        if fail_at == "ehlo_after" and ehlo_calls["count"] == 2:
            raise exc_factory()
        return (250, b"OK")

    smtp_inst.ehlo.side_effect = _ehlo
    if fail_at in {"starttls_cmd", "tls_disconnect", "tls_cert"}:
        smtp_inst.starttls.side_effect = exc_factory()
    if fail_at == "auth":
        smtp_inst.login.side_effect = exc_factory()
    if fail_at == "sendmail":
        smtp_inst.sendmail.side_effect = exc_factory()

    with patch("onix_automation.email_notifier.smtplib.SMTP", return_value=smtp_cm):
        ok, detail = send_email_via_smtp(
            cfg.gmail_smtp_server,
            cfg.gmail_smtp_port,
            cfg.gmail_email_user,
            cfg.gmail_email_pass,
            cfg.email_to,
            cfg.email_cc,
            MagicMock(),
            from_email=cfg.email_from,
        )
    assert ok is False
    assert f"[{expected_stage}]" in detail


def test_smtp_no_internal_configured_blocks_gmail_and_fails(
    tmp_path: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When INTERNAL_SMTP_SERVER is empty, never attempt Gmail; fail with NOT_CONFIGURED."""
    base = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=False).email
    cfg = EmailConfig(
        enabled=base.enabled,
        test_mode=base.test_mode,
        gmail_smtp_server=base.gmail_smtp_server,
        gmail_smtp_port=base.gmail_smtp_port,
        gmail_email_user=base.gmail_email_user,
        gmail_email_pass=base.gmail_email_pass,
        internal_smtp_server="",
        internal_smtp_port=587,
        internal_email_user="",
        internal_email_pass="",
        email_from=base.email_from,
        email_to=base.email_to,
        email_cc=base.email_cc,
        email_bcc=base.email_bcc,
        smtp_timeout=base.smtp_timeout,
        smtp_use_tls=True,
    )
    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP") as smtp_cls,
    ):
        res = send_alert_email("Test", "Body", cfg)

    assert res.sent is False
    assert res.status == "FAILED"
    assert res.error == "INTERNAL_SMTP_NOT_CONFIGURED"
    assert "INTERNAL_SMTP_NOT_CONFIGURED" in caplog.text
    smtp_cls.assert_not_called()


def test_internal_smtp_config_loading_and_partial_config_guard(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify Internal SMTP env loading and that partial config does not connect to any SMTP."""
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "")

    cfg_partial = EmailConfig.from_env()
    assert cfg_partial.internal_smtp_server == "mail.bookswagon.in"
    assert cfg_partial.internal_smtp_port == 587
    assert cfg_partial.internal_email_user == "pradeep.jaiswal@bookswagon.in"
    assert is_internal_smtp_configured(cfg_partial) is False

    full_partial = EmailConfig(
        enabled=True,
        test_mode=False,
        gmail_smtp_server="smtp.gmail.com",
        gmail_smtp_port=587,
        gmail_email_user="g@example.com",
        gmail_email_pass="gpass",
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )
    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP") as smtp_cls,
    ):
        res = send_alert_email("Subj", "Body", full_partial)
    assert res.sent is False
    assert res.status == "FAILED"
    assert res.error == "Missing INTERNAL_EMAIL_PASS"
    smtp_cls.assert_not_called()
    assert "Missing INTERNAL_EMAIL_PASS" in caplog.text


def test_internal_smtp_only_auth_failure_and_no_gmail_connection(
    tmp_path: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify only mail.bookswagon.in is selected, no Gmail is attempted, and no real send."""
    cfg = EmailConfig(
        enabled=True,
        test_mode=False,
        gmail_smtp_server="smtp.gmail.com",
        gmail_smtp_port=587,
        gmail_email_user="other@gmail.com",
        gmail_email_pass="gpass",
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )

    internal_inst = MagicMock()
    internal_inst.login.side_effect = smtplib.SMTPAuthenticationError(535, b"Auth failed")
    internal_cm = MagicMock()
    internal_cm.__enter__.return_value = internal_inst

    with (
        caplog.at_level(logging.ERROR),
        patch("onix_automation.email_notifier.smtplib.SMTP", return_value=internal_cm) as smtp_cls,
    ):
        res = send_alert_email("Subj", "Body", cfg)

    assert res.sent is False
    assert res.status == "FAILED"
    assert "[SMTP_AUTH]" in (res.error or "")
    smtp_cls.assert_called_once_with("mail.bookswagon.in", 587, timeout=30)
    internal_inst.starttls.assert_called_once()
    internal_inst.login.assert_called_once_with("pradeep.jaiswal@bookswagon.in", "ipass")
    internal_inst.sendmail.assert_not_called()
    internal_inst.send_message.assert_not_called()

    # Verify test_mode=True never calls sendmail or send_message
    test_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        gmail_smtp_server="smtp.gmail.com",
        internal_smtp_server="mail.bookswagon.in",
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("sanjeev.jha@bookswagon.in",),
    )
    with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
        res_test = send_alert_email("Subj", "Body", test_cfg)
        mock_smtp.assert_not_called()
        mock_smtp.return_value.__enter__.return_value.sendmail.assert_not_called()
        mock_smtp.return_value.__enter__.return_value.send_message.assert_not_called()
    assert res_test.status == "TEST_CAPTURED"


def test_scheduler_fail_closed_on_db_lock_error_and_disconnect(tmp_path: Any) -> None:
    """Scheduler must fail closed if DB advisory lock raises or disconnects."""
    import contextlib

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = _make_app_cfg(tmp_path)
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


def test_strict_sender_identity_rejects_mismatches() -> None:
    """Reject any non-authorized sender, server, port, or disabled TLS without calling SMTP."""
    base_kw: dict[str, Any] = {
        "enabled": True,
        "test_mode": False,
        "internal_smtp_server": "mail.bookswagon.in",
        "internal_smtp_port": 587,
        "internal_email_user": "pradeep.jaiswal@bookswagon.in",
        "internal_email_pass": "secret-pass",
        "email_from": "pradeep.jaiswal@bookswagon.in",
        "email_to": ("sanjeev.jha@bookswagon.in",),
        "smtp_use_tls": True,
    }
    bad_cases = [
        {"internal_email_user": "other@bookswagon.in"},
        {"email_from": "other@bookswagon.in"},
        {"email_from": ""},
        {"internal_email_pass": ""},
        {"internal_smtp_server": "smtp.gmail.com"},
        {"internal_smtp_port": 25},
        {"smtp_use_tls": False},
    ]
    for override in bad_cases:
        kw = {**base_kw, **override}
        cfg = EmailConfig(**kw)
        with patch("onix_automation.email_notifier.smtplib.SMTP") as mock_smtp:
            res = send_alert_email("Subj", "Body", cfg)
            mock_smtp.assert_not_called()
        assert res.sent is False
        assert res.status == "FAILED"


def test_notification_retry_and_restart_recovery_without_duplicate(tmp_path: Any) -> None:
    """Failed notification does not fail scan, retries boundedly, and recovers across restart."""
    ist = ZoneInfo("Asia/Kolkata")
    db = _FakeDb()
    captured: list[dict[str, Any]] = []
    # Start with email_enabled=True, test_mode=False and SMTP failing -> notification FAILED
    app_cfg_fail = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=False)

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
    app_cfg_ok = _make_app_cfg(tmp_path, email_enabled=True, email_test_mode=True)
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


def test_production_config_validation_email_and_remote_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """APP_ENV=production enforces internal SMTP, TLS, test_mode=false, and REMOTE_ACTION."""
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "db.internal")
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
    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("SMTP_USE_TLS", "true")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "StrongSmtpPass#2026")
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_TO", "sanjeev.jha@bookswagon.in")
    monkeypatch.setenv("REMOTE_ACTION", "move")
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", "/archive")

    cfg = AppConfig.from_env()
    assert cfg.email.enabled is True
    assert cfg.email.test_mode is False

    # Reject EMAIL_TEST_MODE=true when EMAIL_ENABLED=true in production
    monkeypatch.setenv("EMAIL_TEST_MODE", "true")
    with pytest.raises(ConfigError, match="EMAIL_TEST_MODE"):
        AppConfig.from_env()
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")

    # Reject SMTP_USE_TLS=false
    monkeypatch.setenv("SMTP_USE_TLS", "false")
    with pytest.raises(ConfigError, match="SMTP_USE_TLS"):
        AppConfig.from_env()
    monkeypatch.setenv("SMTP_USE_TLS", "true")

    # Reject non-approved sender
    monkeypatch.setenv("EMAIL_FROM", "other@bookswagon.in")
    with pytest.raises(ConfigError, match="EMAIL_FROM"):
        AppConfig.from_env()
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")

    # Reject invalid REMOTE_ACTION
    monkeypatch.setenv("REMOTE_ACTION", "purge")
    with pytest.raises(ConfigError, match="REMOTE_ACTION"):
        AppConfig.from_env()
