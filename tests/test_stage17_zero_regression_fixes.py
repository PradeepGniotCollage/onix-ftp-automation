"""Stage 17 regression tests for the 12 targeted bug fixes (excluding Issue #2)."""

from __future__ import annotations

import os
import socket
import threading
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

from onix_automation.alerts import send_alert_webhook
from onix_automation.config import AppConfig, OperationalConfig
from onix_automation.db import DatabaseManager
from onix_automation.email_notifier import (
    build_connection_failure_notification,
    build_critical_error_notification,
    build_scanner_condition_failure_notification,
)
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient
from onix_automation.main import (
    _has_eligible_queued_files,
    evaluate_healthcheck,
    main,
    maybe_run_download_worker,
)
from onix_automation.ordering import extract_filename_sequence, file_ordering_key
from onix_automation.scanner import create_automation_run
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.steps.onix_validate import (
    identify_and_validate_onix_zip,
)
from onix_automation.worker import Worker
from tests.helpers import clear_alert_dedupe_cache, validate_onix_xml_bytes


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _cleanup_db(db: DatabaseManager) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute("DELETE FROM tab_update_logs")
            cur.execute("DELETE FROM tab_file_items")
            cur.execute("DELETE FROM tab_file_history")
            cur.execute("DELETE FROM tab_ftp_files")
            cur.execute("DELETE FROM tab_scan")
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, "
                "WORKER_ID = NULL, LAST_LOOP_AT = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
        finally:
            cur.close()


def _make_cfg(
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


# ---------------------------------------------------------------------------
# Issue 3: Duplicate Failure Emails (Timestamp-free Fingerprints)
# ---------------------------------------------------------------------------


def test_issue3_failure_fingerprints_ignore_timestamps_but_distinguish_errors() -> None:
    p1 = build_connection_failure_notification(
        scan_time_str="2026-12-10 10:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="CONNECT",
        error_details="timed out",
    )
    p2 = build_connection_failure_notification(
        scan_time_str="2026-12-10 14:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="CONNECT",
        error_details="timed out",
    )
    p3 = build_connection_failure_notification(
        scan_time_str="2026-12-10 14:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="LOGIN",
        error_details="530 auth failed",
    )
    assert p1.fingerprint == p2.fingerprint
    assert p1.fingerprint != p3.fingerprint

    s1 = build_scanner_condition_failure_notification(
        scan_time_str="2026-12-10 10:00:00",
        failed_condition="LIST",
        affected_target="/incoming",
        error_details="reset",
        continued=False,
        recovery_status="retry",
    )
    s2 = build_scanner_condition_failure_notification(
        scan_time_str="2026-12-10 18:00:00",
        failed_condition="LIST",
        affected_target="/incoming",
        error_details="reset",
        continued=False,
        recovery_status="retry",
    )
    assert s1.fingerprint == s2.fingerprint

    c1 = build_critical_error_notification(
        scan_time_str="2026-12-10 10:00:00",
        failed_component="scheduler",
        error_description="boom",
    )
    c2 = build_critical_error_notification(
        scan_time_str="2026-12-10 18:00:00",
        failed_component="scheduler",
        error_description="boom",
    )
    assert c1.fingerprint == c2.fingerprint


# ---------------------------------------------------------------------------
# Issue 5: Filename Sequence Extraction (.add, .upd, .del, copy suffix)
# ---------------------------------------------------------------------------


def test_issue5_sequence_extraction_add_upd_del_and_fallback() -> None:
    assert extract_filename_sequence("760725_14192_20260513_00097.upd.zip") == 97
    assert extract_filename_sequence("760725_14204_20260514_00000.add.zip") == 0
    assert extract_filename_sequence("760725_14204_20260514_00000.del.zip") == 0
    assert extract_filename_sequence("760725_15689_20261120_00005.add (1).zip") == 5
    assert extract_filename_sequence("corrupt_bad.zip") is None

    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 10, 10, 5, tzinfo=UTC)
    ordered = sorted(
        [
            ("no_seq.upd.zip", t0, 1),
            ("feed_20260513_00097.upd.zip", t1, 2),
            ("feed_20260513_00084.upd.zip", t1, 3),
        ],
        key=lambda x: file_ordering_key(x[0], x[1], file_id=x[2]),
    )
    assert [x[0] for x in ordered] == [
        "feed_20260513_00084.upd.zip",
        "feed_20260513_00097.upd.zip",
        "no_seq.upd.zip",
    ]


# ---------------------------------------------------------------------------
# Issue 7 & 9: Safe DOCTYPE Compatibility & Streaming Large XML Validation
# ---------------------------------------------------------------------------


def test_issue7_and_9_doctype_streaming_and_xxe_protection(tmp_path: Path) -> None:
    doctype_xml = (
        b'<?xml version="1.0" encoding="UTF-8"?>\n'
        b"<!DOCTYPE ONIXMessage SYSTEM "
        b'"http://www.editeur.org/onix/2.1/reference/onix-international.dtd">\n'
        b'<ONIXMessage release="2.1"><Header/>'
        b"<Product><RecordReference>1</RecordReference></Product></ONIXMessage>"
    )
    info = validate_onix_xml_bytes(doctype_xml, entry_name="legacy.add")
    assert info.onix_version == "2.1"
    assert info.product_count == 1

    xxe_xml = (
        b'<?xml version="1.0"?>'
        b'<!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
        b"<ONIXMessage><Header/><Product/></ONIXMessage>"
    )
    with pytest.raises(Exception, match="DOCTYPE/ENTITY"):
        validate_onix_xml_bytes(xxe_xml, entry_name="xxe.add")

    # Large ZIP entry (~10 MB) validated via streaming iterparse without zf.read()
    zip_path = tmp_path / "large_onix.upd.zip"
    product = b"<Product><RecordReference>R1</RecordReference></Product>\n"
    with (
        zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf,
        zf.open("large.upd", "w") as member,
    ):
        member.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
        for _ in range(180_000):
            member.write(product)
        member.write(b"</ONIXMessage>\n")
    rep = identify_and_validate_onix_zip(zip_path, max_uncompressed_bytes=50_000_000)
    assert rep.files[0].product_count == 180_000


# ---------------------------------------------------------------------------
# Issue 8: Webhook Alerts (WORKER_LOST, FTP_CLOCK_SKEW, Dedupe, Failure Safe)
# ---------------------------------------------------------------------------


def test_issue8_webhook_dedupe_and_failure_safety() -> None:
    clear_alert_dedupe_cache()
    calls: list[str] = []

    class _Resp:
        status = 200

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *args: object) -> None:
            pass

    def _ok_urlopen(_req: object, timeout: float = 3.0) -> _Resp:
        calls.append(str(timeout))
        return _Resp()

    with patch("urllib.request.urlopen", side_effect=_ok_urlopen):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="WORKER_LOST",
                file_id=42,
                file_name="a.upd.zip",
                error_summary="lost",
                dedupe_key="WORKER_LOST:42:1",
                allow_private=True,
            )
            is True
        )
        # Duplicate suppressed
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="WORKER_LOST",
                file_id=42,
                file_name="a.upd.zip",
                error_summary="lost",
                dedupe_key="WORKER_LOST:42:1",
                allow_private=True,
            )
            is False
        )
    assert len(calls) == 1

    # Failure returns False and never raises
    with patch("urllib.request.urlopen", side_effect=OSError("down")):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9999/hook",
                event_type="FTP_CLOCK_SKEW",
                file_id=0,
                file_name="/incoming",
                error_summary="skew",
                dedupe_key="FTP_CLOCK_SKEW:99",
                allow_private=True,
            )
            is False
        )


# ---------------------------------------------------------------------------
# Issue 10: Daemon --interval Respected
# ---------------------------------------------------------------------------


def test_issue10_daemon_interval_argument_respected(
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


# ---------------------------------------------------------------------------
# MySQL Integration Tests: Issues 1, 4, 6, 8, 11, 12, 13
# ---------------------------------------------------------------------------


@pytest.mark.mysql_integration
def test_mysql_issue1_stale_running_and_lock_recovery_without_queued_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True)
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
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, DEDUPE_KEY, FILE_STATUS, STATUS, "
                "started_at, heartbeat_at) "
                "VALUES (%s, '/incoming/crashed.upd.zip', 100, %s, "
                "'SCHEDULED', 'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND))",
                (run_id, "k" * 64),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = 'dead-w', "
                "fence_token = fence_token + 1, "
                "locked_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND), "
                "heartbeat_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 600 SECOND) "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                (fid,),
            )
            conn.commit()
            cur.close()

        # No QUEUED files exist, yet _has_eligible_queued_files must detect stale lock/RUNNING
        assert _has_eligible_queued_files(db, "skip_blocked", lease_timeout_seconds=5) is True

        clear_alert_dedupe_cache()
        webhooks: list[str] = []

        class _Ok:
            status = 200

            def __enter__(self) -> _Ok:
                return self

            def __exit__(self, *a: object) -> None:
                pass

        def _cap_hook(req: object, timeout: float = 3.0) -> _Ok:
            _ = timeout
            webhooks.append(req.data.decode("utf-8"))  # type: ignore[attr-defined]
            return _Ok()

        cfg_hook = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
        monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://127.0.0.1:9999/hook")
        monkeypatch.setenv("ALERT_WEBHOOK_ALLOW_PRIVATE", "true")
        cfg_hook = AppConfig.from_env()
        worker = Worker(cfg_hook, db)

        with patch("urllib.request.urlopen", side_effect=_cap_hook):
            maybe_run_download_worker(cfg_hook, db, worker, last_poll_at=None)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files WHERE FILE_ID = %s", (fid,))
            assert cur.fetchone() == ("FAILED",)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()

        assert any("WORKER_LOST" in w for w in webhooks)
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_issue4_sigterm_does_not_increment_retry_count(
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

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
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
def test_mysql_issue6_and_13_remote_action_skipped_safe_default_and_auto_skip_event(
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
        zf.writestr("tsv_keep.add", "ORGID\tORGN\n1\tBW\n")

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
    cfg = _make_cfg(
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
def test_mysql_issue11_and_12_notif_retry_persistence_and_healthcheck_scan_filter(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    cfg = _make_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Insert 1 healthy scheduled scan run -> healthcheck must NOT report
        # consecutive_failed_scans, and worker poll creates zero extra tab_scan rows.
        from onix_automation.main import maybe_run_download_worker
        from onix_automation.worker import Worker

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan "
                "(STATUS, STARTED_AT, COMPLETED_AT, DISCOVERED, "
                "SLOT_DATE, SLOT_TIME, NOTIF_STATUS, NOTIF_TYPE, NOTIF_HASH) "
                "VALUES ('COMPLETED', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 0, "
                "UTC_DATE(), '10:00', 'FAILED', 'NO_NEW_FILES', 'abc')"
            )
            scan_run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        maybe_run_download_worker(cfg, db, Worker(cfg, db), last_poll_at=None)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM tab_scan")
            assert int(cur.fetchone()[0]) == 1
            cur.close()

        rc, report = evaluate_healthcheck(cfg, db)
        assert "consecutive_failed_scans" not in report["criticals"]
        assert rc in (0, 1)

        # Issue 11: retry_pending_notifications persists retry count across restarts
        sched1 = ScheduledFtpScanner(cfg, db)
        with patch(
            "onix_automation.scheduler.send_alert_email",
            return_value=MagicMock(status="FAILED"),
        ):
            assert sched1.retry_pending_notifications(max_retries=2) == 1

        # Simulate restart with a brand new ScheduledFtpScanner instance
        sched2 = ScheduledFtpScanner(cfg, db)
        with patch(
            "onix_automation.scheduler.send_alert_email",
            return_value=MagicMock(status="FAILED"),
        ):
            assert sched2.retry_pending_notifications(max_retries=2) == 1

        # Third instance: max_retries=2 already exhausted across restarts -> 0 retries!
        sched3 = ScheduledFtpScanner(cfg, db)
        with patch(
            "onix_automation.scheduler.send_alert_email",
            return_value=MagicMock(status="SENT"),
        ) as mail_mock:
            assert sched3.retry_pending_notifications(max_retries=2) == 0
            mail_mock.assert_not_called()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT ERROR_MSG FROM tab_scan WHERE RUN_ID = %s", (scan_run_id,))
            assert cur.fetchone() == ("notif_retries=2",)
            cur.close()
    finally:
        _cleanup_db(db)
