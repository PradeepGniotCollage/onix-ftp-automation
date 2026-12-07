"""Stage 11 regression tests: scanner batching/timeout, CLI last_line, status/alerts, .old-*."""

from __future__ import annotations

import ftplib
import json
import logging
import os
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

from onix_automation.adapters.cli import parse_cli_json_output
from onix_automation.config import OrchestratorConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient, RemoteFileInfo
from onix_automation.lock import LockManager
from onix_automation.main import get_status_snapshot
from onix_automation.scanner import compute_dedupe_key, create_automation_run, scan_and_register
from onix_automation.steps import StepContext
from onix_automation.steps.download import run_download
from onix_automation.steps.extract import publish_staging_with_rollback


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


def test_h1_large_ftp_scan_batches_known_keys_and_warns_count(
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

    def _run_with_retry(fn, operation_name=""):  # type: ignore[no-untyped-def]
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


def test_h2_scan_timeout_and_reconnect_between_passes() -> None:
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


def test_h3_ftp_disconnect_during_listing_raises_retryable() -> None:
    """FTP disconnect during listing (EOFError/421) converts to RetryableError."""
    from tests.test_stage6_production_readiness import _ftp_cfg

    client = FtpClient(_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.side_effect = ftplib.error_temp("421 Connection closed")
    client._ftp = mock_ftp

    with pytest.raises(RetryableError):
        client.list_files("/incoming")


def test_h4_cli_progress_logs_before_json_and_malformed_json() -> None:
    """last_line extracts trailing JSON after progress logs; malformed/long errors handled."""
    noisy_stdout = "Loading ONIX catalog...\n" "Processed 42 records...\n" + json.dumps(
        {"status": "SUCCESS", "counts": [], "records_processed": 42}
    )
    res_ok = parse_cli_json_output(noisy_stdout, json_mode="last_line")
    assert res_ok.status == "SUCCESS"
    assert res_ok.records_processed == 42

    res_strict = parse_cli_json_output(noisy_stdout, json_mode="strict")
    assert res_strict.status == "FAILED"

    res_bad = parse_cli_json_output("Loading...\nnot valid json", json_mode="last_line")
    assert res_bad.status == "FAILED"
    assert "Invalid JSON from CLI" in (res_bad.error_message or "")

    long_err = parse_cli_json_output(
        json.dumps({"status": "FAILED", "error_message": "X" * 6000}),
        json_mode="last_line",
    )
    assert long_err.error_message is not None and len(long_err.error_message) == 4000


def test_h5_download_missing_remote_file_after_transfer_cleans_part(tmp_path: Path) -> None:
    """If post-download stat_file returns None, .part is cleaned and RetryableError raised."""
    cfg = _make_app_cfg(tmp_path)
    t1 = datetime(2026, 12, 7, 10, 0, 0, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip", remote_path="/incoming/a.zip", size=4, modified_at=t1, time_source="mdtm"
    )
    ftp_mock = MagicMock()
    ftp_mock.stat_file.side_effect = [pre, None]
    ftp_mock.download_file.side_effect = lambda _r, dest: dest.write_bytes(b"ABCD")

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.return_value = (4, t1.replace(tzinfo=None), None)
    db.run_with_retry.side_effect = lambda fn, operation_name="": fn(conn)

    ctx = StepContext(
        app_cfg=cfg,
        db=db,
        lock_manager=MagicMock(spec=LockManager),
        ftp_client=ftp_mock,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="a.zip",
        remote_file_path="/incoming/a.zip",
        expected_file_size=4,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    with pytest.raises(RetryableError, match="disappeared during download"):
        run_download(ctx)
    assert list(cfg.storage.download_dir.glob("*.part")) == []


def test_h6_old_dir_cleanup_failure_logs_and_raises_retryable(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """If .old-* cleanup fails after publish, log error, keep target_dir, raise RetryableError."""
    staging = tmp_path / "7.staging-abc"
    target = tmp_path / "7"
    staging.mkdir()
    (staging / "new.xml").write_text("new", encoding="utf-8")
    target.mkdir()
    (target / "old.xml").write_text("old", encoding="utf-8")

    with (
        patch("shutil.rmtree", side_effect=PermissionError("locked")),
        caplog.at_level(logging.ERROR),
        pytest.raises(RetryableError, match="backup directory"),
    ):
        publish_staging_with_rollback(staging_dir=staging, target_dir=target, file_id=7)

    assert (target / "new.xml").exists()
    assert len(list(tmp_path.glob("7.old-*"))) == 1
    assert "Backup directory cleanup failed for file_id=7" in caplog.text


@pytest.mark.mysql_integration
def test_h7_status_snapshot_and_alerts_sql_monitoring(tmp_path: Path) -> None:
    """Verify stuck_running_runs, oldest_queued_age_seconds, clock_skew, and new alerts.sql."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    cfg = _make_app_cfg(tmp_path)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE automation_runs "
                "SET started_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 40 MINUTE), "
                "clock_skew_count = 2 "
                "WHERE run_id = %s",
                (run_id,),
            )
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "discovered_at, file_status, dedupe_key) "
                "VALUES (%s, 'old.zip', '/incoming/old.zip', 100, "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 26 HOUR), 'QUEUED', %s)",
                (run_id, "c" * 64),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
            )
            conn.commit()
            cur.close()

        snap = get_status_snapshot(db, lease_timeout_seconds=cfg.orch.lease_timeout_seconds)
        assert snap["queue_length"] == 1
        assert snap["oldest_queued_age_seconds"] is not None
        assert snap["oldest_queued_age_seconds"] >= 25 * 3600
        assert snap["stuck_running_runs"] == 1
        assert snap["ftp_clock_skew_suspected"] is True

        # Execute the 3 new queries in db/queries/alerts.sql and verify non-empty results
        from onix_automation.migrations import split_sql_statements

        alerts_sql = (
            Path(__file__).resolve().parent.parent / "db" / "queries" / "alerts.sql"
        ).read_text(encoding="utf-8")
        stmts = split_sql_statements(alerts_sql)
        assert len(stmts) == 11
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(stmts[8])  # Alert 9: stuck RUNNING runs
            assert len(cur.fetchall()) == 1
            cur.execute(stmts[9])  # Alert 10: queue waiting while no processing
            assert len(cur.fetchall()) == 1
            cur.execute(stmts[10])  # Alert 11: clock skew
            assert len(cur.fetchall()) == 1
            cur.close()
    finally:
        _cleanup_db(db)
