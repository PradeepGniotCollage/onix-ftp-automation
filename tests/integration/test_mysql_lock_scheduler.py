"""Feature tests: integration/test_mysql_lock_scheduler.py."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

from onix_automation.config import (
    AppConfig,
    DbConfig,
    OrchestratorConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import LockLostError
from onix_automation.file_scheduler import (
    build_pick_query,
    pick_next_candidate,
)
from onix_automation.ftp_client import (
    RemoteFileInfo,
)
from onix_automation.lock import HeartbeatThread, LockManager, apply_process_failure_in_tx
from onix_automation.main import (
    _has_eligible_queued_files,
    evaluate_healthcheck,
    get_status_snapshot,
    maybe_run_download_worker,
)
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.worker import Worker
from tests.helpers import cleanup_db as _cleanup_db
from tests.helpers import (
    clear_alert_dedupe_cache,
    make_env_cfg,
    make_pipeline_cfg,
)
from tests.helpers import free_port as _free_port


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


def _cleanup_test_data(db: DatabaseManager) -> None:
    """Reset Stage 3 test rows in the isolated test database."""
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL, LEASE_SEC = 300 "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute("DELETE FROM tab_update_logs")
            cur.execute("DELETE FROM tab_file_items")
            cur.execute("DELETE FROM tab_file_history")
            cur.execute("DELETE FROM tab_ftp_files")
            cur.execute("DELETE FROM tab_scan")
            conn.commit()
        finally:
            cur.close()


def _db_cfg_from_env() -> DbConfig:
    return DbConfig(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        database=os.getenv("DB_NAME", "onix_tracking_stage2_test"),
        user=os.getenv("DB_USER", "onix_app_s2"),
        password=os.getenv("DB_PASSWORD", "S2App!Pass#2026"),
        pool_size=5,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.05,
    )


def _orch_cfg(ordering_mode: str = "skip_blocked", max_retries: int = 3) -> OrchestratorConfig:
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


@pytest.mark.mysql_integration
def test_status_snapshot_and_alerts_sql_monitoring(tmp_path: Path) -> None:
    """Verify stuck_running_runs, oldest_queued_age_seconds, clock_skew, and new alerts.sql."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    cfg = make_pipeline_cfg(tmp_path)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_scan "
                "SET STARTED_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 40 MINUTE), "
                "CLOCK_SKEW = 2 "
                "WHERE RUN_ID = %s",
                (run_id,),
            )
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/old.zip', 100, "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 26 HOUR), 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "c" * 64),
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
        from onix_automation.sql_utils import split_sql_statements

        alerts_sql = (
            Path(__file__).resolve().parents[2] / "db" / "queries" / "alerts.sql"
        ).read_text(encoding="utf-8")
        stmts = split_sql_statements(alerts_sql)
        assert len(stmts) == 10
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(stmts[7])  # Alert 8: stuck RUNNING runs
            assert len(cur.fetchall()) == 1
            cur.execute(stmts[8])  # Alert 9: queue waiting while no processing
            assert len(cur.fetchall()) == 1
            cur.execute(stmts[9])  # Alert 10: clock skew
            assert len(cur.fetchall()) == 1
            cur.close()
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_stale_running_and_lock_recovery_without_scheduled_files(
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
def test_mysql_notif_retry_persistence_and_healthcheck_scan_filter(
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


@pytest.mark.mysql_integration
def test_mysql_manager_report_query_null_run_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Query B1 in manager_report.sql uses LEFT JOIN tab_scan and includes NULL RUN_ID rows."""
    import os

    sql_text = Path("db/queries/manager_report.sql").read_text(encoding="utf-8")
    b1_section = sql_text.split("-- B1.", 1)[1].split("-- B2.", 1)[0]
    assert "LEFT JOIN tab_scan sr ON sr.RUN_ID = fh.RUN_ID" in b1_section
    b1_query = b1_section[b1_section.index("SELECT") :].strip().rstrip(";")

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    from onix_automation.db import DatabaseManager
    from tests.helpers import _cleanup_db, make_env_cfg

    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FOUND_AT, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, %s, %s, UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', 0, 2, %s)",
                (run_id, "/incoming/null_run.add.zip", 100, "dk-null-run"),
            )
            file_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT, MESSAGE) "
                "VALUES (%s, NULL, 'STEP', 'DOWNLOAD', 1, 'SUCCESS', UTC_TIMESTAMP(), 'ok')",
                (file_id,),
            )
            conn.commit()
            cur.execute(b1_query)
            rows = cur.fetchall()
            cur.close()

        matching = [r for r in rows if r[1] == file_id]
        assert len(matching) == 1
        assert matching[0][0] is None
        assert matching[0][2] == "null_run.add.zip"
        assert matching[0][3] == "DOWNLOAD"
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_consistent_found_rows_pooled_and_direct(
    tmp_path: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pooled and direct connections both set ClientFlag.FOUND_ROWS; same-value UPDATE returns 1."""
    import os

    from mysql.connector import ClientFlag

    from onix_automation.config import DbConfig
    from onix_automation.db import _conn_kwargs

    cfg = DbConfig("127.0.0.1", 3306, "onix_tracking_stage2_test", "u", "p", 1, 5, 1, 0.0)
    assert ClientFlag.FOUND_ROWS in _conn_kwargs(cfg)["client_flags"]

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    from pathlib import Path

    from onix_automation.db import DatabaseManager, create_direct_connection
    from tests.helpers import _cleanup_db, make_env_cfg

    app_cfg = make_env_cfg(Path(str(tmp_path)), ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as pconn:
            pcur = pconn.cursor()
            pcur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(pcur.lastrowid)
            pcur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FOUND_AT, FILE_STATUS, "
                "STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/f7.add.zip', 10, "
                "UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', 0, 2, 'dk-f7')",
                (run_id,),
            )
            file_id = int(pcur.lastrowid)
            pcur.execute(
                "INSERT INTO tab_file_items (FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS) "
                "VALUES (%s, 'SOURCE_ZIP', 'f7.add.zip', "
                "'/arch/f7.add.zip', 10, 'abc', 'COMPLETED')",
                (file_id,),
            )
            pconn.commit()
            # Same-value UPDATE on pooled connection must return rowcount == 1
            pcur.execute(
                "UPDATE tab_file_items SET PATH = %s WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                ("/arch/f7.add.zip", file_id),
            )
            assert pcur.rowcount == 1
            pcur.close()

        dconn = create_direct_connection(app_cfg.db)
        try:
            dcur = dconn.cursor()
            dcur.execute(
                "UPDATE tab_file_items SET PATH = %s WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                ("/arch/f7.add.zip", file_id),
            )
            assert dcur.rowcount == 1
            dcur.close()
        finally:
            dconn.close()
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_date_seq_daily_reset_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B6: MySQL queue selection orders by date_seq (daily reset) and ADD before UPD."""
    assert "REGEXP_SUBSTR" in build_pick_query("skip_blocked", key_mode="date_seq")
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            entries = [
                ("760725_20260515_00001.upd.zip", 1),
                ("760725_20260514_00005.upd.zip", 5),
                ("760725_20260514_00005.add.zip", 5),
            ]
            for fname, seq in entries:
                cur.execute(
                    "INSERT INTO tab_ftp_files "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, FOUND_AT, "
                    "FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                    "VALUES (%s, %s, 10, %s, UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', 0, 2, %s)",
                    (run_id, f"/incoming/{fname}", seq, f"dk-{fname}"),
                )
            conn.commit()

            picked_order: list[str] = []
            for _ in range(3):
                cand = pick_next_candidate(cur, "skip_blocked", key_mode="date_seq")
                assert cand is not None
                picked_order.append(cand.remote_file_name)
                cur.execute(
                    "UPDATE tab_ftp_files SET STATUS = 'COMPLETED' WHERE FILE_ID = %s",
                    (cand.file_id,),
                )
            conn.commit()
            cur.close()

        assert picked_order == [
            "760725_20260514_00005.add.zip",
            "760725_20260514_00005.upd.zip",
            "760725_20260515_00001.upd.zip",
        ]
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_scanner_idempotent_and_never_touches_running() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        old_dt = datetime(2026, 12, 5, 8, 0, 0, tzinfo=UTC)
        item = RemoteFileInfo(
            name="ONIX_001.zip",
            remote_path="/incoming/ONIX_001.zip",
            size=512,
            modified_at=old_dt,
            time_source="mlsd",
        )
        ftp = MagicMock()
        ftp.list_files.side_effect = [[item], [item], [item], [item]]

        res1 = scan_and_register(db, ftp, run_id=run_id, orch_cfg=_orch_cfg())
        assert res1.newly_registered == 1

        # Simulate RUNNING process; re-scan must not register duplicate or touch RUNNING
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE tab_ftp_files SET STATUS = 'RUNNING'")
            conn.commit()
            cur.close()

        res2 = scan_and_register(db, ftp, run_id=run_id, orch_cfg=_orch_cfg())
        assert res2.newly_registered == 0
        assert res2.already_registered == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone()[0] == "RUNNING"
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_two_workers_racing_on_lock() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/race.zip', 100, "
                "'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "r" * 64),
            )
            conn.commit()
            cur.close()

        cfg = _orch_cfg()
        lm1 = LockManager(db, cfg, worker_id="worker-1")
        lm2 = LockManager(db, cfg, worker_id="worker-2")
        barrier = threading.Barrier(2)

        def _race(lm: LockManager) -> object:
            barrier.wait(timeout=5)
            return lm.acquire_and_pick(run_id=run_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_race, lm1)
            f2 = pool.submit(_race, lm2)
            results = [f1.result(), f2.result()]

        winners = [r for r in results if r is not None]
        losers = [r for r in results if r is None]
        assert len(winners) == 1
        assert len(losers) == 1
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_stale_lock_takeover_and_orphan_recovery() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            # File 1: stale lock holder
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "STARTED_AT, HEARTBEAT_AT, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/stale.zip', 100, 'DOWNLOADED', 'RUNNING', "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 0, 3, %s)",
                (run_id, "s" * 64),
            )
            f_stale = cur.lastrowid
            p_stale = f_stale
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT) "
                "VALUES (%s, %s, 'STEP', 'ONIX_ENGINE', 1, 'RUNNING', UTC_TIMESTAMP())",
                (f_stale, run_id),
            )
            cur.execute(
                "INSERT INTO tab_file_items "
                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, STATUS) "
                "VALUES (%s, 'XML', 'x.xml', 'x.xml', %s, 10, 'PROCESSING')",
                (f_stale, "x" * 64),
            )
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = 'dead-worker', "
                "fence_token = 5, "
                "locked_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "heartbeat_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND) "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                (f_stale,),
            )

            # File 2: orphan RUNNING process (not holding lock)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "STARTED_AT, HEARTBEAT_AT, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/orphan.zip', 100, 'DOWNLOADED', 'RUNNING', "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 0, 3, %s)",
                (run_id, "o" * 64),
            )
            p_orp = cur.lastrowid

            # File 3: eligible SCHEDULED file
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/next.zip', 100, "
                "'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "n" * 64),
            )
            f_next = cur.lastrowid
            conn.commit()
            cur.close()

        lm = LockManager(db, _orch_cfg(), worker_id="new-worker")
        acq = lm.acquire_and_pick(run_id=run_id)
        assert acq is not None
        assert acq.file_id == f_next
        assert acq.fencing_token == 6  # incremented from 5

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, RETRIES, RETRY_AT, ERROR_MSG "
                "FROM tab_ftp_files WHERE FILE_ID = %s",
                (p_stale,),
            )
            st, rc, nra, err = cur.fetchone()
            assert st == "FAILED" and rc == 1 and nra is not None and err == "worker lost"

            cur.execute(
                "SELECT STATUS, MESSAGE FROM tab_file_history "
                "WHERE FILE_ID = %s AND KIND = 'STEP'",
                (p_stale,),
            )
            assert cur.fetchone() == ("FAILED", "worker lost")

            cur.execute(
                "SELECT STATUS FROM tab_file_items WHERE FILE_ID = %s",
                (p_stale,),
            )
            assert cur.fetchone() == ("EXTRACTED",)

            cur.execute(
                "SELECT STATUS, RETRY_AT FROM tab_ftp_files WHERE FILE_ID = %s",
                (p_orp,),
            )
            ost, onra = cur.fetchone()
            assert ost == "FAILED" and onra is not None
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_fenced_worker_and_heartbeat_detects_stolen_lock() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db_cfg = _db_cfg_from_env()
    db = DatabaseManager(db_cfg)
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/fence.zip', 100, "
                "'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "f" * 64),
            )
            conn.commit()
            cur.close()

        lm = LockManager(db, _orch_cfg(), worker_id="worker-a")
        acq = lm.acquire_and_pick(run_id=run_id)
        assert acq is not None

        fenced_cb = threading.Event()
        hb = HeartbeatThread(
            db_cfg=db_cfg,
            worker_id=acq.worker_id,
            fencing_token=acq.fencing_token,
            process_id=acq.process_id,
            heartbeat_seconds=0.1,
            heartbeat_fail_limit_seconds=1.0,
            on_self_fence=fenced_cb.set,
        )
        hb.start()
        time.sleep(0.25)

        # Simulate another worker stealing the lock by incrementing fencing_token
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks "
                "SET WORKER_ID = 'worker-b', FENCE_TOKEN = FENCE_TOKEN + 1 "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        assert fenced_cb.wait(timeout=2.0)
        assert hb.lock_lost.is_set()
        hb.stop(timeout=1.0)

        with db.connection() as conn, pytest.raises(LockLostError):
            lm.assert_fenced(conn, acq.fencing_token)
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_retry_boundary_lte_and_ordering_modes() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            # Older file on HOLD (NULL remote_mtime -> ordered by found_at)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/older_hold.zip', 100, "
                "NULL, '2026-12-05 01:00:00', 'FAILED', 'HOLD', 3, 3, %s)",
                (run_id, "1" * 64),
            )

            # Newer file at retry_count == max_retries (3 == 3) with due retry_at
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, "
                "RETRY_AT, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/retry3.zip', 100, "
                "'2026-12-05 02:00:00', '2026-12-05 02:00:00', 'SCHEDULED', 'FAILED', 3, 3, "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 SECOND), %s)",
                (run_id, "2" * 64),
            )
            f_retry3 = cur.lastrowid
            p_retry3 = f_retry3
            conn.commit()
            cur.close()

        # strict mode: blocked by older_hold.zip
        lm_strict = LockManager(db, _orch_cfg("strict"), worker_id="w-strict")
        assert lm_strict.acquire_and_pick(run_id=run_id) is None

        # skip_blocked mode: skips older_hold.zip and picks retry3.zip (3 <= 3 boundary!)
        lm_skip = LockManager(db, _orch_cfg("skip_blocked"), worker_id="w-skip")
        acq = lm_skip.acquire_and_pick(run_id=run_id)
        assert acq is not None
        assert acq.file_id == f_retry3
        assert acq.retry_count == 3

        # 4th failure on retry3.zip -> HOLD
        with db.connection() as conn:
            cur = conn.cursor()
            result_status = apply_process_failure_in_tx(
                cur,
                process_id=p_retry3,
                file_id=f_retry3,
                run_id=run_id,
                error_message="4th failure",
                backoff_base=60,
                backoff_cap=3600,
            )
            assert result_status == "HOLD"
            lm_skip.release_lock(conn, acq.fencing_token)
            conn.commit()
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_stale_takeover_exhausted_retries_records_worker_lost_and_hold() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "STARTED_AT, HEARTBEAT_AT, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/exhausted.zip', 100, 'DOWNLOADED', "
                "'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 3, 3, %s)",
                (run_id, "e" * 64),
            )
            f_ex = cur.lastrowid
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = 'dead-worker', "
                "fence_token = 10, "
                "locked_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "heartbeat_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND) "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                (f_ex,),
            )
            conn.commit()
            cur.close()

        lm = LockManager(db, _orch_cfg(), worker_id="recovery-worker")
        assert lm.acquire_and_pick(run_id=run_id) is None

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, RETRIES, RETRY_AT, FILE_STATUS "
                "FROM tab_ftp_files WHERE FILE_ID = %s",
                (f_ex,),
            )
            assert cur.fetchone() == ("HOLD", 3, None, "FAILED")

            cur.execute(
                "SELECT NAME FROM tab_file_history "
                "WHERE FILE_ID = %s AND KIND = 'EVENT' ORDER BY HISTORY_ID ASC",
                (f_ex,),
            )
            events = [r[0] for r in cur.fetchall()]
            assert events == ["WORKER_LOST", "MOVED_TO_HOLD"]
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_lease_timeout_single_source_of_truth_takeover(tmp_path: Path) -> None:
    """LEASE_TIMEOUT_SECONDS=10 takes over killed worker in ~10s even if DB column is 300."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=_free_port())
    short_orch = OrchestratorConfig(
        max_retries=3,
        backoff_base=1,
        backoff_cap=5,
        lease_timeout_seconds=10,
        heartbeat_seconds=1,
        heartbeat_fail_limit_seconds=4,
        stable_check_seconds=0,
        stable_age_seconds=0,
        ordering_mode="skip_blocked",
    )
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Force DB column to 300 so only env LEASE_TIMEOUT_SECONDS=10 can trigger takeover
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks SET LEASE_SEC = 300 " "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/lease.zip', 100, "
                "UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run_id, "b" * 64),
            )
            conn.commit()
            cur.close()

        # Worker 1 acquires lock in a subprocess, then is hard-killed (kill -9 / TerminateProcess)
        env = dict(os.environ)
        env.update(
            {
                "ONIX_SKIP_DOTENV": "1",
                "APP_ENV": "test",
                "PYTHONPATH": str(Path(__file__).resolve().parents[2] / "src"),
                "DB_HOST": app_cfg.db.host,
                "DB_PORT": str(app_cfg.db.port),
                "DB_NAME": app_cfg.db.database,
                "DB_USER": app_cfg.db.user,
                "DB_PASSWORD": app_cfg.db.password,
            }
        )
        script = (
            "import time; "
            "from onix_automation.config import DbConfig, OrchestratorConfig; "
            "from onix_automation.db import DatabaseManager; "
            "from onix_automation.lock import LockManager; "
            "db = DatabaseManager(DbConfig.from_env()); "
            "orch = OrchestratorConfig(3,1,5,10,1,4,0,0,'skip_blocked'); "
            f"LockManager(db, orch, worker_id='dead-w1').acquire_and_pick(run_id={run_id}); "
            "time.sleep(30)"
        )
        proc = subprocess.Popen([sys.executable, "-c", script], env=env)
        try:
            deadline = time.monotonic() + 10.0
            locked = False
            while time.monotonic() < deadline:
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute(
                        "SELECT STATUS FROM tab_app_locks " "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
                    )
                    locked = cur.fetchone()[0] == "LOCKED"
                    cur.close()
                if locked:
                    break
                time.sleep(0.1)
            assert locked
        finally:
            proc.kill()
            proc.wait(timeout=5)

        # Before 10s, worker 2 cannot steal; after ~10s, worker 2 takes over!
        lm2 = LockManager(db, short_orch, worker_id="live-w2")
        assert lm2.acquire_and_pick(run_id=run_id) is None

        time.sleep(11.5)
        # First call after lease expiry recovers dead-w1 (schedules retry in backoff_base=1s)
        lm2.acquire_and_pick(run_id=run_id)
        time.sleep(1.5)
        acq2 = lm2.acquire_and_pick(run_id=run_id)
        assert acq2 is not None
        assert acq2.worker_id == "live-w2"
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_clock_skew_warning_offset_and_healthcheck_states(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 2h ahead minus 30s -> without offset: +7170s future; with -7200s offset: 30s old (>=10s)
        future_dt = datetime.now(UTC) + timedelta(hours=2) - timedelta(seconds=30)
        entry = RemoteFileInfo(
            name="future.zip",
            remote_path="/incoming/future.zip",
            size=1024,
            modified_at=future_dt,
            time_source="mdtm",
        )
        ftp_mock = MagicMock()
        ftp_mock.list_files.return_value = [entry]

        # 1. Without offset: warns FTP clock skew, skips file, healthcheck flags warning
        run1_id, _ = create_automation_run(db)
        with caplog.at_level(logging.WARNING):
            res1 = scan_and_register(db, ftp_mock, run_id=run1_id, orch_cfg=app_cfg.orch)
        assert res1.newly_registered == 0
        assert res1.clock_skew_count == 1
        assert "FTP clock skew suspected" in caplog.text

        code, payload = evaluate_healthcheck(app_cfg, db)
        assert code == 1
        assert "ftp_clock_skew_suspected" in payload["warnings"]

        # 2. With FTP_CLOCK_OFFSET_SECONDS=-7200: corrects age -> registers file, skew=0
        run2_id, _ = create_automation_run(db)
        res2 = scan_and_register(
            db,
            ftp_mock,
            run_id=run2_id,
            orch_cfg=app_cfg.orch,
            ftp_clock_offset_seconds=-7200,
        )
        assert res2.newly_registered == 1
        assert res2.clock_skew_count == 0

        # 3. FTP_ENTRIES / scan_sees_nothing retired cleanly; clock skew warning remains
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_ftp_files " "SET FOUND_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 48 HOUR)"
            )
            run3_id, _ = create_automation_run(db)
            cur.execute(
                "UPDATE tab_scan "
                "SET STATUS = 'COMPLETED', COMPLETED_AT = UTC_TIMESTAMP(), "
                "DISCOVERED = 0, CLOCK_SKEW = 0 "
                "WHERE RUN_ID = %s",
                (run3_id,),
            )
            conn.commit()
            cur.close()

        code3, payload3 = evaluate_healthcheck(app_cfg, db)
        assert "scan_sees_nothing" not in payload3["warnings"]

        # 4. consecutive_failed_scans critical
        with db.connection() as conn:
            cur = conn.cursor()
            for _i in range(app_cfg.ops.health_max_failed_scans):
                cur.execute(
                    "INSERT INTO tab_scan (STATUS, STARTED_AT, "
                    "COMPLETED_AT, ERROR_MSG) "
                    "VALUES ('FAILED', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 'ftp down')",
                )
            conn.commit()
            cur.close()

        code4, payload4 = evaluate_healthcheck(app_cfg, db)
        assert code4 == 2
        assert "consecutive_failed_scans" in payload4["criticals"]
    finally:
        _cleanup_db(db)
