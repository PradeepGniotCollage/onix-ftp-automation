"""Stage 3 tests: FTP time parsing, scanner, queue ordering, lock/fencing, and heartbeat."""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.config import DbConfig, FtpConfig, OrchestratorConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import ConfigError, LockLostError
from onix_automation.ftp_client import (
    FtpClient,
    RemoteFileInfo,
    parse_list_line,
    parse_mdtm_response,
    parse_mlsd_modify,
)
from onix_automation.lock import HeartbeatThread, LockManager, apply_process_failure_in_tx
from onix_automation.queue import build_pick_query, compute_backoff_seconds
from onix_automation.scanner import compute_dedupe_key, create_automation_run, scan_and_register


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
        migration_lock_timeout=5,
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


def _cleanup_test_data(db: DatabaseManager) -> None:
    """Reset Stage 3 test rows in the isolated test database."""
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE automation_lock "
                "SET lock_status = 'RELEASED', process_id = NULL, worker_id = NULL, "
                "locked_at = NULL, heartbeat_at = NULL, released_at = UTC_TIMESTAMP(), "
                "lease_timeout_seconds = 300 "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute("DELETE FROM file_update_log")
            cur.execute("DELETE FROM extracted_file_items")
            cur.execute("DELETE FROM file_artifacts")
            cur.execute("DELETE FROM file_processing_events")
            cur.execute("DELETE FROM process_step_attempts")
            cur.execute("DELETE FROM process_manager")
            cur.execute("DELETE FROM ftp_file_registry")
            cur.execute("DELETE FROM automation_runs")
            conn.commit()
        finally:
            cur.close()


def test_orchestrator_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "300")
    monkeypatch.setenv("HEARTBEAT_SECONDS", "30")
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "90")
    monkeypatch.setenv("ORDERING_MODE", "skip_blocked")
    cfg = OrchestratorConfig.from_env()
    assert cfg.ordering_mode == "skip_blocked"

    # lease < 3 * heartbeat
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "60")
    with pytest.raises(ConfigError, match="3 \\* HEARTBEAT_SECONDS"):
        OrchestratorConfig.from_env()

    # fail_limit >= lease / 2
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "120")
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "60")
    with pytest.raises(ConfigError, match="LEASE_TIMEOUT_SECONDS / 2"):
        OrchestratorConfig.from_env()

    # invalid ordering_mode
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "50")
    monkeypatch.setenv("ORDERING_MODE", "random")
    with pytest.raises(ConfigError, match="ORDERING_MODE"):
        OrchestratorConfig.from_env()

    # backoff_cap < backoff_base
    monkeypatch.setenv("ORDERING_MODE", "strict")
    monkeypatch.setenv("BACKOFF_BASE", "100")
    monkeypatch.setenv("BACKOFF_CAP", "50")
    with pytest.raises(ConfigError, match="BACKOFF_CAP"):
        OrchestratorConfig.from_env()


def test_ftp_list_timezone_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FTP_HOST", "localhost")
    monkeypatch.setenv("FTP_USER", "u")
    monkeypatch.setenv("FTP_PASSWORD", "p")
    monkeypatch.setenv("FTP_LIST_TIMEZONE", "Invalid/Zone")
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE"):
        FtpConfig.from_env()

    monkeypatch.delenv("FTP_LIST_TIMEZONE")
    monkeypatch.setenv("FTP_TIME_SOURCE", "list")
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE is required"):
        FtpConfig.from_env()

    monkeypatch.setenv("FTP_TIME_SOURCE", "auto")
    cfg = FtpConfig.from_env()
    assert cfg.list_timezone is None


def test_mlsd_mdtm_list_time_parsing_and_dedupe_key_precision() -> None:
    mlsd_dt = parse_mlsd_modify("20261205102030.789")
    mdtm_dt = parse_mdtm_response("213 20261205102030")
    assert mlsd_dt == mdtm_dt == datetime(2026, 12, 5, 10, 20, 30, tzinfo=UTC)

    k1 = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, mlsd_dt)
    k2 = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, mdtm_dt)
    assert k1 == k2

    k_none = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, None)
    assert len(k_none) == 64 and k_none != k1

    # LIST Unix line in America/New_York (EST = UTC-5 in Dec) -> 15:30 UTC
    ref = datetime(2026, 12, 6, 0, 0, 0, tzinfo=UTC)
    parsed = parse_list_line(
        "-rw-r--r-- 1 onix onix 2048 Dec 05 10:30 ONIX_001.zip",
        list_timezone="America/New_York",
        reference_utc=ref,
    )
    assert parsed == (
        "ONIX_001.zip",
        2048,
        datetime(2026, 12, 5, 15, 30, 0, tzinfo=UTC),
    )
    # Directory entry skipped
    assert (
        parse_list_line(
            "drwxr-xr-x 2 onix onix 4096 Dec 05 10:30 subdir",
            list_timezone="UTC",
            reference_utc=ref,
        )
        is None
    )


def test_backoff_and_ordering_query_structures() -> None:
    assert compute_backoff_seconds(1, 60, 3600) == 60
    assert compute_backoff_seconds(2, 60, 3600) == 120
    assert compute_backoff_seconds(3, 60, 3600) == 240
    assert compute_backoff_seconds(10, 60, 3600) == 3600

    q_skip = build_pick_query("skip_blocked")
    q_strict = build_pick_query("strict")
    for q in (q_skip, q_strict):
        assert "COALESCE(fr.remote_modified_at, fr.discovered_at) ASC, fr.file_id ASC" in q
        assert "pm.retry_count <= pm.max_retries" in q
    assert "FOR UPDATE SKIP LOCKED" in q_skip
    assert "FOR UPDATE SKIP LOCKED" not in q_strict
    assert "FOR UPDATE" in q_strict


def test_scanner_half_upload_stability_and_zip_filter(tmp_path: Path) -> None:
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

    res = scan_and_register(db, ftp_client, run_id=1, orch_cfg=_orch_cfg())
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
            migration_lock_timeout=1,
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


@pytest.mark.mysql_integration
def test_mysql_stage3_scanner_idempotent_and_never_touches_running() -> None:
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
            cur.execute("UPDATE process_manager SET process_status = 'RUNNING'")
            conn.commit()
            cur.close()

        res2 = scan_and_register(db, ftp, run_id=run_id, orch_cfg=_orch_cfg())
        assert res2.newly_registered == 0
        assert res2.already_registered == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT process_status FROM process_manager")
            assert cur.fetchone()[0] == "RUNNING"
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_stage3_two_workers_racing_on_lock() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'race.zip', '/incoming/race.zip', 100, 'QUEUED', %s)",
                (run_id, "r" * 64),
            )
            fid = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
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
def test_mysql_stage3_stale_lock_takeover_and_orphan_recovery() -> None:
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
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'stale.zip', '/incoming/stale.zip', 100, 'DOWNLOADED', %s)",
                (run_id, "s" * 64),
            )
            f_stale = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager "
                "(file_id, process_status, started_at, last_heartbeat_at, "
                "retry_count, max_retries) "
                "VALUES (%s, 'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 0, 3)",
                (f_stale,),
            )
            p_stale = cur.lastrowid
            cur.execute(
                "INSERT INTO process_step_attempts "
                "(process_id, run_id, step_name, attempt_number, step_status, started_at) "
                "VALUES (%s, %s, 'ONIX_ENGINE', 1, 'RUNNING', UTC_TIMESTAMP())",
                (p_stale, run_id),
            )
            cur.execute(
                "INSERT INTO extracted_file_items "
                "(file_id, process_id, item_name, item_type, storage_path, item_path_hash, "
                "file_size, item_status) "
                "VALUES (%s, %s, 'x.xml', 'XML', 'x.xml', %s, 10, 'PROCESSING')",
                (f_stale, p_stale, "x" * 64),
            )
            cur.execute(
                "UPDATE automation_lock "
                "SET lock_status = 'LOCKED', process_id = %s, worker_id = 'dead-worker', "
                "fencing_token = 5, "
                "locked_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "heartbeat_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND) "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'",
                (p_stale,),
            )

            # File 2: orphan RUNNING process (not holding lock)
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'orphan.zip', '/incoming/orphan.zip', 100, 'DOWNLOADED', %s)",
                (run_id, "o" * 64),
            )
            f_orp = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager "
                "(file_id, process_status, started_at, last_heartbeat_at, "
                "retry_count, max_retries) "
                "VALUES (%s, 'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 0, 3)",
                (f_orp,),
            )
            p_orp = cur.lastrowid

            # File 3: eligible QUEUED file
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'next.zip', '/incoming/next.zip', 100, 'QUEUED', %s)",
                (run_id, "n" * 64),
            )
            f_next = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (f_next,),
            )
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
                "SELECT process_status, retry_count, next_retry_at, error_message "
                "FROM process_manager WHERE process_id = %s",
                (p_stale,),
            )
            st, rc, nra, err = cur.fetchone()
            assert st == "FAILED" and rc == 1 and nra is not None and err == "worker lost"

            cur.execute(
                "SELECT step_status, error_message FROM process_step_attempts "
                "WHERE process_id = %s",
                (p_stale,),
            )
            assert cur.fetchone() == ("FAILED", "worker lost")

            cur.execute(
                "SELECT item_status FROM extracted_file_items WHERE process_id = %s",
                (p_stale,),
            )
            assert cur.fetchone() == ("EXTRACTED",)

            cur.execute(
                "SELECT process_status, next_retry_at FROM process_manager WHERE process_id = %s",
                (p_orp,),
            )
            ost, onra = cur.fetchone()
            assert ost == "FAILED" and onra is not None
            cur.close()
    finally:
        _cleanup_test_data(db)


@pytest.mark.mysql_integration
def test_mysql_stage3_fenced_worker_and_heartbeat_detects_stolen_lock() -> None:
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
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'fence.zip', '/incoming/fence.zip', 100, 'QUEUED', %s)",
                (run_id, "f" * 64),
            )
            fid = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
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
                "UPDATE automation_lock "
                "SET worker_id = 'worker-b', fencing_token = fencing_token + 1 "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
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
def test_mysql_stage3_retry_boundary_lte_and_ordering_modes() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            # Older file on HOLD (NULL remote_modified_at -> ordered by discovered_at)
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "remote_modified_at, discovered_at, file_status, dedupe_key) "
                "VALUES (%s, 'older_hold.zip', '/incoming/older_hold.zip', 100, "
                "NULL, '2026-12-05 01:00:00', 'FAILED', %s)",
                (run_id, "1" * 64),
            )
            f_hold = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'HOLD', 3, 3)",
                (f_hold,),
            )

            # Newer file at retry_count == max_retries (3 == 3) with due next_retry_at
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "remote_modified_at, discovered_at, file_status, dedupe_key) "
                "VALUES (%s, 'retry3.zip', '/incoming/retry3.zip', 100, "
                "'2026-12-05 02:00:00', '2026-12-05 02:00:00', 'QUEUED', %s)",
                (run_id, "2" * 64),
            )
            f_retry3 = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager "
                "(file_id, process_status, retry_count, max_retries, next_retry_at) "
                "VALUES (%s, 'FAILED', 3, 3, DATE_SUB(UTC_TIMESTAMP(), INTERVAL 10 SECOND))",
                (f_retry3,),
            )
            p_retry3 = cur.lastrowid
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


def test_ftp_client_auto_fallback_chain_and_missing_list_timezone() -> None:
    import ftplib

    cfg_with_tz = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="u",
        password="p",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="America/New_York",
    )
    client = FtpClient(cfg_with_tz)
    fake_ftp = MagicMock()
    fake_ftp.mlsd.side_effect = ftplib.error_perm("500 MLSD not supported")
    fake_ftp.nlst.return_value = ["a.zip"]
    fake_ftp.size.return_value = 512
    fake_ftp.voidcmd.side_effect = ftplib.error_perm("502 MDTM not supported")

    def fake_retrlines(_cmd: str, cb: object) -> None:
        cb("-rw-r--r-- 1 onix onix 512 Dec 05 10:30 a.zip")  # type: ignore[operator]

    fake_ftp.retrlines.side_effect = fake_retrlines
    client._ftp = fake_ftp

    files = client.list_files()
    assert len(files) == 1
    assert files[0].name == "a.zip"
    assert files[0].time_source == "list"

    # Without FTP_LIST_TIMEZONE, falling back to LIST must fail with ConfigError
    cfg_no_tz = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="u",
        password="p",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone=None,
    )
    client_no_tz = FtpClient(cfg_no_tz)
    client_no_tz._ftp = fake_ftp
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE"):
        client_no_tz.list_files()


@pytest.mark.mysql_integration
def test_mysql_stage3_stale_takeover_exhausted_retries_records_worker_lost_and_hold() -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    db = DatabaseManager(_db_cfg_from_env())
    _cleanup_test_data(db)
    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'exhausted.zip', '/incoming/exhausted.zip', 100, 'DOWNLOADED', %s)",
                (run_id, "e" * 64),
            )
            f_ex = cur.lastrowid
            cur.execute(
                "INSERT INTO process_manager "
                "(file_id, process_status, started_at, last_heartbeat_at, "
                "retry_count, max_retries) "
                "VALUES (%s, 'RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), 3, 3)",
                (f_ex,),
            )
            p_ex = cur.lastrowid
            cur.execute(
                "UPDATE automation_lock "
                "SET lock_status = 'LOCKED', process_id = %s, worker_id = 'dead-worker', "
                "fencing_token = 10, "
                "locked_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1000 SECOND), "
                "heartbeat_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND) "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'",
                (p_ex,),
            )
            conn.commit()
            cur.close()

        lm = LockManager(db, _orch_cfg(), worker_id="recovery-worker")
        assert lm.acquire_and_pick(run_id=run_id) is None

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT process_status, retry_count, next_retry_at "
                "FROM process_manager WHERE process_id = %s",
                (p_ex,),
            )
            assert cur.fetchone() == ("HOLD", 3, None)

            cur.execute(
                "SELECT file_status FROM ftp_file_registry WHERE file_id = %s",
                (f_ex,),
            )
            assert cur.fetchone() == ("FAILED",)

            cur.execute(
                "SELECT event_type FROM file_processing_events "
                "WHERE file_id = %s ORDER BY event_id ASC",
                (f_ex,),
            )
            events = [r[0] for r in cur.fetchall()]
            assert events == ["WORKER_LOST", "MOVED_TO_HOLD"]
            cur.close()
    finally:
        _cleanup_test_data(db)
