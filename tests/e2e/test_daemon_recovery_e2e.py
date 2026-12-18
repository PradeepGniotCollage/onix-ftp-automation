"""Feature tests: e2e/test_daemon_recovery_e2e.py."""

from __future__ import annotations

import os
import random
import shutil
import subprocess
import sys
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server

from onix_automation.config import (
    ComponentConfig,
    DbConfig,
    DummyFtpConfig,
    EmailConfig,
    OrchestratorConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.lock import LockManager
from onix_automation.main import (
    evaluate_healthcheck,
    maybe_run_download_worker,
)
from onix_automation.main import main as cli_main
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.steps import StepContext
from onix_automation.steps.download import run_download
from onix_automation.tables import (
    TAB_FILE_HISTORY,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)
from onix_automation.worker import Worker, _create_serialized_attempt, recompute_run_counters
from tests.helpers import cleanup_db as _cleanup_db
from tests.helpers import clear_alert_dedupe_cache, make_pipeline_cfg
from tests.helpers import free_port as _free_port

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _make_pseudo_random_onix_bytes(target_bytes: int, seed: int) -> bytes:
    """Generate pseudo-random ONIX-like XML (~10-18x deflate ratio) of exact target_bytes."""
    rng = random.Random(seed)
    buf = bytearray(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
    words = [
        b"<Product><RecordReference>",
        b"</RecordReference><NotificationType>03</NotificationType>",
        b"<TitleText>",
        b"</TitleText><Contributor><PersonName>",
        b"</PersonName></Contributor></Product>\n",
    ]
    alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 "
    chunk = bytearray()
    while len(chunk) < 65536:
        token = bytes(rng.choice(alphabet) for _ in range(24))
        chunk.extend(words[0])
        chunk.extend(token)
        chunk.extend(words[1])
        chunk.extend(words[2])
        chunk.extend(bytes(rng.choice(alphabet) for _ in range(32)))
        chunk.extend(words[3])
        chunk.extend(bytes(rng.choice(alphabet) for _ in range(20)))
        chunk.extend(words[4])
    chunk_bytes = bytes(chunk)
    while len(buf) + len(chunk_bytes) < target_bytes:
        # Vary a few bytes per block so deflate ratio stays ~10-18x rather than 1000x
        block = bytearray(chunk_bytes)
        for idx in range(0, len(block), 512):
            block[idx] = rng.choice(alphabet)
        buf.extend(block)
    rem = target_bytes - len(buf)
    if rem > 0:
        buf.extend(b"<!--" + b"X" * max(0, rem - 7) + b"-->")
    return bytes(buf[:target_bytes])


def _print_run_status_counts(db: DatabaseManager, label: str) -> dict[str, int]:
    with db.connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT STATUS, COUNT(*) FROM tab_scan GROUP BY 1")
        counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
        cur.close()
    print(f"[{label}] scan_runs status counts: {counts}")
    return counts


def slow_blocking_python_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object = None,
) -> dict[str, object]:
    """Module-level slow parser callable for spawn multiprocessing SIGTERM test."""
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    time.sleep(20)
    return {"status": "SUCCESS", "records_processed": 1}


@pytest.mark.mysql_integration
def test_mysql_persistent_alert_dedupe_sigterm_abort_null_loop_and_strict_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    # F5: Stray unexpected FTP entry suppresses duplicate email after cache clear (restart)
    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    stray = ftp_root / "incoming" / "stray.txt"
    stray.write_text("stray", encoding="utf-8")
    old_ts = datetime.now(UTC).timestamp() - 300
    os.utime(stray, (old_ts, old_ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            0,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (60230, 60250),
            False,
            None,
            None,
        )
    )
    port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="smtp.example.org",
        internal_smtp_port=587,
        internal_email_user="onix@example.org",
        internal_email_pass="StrongPass!1234",
        email_from="onix@example.org",
        email_to=("ops@example.org",),
    )
    cfg = replace(base_cfg, email=email_cfg)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    clear_alert_dedupe_cache()
    try:
        sent_subjects: list[str] = []

        def _fake_send(subject: str, body: str, ecfg: EmailConfig, **_kw: object) -> object:
            del body, ecfg
            sent_subjects.append(subject)
            return type("R", (), {"status": "SENT", "error": None})()

        with patch("onix_automation.email_notifier.send_alert_email", side_effect=_fake_send):
            r1, _ = create_automation_run(db)
            with FtpClient(cfg.ftp, email_cfg=email_cfg, db=db) as fc:
                scan_and_register(db, fc, run_id=r1, orch_cfg=cfg.orch, email_cfg=email_cfg)
            assert len(sent_subjects) == 1

            # Simulate daemon restart by clearing in-memory cache
            clear_alert_dedupe_cache()
            r2, _ = create_automation_run(db)
            with FtpClient(cfg.ftp, email_cfg=email_cfg, db=db) as fc:
                scan_and_register(db, fc, run_id=r2, orch_cfg=cfg.orch, email_cfg=email_cfg)
            assert len(sent_subjects) == 1  # suppressed via DB tab_scan NOTIF_HASH

        # F9: LAST_LOOP_AT NULL within 2m grace = ok; past 2m grace = warning
        _cleanup_db(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) "
                "VALUES ('COMPLETED', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 MINUTE))"
            )
            conn.commit()
            cur.close()
        rc9, p9 = evaluate_healthcheck(cfg, db)
        assert rc9 == 1 and "daemon_loop_never_started" in p9["warnings"]

        # F10: strict mode escalates stale blocking FAILED head and proceeds
        _cleanup_db(db)
        strict_cfg = replace(
            cfg,
            orch=replace(cfg.orch, ordering_mode="strict", strict_mode_max_block_minutes=30),
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("INSERT INTO tab_scan (STATUS) VALUES ('COMPLETED')")
            s_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, STARTED_AT, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/001.zip', 100, 1, "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 90 MINUTE), 'FAILED', 'FAILED', 2, 3, %s)",
                (s_id, "1" * 64),
            )
            f_blk = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/002.zip', 100, 2, 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (s_id, "2" * 64),
            )
            f_next = int(cur.lastrowid)
            conn.commit()
            cur.close()

        lm = LockManager(db, strict_cfg.orch, worker_id="w-strict-esc", email_cfg=email_cfg)
        acq = lm.acquire_and_pick(run_id=s_id)
        assert acq is not None and acq.file_id == f_next
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files WHERE FILE_ID = %s", (f_blk,))
            row_blk = cur.fetchone()
            assert (
                row_blk is not None
                and row_blk[0] == "HOLD"
                and "[STRICT_BLOCK_TIMEOUT]" in row_blk[1]
            )
            lm.release_lock(conn, acq.fencing_token)
            conn.commit()
            cur.close()

        # F8: Slow PythonServiceAdapter + SIGTERM -> exits fast, FAILED/interrupted, retries=0
        _cleanup_db(db)
        stray.unlink(missing_ok=True)
        good_zip = ftp_root / "incoming" / "ONIX_PY_SIG_001.zip"
        with zipfile.ZipFile(good_zip, "w") as zf:
            zf.writestr("001.add", "ADD|ISBN|1\n")
            zf.writestr(
                "001.xml",
                '<?xml version="1.0"?><ONIXMessage release="3.0">'
                "<Header><Sender><SenderName>T</SenderName></Sender>"
                "<SentDateTime>20261217</SentDateTime></Header>"
                "<Product><RecordReference>R1</RecordReference>"
                "<NotificationType>03</NotificationType></Product></ONIXMessage>",
            )
        os.utime(good_zip, (old_ts, old_ts))

        monkeypatch.setenv(
            "ONIX_ENGINE_PYTHON_TARGET",
            f"{__name__}.slow_blocking_python_parser",
        )
        py_cfg = replace(
            cfg,
            components=replace(
                cfg.components,
                onix_engine_adapter="onix_automation.adapters.python_service.PythonServiceAdapter",
                item_timeout_seconds=60,
            ),
        )
        r_sig, _ = create_automation_run(db)
        with FtpClient(py_cfg.ftp, db=db) as fc:
            scan_and_register(db, fc, run_id=r_sig, orch_cfg=py_cfg.orch)
        w = Worker(py_cfg, db)
        t0 = time.monotonic()

        def _trigger_sigterm() -> None:
            time.sleep(2.0)
            w.request_shutdown()

        trig = threading.Thread(target=_trigger_sigterm, daemon=True)
        trig.start()
        maybe_run_download_worker(py_cfg, db, w, last_poll_at=None)
        trig.join(timeout=2)
        elapsed = time.monotonic() - t0
        assert elapsed < 12.0
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, ERROR_MSG, RETRIES FROM tab_ftp_files ORDER BY FILE_ID DESC LIMIT 1"
            )
            st_sig, err_sig, ret_sig = cur.fetchone()
            assert st_sig == "FAILED"
            assert err_sig == "interrupted"
            assert int(ret_sig) == 0
            cur.close()
    finally:
        clear_alert_dedupe_cache()
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_soak_script_bounded_cycles_and_fault_recovery(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.soak_test import run_soak

    from tests.helpers import _cleanup_db, make_pipeline_cfg

    app_cfg = make_pipeline_cfg(tmp_path)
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


@pytest.mark.mysql_integration
def test_mysql_three_concurrent_workers_and_daemon_smoke(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    for i in range(1, 4):
        z = ftp_root / "incoming" / f"ONIX_CONC_{i:03d}.zip"
        with zipfile.ZipFile(z, "w") as zf:
            zf.writestr("001.add", f"ADD|ISBN|{i}\n")
            zf.writestr(
                "001.xml",
                '<?xml version="1.0"?><ONIXMessage release="3.0">'
                "<Header><Sender><SenderName>T</SenderName></Sender>"
                "<SentDateTime>20261217</SentDateTime></Header>"
                f"<Product><RecordReference>R{i}</RecordReference>"
                "<NotificationType>03</NotificationType></Product></ONIXMessage>",
            )
        ts = datetime.now(UTC).timestamp() - 300
        os.utime(z, (ts, ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=0,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(60140, 60160),
            use_ftps=False,
            cert_file=None,
            key_file=None,
        )
    )
    ftp_port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=ftp_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # 1. Three concurrent workers racing under global lock
        run_id, _ = create_automation_run(db)
        with FtpClient(app_cfg.ftp) as scan_fc:
            scan_res = scan_and_register(db, scan_fc, run_id=run_id, orch_cfg=app_cfg.orch)
            assert scan_res.newly_registered == 3

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT DISTINCT STATUS, FILE_STATUS FROM {TAB_FTP_FILES}")
            assert cur.fetchall() == [("SCHEDULED", "SCHEDULED")]
            cur.close()

        barrier = threading.Barrier(3)

        def _worker_run(idx: int) -> int:
            barrier.wait(timeout=5)
            w = Worker(app_cfg, db)
            w.lock_manager = LockManager(db, app_cfg.orch, worker_id=f"conc-worker-{idx}")
            with FtpClient(app_cfg.ftp) as fc:
                processed, _ = w.process_queued_files(run_id=run_id, ftp_client=fc)
            return processed

        with ThreadPoolExecutor(max_workers=3) as pool:
            counts = [f.result() for f in [pool.submit(_worker_run, i) for i in range(1, 4)]]
        assert sum(counts) == 3

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS = 'COMPLETED'")
            assert int(cur.fetchone()[0]) == 3
            cur.close()

        # 2. Real daemon subprocess starts cleanly and stops on terminate
        env = dict(os.environ)
        env.update(
            {
                "APP_ENV": "test",
                "ONIX_SKIP_DOTENV": "1",
                "PYTHONPATH": str(PROJECT_ROOT / "src"),
                "DB_HOST": app_cfg.db.host,
                "DB_PORT": str(app_cfg.db.port),
                "DB_NAME": app_cfg.db.database,
                "DB_USER": app_cfg.db.user,
                "DB_PASSWORD": app_cfg.db.password,
                "FTP_HOST": "127.0.0.1",
                "FTP_PORT": str(ftp_port),
                "FTP_USER": "onix",
                "FTP_PASSWORD": "onix_secret",
                "FTP_REMOTE_DIR": "/incoming",
                "STORAGE_DOWNLOAD_DIR": str(tmp_path / "dl2"),
                "STORAGE_EXTRACTED_DIR": str(tmp_path / "ext2"),
                "STORAGE_ARCHIVE_DIR": str(tmp_path / "arch2"),
                "STORAGE_LOG_DIR": str(tmp_path / "logs2"),
                "DOWNLOAD_POLL_INTERVAL_SECONDS": "1800",
            }
        )
        proc = subprocess.Popen(
            [sys.executable, "-m", "onix_automation.main", "daemon", "--interval", "2"],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(2.5)
        assert proc.poll() is None, proc.stderr.read() if proc.stderr else ""
        proc.terminate()
        rc = proc.wait(timeout=10)
        assert rc is not None
    finally:
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_reduced_schema_scan_worker_and_a6_size_preserved(tmp_path: Path) -> None:
    """Verify scan vs worker without RUN_REF, A6 SIZE intact, and update_logs via HISTORY_ID."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    import logging

    from onix_automation.main import get_status_snapshot, maybe_run_download_worker
    from onix_automation.sql_utils import split_sql_statements

    onix_logger = logging.getLogger("onix_automation")
    prev_level = onix_logger.level
    onix_logger.setLevel(logging.INFO)

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    z = ftp_root / "incoming" / "ONIX_RED_001.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("001.add", "ADD|ISBN|1\n")
        zf.writestr(
            "001.xml",
            '<?xml version="1.0"?><ONIXMessage release="3.0">'
            "<Header><Sender><SenderName>T</SenderName></Sender>"
            "<SentDateTime>20261217</SentDateTime></Header>"
            "<Product><RecordReference>R1</RecordReference>"
            "<NotificationType>03</NotificationType></Product></ONIXMessage>",
        )
    ts = datetime.now(UTC).timestamp() - 300
    os.utime(z, (ts, ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            0,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (60170, 60190),
            False,
            None,
            None,
        )
    )
    ftp_port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=ftp_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Create a scan row without RUN_REF / TIMEZONE / FAILED / FTP_ENTRIES / NOTIF_AT
        scan_id, scan_ref = create_automation_run(db)
        assert scan_ref == f"RUN-{scan_id}"
        with FtpClient(app_cfg.ftp) as fc:
            scan_res = scan_and_register(db, fc, run_id=scan_id, orch_cfg=app_cfg.orch)
        assert scan_res.newly_registered == 1

        # Download-worker poll creates zero worker-only tab_scan rows and processes the file
        maybe_run_download_worker(app_cfg, db, Worker(app_cfg, db), last_poll_at=None)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {TAB_SCAN}")
            assert int(cur.fetchone()[0]) == 1

            # Verify TAB_UPDATE_LOGS parent FILE_ID resolves cleanly via HISTORY_ID
            cur.execute(
                f"SELECT fh.FILE_ID, ul.COMPONENT, ul.STATUS FROM {TAB_UPDATE_LOGS} ul "
                f"JOIN {TAB_FILE_HISTORY} fh ON fh.HISTORY_ID = ul.HISTORY_ID"
            )
            ul_rows = cur.fetchall()
            assert len(ul_rows) >= 1 and all(r[0] is not None for r in ul_rows)
            cur.close()

        # Verify A6 artifact-size report still returns byte SIZE > 0
        report_stmts = split_sql_statements(
            (PROJECT_ROOT / "db" / "queries" / "manager_report.sql").read_text(encoding="utf-8")
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(report_stmts[5])  # A6
            a6_rows = cur.fetchall()
            assert len(a6_rows) >= 1
            assert all(int(r[6]) > 0 for r in a6_rows)
            cur.close()

        snap = get_status_snapshot(db)
        assert snap["last_run"] is not None
        assert snap["last_run"]["run_reference"] == f"RUN-{scan_id}"
        assert snap["last_run"]["files_completed"] == 1
        assert snap["last_run"]["files_failed"] == 0
    finally:
        onix_logger.setLevel(prev_level)
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_low_disk_concurrent_attempts_and_cross_day(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = make_pipeline_cfg(tmp_path)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 1. Low disk space -> RetryableError
        ctx_disk = StepContext(
            app_cfg=app_cfg,
            db=db,
            lock_manager=MagicMock(spec=LockManager),
            ftp_client=MagicMock(),
            run_id=1,
            process_id=1,
            file_id=1,
            fencing_token=1,
            remote_file_name="a.zip",
            remote_file_path="/incoming/a.zip",
            expected_file_size=10_000_000,
            existing_checksum=None,
            lock_lost_event=threading.Event(),
        )
        with (
            patch("onix_automation.steps.download.shutil.disk_usage") as mock_du,
            pytest.raises(RetryableError, match="Insufficient disk space"),
        ):
            mock_du.return_value = shutil._ntuple_diskusage(100, 50, 50)
            run_download(ctx_disk)

        # 2. Concurrent serialized attempt creation + cross-day run counters
        run1_id, _ = create_automation_run(db)
        run2_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/day1.zip', 100, 'SCHEDULED', 'RUNNING', 0, 3, %s)",
                (run1_id, "y" * 64),
            )
            fid = int(cur.lastrowid)
            pid = fid
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = 'w-conc', "
                "FENCE_TOKEN = FENCE_TOKEN + 1, "
                "LOCKED_AT = UTC_TIMESTAMP(), HEARTBEAT_AT = UTC_TIMESTAMP() "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                (fid,),
            )
            cur.execute(
                "SELECT FENCE_TOKEN FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            token = int(cur.fetchone()[0])
            # Day 1 events: DISCOVERED + QUEUED; Day 2 event: COMPLETED
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, STARTED_AT) "
                "VALUES (%s, %s, 'EVENT', 'DISCOVERED', UTC_TIMESTAMP()), "
                "(%s, %s, 'EVENT', 'QUEUED', UTC_TIMESTAMP()), "
                "(%s, %s, 'EVENT', 'COMPLETED', UTC_TIMESTAMP())",
                (fid, run1_id, fid, run1_id, fid, run2_id),
            )
            conn.commit()
            cur.close()

        lm = LockManager(db, app_cfg.orch, worker_id="w-conc")
        ctx_att = StepContext(
            app_cfg=app_cfg,
            db=db,
            lock_manager=lm,
            ftp_client=None,
            run_id=run1_id,
            process_id=pid,
            file_id=fid,
            fencing_token=token,
            remote_file_name="day1.zip",
            remote_file_path="/incoming/day1.zip",
            expected_file_size=100,
            existing_checksum=None,
            lock_lost_event=threading.Event(),
        )
        barrier = threading.Barrier(2)

        def _make_att() -> int:
            barrier.wait(timeout=5)
            return _create_serialized_attempt(ctx_att, "DOWNLOAD")

        with ThreadPoolExecutor(max_workers=2) as pool:
            a1 = pool.submit(_make_att)
            a2 = pool.submit(_make_att)
            ids = [a1.result(), a2.result()]
        assert len(set(ids)) == 2

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT ATTEMPT_NO FROM tab_file_history "
                "WHERE FILE_ID = %s AND KIND = 'STEP' AND NAME = 'DOWNLOAD' "
                "ORDER BY ATTEMPT_NO ASC",
                (fid,),
            )
            assert [r[0] for r in cur.fetchall()] == [1, 2]
            cur.close()

        s_day1 = recompute_run_counters(db, run1_id)
        s_day2 = recompute_run_counters(db, run2_id)
        assert (s_day1.files_discovered, s_day1.files_queued, s_day1.files_completed) == (1, 1, 0)
        assert (s_day2.files_discovered, s_day2.files_queued, s_day2.files_completed) == (0, 0, 1)

        # 3. init-db refuses non-empty already-initialized DB
        mig_cfg = DbConfig(
            host=app_cfg.db.host,
            port=app_cfg.db.port,
            database=app_cfg.db.database,
            user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
            password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
            pool_size=2,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
        )
        with pytest.raises(SchemaInitError, match="non-empty database"):
            init_database(mig_cfg)
    finally:
        _cleanup_db(db)


@pytest.mark.slow
@pytest.mark.mysql_integration
def test_mysql_real_onix_sizes_and_single_component_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """~112 MB .add.zip and ~96 MB .upd.zip reach COMPLETED with 0 retries under defaults."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    add_payload = _make_pseudo_random_onix_bytes(115_000_000, seed=101)
    upd_payload = _make_pseudo_random_onix_bytes(98_000_000, seed=202)

    add_zip = incoming / "760725_15689_20261120_00000.add.zip"
    with zipfile.ZipFile(add_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("760725_15689_20261120_00000.add", add_payload)

    upd_zip = incoming / "760725_15689_20261120_00000.upd.zip"
    with zipfile.ZipFile(upd_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("760725_15689_20261120_00000.upd", upd_payload)

    port = _free_port()
    server = build_ftp_server(
        make_pipeline_cfg(tmp_path, ftp_port=port).ftp
        and __import__("onix_automation.config", fromlist=["DummyFtpConfig"]).DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31500, 31520),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    # Use default ZipValidationConfig & ComponentConfig from env
    for k in (
        "MAX_FILE_BYTES",
        "MAX_UNCOMPRESSED_BYTES",
        "REQUIRE_ITEMS_PER_COMPONENT",
        "ITEM_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(k, raising=False)
    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    app_cfg = type(base_cfg)(
        db=base_cfg.db,
        ftp=base_cfg.ftp,
        orch=OrchestratorConfig(
            max_retries=3,
            backoff_base=1,
            backoff_cap=5,
            lease_timeout_seconds=300,
            heartbeat_seconds=30,
            heartbeat_fail_limit_seconds=90,
            stable_check_seconds=0,
            stable_age_seconds=0,
            ordering_mode="skip_blocked",
        ),
        storage=base_cfg.storage,
        zip_val=ZipValidationConfig.from_env(),
        components=ComponentConfig.from_env(),
        ops=base_cfg.ops,
        business_db=None,
    )
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 2
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, RETRIES "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            rows = cur.fetchall()
            assert len(rows) == 2
            for _name, status, retries in rows:
                assert status == "COMPLETED"
                assert retries == 0
            cur.close()

        archives = list(app_cfg.storage.archive_dir.glob("*.zip"))
        assert len(archives) == 2
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_automation_runs_never_left_running_on_failure_or_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FTP-down run-once marks run FAILED with error_message; startup cleans orphan RUNNING runs."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    dead_port = _free_port()
    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=dead_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 1. FTP down during CLI run-once -> run must be FAILED, not stuck RUNNING
        monkeypatch.setenv("DB_HOST", app_cfg.db.host)
        monkeypatch.setenv("DB_PORT", str(app_cfg.db.port))
        monkeypatch.setenv("DB_NAME", app_cfg.db.database)
        monkeypatch.setenv("DB_USER", app_cfg.db.user)
        monkeypatch.setenv("DB_PASSWORD", app_cfg.db.password)
        monkeypatch.setenv("FTP_HOST", "127.0.0.1")
        monkeypatch.setenv("FTP_PORT", str(dead_port))
        monkeypatch.setenv("FTP_USER", "onix")
        monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
        monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
        monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(app_cfg.storage.download_dir))
        monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(app_cfg.storage.extracted_dir))
        monkeypatch.setenv("ARCHIVE_DIR", str(app_cfg.storage.archive_dir))
        monkeypatch.setenv("LOG_DIR", str(app_cfg.storage.log_dir))

        rc = cli_main(["run-once"])
        assert rc == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, COMPLETED_AT, ERROR_MSG "
                "FROM tab_scan ORDER BY RUN_ID DESC LIMIT 1"
            )
            status, completed_at, err_msg = cur.fetchone()
            assert status == "FAILED"
            assert completed_at is not None
            assert err_msg is not None and "FTP" in err_msg

            # 2. Simulate an old orphaned RUNNING run (e.g. kill -9)
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) "
                "VALUES ('RUNNING', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 60 MINUTE))"
            )
            orphan_run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        from onix_automation.worker import cleanup_orphaned_runs

        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned >= 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, COMPLETED_AT, ERROR_MSG FROM tab_scan WHERE RUN_ID = %s",
                (orphan_run_id,),
            )
            st, comp, msg = cur.fetchone()
            assert st == "FAILED"
            assert comp is not None
            assert msg == "orphaned by crash/restart"
            cur.close()
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_ftp_down_3_cycles_no_stuck_running(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    dead_port = _free_port()
    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=dead_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        for _ in range(3):
            run_id, run_ref = create_automation_run(db)
            with pytest.raises(RetryableError):
                Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        counts = _print_run_status_counts(db, "FTP_DOWN_3_CYCLES")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 3
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_blip_during_processing_no_stuck_running(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.errors import DatabaseError

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True)
    port = _free_port()
    server = build_ftp_server(
        __import__("onix_automation.config", fromlist=["DummyFtpConfig"]).DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31561, 31580),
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
        run_id, run_ref = create_automation_run(db)
        with (
            patch(
                "onix_automation.worker.scan_and_register",
                side_effect=DatabaseError("Lost connection to MySQL server during query"),
            ),
            pytest.raises(DatabaseError),
        ):
            Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        counts = _print_run_status_counts(db, "MYSQL_BLIP")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 1
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_hard_kill_then_restart_cleans_orphan_running(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.worker import cleanup_orphaned_runs

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        env = dict(os.environ)
        env.update(
            {
                "ONIX_SKIP_DOTENV": "1",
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
            "from onix_automation.config import DbConfig; "
            "from onix_automation.db import DatabaseManager; "
            "from onix_automation.scanner import create_automation_run; "
            "db = DatabaseManager(DbConfig.from_env()); "
            "create_automation_run(db); "
            "time.sleep(30)"
        )
        proc = subprocess.Popen([sys.executable, "-c", script], env=env)
        try:
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute("SELECT COUNT(*) FROM tab_scan WHERE STATUS = 'RUNNING'")
                    cnt = int(cur.fetchone()[0])
                    cur.close()
                if cnt >= 1:
                    break
                time.sleep(0.1)
            assert cnt == 1
        finally:
            proc.kill()
            proc.wait(timeout=5)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_scan " "SET STARTED_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 30 MINUTE)"
            )
            conn.commit()
            cur.close()

        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned == 1
        counts = _print_run_status_counts(db, "HARD_KILL_RESTART")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 1
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_two_concurrent_daemons_live_lock_not_marked_failed(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.events import record_event
    from onix_automation.lock import LockManager
    from onix_automation.worker import cleanup_orphaned_runs

    app_cfg = make_pipeline_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Daemon 1 starts a long-running job (>20 min old) and holds live ONIX_GLOBAL_LOCK
        run1_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, "
                "FOUND_AT, FILE_STATUS, STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/long.zip', 100, UTC_TIMESTAMP(), "
                "'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (run1_id, "a" * 64),
            )
            fid = int(cur.lastrowid)
            conn.commit()
            cur.close()

        acq = LockManager(db, app_cfg.orch, worker_id="daemon-1").acquire_and_pick(run_id=run1_id)
        assert acq is not None

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_scan "
                "SET STARTED_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 30 MINUTE) "
                "WHERE RUN_ID = %s",
                (run1_id,),
            )
            record_event(
                cur,
                file_id=fid,
                process_id=acq.process_id,
                run_id=run1_id,
                event_type="STEP_STARTED",
                event_message="long running parse",
            )
            conn.commit()
            cur.close()

        # Daemon 2 starts up and runs cleanup_orphaned_runs -> MUST NOT mark daemon 1's run FAILED
        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_scan WHERE RUN_ID = %s", (run1_id,))
            assert cur.fetchone()[0] == "RUNNING"
            cur.close()
    finally:
        _cleanup_db(db)
