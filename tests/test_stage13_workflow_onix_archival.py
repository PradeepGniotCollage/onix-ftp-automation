"""Stage 13 tests: 30-min download worker, ONIX .add/.upd XML validation, archival, and E2E."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.config import (
    AppConfig,
    ComponentConfig,
    DbConfig,
    DummyFtpConfig,
    EmailConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    ScanScheduleConfig,
    StorageConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.lock import LockManager
from onix_automation.main import _DOWNLOAD_WORKER_LOCK, maybe_run_download_worker
from onix_automation.scanner import create_automation_run
from onix_automation.steps import StepContext
from onix_automation.steps.onix_validate import identify_and_validate_onix_zip
from onix_automation.worker import Worker

_VALID_ONIX_30 = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">\n'
    "  <Header><Sender><SenderName>Bookswagon</SenderName></Sender></Header>\n"
    "  <Product><RecordReference>BOOK-001</RecordReference></Product>\n"
    "</ONIXMessage>\n"
)

_VALID_ONIX_21_SHORT = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXmessage release="2.1">\n'
    "  <header><m174>Bookswagon</m174></header>\n"
    "  <product><a001>BOOK-002</a001></product>\n"
    "</ONIXmessage>\n"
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
            migration_lock_timeout=5,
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


def _cleanup_db(db: DatabaseManager) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL, LAST_LOOP_AT = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL, LAST_LOOP_AT = NULL "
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


# ---------------------------------------------------------------------------
# 1. Download Worker 30-Minute Polling & Untouched ZIP Validation Check
# ---------------------------------------------------------------------------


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


def test_zip_validate_source_untouched() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    res = subprocess.run(
        [
            "git",
            "-C",
            str(repo_root),
            "diff",
            "--ignore-space-at-eol",
            "--stat",
            "src/onix_automation/steps/zip_validate.py",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert res.stdout.strip() == ""


# ---------------------------------------------------------------------------
# 2. ONIX .add / .upd Identification & XML Validation Tests
# ---------------------------------------------------------------------------


def test_onix_validate_accepts_valid_add_upd_and_multiple_files(tmp_path: Path) -> None:
    zp = tmp_path / "valid_onix.zip"
    with zipfile.ZipFile(zp, "w") as zf:
        zf.writestr("batch/items.add", _VALID_ONIX_30)
        zf.writestr("batch/delta.upd", _VALID_ONIX_21_SHORT)

    rep = identify_and_validate_onix_zip(zp, max_uncompressed_bytes=10_000_000)
    assert len(rep.files) == 2
    assert rep.files[0].kind == "ADD" and rep.files[0].onix_version == "3.0"
    assert rep.files[1].kind == "UPD" and rep.files[1].onix_version == "2.1"


@pytest.mark.parametrize(
    ("filename", "payload", "expected_msg"),
    [
        ("bad.add", "<ONIXMessage><Product></ONIXMessage>", "Malformed XML"),
        ("not_onix.upd", "<html><body>hello</body></html>", "not valid ONIX XML"),
        (
            "wrong_ns.add",
            '<ONIXMessage xmlns="http://example.com/other"><Product/></ONIXMessage>',
            "non-ONIX XML namespace",
        ),
        (
            "xxe.add",
            '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "1">]>'
            "<ONIXMessage><Product/></ONIXMessage>",
            "DOCTYPE/ENTITY",
        ),
        ("no_products.upd", '<ONIXMessage release="3.0"><Header/></ONIXMessage>', "0 <Product>"),
        ("other_only.xml", _VALID_ONIX_30, "No .add or .upd ONIX files"),
    ],
)
def test_onix_validate_rejects_invalid_and_non_onix_files(
    tmp_path: Path,
    filename: str,
    payload: str,
    expected_msg: str,
) -> None:
    zp = tmp_path / "invalid.zip"
    with zipfile.ZipFile(zp, "w") as zf:
        zf.writestr(filename, payload)

    with pytest.raises(NonRetryableError, match=expected_msg):
        identify_and_validate_onix_zip(zp, max_uncompressed_bytes=10_000_000)


# ---------------------------------------------------------------------------
# 3. Archival Collision-Safety & Failure Preservation Tests
# ---------------------------------------------------------------------------


def test_archive_local_zip_collision_safe_and_failure_blocks_complete(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    cfg.storage.download_dir.mkdir(parents=True)
    cfg.storage.archive_dir.mkdir(parents=True)

    # Pre-existing archive with same filename must NOT be overwritten
    existing = cfg.storage.archive_dir / "1_ONIX_001.zip"
    existing.write_bytes(b"ORIGINAL_ARCHIVE")

    src = cfg.storage.download_dir / "1_ONIX_001.zip"
    src.write_bytes(b"NEW_ZIP")

    worker = Worker(cfg, MagicMock())
    ctx = StepContext(
        app_cfg=cfg,
        db=MagicMock(),
        lock_manager=MagicMock(),
        run_id=1,
        process_id=1,
        file_id=1,
        remote_file_name="ONIX_001.zip",
        remote_file_path="/incoming/ONIX_001.zip",
        expected_file_size=7,
        fencing_token=1,
        ftp_client=None,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=src,
    )
    archived = worker._archive_local_zip(ctx)
    assert archived is not None and archived != existing
    assert existing.read_bytes() == b"ORIGINAL_ARCHIVE"
    assert archived.read_bytes() == b"NEW_ZIP"
    assert not src.exists()

    # Missing source and no existing archive -> RetryableError
    ctx_missing = StepContext(
        app_cfg=cfg,
        db=MagicMock(),
        lock_manager=MagicMock(),
        run_id=1,
        process_id=2,
        file_id=2,
        remote_file_name="MISSING.zip",
        remote_file_path="/incoming/MISSING.zip",
        expected_file_size=7,
        fencing_token=1,
        ftp_client=None,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=cfg.storage.download_dir / "2_MISSING.zip",
    )
    with pytest.raises(RetryableError, match="missing before archival"):
        worker._archive_local_zip(ctx_missing)


# ---------------------------------------------------------------------------
# 4. Real MySQL 8 + Real pyftpdlib FTP + External CLI Adapter E2E Sequential Test
# ---------------------------------------------------------------------------


@pytest.mark.mysql_integration
def test_mysql_e2e_sequential_onix_validation_cli_adapter_and_archival(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.dummy_ftp_server import build_ftp_server

    # External CLI parser script simulating real ONIX extraction + business DB confirmation
    parser_script = tmp_path / "ext_onix_cli.py"
    marker_log = tmp_path / "ext_calls.log"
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

    for idx, fname in enumerate(("ONIX_001.zip", "ONIX_002.zip"), start=1):
        p = incoming / fname
        with zipfile.ZipFile(p, "w") as zf:
            zf.writestr("items.add", _VALID_ONIX_30.replace("BOOK-001", f"BOOK-00{idx}"))
            zf.writestr("delta.upd", _VALID_ONIX_21_SHORT.replace("BOOK-002", f"UPD-00{idx}"))
        old_ts = time.time() - 120
        os.utime(p, (old_ts, old_ts))

    # Third ZIP with non-ONIX .add content -> must fail ONIX validation & stay HOLD
    bad_p = incoming / "ONIX_003.zip"
    with zipfile.ZipFile(bad_p, "w") as zf:
        zf.writestr("bad.add", "<html><not_onix/></html>")
    old_ts = time.time() - 120
    os.utime(bad_p, (old_ts, old_ts))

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
        passive_ports=(31600, 31620),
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
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        worker = Worker(cfg, db)
        summary = worker.run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_completed == 2
        assert summary.files_failed == 1

        # Verify ONIX_001.zip and ONIX_002.zip archived and ONIX_003.zip preserved in downloads
        archived_files = list(cfg.storage.archive_dir.glob("*.zip"))
        assert len(archived_files) == 2
        dl_files = list(cfg.storage.download_dir.glob("*.zip"))
        assert len(dl_files) == 1 and "ONIX_003.zip" in dl_files[0].name

        # Verify external CLI was invoked only for the 2 valid ZIPs (not ONIX_003.zip)
        calls = marker_log.read_text(encoding="utf-8").splitlines()
        assert len(calls) == 4  # 2 ZIPs x (1 .add + 1 .upd)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            assert cur.fetchall() == [
                ("ONIX_001.zip", "COMPLETED"),
                ("ONIX_002.zip", "COMPLETED"),
                ("ONIX_003.zip", "HOLD"),
            ]
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_items " "WHERE KIND = 'SOURCE_ZIP' AND PATH LIKE %s",
                (f"%{cfg.storage.archive_dir.name}%",),
            )
            assert int(cur.fetchone()[0]) == 2
            cur.close()

        # Verify sequential lock: while ONIX_GLOBAL_LOCK is held, second worker cannot pick
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'LOCKED', "
                "worker_id = 'busy', heartbeat_at = UTC_TIMESTAMP(), locked_at = UTC_TIMESTAMP() "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()
        lm = LockManager(db, cfg.orch, worker_id="other")
        assert lm.acquire_and_pick(run_id=run_id) is None
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# 5. Crash Recovery Tests (Pre-Archive, Post-Archive, Checksum Mismatch)
# ---------------------------------------------------------------------------


def test_recovery_unit_cases_before_archive_in_archive_mismatch_and_missing(
    tmp_path: Path,
) -> None:
    """Verify _needs_full_restart_from_download across all archive/download states."""
    from onix_automation.steps import sha256_file
    from onix_automation.worker import _needs_full_restart_from_download

    cfg = _make_cfg(tmp_path)
    cfg.storage.download_dir.mkdir(parents=True)
    cfg.storage.archive_dir.mkdir(parents=True)
    cfg.storage.extracted_dir.mkdir(parents=True)

    payload = b"VALID_ONIX_ZIP_BYTES"
    dl_zip = cfg.storage.download_dir / "1_ONIX_001.zip"
    dl_zip.write_bytes(payload)
    good_sha = sha256_file(dl_zip)

    # Prepare extracted item so EXTRACT check passes when file is in download_dir
    ext_dir = cfg.storage.extracted_dir / "1"
    ext_dir.mkdir(parents=True)
    (ext_dir / "items.add").write_text(_VALID_ONIX_30, encoding="utf-8")

    db_mock = MagicMock()
    db_mock.run_with_retry.side_effect = [
        ["items.add"],  # check_extracted_paths
        (good_sha, []),  # load_source_zip_artifact
        (good_sha, []),  # load_source_zip_artifact
        (good_sha, []),  # load_source_zip_artifact
        (good_sha, []),  # load_source_zip_artifact
    ]

    all_steps = {"DOWNLOAD", "ZIP_VALIDATE", "EXTRACT", "CODE_UPDATER", "ONIX_ENGINE", "VERIFY"}

    # 1. Crash after VERIFY before archive (ZIP still in download_dir)
    ctx1 = StepContext(
        app_cfg=cfg,
        db=db_mock,
        lock_manager=MagicMock(),
        run_id=1,
        process_id=1,
        file_id=1,
        remote_file_name="ONIX_001.zip",
        remote_file_path="/incoming/ONIX_001.zip",
        expected_file_size=len(payload),
        fencing_token=1,
        ftp_client=None,
        existing_checksum=good_sha,
        lock_lost_event=threading.Event(),
    )
    assert _needs_full_restart_from_download(ctx1, all_steps) is False
    assert ctx1.local_zip_path == dl_zip

    # 2. Restart with ZIP already in archive_dir (collision-suffixed) and VERIFY=SUCCESS
    dl_zip.unlink()
    arch_zip = cfg.storage.archive_dir / "1_ONIX_001__deadbeef.zip"
    arch_zip.write_bytes(payload)
    assert _needs_full_restart_from_download(ctx1, all_steps) is False
    assert ctx1.local_zip_path == arch_zip

    # 3. Archive exists but checksum does NOT match -> must force full restart
    arch_zip.write_bytes(b"TAMPERED_OR_WRONG_ZIP")
    assert _needs_full_restart_from_download(ctx1, all_steps) is True

    # 4. Archive missing and download file missing -> must force full restart
    arch_zip.unlink()
    assert _needs_full_restart_from_download(ctx1, all_steps) is True


@pytest.mark.mysql_integration
def test_mysql_crash_after_archive_before_completed_no_reextraction(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Crash after archive before COMPLETED resumes straight to COMPLETED without re-extraction."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.dummy_ftp_server import build_ftp_server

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
