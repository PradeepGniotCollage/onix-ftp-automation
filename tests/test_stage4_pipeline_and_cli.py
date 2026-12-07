"""Stage 4 tests: adapters, ZIP_VALIDATE, EXTRACT, item resume, VERIFY, CLI, and cleanup."""

from __future__ import annotations

import os
import socket
import threading
import time
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server
from scripts.generate_dummy_files import generate_dummy_files

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
    compute_idempotency_key,
)
from onix_automation.adapters.cli import parse_cli_json_output
from onix_automation.alerts import send_alert_webhook
from onix_automation.cleanup import run_cleanup
from onix_automation.config import (
    AppConfig,
    ComponentConfig,
    DbConfig,
    DummyFtpConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    StorageConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import ConfigError, NonRetryableError
from onix_automation.main import (
    evaluate_healthcheck,
    requeue_hold_file,
    skip_hold_file,
)
from onix_automation.main import (
    main as cli_main,
)
from onix_automation.scanner import create_automation_run
from onix_automation.steps.extract import (
    classify_item,
    publish_staging_with_rollback,
    recover_extract_dirs,
)
from onix_automation.steps.zip_validate import normalize_zip_entry_path, validate_zip_archive
from onix_automation.worker import Worker


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_app_cfg(
    tmp_path: Path,
    *,
    ftp_port: int = 2121,
    ordering_mode: str = "skip_blocked",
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
            pool_size=5,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
            migration_lock_timeout=5,
        ),
        ftp=FtpConfig(
            host="127.0.0.1",
            port=ftp_port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=True,
            tls_ca_file=None,
            timeout=10,
            time_source="auto",
            list_timezone="UTC",
        ),
        orch=OrchestratorConfig(
            max_retries=3,
            backoff_base=60,
            backoff_cap=3600,
            lease_timeout_seconds=300,
            heartbeat_seconds=30,
            heartbeat_fail_limit_seconds=90,
            stable_check_seconds=0,
            stable_age_seconds=10,
            ordering_mode=ordering_mode,
        ),
        storage=StorageConfig(
            download_dir=tmp_path / "downloads",
            extracted_dir=tmp_path / "extracted",
            archive_dir=tmp_path / "archive",
            log_dir=tmp_path / "logs",
            min_free_disk_bytes=1024,
        ),
        zip_val=ZipValidationConfig(
            max_file_bytes=104857600,
            max_path_length=512,
            max_name_length=255,
            max_zip_entries=5000,
            max_uncompressed_bytes=536870912,
            max_compression_ratio=100.0,
            min_ratio_check_bytes=1048576,
        ),
        components=ComponentConfig(
            dd_file_patterns=("*.dd", "*_dd.xml", "*_dd.txt"),
            upd_file_patterns=("*.upd", "*_upd.xml", "*_upd.txt"),
            expected_item_types=("ADD", "XML", "DD", "UPD"),
            code_updater_adapter=cu_adapter,
            onix_engine_adapter=oe_adapter,
            code_updater_item_types=("ADD",),
            onix_engine_item_types=("XML", "DD", "UPD"),
            require_items_per_component=True,
            item_timeout_seconds=30,
            item_level_resume=True,
            stop_on_item_failure=True,
            allow_partial=False,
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
        ),
        business_db=None,
    )


def _cleanup_db(db: DatabaseManager) -> None:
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


def test_component_config_rejects_overlapping_item_types(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CODE_UPDATER_ITEM_TYPES", "ADD,XML")
    monkeypatch.setenv("ONIX_ENGINE_ITEM_TYPES", "XML,DD,UPD")
    with pytest.raises(ConfigError, match="must NOT overlap"):
        ComponentConfig.from_env()


def test_idempotency_key_stability() -> None:
    k1 = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="ONIX_ENGINE",
    )
    k2 = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="ONIX_ENGINE",
    )
    k_other = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="CODE_UPDATER",
    )
    assert k1 == k2 and len(k1) == 64 and k1 != k_other


def test_zip_validate_rejects_all_malicious_and_corrupt_cases(tmp_path: Path) -> None:
    incoming = tmp_path / "incoming"
    generate_dummy_files(incoming, clean=True)
    zcfg = ZipValidationConfig(
        max_file_bytes=104857600,
        max_path_length=512,
        max_name_length=255,
        max_zip_entries=5000,
        max_uncompressed_bytes=536870912,
        max_compression_ratio=100.0,
        min_ratio_check_bytes=1048576,
    )

    entries = validate_zip_archive(incoming / "ONIX_Daily_001.zip", zcfg)
    assert len(entries) == 4

    bad_zips = [
        "corrupt_bad.zip",
        "zip_slip_traversal.zip",
        "backslash_traversal.zip",
        "symlink_entry.zip",
        "duplicate_entries.zip",
        "normalized_collision.zip",
        "encrypted_entry.zip",
        "zip_bomb_like.zip",
    ]
    for name in bad_zips:
        with pytest.raises(NonRetryableError):
            validate_zip_archive(incoming / name, zcfg)

    for bad_path in ("//server/share/a.xml", "C:a.xml", "sub/CON.xml", "a/...", "/abs.xml"):
        with pytest.raises(NonRetryableError):
            normalize_zip_entry_path(bad_path)

    # Empty ZIP rejected
    empty_zip = tmp_path / "empty.zip"
    with zipfile.ZipFile(empty_zip, "w"):
        pass
    with pytest.raises(NonRetryableError, match="Empty ZIP"):
        validate_zip_archive(empty_zip, zcfg)


def test_classifier_priority_and_cli_json_validation() -> None:
    dd = ("*.dd", "*_dd.xml")
    upd = ("*.upd", "*_upd.xml")
    assert classify_item("sub/ONIX_001.dd", dd_patterns=dd, upd_patterns=upd) == "DD"
    assert classify_item("sub/ONIX_dd.xml", dd_patterns=dd, upd_patterns=upd) == "DD"
    assert classify_item("sub/ONIX_upd.xml", dd_patterns=dd, upd_patterns=upd) == "UPD"
    assert classify_item("codes.ADD", dd_patterns=dd, upd_patterns=upd) == "ADD"
    assert classify_item("book.xml", dd_patterns=dd, upd_patterns=upd) == "XML"
    assert classify_item("readme.txt", dd_patterns=dd, upd_patterns=upd) == "OTHER"

    ok = parse_cli_json_output(
        '{"status":"SUCCESS","counts":[{"target_table":"t1","inserted":2,"updated":1,"skipped":0}],"records_processed":3}'
    )
    assert ok.status == "SUCCESS" and ok.records_processed == 3 and len(ok.counts or []) == 1

    bad = parse_cli_json_output("not-json")
    assert bad.status == "FAILED"


def test_extract_backup_rollback_and_recovery(tmp_path: Path) -> None:
    ext_root = tmp_path / "extracted"
    ext_root.mkdir()
    target = ext_root / "42"
    target.mkdir()
    (target / "old.xml").write_text("old", encoding="utf-8")

    # Simulate crash after target -> .old before staging -> target
    old_dir = ext_root / "42.old-abc123"
    target.replace(old_dir)
    staging = ext_root / "42.staging-xyz789"
    staging.mkdir()
    recover_extract_dirs(ext_root, 42)
    assert (target / "old.xml").exists()
    assert not staging.exists()
    assert not old_dir.exists()

    # Rollback on publish failure
    staging2 = ext_root / "42.staging-fail"
    staging2.mkdir()
    with (
        patch.object(Path, "replace", side_effect=[None, OSError("rename failed"), None]),
        pytest.raises(Exception, match="Failed to publish"),
    ):
        publish_staging_with_rollback(staging_dir=staging2, target_dir=target, file_id=42)


def test_alert_webhook_and_cli_config_error_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    assert (
        send_alert_webhook(
            None,
            event_type="MOVED_TO_HOLD",
            file_id=1,
            file_name="a.zip",
            error_summary="err",
        )
        is False
    )
    with patch("urllib.request.urlopen", side_effect=OSError("network down")):
        assert (
            send_alert_webhook(
                "http://127.0.0.1:9/hook",
                event_type="MOVED_TO_HOLD",
                file_id=1,
                file_name="a.zip",
                error_summary="err",
            )
            is False
        )

    monkeypatch.delenv("DB_HOST", raising=False)
    assert cli_main(["run-once"]) == 2


# Helper adapter classes for Stage 4 MySQL integration tests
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

    def process_item(self, ctx: ItemContext) -> ItemResult:
        if InterruptingOnixAdapter.worker_ref is not None:
            InterruptingOnixAdapter.worker_ref.request_shutdown()
        return ItemResult(status="SUCCESS", counts=[], records_processed=0)


@pytest.mark.mysql_integration
def test_mysql_stage4_happy_path_duplicate_and_corrupt_hold(tmp_path: Path) -> None:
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

    app_cfg = _make_app_cfg(tmp_path, ftp_port=port)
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
                "SELECT fr.remote_file_name, fr.file_status, pm.process_status "
                "FROM ftp_file_registry fr JOIN process_manager pm ON pm.file_id = fr.file_id "
                "ORDER BY fr.file_id ASC"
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
def test_mysql_stage4_item_resume_missing_extract_and_verify(tmp_path: Path) -> None:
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
    app_cfg = _make_app_cfg(tmp_path, ftp_port=port, oe_adapter=oe_path)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # Run 1: fails on ONIX_001.dd after completing onix_001.xml
        run1_id, run1_ref = create_automation_run(db)
        worker = Worker(app_cfg, db)
        s1 = worker.run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Make next_retry_at due immediately and run again (item-level resume!)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE process_manager SET next_retry_at = UTC_TIMESTAMP()")
            cur.execute("SELECT file_id FROM ftp_file_registry LIMIT 1")
            fid = int(cur.fetchone()[0])
            cur.execute("SELECT item_id FROM extracted_file_items ORDER BY item_id ASC")
            item_ids_before = [int(r[0]) for r in cur.fetchall()]
            conn.commit()
            cur.close()

        run2_id, run2_ref = create_automation_run(db)
        s2 = worker.run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT item_id FROM extracted_file_items ORDER BY item_id ASC")
            assert [int(r[0]) for r in cur.fetchall()] == item_ids_before

            # Now simulate missing extracted dir -> force restart from DOWNLOAD on requeue
            cur.execute(
                "UPDATE process_manager SET process_status = 'HOLD' WHERE file_id = %s",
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
                "SELECT step_status FROM process_step_attempts "
                "WHERE step_name = 'DOWNLOAD' ORDER BY attempt_number DESC LIMIT 1"
            )
            assert cur.fetchone()[0] == "SUCCESS"
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_stage4_requeue_skip_cleanup_healthcheck_and_sigterm(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _make_app_cfg(tmp_path, ordering_mode="strict")
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'hold_me.zip', '/incoming/hold_me.zip', 100, 'FAILED', %s)",
                (run_id, "h" * 64),
            )
            f_hold = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'HOLD', 3, 3)",
                (f_hold,),
            )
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
            cfg_int = _make_app_cfg(tmp_path / "int", ftp_port=port, oe_adapter=int_path)
            worker = Worker(cfg_int, db)
            InterruptingOnixAdapter.worker_ref = worker
            r2_id, r2_ref = create_automation_run(db)
            summary = worker.run_once(run_id=r2_id, run_reference=r2_ref)
            assert summary.interrupted is True

            with db.connection() as conn:
                cur = conn.cursor()
                cur.execute(
                    "SELECT process_status, retry_count, next_retry_at "
                    "FROM process_manager WHERE file_id <> %s",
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


def test_verify_rejects_when_latest_non_skipped_attempt_is_failed(tmp_path: Path) -> None:
    from onix_automation.errors import RetryableError
    from onix_automation.lock import LockManager
    from onix_automation.steps import StepContext
    from onix_automation.steps.verify import run_verify

    app_cfg = _make_app_cfg(tmp_path)
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur
    # DOWNLOAD -> SUCCESS, ZIP_VALIDATE -> FAILED (even if an older attempt succeeded)
    cur.fetchone.side_effect = [("SUCCESS",), ("FAILED",)]

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, operation_name="": fn(conn)
    lock_mgr = MagicMock(spec=LockManager)

    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="a.zip",
        remote_file_path="/incoming/a.zip",
        expected_file_size=100,
        existing_checksum="abc",
        lock_lost_event=threading.Event(),
    )

    with pytest.raises(RetryableError, match="ZIP_VALIDATE latest non-SKIPPED status is FAILED"):
        run_verify(ctx)


def test_extract_bounded_copy_rejects_oversized_stream() -> None:
    import io

    from onix_automation.steps.extract import _copy_bounded

    src = io.BytesIO(b"A" * 2048)
    dst = io.BytesIO()
    with pytest.raises(NonRetryableError, match="MAX_FILE_BYTES"):
        _copy_bounded(
            src,
            dst,
            entry_name="crafted.xml",
            max_file_bytes=1024,
            max_remaining_total=10000,
        )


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


@pytest.mark.mysql_integration
def test_mysql_stage4_healthcheck_null_retry_and_extract_no_dup_xml(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.steps import StepContext
    from onix_automation.steps.extract import run_extract

    app_cfg = _make_app_cfg(tmp_path, ordering_mode="strict")
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'null_retry.zip', '/incoming/null_retry.zip', 100, 'QUEUED', %s)",
                (run_id, "z" * 64),
            )
            fid = int(cur.lastrowid)
            # FAILED with next_retry_at=NULL (must warn 1, NOT crash with TypeError -> 2)
            cur.execute(
                "INSERT INTO process_manager "
                "(file_id, process_status, retry_count, max_retries, next_retry_at) "
                "VALUES (%s, 'FAILED', 1, 3, NULL)",
                (fid,),
            )
            pid = int(cur.lastrowid)
            cur.execute(
                "UPDATE automation_lock "
                "SET lock_status = 'LOCKED', process_id = %s, worker_id = 'w-ext', "
                "fencing_token = fencing_token + 1, "
                "locked_at = UTC_TIMESTAMP(), heartbeat_at = UTC_TIMESTAMP() "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'",
                (pid,),
            )
            cur.execute(
                "SELECT fencing_token FROM automation_lock WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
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
                "SELECT COUNT(*) FROM file_artifacts "
                "WHERE file_id = %s AND process_id = %s AND artifact_type = 'EXTRACTED_XML'",
                (fid, pid),
            )
            assert int(cur.fetchone()[0]) == 1
            cur.close()
    finally:
        _cleanup_db(db)
