"""Feature tests: unit/test_adapters_steps.py."""

from __future__ import annotations

import errno
import json
import logging
import os
import shutil
import subprocess
import sys
import threading
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
)
from onix_automation.adapters.cli import CliAdapter, parse_cli_json_output
from onix_automation.adapters.python_service import PythonServiceAdapter, _coerce_item_result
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
from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.ftp_client import (
    RemoteFileInfo,
)
from onix_automation.lock import LockManager
from onix_automation.steps import SkipProcessOutcome, StepContext
from onix_automation.steps._component_runner import run_component_step
from onix_automation.steps.download import run_download
from onix_automation.steps.extract import (
    publish_staging_with_rollback,
    recover_extract_dirs,
    run_extract,
)
from onix_automation.steps.onix_validate import detect_onix_xml_file, identify_and_validate_onix_zip
from onix_automation.steps.verify import run_verify
from onix_automation.worker import Worker
from tests.helpers import (
    make_pipeline_cfg,
    validate_onix_xml_bytes,
)
from tests.helpers import write_zip_entries as _write_zip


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


_VALID_ONIX_30 = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">\n'
    "  <Header><Sender><SenderName>Bookswagon</SenderName></Sender></Header>\n"
    "  <Product><RecordReference>BOOK-001</RecordReference></Product>\n"
    "</ONIXMessage>\n"
)


def python_subproc_helper(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> dict[str, object]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
    try:
        p.wait(timeout=0.5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
    return {"status": "SUCCESS", "records_processed": 1, "counts": []}


def _failing_py_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> dict[str, Any]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    raise RuntimeError("boom from child parser")


def _slow_py_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: Any,
) -> dict[str, Any]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    time.sleep(10)
    return {"status": "SUCCESS", "records_processed": 1}


class _EmptyCountsAdapter(ComponentAdapter):
    def process_item(self, _ctx: ItemContext) -> ItemResult:
        return ItemResult(status="SUCCESS", counts=[], records_processed=0)


class _NoneCountsAdapter(ComponentAdapter):
    def process_item(self, _ctx: ItemContext) -> ItemResult:
        return ItemResult(status="SUCCESS", counts=None, records_processed=1)


class _PartialAdapter(ComponentAdapter):
    def process_item(self, _ctx: ItemContext) -> ItemResult:
        return ItemResult(status="PARTIAL", counts=[], error_message="partial err")


def python_service_sample(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> dict:
    """Top-level picklable callable for PythonServiceAdapter spawn test."""
    _ = (item_type, idempotency_key, fencing_token, db_conn_factory)
    if Path(item_path).name == "slow.xml":
        time.sleep(5)
    return {
        "status": "SUCCESS",
        "counts": [{"target_table": "py_books", "inserted": 1, "updated": 0, "skipped": 0}],
        "records_processed": 1,
    }


def huge_error_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> dict:
    """Return a >100 KB error message to verify no pipe deadlock and 4000-char truncation."""
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    return {"status": "FAILED", "error_message": "E" * 120_000}


def test_cli_adapter_caps_50mb_output_and_kills_pg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" -c "print(\'X\' * (5 * 1024 * 1024))"'
    )
    monkeypatch.setenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", "65536")
    adapter = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=10)
    res = adapter.process_item(ItemContext(1, 1, 1, tmp_path / "a.xml", "XML", "k", 1, None))
    assert res.status == "FAILED"
    assert "exceeded limit" in (res.error_message or "")

    monkeypatch.delenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", raising=False)
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" -c "import time; time.sleep(10)"',
    )
    adapter_to = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=1)
    res_to = adapter_to.process_item(ItemContext(1, 1, 1, tmp_path / "a.xml", "XML", "k", 1, None))
    assert res_to.status == "FAILED"
    assert "timed out" in (res_to.error_message or "")


def test_disk_full_enospc_win112_cleanup_and_preservation(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = make_pipeline_cfg(tmp_path)
    zip_path = cfg.storage.download_dir / "77_test.zip"
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("book.xml", "<ONIXMessage>data</ONIXMessage>")

    # Existing completed file directory must never be touched
    completed_dir = cfg.storage.extracted_dir / "999"
    completed_dir.mkdir(parents=True, exist_ok=True)
    (completed_dir / "keep.xml").write_text("keep", encoding="utf-8")

    def _make_ctx() -> StepContext:
        db = MagicMock()
        db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
        return StepContext(
            app_cfg=cfg,
            db=db,
            lock_manager=MagicMock(spec=LockManager),
            ftp_client=None,
            run_id=1,
            process_id=1,
            file_id=77,
            fencing_token=1,
            remote_file_name="test.zip",
            remote_file_path="/incoming/test.zip",
            expected_file_size=zip_path.stat().st_size,
            existing_checksum="cs",
            lock_lost_event=threading.Event(),
            local_zip_path=zip_path,
            source_zip_checksum="cs",
        )

    # 1. Insufficient disk space before extraction
    with (
        patch("shutil.disk_usage", return_value=shutil._ntuple_diskusage(1000, 999, 1)),
        pytest.raises(RetryableError, match="Insufficient disk space"),
    ):
        run_extract(_make_ctx())
    assert zip_path.exists()
    assert (completed_dir / "keep.xml").exists()

    # 2. ENOSPC during extraction -> RetryableError, staging cleaned, ZIP & completed preserved
    with (
        patch(
            "onix_automation.steps.extract._copy_bounded",
            side_effect=OSError(errno.ENOSPC, "No space left on device"),
        ),
        pytest.raises(RetryableError, match="Disk full during EXTRACT"),
    ):
        run_extract(_make_ctx())
    assert list(cfg.storage.extracted_dir.glob("77.staging-*")) == []
    assert not (cfg.storage.extracted_dir / "77").exists()
    assert zip_path.exists()
    assert (completed_dir / "keep.xml").exists()

    # 3. Windows WinError 112 -> RetryableError; unrelated PermissionError -> not misclassified
    win_err = OSError(0, "There is not enough space on the disk")
    win_err.winerror = 112  # type: ignore[attr-defined]
    with (
        patch("onix_automation.steps.extract._copy_bounded", side_effect=win_err),
        pytest.raises(RetryableError, match="Disk full during EXTRACT"),
    ):
        run_extract(_make_ctx())

    with (
        patch(
            "onix_automation.steps.extract._copy_bounded",
            side_effect=PermissionError(errno.EACCES, "Permission denied"),
        ),
        pytest.raises(PermissionError),
    ):
        run_extract(_make_ctx())

    # 5. Cleanup failure is logged with file_id and staging path (not silently ignored)
    with (
        patch(
            "onix_automation.steps.extract._copy_bounded",
            side_effect=OSError(errno.ENOSPC, "No space left"),
        ),
        patch("shutil.rmtree", side_effect=OSError("locked by AV")),
        caplog.at_level(logging.WARNING),
        pytest.raises(RetryableError, match="Disk full"),
    ):
        run_extract(_make_ctx())
    assert "file_id=77" in caplog.text
    assert "77.staging-" in caplog.text


def test_cli_progress_logs_before_json_and_malformed_json() -> None:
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


def test_download_missing_remote_file_after_transfer_cleans_part(tmp_path: Path) -> None:
    """If post-download stat_file returns None, .part is cleaned and RetryableError raised."""
    cfg = make_pipeline_cfg(tmp_path)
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
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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


def test_old_dir_cleanup_failure_logs_and_raises_retryable(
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


def test_cli_json_rejects_bool_and_verify_requires_all_rows() -> None:
    res_bool_rp = parse_cli_json_output('{"status":"SUCCESS","records_processed":true}')
    assert res_bool_rp.status == "FAILED"

    res_bad_cnt = parse_cli_json_output(
        '{"status":"SUCCESS","counts":[{"target_table":"books","inserted":true}]}'
    )
    assert res_bad_cnt.status == "FAILED"

    # run_verify rejects when one update_log row is FAILED alongside a SUCCESS row
    cur = MagicMock()
    cur.fetchall.side_effect = [
        [("ONIX_ENGINE", "SUCCESS")],
        [(10, "a.xml", "XML", "COMPLETED")],
        [("SUCCESS",), ("FAILED",)],
    ]
    conn = MagicMock()
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    from onix_automation.config import ComponentConfig

    app_cfg = MagicMock()
    app_cfg.components = ComponentConfig(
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
    )
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(unsafe=True),
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="a.zip",
        remote_file_path="/a.zip",
        expected_file_size=10,
        existing_checksum="abc",
        lock_lost_event=threading.Event(),
    )
    with pytest.raises(RetryableError, match="VERIFY failed"):
        run_verify(ctx)


def test_python_service_non_daemon_and_type_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", f"{__name__}.python_subproc_helper")
    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"UPD"},
        item_timeout_seconds=15,
    )
    item_file = tmp_path / "a.upd"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")
    res = adapter.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=item_file,
            item_type="UPD",
            idempotency_key="k",
            fencing_token=1,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "SUCCESS"

    # Item 3: invalid types -> FAILED ItemResult (no TypeError)
    assert _coerce_item_result({"status": 123}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "records_processed": "bad"}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "records_processed": True}).status == "FAILED"
    assert (
        _coerce_item_result(
            {"status": "SUCCESS", "counts": [{"target_table": "t", "inserted": "bad"}]}
        ).status
        == "FAILED"
    )
    assert (
        _coerce_item_result(
            ItemResult(status="SUCCESS", records_processed="bad")  # type: ignore[arg-type]
        ).status
        == "FAILED"
    )


def test_cli_launch_err_non_utf8_last500_kill_retryable_and_redacted_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", "nonexistent_onix_binary_xyz_123")
    cli_missing = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    ctx = ItemContext(
        file_id=1,
        process_id=1,
        item_id=1,
        item_path=tmp_path / "a.upd",
        item_type="UPD",
        idempotency_key="k",
        fencing_token=1,
        business_db_conn_factory=None,
    )
    res_missing = cli_missing.process_item(ctx)
    assert res_missing.status == "FAILED"
    assert "Failed to launch" in (res_missing.error_message or "")

    # Item 6: retryable: false parsed
    r_perm = parse_cli_json_output('{"status":"FAILED","error_message":"bad","retryable":false}')
    assert r_perm.status == "FAILED" and r_perm.retryable is False

    # Item 4 (last 500 chars + non-UTF-8 + kill on exception) & Item 13 (secret redaction)
    script = tmp_path / "echo_err.py"
    script.write_text(
        "import os, sys\n"
        "assert 'FTP_PASSWORD' not in os.environ\n"
        "assert 'DB_PASSWORD' not in os.environ\n"
        "assert 'DB_MIGRATOR_PASSWORD' not in os.environ\n"
        "assert 'DB_REPORT_PASSWORD' not in os.environ\n"
        "assert 'INTERNAL_EMAIL_PASS' not in os.environ\n"
        "assert os.environ.get('BUSINESS_DB_HOST') == 'biz.local'\n"
        "sys.stderr.buffer.write(b'HEAD_' + b'\\xff\\xfe' + b'A'*600 + b'_TAIL')\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("FTP_PASSWORD", "secret_ftp")
    monkeypatch.setenv("DB_PASSWORD", "secret_db")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "secret_mig")
    monkeypatch.setenv("DB_REPORT_PASSWORD", "secret_rep")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "secret_smtp")
    monkeypatch.setenv("BUSINESS_DB_HOST", "biz.local")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{script}"')

    cli = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    res_err = cli.process_item(ctx)
    assert res_err.status == "FAILED"
    assert "_TAIL" in (res_err.error_message or "")
    assert "HEAD_" not in (res_err.error_message or "")

    with (
        patch("onix_automation.adapters.cli._kill_process_group") as kill_mock,
        patch.object(subprocess, "Popen") as popen_mock,
    ):
        proc_inst = MagicMock()
        proc_inst.communicate.side_effect = RuntimeError("boom")
        popen_mock.return_value = proc_inst
        with pytest.raises(RuntimeError, match="boom"):
            cli.process_item(ctx)
        assert kill_mock.call_count >= 1


def test_python_service_strips_secrets_preserves_business_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spawned PythonServiceAdapter child strips secrets while keeping BUSINESS_DB_*."""
    import json
    import os

    from onix_automation.adapters.base import ItemContext
    from onix_automation.adapters.python_service import PythonServiceAdapter

    report_file = tmp_path / "child_env.json"
    mod_file = tmp_path / "env_probe_parser.py"
    mod_file.write_text(
        "import json, os\n"
        "from pathlib import Path\n"
        "def parse_item(item_path, **kwargs):\n"
        f"    Path({str(report_file)!r}).write_text(\n"
        "        json.dumps(dict(os.environ)), encoding='utf-8'\n"
        "    )\n"
        "    return {'status': 'SUCCESS', 'records_processed': 1}\n",
        encoding="utf-8",
    )
    item_file = tmp_path / "sample.xml"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")

    existing_pp = os.environ.get("PYTHONPATH", "")
    new_pp = f"{tmp_path}{os.pathsep}{existing_pp}" if existing_pp else str(tmp_path)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("PYTHONPATH", new_pp)
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", "env_probe_parser.parse_item")
    monkeypatch.setenv("FTP_USER", "ftp-secret-user")
    monkeypatch.setenv("FTP_PASSWORD", "ftp-secret-pass")
    monkeypatch.setenv("DB_USER", "tracking-user")
    monkeypatch.setenv("DB_PASSWORD", "tracking-pass")
    monkeypatch.setenv("DB_MIGRATOR_USER", "mig-user")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "mig-pass")
    monkeypatch.setenv("DB_REPORT_USER", "rep-user")
    monkeypatch.setenv("DB_REPORT_PASSWORD", "rep-pass")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "smtp-user")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "smtp-pass")
    monkeypatch.setenv("GMAIL_EMAIL_USER", "g-user")
    monkeypatch.setenv("GMAIL_EMAIL_PASS", "g-pass")
    monkeypatch.setenv("BUSINESS_DB_HOST", "biz-db-host")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "biz-db-pass")

    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=15,
    )
    res = adapter.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=item_file,
            item_type="XML",
            idempotency_key="k1",
            fencing_token=42,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "SUCCESS", res.error_message
    child_env = json.loads(report_file.read_text(encoding="utf-8"))
    for secret_key in (
        "FTP_USER",
        "FTP_PASSWORD",
        "DB_USER",
        "DB_PASSWORD",
        "DB_MIGRATOR_USER",
        "DB_MIGRATOR_PASSWORD",
        "DB_REPORT_USER",
        "DB_REPORT_PASSWORD",
        "INTERNAL_EMAIL_USER",
        "INTERNAL_EMAIL_PASS",
        "GMAIL_EMAIL_USER",
        "GMAIL_EMAIL_PASS",
    ):
        assert secret_key not in child_env
    assert child_env.get("BUSINESS_DB_HOST") == "biz-db-host"
    assert child_env.get("BUSINESS_DB_PASSWORD") == "biz-db-pass"


def test_worker_assert_fenced_before_archival(tmp_path: Path) -> None:
    """A stale worker that lost fencing must raise LockLostError before archival."""
    import threading
    from unittest.mock import MagicMock

    from onix_automation.errors import LockLostError
    from onix_automation.lock import LockManager
    from onix_automation.worker import StepContext, Worker
    from tests.helpers import make_scheduler_cfg

    app_cfg = make_scheduler_cfg(tmp_path)
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    src_zip = app_cfg.storage.download_dir / "sample.add.zip"
    src_zip.write_bytes(b"PK\x03\x04dummy")

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())

    lock_mgr = MagicMock(spec=LockManager)
    lock_mgr.assert_fenced.side_effect = LockLostError("lost lock before archival")

    worker = Worker(app_cfg=app_cfg, db=db)
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=20,
        file_id=10,
        fencing_token=99,
        remote_file_name="sample.add.zip",
        remote_file_path="/incoming/sample.add.zip",
        expected_file_size=len(b"PK\x03\x04dummy"),
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=src_zip,
    )

    with pytest.raises(LockLostError, match="lost lock before archival"):
        worker._archive_local_zip(ctx)

    lock_mgr.assert_fenced.assert_called_once()
    assert src_zip.exists()
    assert not (app_cfg.storage.archive_dir / "sample.add.zip").exists()


def test_coverage_adapters_cleanup_and_onix_validate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 1. PythonServiceAdapter crash and abort_active
    item = tmp_path / "x.xml"
    item.write_text("<ONIXMessage/>", encoding="utf-8")
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{_failing_py_parser.__module__}.{_failing_py_parser.__qualname__}",
    )
    py_err = PythonServiceAdapter(
        name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=5
    )
    res_err = py_err.process_item(ItemContext(1, 1, 1, item, "XML", "k", 1, None))
    assert res_err.status == "FAILED" and "boom from child parser" in (res_err.error_message or "")

    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        f"{_slow_py_parser.__module__}.{_slow_py_parser.__qualname__}",
    )
    py_slow = PythonServiceAdapter(
        name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=10
    )
    res_list = []
    t = threading.Thread(
        target=lambda: res_list.append(
            py_slow.process_item(ItemContext(1, 1, 2, item, "XML", "k", 1, None))
        )
    )
    t.start()
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline and py_slow._active_proc is None:
        time.sleep(0.05)
    py_slow.abort_active()
    t.join(timeout=12)
    assert len(res_list) == 1 and res_list[0].status == "FAILED"

    # 2. onix_validate branches (UTF-16BE, UTF-32LE, empty bytes, disallowed ENTITY, missing zip)
    xml_body = '<?xml version="1.0"?><ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    u16be = tmp_path / "be.upd"
    u16be.write_bytes(xml_body.encode("utf-16"))
    assert detect_onix_xml_file(u16be).is_valid_onix_xml is True

    u32le = tmp_path / "le.upd"
    u32le.write_bytes(xml_body.encode("utf-32"))
    assert detect_onix_xml_file(u32le).is_valid_onix_xml is True

    with pytest.raises(NonRetryableError, match="empty"):
        validate_onix_xml_bytes(b"   ", entry_name="e.upd")
    with pytest.raises(NonRetryableError, match="DOCTYPE/ENTITY"):
        validate_onix_xml_bytes(
            b'<!DOCTYPE ONIXMessage [<!ENTITY x "1">]>'
            b"<ONIXMessage><Header/><Product/></ONIXMessage>",
            entry_name="xxe.upd",
        )
    with pytest.raises(NonRetryableError, match="Validated ZIP not found"):
        identify_and_validate_onix_zip(tmp_path / "missing.zip", max_uncompressed_bytes=1024)
    no_add = tmp_path / "no_add.zip"
    _write_zip(no_add, {"readme.txt": "hello"})
    with pytest.raises(NonRetryableError, match="No .add or .upd"):
        identify_and_validate_onix_zip(no_add, max_uncompressed_bytes=1024)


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


def test_verify_rejects_when_latest_non_skipped_attempt_is_failed(tmp_path: Path) -> None:
    from onix_automation.errors import RetryableError
    from onix_automation.lock import LockManager
    from onix_automation.steps import StepContext
    from onix_automation.steps.verify import run_verify

    app_cfg = make_pipeline_cfg(tmp_path)
    conn = MagicMock()
    cur = MagicMock()
    conn.cursor.return_value = cur
    # DOWNLOAD -> SUCCESS, ZIP_VALIDATE -> FAILED (even if an older attempt succeeded)
    cur.fetchone.side_effect = [("SUCCESS",), ("FAILED",)]

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)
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


def test_adapter_result_semantics_none_empty_and_partial(tmp_path: Path) -> None:
    (tmp_path / "extracted" / "1").mkdir(parents=True, exist_ok=True)
    (tmp_path / "extracted" / "1" / "a.add").write_text("x", encoding="utf-8")

    def _run_with(adapter_cls: type[ComponentAdapter], allow_partial: bool) -> list[tuple]:
        executed: list[tuple] = []
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur
        cur.fetchone.return_value = (1,)
        cur.fetchall.return_value = [
            (10, "a.add", "ADD", "a.add", "ph", "cs", "EXTRACTED"),
        ]

        def _exec(sql: str, params: tuple = ()) -> None:
            if "INSERT INTO tab_update_logs" in sql:
                executed.append((sql, params))

        cur.execute.side_effect = _exec

        db = MagicMock()
        db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)
        cfg = make_pipeline_cfg(tmp_path)
        object.__setattr__(cfg.components, "allow_partial", allow_partial)

        ctx = StepContext(
            app_cfg=cfg,
            db=db,
            lock_manager=MagicMock(spec=LockManager),
            ftp_client=None,
            run_id=1,
            process_id=1,
            file_id=1,
            fencing_token=1,
            remote_file_name="a.zip",
            remote_file_path="/incoming/a.zip",
            expected_file_size=10,
            existing_checksum="zipcs",
            lock_lost_event=threading.Event(),
            step_attempt_id=99,
            source_zip_checksum="zipcs",
        )
        path = f"{adapter_cls.__module__}.{adapter_cls.__qualname__}"
        run_component_step(
            ctx,
            component_name="CODE_UPDATER",
            adapter_path=path,
            accepted_types_order=("ADD",),
        )
        return executed

    # counts=None writes 1 NULL row
    none_inserts = _run_with(_NoneCountsAdapter, allow_partial=False)
    assert len(none_inserts) == 1
    assert "NULL, NULL, NULL, NULL" in none_inserts[0][0]

    # counts=[] writes 1 summary row with 0, 0, 0
    empty_inserts = _run_with(_EmptyCountsAdapter, allow_partial=False)
    assert len(empty_inserts) == 1
    assert "NULL, 0, 0, 0" in empty_inserts[0][0]

    # PARTIAL fails when ALLOW_PARTIAL=false, succeeds when ALLOW_PARTIAL=true
    with pytest.raises(RetryableError, match="partial err"):
        _run_with(_PartialAdapter, allow_partial=False)
    _run_with(_PartialAdapter, allow_partial=True)


def test_python_service_and_cli_adapter_timeout_and_abort(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    item_file = tmp_path / "fast.xml"
    item_file.write_text("<xml/>", encoding="utf-8")
    slow_file = tmp_path / "slow.xml"
    slow_file.write_text("<xml/>", encoding="utf-8")

    # PythonServiceAdapter happy path + timeout in spawn child
    target = f"{python_service_sample.__module__}.{python_service_sample.__qualname__}"
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", target)
    py_adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=3,
    )
    res_ok = py_adapter.process_item(ItemContext(1, 1, 1, item_file, "XML", "k", 1, None))
    assert res_ok.status == "SUCCESS" and res_ok.records_processed == 1

    res_to = py_adapter.process_item(ItemContext(1, 1, 2, slow_file, "XML", "k", 1, None))
    assert res_to.status == "FAILED" and "timed out" in (res_to.error_message or "")

    # CliAdapter abort_active kills sleeping subprocess cleanly
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" -c "import time; time.sleep(30)"',
    )
    cli_adapter = CliAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=10,
    )
    results: list[ItemResult] = []

    def _run_cli() -> None:
        results.append(
            cli_adapter.process_item(ItemContext(1, 1, 3, item_file, "XML", "k", 1, None))
        )

    t = threading.Thread(target=_run_cli)
    t.start()
    time.sleep(0.3)
    cli_adapter.abort_active()
    t.join(timeout=5)
    assert len(results) == 1 and results[0].status == "FAILED"


def test_download_detects_remote_file_replaced_during_download(tmp_path: Path) -> None:
    cfg = make_pipeline_cfg(tmp_path)
    t1 = datetime(2026, 12, 7, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 7, 10, 0, 5, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip", remote_path="/incoming/a.zip", size=4, modified_at=t1, time_source="mdtm"
    )
    post = RemoteFileInfo(
        name="a.zip", remote_path="/incoming/a.zip", size=4, modified_at=t2, time_source="mdtm"
    )

    ftp_mock = MagicMock()
    ftp_mock.stat_file.side_effect = [pre, post]

    def _write_part(_remote: str, dest: Path) -> None:
        dest.write_bytes(b"ABCD")

    ftp_mock.download_file.side_effect = _write_part

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.return_value = (4, t1.replace(tzinfo=None), None)
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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
    with pytest.raises(SkipProcessOutcome, match="changed during download"):
        run_download(ctx)
    assert list(cfg.storage.download_dir.glob("*.part")) == []


def test_download_allows_sftp_virtual_post_mtime_when_size_unchanged(tmp_path: Path) -> None:
    cfg = make_pipeline_cfg(tmp_path)
    object.__setattr__(cfg.ftp, "protocol", "sftp")
    object.__setattr__(cfg.ftp, "post_download_mtime_check", False)
    t1 = datetime(2026, 10, 21, 8, 16, 41, tzinfo=UTC)
    t2 = datetime(2026, 12, 17, 23, 0, 0, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip",
        remote_path="/1736509254_DATA/a.zip",
        size=4,
        modified_at=t1,
        time_source="sftp",
    )
    post = RemoteFileInfo(
        name="a.zip",
        remote_path="/1736509254_DATA/a.zip",
        size=4,
        modified_at=t2,
        time_source="sftp",
    )
    ftp_mock = MagicMock()
    ftp_mock.stat_file.side_effect = [pre, post]
    ftp_mock.download_file.side_effect = lambda _r, dest: dest.write_bytes(b"ABCD")

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.side_effect = [(4, t1.replace(tzinfo=None), None, 0, 0, 3), None]
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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
        remote_file_path="/1736509254_DATA/a.zip",
        expected_file_size=4,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    assert run_download(ctx) == 1
    assert ctx.local_zip_path is not None and ctx.local_zip_path.read_bytes() == b"ABCD"


def test_download_allows_sftp_virtual_pre_and_post_mtime(tmp_path: Path) -> None:
    """BookData MFT SFTP gives real mtime in listdir_attr, virtual stat() pre/post."""
    cfg = make_pipeline_cfg(tmp_path)
    object.__setattr__(cfg.ftp, "protocol", "sftp")
    object.__setattr__(cfg.ftp, "post_download_mtime_check", False)
    reg_mtime = datetime(2026, 10, 21, 8, 16, 41, tzinfo=UTC)
    virtual_stat_mtime = datetime(2026, 12, 17, 23, 0, 0, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip",
        remote_path="/1736509254_DATA/a.zip",
        size=4,
        modified_at=virtual_stat_mtime,
        time_source="sftp",
    )
    post = RemoteFileInfo(
        name="a.zip",
        remote_path="/1736509254_DATA/a.zip",
        size=4,
        modified_at=virtual_stat_mtime,
        time_source="sftp",
    )
    ftp_mock = MagicMock()
    ftp_mock.stat_file.side_effect = [pre, post]
    ftp_mock.download_file.side_effect = lambda _r, dest: dest.write_bytes(b"ABCD")

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.side_effect = [(4, reg_mtime.replace(tzinfo=None), None, 0, 0, 3), None]
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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
        remote_file_path="/1736509254_DATA/a.zip",
        expected_file_size=4,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    assert run_download(ctx) == 1
    assert ctx.local_zip_path is not None and ctx.local_zip_path.read_bytes() == b"ABCD"


def test_download_still_rejects_sftp_size_mismatch_before_download(tmp_path: Path) -> None:
    cfg = make_pipeline_cfg(tmp_path)
    object.__setattr__(cfg.ftp, "protocol", "sftp")
    object.__setattr__(cfg.ftp, "post_download_mtime_check", False)
    reg_mtime = datetime(2026, 10, 21, 8, 16, 41, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip",
        remote_path="/1736509254_DATA/a.zip",
        size=99,
        modified_at=datetime(2026, 12, 17, 23, 0, 0, tzinfo=UTC),
        time_source="sftp",
    )
    ftp_mock = MagicMock()
    ftp_mock.stat_file.return_value = pre

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.return_value = (4, reg_mtime.replace(tzinfo=None), None, 0, 0, 3)
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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
        remote_file_path="/1736509254_DATA/a.zip",
        expected_file_size=4,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )
    with pytest.raises(SkipProcessOutcome, match="superseded after registration"):
        run_download(ctx)
    ftp_mock.download_file.assert_not_called()


def test_download_normalizes_timezone_and_microsecond_precision(tmp_path: Path) -> None:
    """Equivalent UTC instants with tzinfo/microsecond differences do not trigger SUPERSEDED."""
    from datetime import timedelta, timezone

    cfg = make_pipeline_cfg(tmp_path)
    ist = timezone(timedelta(hours=5, minutes=30))
    reg_mtime_ist_with_micro = datetime(2026, 10, 21, 13, 46, 41, 654321, tzinfo=ist)
    stat_utc = datetime(2026, 10, 21, 8, 16, 41, tzinfo=UTC)
    pre = RemoteFileInfo(
        name="a.zip",
        remote_path="/incoming/a.zip",
        size=4,
        modified_at=stat_utc,
        time_source="mlsd",
    )
    post = RemoteFileInfo(
        name="a.zip",
        remote_path="/incoming/a.zip",
        size=4,
        modified_at=stat_utc,
        time_source="mlsd",
    )
    ftp_mock = MagicMock()
    ftp_mock.stat_file.side_effect = [pre, post]
    ftp_mock.download_file.side_effect = lambda _r, dest: dest.write_bytes(b"ABCD")

    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.side_effect = [(4, reg_mtime_ist_with_micro, None, 0, 0, 3), None]
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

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
    assert run_download(ctx) == 1
    assert ftp_mock.stat_file.call_count == 2
    ftp_mock.ensure_connected.assert_called_once()


def test_download_detects_ftp_mtime_change_and_cleans_up_on_network_error(tmp_path: Path) -> None:
    """Genuine FTP mtime change before download triggers SUPERSEDED; failures clean .part."""
    from onix_automation.errors import NetworkRetryableError

    cfg = make_pipeline_cfg(tmp_path)
    t_reg = datetime(2026, 12, 7, 10, 0, 0)
    t_changed = datetime(2026, 12, 7, 10, 0, 9, tzinfo=UTC)

    ftp_sup = MagicMock()
    ftp_sup.stat_file.return_value = RemoteFileInfo(
        name="a.zip",
        remote_path="/incoming/a.zip",
        size=4,
        modified_at=t_changed,
        time_source="mdtm",
    )
    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    cur.fetchone.return_value = (4, t_reg, None, 0, 0, 3)
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    ctx = StepContext(
        app_cfg=cfg,
        db=db,
        lock_manager=MagicMock(spec=LockManager),
        ftp_client=ftp_sup,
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
    with pytest.raises(SkipProcessOutcome, match="superseded after registration"):
        run_download(ctx)
    ftp_sup.download_file.assert_not_called()

    # Download failure cleans up partial file and propagates NetworkRetryableError
    ftp_err = MagicMock()
    ftp_err.stat_file.return_value = RemoteFileInfo(
        name="a.zip",
        remote_path="/incoming/a.zip",
        size=4,
        modified_at=t_reg.replace(tzinfo=UTC),
        time_source="mdtm",
    )

    def _fail_halfway(_r: str, dest: Path) -> None:
        dest.write_bytes(b"AB")
        raise NetworkRetryableError("connection reset mid-transfer")

    ftp_err.download_file.side_effect = _fail_halfway
    ctx.ftp_client = ftp_err
    with pytest.raises(NetworkRetryableError, match="connection reset"):
        run_download(ctx)
    ftp_err.ensure_connected.assert_called_once()
    assert list(cfg.storage.download_dir.glob("*.part")) == []


def test_verify_rejects_missing_audit_log(tmp_path: Path) -> None:
    cfg = make_pipeline_cfg(tmp_path)
    db = MagicMock()
    conn = MagicMock()
    cur = conn.cursor.return_value
    # 5 prior steps SUCCESS, 0 FAILED/PROCESSING items, 1 CODE_UPDATER item COMPLETED,
    # 0 file_update_log rows -> MUST fail VERIFY!
    cur.fetchone.side_effect = [
        ("SUCCESS",),
        ("SUCCESS",),
        ("SUCCESS",),
        ("SUCCESS",),
        ("SUCCESS",),
        (0,),
    ]
    cur.fetchall.side_effect = [
        [(10, "COMPLETED")],
        [],
    ]
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    ctx = StepContext(
        app_cfg=cfg,
        db=db,
        lock_manager=MagicMock(spec=LockManager),
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="a.zip",
        remote_file_path="/incoming/a.zip",
        expected_file_size=10,
        existing_checksum="cs",
        lock_lost_event=threading.Event(),
    )
    with pytest.raises(RetryableError, match="missing or invalid"):
        run_verify(ctx)


def test_python_service_large_payload_no_deadlock_and_truncates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    item_file = tmp_path / "a.xml"
    item_file.write_text("<xml/>", encoding="utf-8")
    target = f"{huge_error_parser.__module__}.{huge_error_parser.__qualname__}"
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", target)

    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=10,
    )
    res = adapter.process_item(ItemContext(1, 1, 1, item_file, "XML", "k", 1, None))
    assert res.status == "FAILED"
    assert res.error_message is not None
    assert len(res.error_message) == 4000


def _silent_exit_py_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> None:
    """Exit child process immediately without calling queue semantics cleanly (exits 0)."""
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    sys.exit(0)


def test_python_service_coerce_result_and_factory_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from onix_automation.adapters.base import TargetTableCount
    from onix_automation.adapters.python_service import (
        _kill_process_tree,
        _make_business_db_conn_factory,
    )
    from onix_automation.config import BusinessDbConfig
    from onix_automation.errors import ConfigError

    # _kill_process_tree boundary branches
    _kill_process_tree(None)
    _kill_process_tree(0)

    # _make_business_db_conn_factory
    bcfg = BusinessDbConfig(host="127.0.0.1", port=3306, database="biz", user="u", password="p")
    with patch("mysql.connector.connect", return_value="MOCK_CONN") as mock_conn:
        factory = _make_business_db_conn_factory(bcfg)
        assert factory() == "MOCK_CONN"
        assert mock_conn.call_args.kwargs["database"] == "biz"

    # Invalid target dotted paths -> ConfigError
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", "no_dot_target")
    with pytest.raises(ConfigError, match="dotted callable path is required"):
        PythonServiceAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"})
    monkeypatch.delenv("ONIX_ENGINE_PYTHON_TARGET", raising=False)
    with pytest.raises(ConfigError, match="required"):
        PythonServiceAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"})

    bad_obj = ItemResult(status="SUCCESS")
    object.__setattr__(bad_obj, "status", "INVALID")
    bad_item_result = _coerce_item_result(bad_obj)
    assert bad_item_result.status == "FAILED"
    bad_rec = ItemResult(status="SUCCESS")
    object.__setattr__(bad_rec, "records_processed", True)
    assert _coerce_item_result(bad_rec).status == "FAILED"
    bad_ret = ItemResult(status="SUCCESS")
    object.__setattr__(bad_ret, "retryable", "yes")
    assert _coerce_item_result(bad_ret).status == "FAILED"
    bad_cnt = ItemResult(status="SUCCESS")
    object.__setattr__(bad_cnt, "counts", "bad")
    assert _coerce_item_result(bad_cnt).status == "FAILED"
    bad_entry = ItemResult(status="SUCCESS")
    object.__setattr__(bad_entry, "counts", ["bad"])
    assert _coerce_item_result(bad_entry).status == "FAILED"
    bad_fld = ItemResult(status="SUCCESS")
    object.__setattr__(
        bad_fld,
        "counts",
        [TargetTableCount(target_table="t", inserted="1", updated=None, skipped=None)],  # type: ignore[arg-type]
    )
    assert _coerce_item_result(bad_fld).status == "FAILED"
    trunc = ItemResult(status="FAILED")
    object.__setattr__(trunc, "error_message", 12345)
    assert _coerce_item_result(trunc).error_message == "12345"
    trunc_long = _coerce_item_result(ItemResult(status="FAILED", error_message="E" * 5000))
    assert trunc_long.error_message is not None and len(trunc_long.error_message) == 4000

    # Dict coercion validation branches
    assert _coerce_item_result({"status": "NOPE"}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "counts": ["bad_dict"]}).status == "FAILED"
    assert (
        _coerce_item_result(
            {"status": "SUCCESS", "counts": [{"target_table": "t", "updated": True}]}
        ).status
        == "FAILED"
    )
    assert _coerce_item_result({"status": "SUCCESS", "counts": "not_list"}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "retryable": "nope"}).status == "FAILED"
    ok_dict = _coerce_item_result(
        {
            "status": "partial",
            "counts": [{"target_table": "books", "inserted": 2, "updated": 1, "skipped": 0}],
            "records_processed": 3,
            "error_message": "x" * 4500,
            "retryable": False,
        }
    )
    assert ok_dict.status == "PARTIAL"
    assert ok_dict.counts is not None and ok_dict.counts[0].target_table == "books"
    assert ok_dict.error_message is not None and len(ok_dict.error_message) == 4000
    assert ok_dict.retryable is False
    assert _coerce_item_result(["unsupported_list"]).status == "FAILED"

    # Child process exits cleanly without putting result -> error_message reported
    item_file = tmp_path / "x.xml"
    item_file.write_text("<x/>", encoding="utf-8")
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", f"{__name__}._silent_exit_py_parser")
    ok_adapter = PythonServiceAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"})
    res = ok_adapter.process_item(ItemContext(1, 1, 1, item_file, "XML", "k", 1, None))
    assert res.status == "FAILED"
    assert res.error_message is not None and "without result" in res.error_message


def test_verify_step_all_failure_branches(tmp_path: Path) -> None:
    cfg = make_pipeline_cfg(tmp_path)

    def _ctx_with_rows(rows: list[Any], *, require_items: bool = True, allow_partial: bool = False):
        object.__setattr__(cfg.components, "require_items_per_component", require_items)
        object.__setattr__(cfg.components, "allow_partial", allow_partial)
        cur = MagicMock()
        cur.fetchone.side_effect = rows
        cur.fetchall.return_value = []
        conn = MagicMock()
        conn.cursor.return_value = cur
        db = MagicMock()
        db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)
        lm = MagicMock(spec=LockManager)
        return (
            StepContext(
                app_cfg=cfg,
                db=db,
                lock_manager=lm,
                ftp_client=MagicMock(),
                file_id=1,
                process_id=1,
                fencing_token=1,
                run_id=1,
                remote_file_name="a.zip",
                remote_file_path="/incoming/a.zip",
                expected_file_size=10,
                existing_checksum=None,
                lock_lost_event=threading.Event(),
            ),
            cur,
        )

    # 1. Core step not SUCCESS
    ctx, _ = _ctx_with_rows([("FAILED",)])
    with pytest.raises(RetryableError, match="DOWNLOAD"):
        run_verify(ctx)

    # 2. Optional component non-SKIPPED status FAILED
    ctx, _ = _ctx_with_rows([("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("FAILED",)])
    with pytest.raises(RetryableError, match="CODE_UPDATER"):
        run_verify(ctx)

    # 3. Optional component None when require_items_per_component=True
    ctx, _ = _ctx_with_rows([("SUCCESS",), ("SUCCESS",), ("SUCCESS",), None], require_items=True)
    with pytest.raises(RetryableError, match="latest non-SKIPPED status is None"):
        run_verify(ctx)

    # 4. Optional component latest status != SKIPPED when require_items=False
    ctx, _ = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), None, ("STARTED",)],
        require_items=False,
    )
    with pytest.raises(RetryableError, match="STARTED"):
        run_verify(ctx)

    # 5. FAILED / PROCESSING items present
    ctx, _ = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), (2,)]
    )
    with pytest.raises(RetryableError, match="FAILED or PROCESSING items"):
        run_verify(ctx)

    # 6. require_items_per_component=True & 0 items for component -> NonRetryableError
    ctx, cur = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), (0,)],
        require_items=True,
    )
    cur.fetchall.side_effect = [[]]
    with pytest.raises(NonRetryableError, match="0 items"):
        run_verify(ctx)

    # 7. Item not COMPLETED -> RetryableError
    ctx, cur = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), (0,)],
        require_items=True,
    )
    cur.fetchall.side_effect = [[(11, "PENDING")]]
    with pytest.raises(RetryableError, match="status=PENDING"):
        run_verify(ctx)

    # 8. total_verified_items < 1 -> NonRetryableError
    ctx, cur = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), (0,)],
        require_items=False,
    )
    cur.fetchall.side_effect = [[], []]
    with pytest.raises(NonRetryableError, match="at least one component"):
        run_verify(ctx)

    # 9. ONIX/DD file left in KIND='OTHER' -> NonRetryableError
    ctx, cur = _ctx_with_rows(
        [("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), ("SUCCESS",), (0,)],
        require_items=False,
    )
    cur.fetchall.side_effect = [
        [(10, "COMPLETED")],
        [("SUCCESS",)],
        [],
        [(99, "orphan.onix")],
    ]
    with pytest.raises(NonRetryableError, match="left in OTHER"):
        run_verify(ctx)
