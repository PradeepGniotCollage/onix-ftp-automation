"""Stage 9 final audit regression tests: security, FTPS, audit logs, MP queue, edge cases."""

from __future__ import annotations

import ftplib
import threading
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from scripts.check_release_clean import check_release_archive
from scripts.check_release_clean import main as release_check_main

from onix_automation.adapters.base import ItemContext
from onix_automation.adapters.python_service import PythonServiceAdapter
from onix_automation.config import AppConfig, ZipValidationConfig
from onix_automation.errors import ConfigError, NonRetryableError, RetryableError
from onix_automation.ftp_client import FtpClient, RemoteFileInfo
from onix_automation.lock import LockManager
from onix_automation.steps import SkipProcessOutcome, StepContext
from onix_automation.steps.download import run_download
from onix_automation.steps.verify import run_verify
from onix_automation.steps.zip_validate import normalize_zip_entry_path, validate_zip_archive
from tests.test_stage4_pipeline_and_cli import _make_app_cfg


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


def test_audit_release_archive_rejects_secrets_and_runtime_files(tmp_path: Path) -> None:
    bad_zip = tmp_path / "bad_release.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("src/app.py", "print(1)")
        zf.writestr(".env", "DB_PASSWORD=secret")
        zf.writestr(".venv/pyvenv.cfg", "home=...")
        zf.writestr("storage/logs/automation.log", "log")
        zf.writestr("tmp.part", "partial")

    bad = check_release_archive(bad_zip)
    assert any(".env" in p for p in bad)
    assert any(".venv" in p for p in bad)
    assert any("automation.log" in p for p in bad)
    assert any("tmp.part" in p for p in bad)
    assert release_check_main(["--archive", str(bad_zip)]) == 1

    good_zip = tmp_path / "good_release.zip"
    with zipfile.ZipFile(good_zip, "w") as zf:
        zf.writestr("src/app.py", "print(1)")
        zf.writestr(".env.example", "DB_PASSWORD=")
    assert check_release_archive(good_zip) == []
    assert release_check_main(["--archive", str(good_zip)]) == 0


def test_audit_dockerfile_includes_scripts_for_dummy_ftp_profile() -> None:
    root = Path(__file__).resolve().parent.parent
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY scripts/ ./scripts/" in dockerfile
    assert (root / "scripts" / "dummy_ftp_server.py").is_file()


def test_audit_production_enforces_ftps_and_tls_verify(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    # Development allows plain FTP
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    cfg_dev = AppConfig.from_env()
    assert cfg_dev.ftp.use_ftps is False

    # Production rejects plain FTP
    monkeypatch.setenv("APP_ENV", "production")
    with pytest.raises(ConfigError, match="FTP_USE_FTPS"):
        AppConfig.from_env()

    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    cfg_prod = AppConfig.from_env()
    assert cfg_prod.ftp.use_ftps is True


def test_audit_download_detects_remote_file_replaced_during_download(tmp_path: Path) -> None:
    cfg = _make_app_cfg(tmp_path)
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


def test_audit_verify_rejects_missing_audit_log(tmp_path: Path) -> None:
    cfg = _make_app_cfg(tmp_path)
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


def test_audit_python_service_large_payload_no_deadlock_and_truncates(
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


def test_audit_zip_file_vs_dir_prefix_conflict_and_ads_colon(tmp_path: Path) -> None:
    with pytest.raises(NonRetryableError, match="alternate data stream"):
        normalize_zip_entry_path("book.xml:Zone.Identifier")

    z1 = tmp_path / "conflict1.zip"
    with zipfile.ZipFile(z1, "w") as zf:
        zf.writestr("dir", "i am a file")
        zf.writestr("dir/book.xml", "<xml/>")
    with pytest.raises(NonRetryableError, match="file-vs-directory"):
        validate_zip_archive(
            z1,
            ZipValidationConfig(10_000, 512, 255, 100, 100_000, 100.0, 1024),
        )

    z2 = tmp_path / "conflict2.zip"
    with zipfile.ZipFile(z2, "w") as zf:
        zf.writestr("dir/book.xml", "<xml/>")
        zf.writestr("dir", "i am a file")
    with pytest.raises(NonRetryableError, match="file-vs-directory"):
        validate_zip_archive(
            z2,
            ZipValidationConfig(10_000, 512, 255, 100, 100_000, 100.0, 1024),
        )


@pytest.mark.parametrize("bad_val", ["nan", "NaN", "inf", "-inf", "Infinity"])
def test_audit_nan_and_infinity_rejected_in_float_config(
    monkeypatch: pytest.MonkeyPatch, bad_val: str
) -> None:
    monkeypatch.setenv("MAX_COMPRESSION_RATIO", bad_val)
    with pytest.raises(ConfigError, match="non-finite"):
        ZipValidationConfig.from_env()


def test_audit_unsupported_ftp_list_format_raises_retryable() -> None:
    from tests.test_stage6_production_readiness import _ftp_cfg

    client = FtpClient(_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.retrlines.side_effect = lambda _cmd, cb: cb("UNSUPPORTED_FORMAT_LINE 123 abc.zip")
    with pytest.raises(RetryableError, match="unparseable"):
        client._list_via_list(mock_ftp, "/incoming")
