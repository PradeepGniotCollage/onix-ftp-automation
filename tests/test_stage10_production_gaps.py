"""Stage 10 regression tests: FTP dedupe, disk full extraction, disconnect/retry, release zip."""

from __future__ import annotations

import errno
import io
import logging
import os
import shutil
import socket
import stat
import threading
import time
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.check_release_clean import (
    build_release_archive,
    check_release_archive,
)
from scripts.check_release_clean import (
    main as release_check_main,
)
from scripts.dummy_ftp_server import build_ftp_server
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

from onix_automation.config import DummyFtpConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.lock import LockManager
from onix_automation.scanner import compute_dedupe_key, create_automation_run
from onix_automation.steps import StepContext
from onix_automation.steps.extract import run_extract
from onix_automation.worker import Worker


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


# ---------------------------------------------------------------------------
# Area 1: FTP Source Changed Before First Download
# ---------------------------------------------------------------------------
def test_gap1_dedupe_key_and_content_identity_scenarios(tmp_path: Path) -> None:
    t1 = datetime(2026, 12, 7, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 7, 10, 0, 5, tzinfo=UTC)

    # 1. Same filename, different size -> different dedupe_key
    k_base = compute_dedupe_key("/incoming/a.zip", "a.zip", 100, t1)
    k_diff_size = compute_dedupe_key("/incoming/a.zip", "a.zip", 101, t1)
    assert k_base != k_diff_size

    # 2. Same filename and size, different mtime -> different dedupe_key
    k_diff_mtime = compute_dedupe_key("/incoming/a.zip", "a.zip", 100, t2)
    assert k_base != k_diff_mtime

    # 3. Same filename, size, and mtime -> identical dedupe_key (honest FTP metadata limitation)
    k_same_meta = compute_dedupe_key("/incoming/a.zip", "a.zip", 100, t1)
    assert k_base == k_same_meta


@pytest.mark.mysql_integration
def test_gap1_mysql_dedupe_different_filename_and_interrupted_first_download(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("book.xml", "<ONIXMessage/>")
        zf.writestr("book.add", "ADD")
        zf.writestr("book.dd", "DD")
        zf.writestr("book.upd", "UPD")
    zip_bytes = buf.getvalue()

    (incoming / "first.zip").write_bytes(zip_bytes)
    (incoming / "second_renamed.zip").write_bytes(zip_bytes)

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31600, 31620),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = _make_app_cfg(tmp_path, ftp_port=port)
    object.__setattr__(cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(cfg.orch, "stable_check_seconds", 0)
    object.__setattr__(cfg.orch, "backoff_base", 60)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # 4 & 5. Identical content with different filename -> 1 COMPLETED, 1 DUPLICATE SKIPPED
        r1, ref1 = create_automation_run(db)
        s1 = Worker(cfg, db).run_once(run_id=r1, run_reference=ref1)
        assert s1.files_completed == 1
        assert s1.files_failed == 0

        # Re-scan existing COMPLETED file -> 0 newly registered
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT fr.file_status, pm.process_status "
                "FROM ftp_file_registry fr JOIN process_manager pm ON pm.file_id = fr.file_id "
                "ORDER BY fr.file_id ASC"
            )
            statuses = cur.fetchall()
            cur.close()
        assert {tuple(r) for r in statuses} == {
            ("DOWNLOADED", "COMPLETED"),
            ("DUPLICATE", "SKIPPED"),
        }

        # 6. Interrupted first download (checksum remains NULL) -> subsequent retry completes
        (incoming / "third.zip").write_bytes(zip_bytes + b"")
        # Make third.zip distinct content
        with zipfile.ZipFile(incoming / "third.zip", "w") as zf:
            zf.writestr("book3.xml", "<ONIXMessage>3</ONIXMessage>")
            zf.writestr("book3.add", "ADD3")
            zf.writestr("book3.dd", "DD3")
            zf.writestr("book3.upd", "UPD3")

        r2, ref2 = create_automation_run(db)
        with patch(
            "onix_automation.ftp_client.FtpClient.download_file",
            side_effect=RetryableError("interrupted first download"),
        ):
            s2 = Worker(cfg, db).run_once(run_id=r2, run_reference=ref2)
        assert s2.files_failed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT fr.checksum, pm.process_status FROM ftp_file_registry fr "
                "JOIN process_manager pm ON pm.file_id = fr.file_id "
                "WHERE fr.remote_file_name = 'third.zip'"
            )
            csum, pstat = cur.fetchone()
            assert csum is None and pstat == "FAILED"
            cur.execute("UPDATE process_manager SET next_retry_at = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        r3, ref3 = create_automation_run(db)
        s3 = Worker(cfg, db).run_once(run_id=r3, run_reference=ref3)
        assert s3.files_completed == 1
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# Area 2: Disk Full During ZIP Extraction
# ---------------------------------------------------------------------------
def test_gap2_disk_full_enospc_win112_cleanup_and_preservation(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = _make_app_cfg(tmp_path)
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
        db.run_with_retry.side_effect = lambda fn, operation_name="": fn(MagicMock())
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


@pytest.mark.mysql_integration
def test_gap2_mysql_disk_full_retry_recovers_without_duplicate_audit_logs(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "disk_test.zip", "w") as zf:
        zf.writestr("a.add", "ADD")
        zf.writestr("b.xml", "<xml/>")

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31621, 31640),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = _make_app_cfg(tmp_path, ftp_port=port)
    object.__setattr__(cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(cfg.orch, "stable_check_seconds", 0)
    object.__setattr__(cfg.orch, "backoff_base", 60)
    object.__setattr__(cfg.components, "require_items_per_component", False)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Run 1: ENOSPC during EXTRACT -> FAILED (not COMPLETED), original ZIP preserved
        r1, ref1 = create_automation_run(db)
        with patch(
            "onix_automation.steps.extract._copy_bounded",
            side_effect=OSError(errno.ENOSPC, "No space left on device"),
        ):
            s1 = Worker(cfg, db).run_once(run_id=r1, run_reference=ref1)
        assert s1.files_failed == 1
        assert s1.files_completed == 0
        assert len(list(cfg.storage.download_dir.glob("*_disk_test.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("UPDATE process_manager SET next_retry_at = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Run 2: disk space available -> retries from clean staging and COMPLETES with 0 dup logs
        r2, ref2 = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=r2, run_reference=ref2)
        assert s2.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT process_status FROM process_manager")
            assert cur.fetchone()[0] == "COMPLETED"
            cur.execute("SELECT COUNT(*) FROM file_update_log")
            assert int(cur.fetchone()[0]) == 2  # 1 for a.add, 1 for b.xml (no duplicates)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# Area 3: FTP Download Disconnect and Retry
# ---------------------------------------------------------------------------
@pytest.mark.mysql_integration
def test_gap3_ftp_download_disconnect_cleans_part_reconnects_and_completes(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "drop_mid.zip", "w") as zf:
        zf.writestr("a.add", "ADD")
        zf.writestr("b.xml", "<ONIXMessage/>")

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31641, 31660),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = _make_app_cfg(tmp_path, ftp_port=port)
    object.__setattr__(cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(cfg.orch, "stable_check_seconds", 0)
    object.__setattr__(cfg.orch, "backoff_base", 60)
    object.__setattr__(cfg.components, "require_items_per_component", False)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        from onix_automation.ftp_client import FtpClient

        orig_download = FtpClient.download_file
        drop_once = {"done": False}

        def _drop_mid_transfer(self: FtpClient, remote_path: str, dest_path: Path) -> None:
            if not drop_once["done"]:
                drop_once["done"] = True
                dest_path.parent.mkdir(parents=True, exist_ok=True)
                dest_path.write_bytes(b"PK\x03\x04PARTIAL")
                if self._ftp is not None:
                    self._ftp.close()
                raise RetryableError("Simulated mid-transfer disconnect")
            orig_download(self, remote_path, dest_path)

        # Attempt 1: disconnects mid-transfer -> .part cleaned, no final ZIP, FAILED (retry=1)
        r1, ref1 = create_automation_run(db)
        with patch.object(FtpClient, "download_file", _drop_mid_transfer):
            s1 = Worker(cfg, db).run_once(run_id=r1, run_reference=ref1)
        assert s1.files_failed == 1
        assert list(cfg.storage.download_dir.glob("*.part")) == []
        assert list(cfg.storage.download_dir.glob("*_drop_mid.zip")) == []

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT process_status, retry_count FROM process_manager")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("UPDATE process_manager SET next_retry_at = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: reconnects, downloads complete ZIP, validates, and COMPLETES
        r2, ref2 = create_automation_run(db)
        with patch.object(FtpClient, "download_file", _drop_mid_transfer):
            s2 = Worker(cfg, db).run_once(run_id=r2, run_reference=ref2)
        assert s2.files_completed == 1
        assert len(list(cfg.storage.archive_dir.glob("*_drop_mid.zip"))) == 1
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# Area 4: Release Archive Security (all 7 scenarios + no secret exposure)
# ---------------------------------------------------------------------------
def test_gap4_release_archive_security_and_clean_build(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret_marker = "SUPER_SECRET_TOKEN_DO_NOT_LEAK_998877"
    cases = [
        (".env", f"DB_PASSWORD={secret_marker}"),
        ("nested/.env", f"FTP_PASSWORD={secret_marker}"),
        ("nested/.env.production", f"API_KEY={secret_marker}"),
        (".venv/Lib/site.py", "x = 1"),
        (".git/HEAD", "ref: refs/heads/master"),
        ("storage/logs/automation.log", "log"),
        ("downloads/1_a.zip.part", "partial"),
    ]
    for idx, (entry_name, content) in enumerate(cases):
        bad_zip = tmp_path / f"bad_{idx}.zip"
        with zipfile.ZipFile(bad_zip, "w") as zf:
            zf.writestr("src/app.py", "print('ok')")
            zf.writestr(entry_name, content)
        issues = check_release_archive(bad_zip)
        assert issues, f"Expected {entry_name} to be rejected"
        assert release_check_main(["--archive", str(bad_zip)]) == 1
        captured = capsys.readouterr()
        assert secret_marker not in captured.out
        assert secret_marker not in captured.err

    # Symlink entry rejected
    sym_zip = tmp_path / "sym.zip"
    with zipfile.ZipFile(sym_zip, "w") as zf:
        zi = zipfile.ZipInfo("link.txt")
        zi.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(zi, "/etc/passwd")
    assert any("symlink" in msg for msg in check_release_archive(sym_zip))

    # Build actual clean release archive from repo and validate with --archive
    built_zip = tmp_path / "onix_release.zip"
    root = Path(__file__).resolve().parent.parent
    build_release_archive(root, built_zip)
    assert check_release_archive(built_zip) == []
    assert release_check_main(["--archive", str(built_zip)]) == 0


# ---------------------------------------------------------------------------
# Area 5: Docker & Dev Compose Static Validation
# ---------------------------------------------------------------------------
def test_gap5_docker_and_dev_compose_static_validation() -> None:
    root = Path(__file__).resolve().parent.parent
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "WORKDIR /app" in dockerfile
    assert "PYTHONPATH=/app/src" in dockerfile
    assert "COPY scripts/ ./scripts/" in dockerfile

    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert 'profiles: ["dev"]' in compose
    assert "DUMMY_FTP_ROOT: /app/storage/ftp_root" in compose
    assert '["python", "scripts/dummy_ftp_server.py"]' in compose
    assert (root / "scripts" / "dummy_ftp_server.py").is_file()
