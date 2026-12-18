"""Stage 15 tests: post-download .add.zip/.upd.zip filter and archive-only exclusion."""

from __future__ import annotations

import os
import shutil
import socket
import threading
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server

from onix_automation.config import AppConfig, DummyFtpConfig, OperationalConfig
from onix_automation.db import DatabaseManager
from onix_automation.scanner import create_automation_run
from onix_automation.worker import (
    UNSUPPORTED_FILE_TYPE_REASON,
    Worker,
    is_eligible_onix_archive_filename,
)
from tests.test_stage4_pipeline_and_cli import _cleanup_db


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("file.add.zip", True),
        ("file.upd.zip", True),
        ("file.del.zip", False),
        ("file.xml.zip", False),
        ("file.txt.zip", False),
        ("file.ADD.ZIP", True),
        ("file.UPD.ZIP", True),
        ("file.DEL.ZIP", False),
        ("file.add.zip.exe", False),
        ("file.upd", False),
    ],
)
def test_filename_filter_matrix(filename: str, expected: bool) -> None:
    assert is_eligible_onix_archive_filename(filename) is expected


def test_filter_disabled_by_default_in_operational_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", raising=False)
    monkeypatch.delenv("CONTENT_DETECT_ONIX_XML", raising=False)
    cfg = OperationalConfig.from_env()
    assert cfg.filter_eligible_zip_extensions is False
    assert cfg.content_detect_onix_xml is True


def _write_onix_zip(path: Path, inner_name: str, body: str) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(inner_name, body)


def _make_stage15_cfg(
    tmp_path: Path,
    *,
    ftp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str = "none",
    remote_archive_dir: str = "/archive",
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
    monkeypatch.setenv("REMOTE_ACTION_ON_SKIPPED", "true")
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", remote_archive_dir)
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "downloads"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "extracted"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "archive"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MIN_FREE_DISK_BYTES", "0")
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "60")
    monkeypatch.setenv("BACKOFF_CAP", "300")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


@pytest.mark.mysql_integration
def test_mysql_e2e_post_download_filter_eligible_and_excluded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    _write_onix_zip(incoming / "001.add.zip", "001.add", "ORG1\tBookswagon")
    _write_onix_zip(incoming / "002.UPD.ZIP", "002.upd", "<ONIXMessage><Product/></ONIXMessage>")
    _write_onix_zip(incoming / "003.del.zip", "003.del", "<ONIXMessage><Product/></ONIXMessage>")
    _write_onix_zip(incoming / "004.xml.zip", "004.xml", "<ONIXMessage><Product/></ONIXMessage>")
    _write_onix_zip(incoming / "005.txt.zip", "005.txt", "plain text")
    _write_onix_zip(incoming / "006.DEL.ZIP", "006.del", "<ONIXMessage><Product/></ONIXMessage>")

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*"):
        os.utime(p, (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_discovered == 6
        assert summary.files_completed == 2
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME, "
                "FILE_STATUS, STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = cur.fetchall()
            by_name = {r[1]: r for r in rows}

            assert by_name["001.add.zip"][2:4] == ("DOWNLOADED", "COMPLETED")
            assert by_name["002.UPD.ZIP"][2:4] == ("DOWNLOADED", "COMPLETED")

            for excluded in ("003.del.zip", "004.xml.zip", "005.txt.zip", "006.DEL.ZIP"):
                fid, _fn, fstat, pstat, emsg = by_name[excluded]
                assert fstat == "DOWNLOADED"
                assert pstat == "SKIPPED"
                assert emsg == UNSUPPORTED_FILE_TYPE_REASON

                # Excluded files must ONLY have DOWNLOAD step (no ZIP_VALIDATE..VERIFY)
                cur.execute(
                    "SELECT NAME, STATUS FROM tab_file_history "
                    "WHERE FILE_ID = %s AND KIND = 'STEP' ORDER BY HISTORY_ID ASC",
                    (fid,),
                )
                assert cur.fetchall() == [("DOWNLOAD", "SUCCESS")]

                # Excluded files must be archived in archive_dir
                cur.execute(
                    "SELECT PATH FROM tab_file_items " "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                    (fid,),
                )
                arch_path = Path(str(cur.fetchone()[0]))
                assert arch_path.parent.resolve() == cfg.storage.archive_dir.resolve()
                assert arch_path.is_file()

            # Global lock must be released
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_excluded_file_archive_failure_retries_and_releases_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_onix_zip(incoming / "retry_arch.del.zip", "retry_arch.del", "<ONIXMessage/>")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "retry_arch.del.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: simulate archive move failure (PermissionError)
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(shutil, "move", side_effect=PermissionError("archive permission denied")):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Local ZIP must still exist in download_dir (no data loss) & lock must be RELEASED
        dl_files = list(cfg.storage.download_dir.glob("*_retry_arch.del.zip"))
        assert len(dl_files) == 1
        assert list(cfg.storage.archive_dir.glob("*")) == []

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: archive succeeds -> SKIPPED, archived, lock released, no ZIP_VALIDATE
        run2_id, run2_ref = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0

        assert list(cfg.storage.download_dir.glob("*_retry_arch.del.zip")) == []
        arch_files = list(cfg.storage.archive_dir.glob("*_retry_arch.del.zip"))
        assert len(arch_files) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.parametrize("remote_action", ["none", "move", "delete"])
def test_mysql_excluded_remote_action_none_move_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

    from onix_automation.db import DatabaseManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "excluded.del.zip", "excluded.del", "<ONIXMessage/>")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "excluded.del.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action=remote_action,
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with patch.object(shutil, "rmtree", wraps=shutil.rmtree) as rmtree_spy:
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_failed == 0
        # Extracted directory cleanup must NOT run for skipped files
        rmtree_spy.assert_not_called()

        # Local archive must contain the excluded ZIP
        assert len(list(cfg.storage.archive_dir.glob("*_excluded.del.zip"))) == 1
        assert list(cfg.storage.download_dir.glob("*_excluded.del.zip")) == []

        # Verify remote FTP incoming/archive state matches REMOTE_ACTION
        if remote_action == "none":
            assert (incoming / "excluded.del.zip").is_file()
            assert not (remote_archive / "excluded.del.zip").exists()
        elif remote_action == "move":
            assert not (incoming / "excluded.del.zip").exists()
            assert (remote_archive / "excluded.del.zip").is_file()
        elif remote_action == "delete":
            assert not (incoming / "excluded.del.zip").exists()
            assert not (remote_archive / "excluded.del.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


def test_mysql_excluded_remote_action_failure_and_retry(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

    from onix_automation.db import DatabaseManager
    from onix_automation.ftp_client import FtpClient
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "retry_remote.del.zip", "retry_remote.del", "<ONIXMessage/>")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "retry_remote.del.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: local archive succeeds, remote FTP move fails -> must NOT mark SKIPPED
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(
            FtpClient, "apply_remote_action", side_effect=OSError("FTP rename failed")
        ):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1

        # Local archive exists (1 copy), remote file in incoming, DB FAILED, lock RELEASED
        assert len(list(cfg.storage.archive_dir.glob("*_retry_remote.del.zip"))) == 1
        assert (incoming / "retry_remote.del.zip").is_file()
        assert not (remote_archive / "retry_remote.del.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: remote move succeeds -> no duplicate archive, SKIPPED, lock RELEASED
        run2_id, run2_ref = create_automation_run(db)
        s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0

        assert len(list(cfg.storage.archive_dir.glob("*_retry_remote.del.zip"))) == 1
        assert not (incoming / "retry_remote.del.zip").exists()
        assert (remote_archive / "retry_remote.del.zip").is_file()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED", UNSUPPORTED_FILE_TYPE_REASON)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


def test_mysql_excluded_crash_recovery_after_local_archive_and_remote_action(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

    from onix_automation.db import DatabaseManager
    from onix_automation.lock import LockManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_onix_zip(incoming / "crash_rec.del.zip", "crash_rec.del", "<ONIXMessage/>")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "crash_rec.del.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: remote move succeeds, then simulate crash before SKIPPED commit
        run1_id, run1_ref = create_automation_run(db)
        orig_release = LockManager.release_lock

        def _crash_on_skip(_self_lm: LockManager, _conn: object, _token: int) -> bool:
            raise RuntimeError("simulated crash before SKIPPED commit")

        with (
            patch.object(LockManager, "release_lock", new=_crash_on_skip),
            pytest.raises(RuntimeError, match="simulated crash"),
        ):
            Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)

        # Remote move already happened, local archive already exists, DB not yet SKIPPED
        assert not (incoming / "crash_rec.del.zip").exists()
        assert (remote_archive / "crash_rec.del.zip").is_file()
        assert len(list(cfg.storage.archive_dir.glob("*_crash_rec.del.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_ftp_files SET STATUS = 'FAILED', RETRY_AT = UTC_TIMESTAMP(), "
                "heartbeat_at = NULL"
            )
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()

        # Attempt 2: recovery must NOT re-download or fail on missing incoming file,
        # must NOT duplicate archive, must mark SKIPPED and release lock.
        run2_id, run2_ref = create_automation_run(db)
        with patch.object(LockManager, "release_lock", new=orig_release):
            s2 = Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_crash_rec.del.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute(
                "SELECT NAME, STATUS FROM tab_file_history "
                "WHERE KIND = 'STEP' ORDER BY HISTORY_ID ASC"
            )
            assert cur.fetchall() == [("DOWNLOAD", "SUCCESS"), ("DOWNLOAD", "SKIPPED")]
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


def test_mysql_excluded_fencing_loss_prevents_skip_and_lock_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from datetime import UTC, datetime, timedelta

    from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

    from onix_automation.db import DatabaseManager
    from onix_automation.errors import LockLostError
    from onix_automation.lock import LockManager
    from onix_automation.scanner import create_automation_run

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_onix_zip(incoming / "fenced.del.zip", "fenced.del", "<ONIXMessage/>")
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "fenced.del.zip", (old_ts, old_ts))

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

    cfg = _make_stage15_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="delete",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        orig_assert = LockManager.assert_fenced
        calls = 0

        def _lose_lock_on_remote_record(self_lm: LockManager, conn: object, token: int) -> None:
            nonlocal calls
            calls += 1
            # Simulate lock stolen by another worker right before recording remote action done
            if calls >= 5:
                raise LockLostError("simulated lock stolen")
            orig_assert(self_lm, conn, token)

        with patch.object(LockManager, "assert_fenced", new=_lose_lock_on_remote_record):
            s = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert s.files_completed == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() != ("SKIPPED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
