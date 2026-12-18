"""Stage 16 tests: streaming ONIX XML content detection and direct archive+SKIPPED routing."""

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
from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

from onix_automation.config import AppConfig, OperationalConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import LockLostError
from onix_automation.ftp_client import FtpClient
from onix_automation.lock import LockManager
from onix_automation.scanner import create_automation_run
from onix_automation.steps.onix_validate import (
    SKIPPED_MALFORMED_XML,
    SKIPPED_NON_XML_FORMAT,
    SKIPPED_UNEXPECTED_XML_ROOT,
    detect_onix_xml_file,
)
from onix_automation.worker import Worker


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _write_zip(path: Path, entries: dict[str, bytes | str]) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, body in entries.items():
            zf.writestr(name, body)


def _cleanup_db(db: DatabaseManager) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute("DELETE FROM tab_update_logs")
            cur.execute("DELETE FROM tab_file_items")
            cur.execute("DELETE FROM tab_file_history")
            cur.execute("DELETE FROM tab_ftp_files")
            cur.execute("DELETE FROM tab_scan")
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, "
                "WORKER_ID = NULL, LAST_LOOP_AT = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
        finally:
            cur.close()


def _make_stage16_cfg(
    tmp_path: Path,
    *,
    ftp_port: int,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str = "none",
    remote_archive_dir: str = "/archive",
    max_file_bytes: int = 104_857_600,
    max_uncompressed_bytes: int = 524_288_000,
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
    monkeypatch.setenv("MAX_FILE_BYTES", str(max_file_bytes))
    monkeypatch.setenv("MAX_UNCOMPRESSED_BYTES", str(max_uncompressed_bytes))
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "60")
    monkeypatch.setenv("BACKOFF_CAP", "300")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv("DD_FILE_PATTERNS", "*.dd,*_dd.xml,*_dd.txt,*.del")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


# ---------------------------------------------------------------------------
# Unit tests for streaming content detector
# ---------------------------------------------------------------------------


def test_content_detect_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", raising=False)
    monkeypatch.delenv("CONTENT_DETECT_ONIX_XML", raising=False)
    cfg = OperationalConfig.from_env()
    assert cfg.filter_eligible_zip_extensions is False
    assert cfg.content_detect_onix_xml is True


def test_detect_valid_onix_with_bom_whitespace_and_xml_decl(tmp_path: Path) -> None:
    f = tmp_path / "bom.add"
    payload = (
        b"\xef\xbb\xbf  \n\t<?xml version='1.0' encoding='UTF-8'?>\n"
        b'<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">'
        b"<Header/><Product><RecordReference>1</RecordReference></Product>"
        b"</ONIXMessage>"
    )
    f.write_bytes(payload)
    res = detect_onix_xml_file(f)
    assert res.is_valid_onix_xml is True
    assert res.status_code == "VALID_ONIX_XML"
    assert res.onix_version == "3.0"
    assert res.product_count == 1


def test_detect_tsv_csv_malformed_and_unexpected_root(tmp_path: Path) -> None:
    tsv = tmp_path / "data.add"
    tsv.write_text("ORGID\tORGN\tORGAL1\n1\tBookswagon\tIN\n", encoding="utf-8")
    r_tsv = detect_onix_xml_file(tsv)
    assert r_tsv.is_valid_onix_xml is False
    assert r_tsv.status_code == SKIPPED_NON_XML_FORMAT

    csv_f = tmp_path / "data.upd"
    csv_f.write_text("id,name\n1,test\n", encoding="utf-8")
    r_csv = detect_onix_xml_file(csv_f)
    assert r_csv.is_valid_onix_xml is False
    assert r_csv.status_code == SKIPPED_NON_XML_FORMAT

    malformed = tmp_path / "broken.upd"
    malformed.write_text("<ONIXMessage><Product></ONIXMessage>", encoding="utf-8")
    r_mal = detect_onix_xml_file(malformed)
    assert r_mal.is_valid_onix_xml is False
    assert r_mal.status_code == SKIPPED_MALFORMED_XML

    wrong_root = tmp_path / "wrong.add"
    wrong_root.write_text("<Catalog><Book>1</Book></Catalog>", encoding="utf-8")
    r_root = detect_onix_xml_file(wrong_root)
    assert r_root.is_valid_onix_xml is False
    assert r_root.status_code == SKIPPED_UNEXPECTED_XML_ROOT


def test_detect_large_xml_streaming(tmp_path: Path) -> None:
    large = tmp_path / "large.upd"
    product = b"<Product><RecordReference>R1</RecordReference></Product>\n"
    with large.open("wb") as fh:
        fh.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
        for _ in range(200_000):  # ~11 MB
            fh.write(product)
        fh.write(b"</ONIXMessage>\n")
    res = detect_onix_xml_file(large)
    assert res.is_valid_onix_xml is True
    assert res.product_count == 200_000


# ---------------------------------------------------------------------------
# MySQL + FTP integration tests
# ---------------------------------------------------------------------------


@pytest.mark.mysql_integration
def test_mysql_content_detection_routes_xml_vs_non_xml(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_xml = (
        b'\xef\xbb\xbf <?xml version="1.0" encoding="UTF-8"?>\n'
        b'<ONIXMessage release="3.0"><Header/><Product><RecordReference>1</RecordReference>'
        b"</Product></ONIXMessage>"
    )
    _write_zip(incoming / "001_valid.add.zip", {"001.add": valid_xml})
    _write_zip(incoming / "002_valid.upd.zip", {"002.upd": valid_xml})
    _write_zip(incoming / "003_valid.del.zip", {"003.del": valid_xml})
    _write_zip(incoming / "004_tsv.add.zip", {"004.add": "ORGID\tORGN\n1\tBW\n"})
    _write_zip(incoming / "005_tsv.upd.zip", {"005.upd": "ORGID\tORGN\n2\tBW\n"})
    _write_zip(incoming / "006_bad.upd.zip", {"006.upd": "<ONIXMessage><Product></ONIXMessage>"})
    _write_zip(incoming / "007_root.add.zip", {"007.add": "<Catalog><Book/></Catalog>"})

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*.zip"):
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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        from onix_automation.adapters.stubs import (
            SimulatedOnixEngineAdapter,
            StubCodeUpdaterAdapter,
        )

        run_id, run_ref = create_automation_run(db)
        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ) as cu_spy,
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 7
        assert summary.files_completed == 3
        assert summary.files_failed == 1
        # Only the 3 valid ONIX XML files (1 ADD -> CODE_UPDATER, 2 UPD/DD -> ONIX_ENGINE)
        assert cu_spy.call_count == 1
        assert oe_spy.call_count == 2

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = cur.fetchall()
            status_map = {r[0]: (r[1], r[2]) for r in rows}
            assert status_map["001_valid.add.zip"][0] == "COMPLETED"
            assert status_map["002_valid.upd.zip"][0] == "COMPLETED"
            assert status_map["003_valid.del.zip"][0] == "COMPLETED"
            assert status_map["004_tsv.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["004_tsv.add.zip"][1] or "")
            assert status_map["005_tsv.upd.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (status_map["005_tsv.upd.zip"][1] or "")
            assert status_map["006_bad.upd.zip"][0] == "HOLD"
            assert SKIPPED_MALFORMED_XML in (status_map["006_bad.upd.zip"][1] or "")
            assert status_map["007_root.add.zip"][0] == "SKIPPED"
            assert SKIPPED_UNEXPECTED_XML_ROOT in (status_map["007_root.add.zip"][1] or "")

            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()

        # 6 non-HOLD ZIPs archived in archive_dir (006_bad.upd.zip moved to HOLD)
        assert len(list(cfg.storage.archive_dir.glob("*.zip"))) == 6
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_mixed_zip_processes_xml_and_excludes_tsv(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    _write_zip(
        incoming / "mixed.upd.zip",
        {
            "valid.upd": '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>',
            "notes.add": "ORGID\tORGN\n1\tBW\n",
        },
    )
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "mixed.upd.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT NAME, KIND, STATUS, ERROR_MSG FROM tab_file_items "
                "WHERE NAME IN ('valid.upd', 'notes.add') ORDER BY NAME ASC"
            )
            items = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}
            assert items["valid.upd"][0] == "UPD"
            assert items["valid.upd"][1] == "COMPLETED"
            assert items["notes.add"][0] == "OTHER"
            assert SKIPPED_NON_XML_FORMAT in (items["notes.add"][2] or "")
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
@pytest.mark.parametrize("remote_action", ["none", "move", "delete"])
def test_mysql_non_xml_remote_action_none_move_delete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    remote_action: str,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_zip(incoming / "tsv_only.add.zip", {"tsv_only.add": "ORGID\tORGN\n1\tBW\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "tsv_only.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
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
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_only.add.zip"))) == 1

        if remote_action == "none":
            assert (incoming / "tsv_only.add.zip").is_file()
        elif remote_action == "move":
            assert not (incoming / "tsv_only.add.zip").exists()
            assert (remote_archive / "tsv_only.add.zip").is_file()
        elif remote_action == "delete":
            assert not (incoming / "tsv_only.add.zip").exists()
            assert not (remote_archive / "tsv_only.add.zip").exists()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_non_xml_ftp_failure_retry_and_crash_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    remote_archive = ftp_root / "archive"
    incoming.mkdir(parents=True)
    remote_archive.mkdir(parents=True)

    _write_zip(incoming / "tsv_retry.add.zip", {"tsv_retry.add": "ORGID\tORGN\n1\tBW\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "tsv_retry.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        remote_action="move",
        remote_archive_dir="/archive",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Attempt 1: remote FTP move fails -> local archive kept, DB FAILED, lock RELEASED
        run1_id, run1_ref = create_automation_run(db)
        with patch.object(FtpClient, "apply_remote_action", side_effect=OSError("FTP timeout")):
            s1 = Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)
        assert s1.files_failed == 1
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1
        assert (incoming / "tsv_retry.add.zip").is_file()

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
            conn.commit()
            cur.close()

        # Attempt 2: remote move succeeds, simulate crash before SKIPPED commit
        run2_id, run2_ref = create_automation_run(db)
        orig_release = LockManager.release_lock

        def _crash_on_skip(_self_lm: LockManager, _conn: object, _token: int) -> bool:
            raise RuntimeError("crash before SKIPPED commit")

        with (
            patch.object(LockManager, "release_lock", new=_crash_on_skip),
            pytest.raises(RuntimeError, match="crash before SKIPPED commit"),
        ):
            Worker(cfg, db).run_once(run_id=run2_id, run_reference=run2_ref)

        assert not (incoming / "tsv_retry.add.zip").exists()
        assert (remote_archive / "tsv_retry.add.zip").is_file()
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1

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

        # Attempt 3: crash recovery completes SKIPPED without duplicate archive or re-download
        run3_id, run3_ref = create_automation_run(db)
        with patch.object(LockManager, "release_lock", new=orig_release):
            s3 = Worker(cfg, db).run_once(run_id=run3_id, run_reference=run3_ref)
        assert s3.files_failed == 0
        assert len(list(cfg.storage.archive_dir.glob("*_tsv_retry.add.zip"))) == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS FROM tab_ftp_files")
            assert cur.fetchone() == ("SKIPPED",)
            cur.execute("SELECT STATUS FROM tab_app_locks WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'")
            assert cur.fetchone() == ("RELEASED",)
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_non_xml_fencing_loss_prevents_skip(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    _write_zip(incoming / "fenced_tsv.add.zip", {"fenced_tsv.add": "ORGID\tORGN\n1\tBW\n"})
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    os.utime(incoming / "fenced_tsv.add.zip", (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        orig_assert = LockManager.assert_fenced
        calls = 0

        def _lose_lock(self_lm: LockManager, conn: object, token: int) -> None:
            nonlocal calls
            calls += 1
            if calls >= 8:
                raise LockLostError("simulated lock stolen")
            orig_assert(self_lm, conn, token)

        with patch.object(LockManager, "assert_fenced", new=_lose_lock):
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


@pytest.mark.mysql_integration
def test_mysql_txt_csv_binary_and_validate_flag_compatibility(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    from onix_automation.adapters.stubs import SimulatedOnixEngineAdapter, StubCodeUpdaterAdapter

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_xml = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    _write_zip(incoming / "001_notes.txt.zip", {"notes.txt": "plain text content"})
    _write_zip(incoming / "002_sheet.csv.zip", {"sheet.csv": "col1,col2\n1,2\n"})
    _write_zip(incoming / "003_bin.dat.zip", {"blob.dat": b"\x00\x01\x02\xff\xfe"})
    _write_zip(incoming / "004_tsv.add.zip", {"tsv.add": "ORGID\tORGN\n1\tBW\n"})
    _write_zip(incoming / "005_valid.upd.zip", {"valid.upd": valid_xml})

    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for p in incoming.glob("*.zip"):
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

    cfg = _make_stage16_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    # Explicitly enable ONIX_VALIDATE_ADD_UPD_XML=true to verify content_detect_onix_xml
    # prevents pre-EXTRACT HOLD on TSV/TXT/CSV files.
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "true")
    cfg = AppConfig.from_env()
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ) as cu_spy,
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_discovered == 5
        assert summary.files_completed == 1
        assert summary.files_failed == 0
        # Only valid.upd reached ONIX_ENGINE; none of the non-XML files reached either component
        assert cu_spy.call_count == 0
        assert oe_spy.call_count == 1
        assert oe_spy.call_args[0][1].item_path.name == "valid.upd"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            for name in (
                "001_notes.txt.zip",
                "002_sheet.csv.zip",
                "003_bin.dat.zip",
                "004_tsv.add.zip",
            ):
                assert rows[name][0] == "SKIPPED"
                assert SKIPPED_NON_XML_FORMAT in (rows[name][1] or "")
            assert rows["005_valid.upd.zip"][0] == "COMPLETED"
            cur.close()

        assert len(list(cfg.storage.archive_dir.glob("*.zip"))) == 5
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.slow
@pytest.mark.mysql_integration
def test_mysql_nine_sample_zips_content_detection_e2e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    sample_dir = Path("storage/ftp_root/incoming")
    expected_names = (
        "385122_13682_20260304_00004.add.zip",
        "385122_13682_20260304_00005.add.zip",
        "760725_14192_20260513_00084.upd.zip",
        "760725_14192_20260513_00097.upd.zip",
        "760725_14192_20260513_00098.upd.zip",
        "760725_14204_20260514_00000.add.zip",
        "760725_14204_20260514_00000.del.zip",
        "760725_14204_20260514_00000.upd.zip",
        "760725_14204_20260514_00001.upd.zip",
    )
    sample_zips = [sample_dir / name for name in expected_names]
    if not all(p.is_file() for p in sample_zips):
        pytest.skip("9 sample ZIP files not present in storage/ftp_root/incoming")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    old_ts = (datetime.now(UTC) - timedelta(minutes=2)).timestamp()
    for src_zip in sample_zips:
        dst_zip = incoming / src_zip.name
        shutil.copy2(src_zip, dst_zip)
        os.utime(dst_zip, (old_ts, old_ts))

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

    cfg = _make_stage16_cfg(
        tmp_path,
        ftp_port=port,
        monkeypatch=monkeypatch,
        max_file_bytes=250_000_000,
        max_uncompressed_bytes=250_000_000,
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_discovered == 9
        assert summary.files_completed == 7
        assert summary.files_failed == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG "
                "FROM tab_ftp_files ORDER BY SUBSTRING_INDEX(FILE_PATH, '/', -1) ASC"
            )
            rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
            assert rows["385122_13682_20260304_00004.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (rows["385122_13682_20260304_00004.add.zip"][1] or "")
            assert rows["385122_13682_20260304_00005.add.zip"][0] == "SKIPPED"
            assert SKIPPED_NON_XML_FORMAT in (rows["385122_13682_20260304_00005.add.zip"][1] or "")

            for xml_name in (
                "760725_14192_20260513_00084.upd.zip",
                "760725_14192_20260513_00097.upd.zip",
                "760725_14192_20260513_00098.upd.zip",
                "760725_14204_20260514_00000.add.zip",
                "760725_14204_20260514_00000.del.zip",
                "760725_14204_20260514_00000.upd.zip",
                "760725_14204_20260514_00001.upd.zip",
            ):
                assert rows[xml_name][0] == "COMPLETED"
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
