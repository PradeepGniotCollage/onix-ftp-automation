"""Shared helpers, config factories, ZIP builders, and DB reset utilities for tests."""

from __future__ import annotations

import contextlib
import io
import os
import shutil
import socket
import stat
import threading
import time
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pyftpdlib.authorizers import DummyAuthorizer
from pyftpdlib.handlers import FTPHandler, TLS_FTPHandler
from pyftpdlib.servers import FTPServer

from onix_automation import alerts as _alerts_mod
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
from onix_automation.db import DatabaseManager
from onix_automation.errors import NonRetryableError
from onix_automation.steps.onix_validate import OnixFileInfo, _validate_onix_xml_stream
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)


def clear_alert_dedupe_cache() -> None:
    """Clear in-memory alert duplicate suppression cache between test cases."""
    with _alerts_mod._ALERT_DEDUPE_LOCK:
        _alerts_mod._ALERT_DEDUPE_CACHE.clear()


def validate_onix_xml_bytes(raw_bytes: bytes, *, entry_name: str) -> OnixFileInfo:
    """Validate raw ONIX XML bytes using the streaming ONIX validator."""
    if not raw_bytes or not raw_bytes.strip():
        raise NonRetryableError(f"ONIX file {entry_name!r} is empty")
    info, _ = _validate_onix_xml_stream(io.BytesIO(raw_bytes), entry_name=entry_name)
    return info


def write_zip_entries(zip_path: Path, entries: dict[str, bytes | str]) -> None:
    """Create a ZIP archive at *zip_path* with the specified member payloads."""
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, payload in entries.items():
            zf.writestr(name, payload.encode("utf-8") if isinstance(payload, str) else payload)


def free_port() -> int:
    """Allocate an ephemeral local TCP port for test servers."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def cleanup_db(db: DatabaseManager) -> None:
    """Reset all six application tables and release the global lock seed row."""
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_APP_LOCKS} "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL, "
                "LAST_LOOP_AT = NULL, LEASE_SEC = 300 "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute(f"DELETE FROM {TAB_UPDATE_LOGS}")
            cur.execute(f"DELETE FROM {TAB_FILE_ITEMS}")
            cur.execute(f"DELETE FROM {TAB_FILE_HISTORY}")
            cur.execute(f"DELETE FROM {TAB_FTP_FILES}")
            cur.execute(f"DELETE FROM {TAB_SCAN}")
            conn.commit()
        finally:
            cur.close()


_cleanup_db = cleanup_db


def ftp_cfg(port: int = 2121, timeout: int = 2) -> FtpConfig:
    """Build a standard plain local FTP configuration for tests."""
    return FtpConfig(
        host="127.0.0.1",
        port=port,
        user="onix",
        password="onix_secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=timeout,
        time_source="auto",
        list_timezone="UTC",
    )


def make_pipeline_cfg(
    tmp_path: Path,
    *,
    ftp_port: int = 2121,
    ordering_mode: str = "skip_blocked",
    cu_adapter: str = "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
    oe_adapter: str = "onix_automation.adapters.stubs.StubOnixEngineAdapter",
) -> AppConfig:
    """Build a standard pipeline AppConfig wired to isolated temp storage and local test DB."""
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
        ),
        ftp=ftp_cfg(port=ftp_port, timeout=10),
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


def make_env_cfg(tmp_path: Path, *, ftp_port: int, monkeypatch: pytest.MonkeyPatch) -> AppConfig:
    """Populate isolated env vars and return ``AppConfig.from_env()`` for content-detect tests."""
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
    monkeypatch.setenv("REMOTE_ACTION", "none")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "downloads"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "extracted"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "archive"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("MIN_FREE_DISK_BYTES", "0")
    monkeypatch.setenv("STABLE_CHECK_SECONDS", "0")
    monkeypatch.setenv("STABLE_AGE_SECONDS", "0")
    monkeypatch.setenv("MAX_RETRIES", "2")
    monkeypatch.setenv("BACKOFF_BASE", "1")
    monkeypatch.setenv("BACKOFF_CAP", "10")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ITEMS_PER_COMPONENT", "false")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER", "onix_automation.adapters.stubs.StubCodeUpdaterAdapter"
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER", "onix_automation.adapters.stubs.SimulatedOnixEngineAdapter"
    )
    return AppConfig.from_env()


def make_scheduler_cfg(
    tmp_path: Any,
    *,
    scan_times: tuple[str, ...] = ("10:00", "14:00", "18:00"),
    timezone_name: str = "Asia/Kolkata",
    missed_grace: int = 60,
    email_enabled: bool = True,
    email_test_mode: bool = True,
) -> AppConfig:
    """Build an isolated AppConfig tuned for scheduler & email unit tests."""
    return AppConfig(
        db=DbConfig("127.0.0.1", 3306, "onix_tracking", "onix_app", "secret123456", 2, 5, 3, 0.01),
        ftp=FtpConfig(
            "ftp.test",
            21,
            "user",
            "pass123456",
            "/incoming",
            True,
            False,
            True,
            None,
            10,
            "auto",
            "UTC",
        ),
        orch=OrchestratorConfig(3, 60, 3600, 300, 30, 90, 0, 10, "skip_blocked"),
        storage=StorageConfig(
            tmp_path / "dl", tmp_path / "ext", tmp_path / "arch", tmp_path / "logs", 0
        ),
        zip_val=ZipValidationConfig(1000000, 512, 255, 100, 1000000, 100.0, 1024),
        components=ComponentConfig(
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
            cleanup_interval_seconds=86400,
            health_max_failed_scans=5,
            download_poll_interval_seconds=1800,
        ),
        business_db=None,
        scan_schedule=ScanScheduleConfig(scan_times, timezone_name, 10, missed_grace),
        email=EmailConfig(
            enabled=email_enabled,
            test_mode=email_test_mode,
            internal_smtp_server="mail.bookswagon.in",
            internal_smtp_port=587,
            internal_email_user="pradeep.jaiswal@bookswagon.in",
            internal_email_pass="internal-pass",
            email_from="pradeep.jaiswal@bookswagon.in",
            email_to=("to1@example.com",),
            email_cc=("cc1@example.com",),
            email_bcc=("bcc1@example.com",),
            smtp_timeout=15,
            smtp_use_tls=True,
            email_no_new_files="every_scan",
        ),
    )


@dataclass(frozen=True)
class DummyFtpConfig:
    """Test-only local pyftpdlib server settings."""

    host: str
    port: int
    user: str
    password: str
    root_dir: Path
    remote_dir: str
    passive_ports: tuple[int, int]
    use_ftps: bool
    cert_file: Path
    key_file: Path


def ensure_self_signed_cert(cert_file: Path, key_file: Path) -> None:
    """Generate a self-signed TLS certificate and private key for test FTPS if missing."""
    if cert_file.exists() and key_file.exists():
        return

    from OpenSSL import crypto

    cert_file.parent.mkdir(parents=True, exist_ok=True)
    key_file.parent.mkdir(parents=True, exist_ok=True)

    key = crypto.PKey()
    key.generate_key(crypto.TYPE_RSA, 2048)

    cert = crypto.X509()
    cert.get_subject().CN = "onix-test-ftp"
    cert.set_serial_number(1000)
    cert.gmtime_adj_notBefore(0)
    cert.gmtime_adj_notAfter(365 * 24 * 60 * 60)
    cert.set_issuer(cert.get_subject())
    cert.set_pubkey(key)
    cert.sign(key, "sha256")

    cert_file.write_bytes(crypto.dump_certificate(crypto.FILETYPE_PEM, cert))
    key_file.write_bytes(crypto.dump_privatekey(crypto.FILETYPE_PEM, key))


def build_ftp_server(cfg: DummyFtpConfig) -> FTPServer:
    """Create and configure a test-only pyftpdlib FTPServer instance."""
    cfg.root_dir.mkdir(parents=True, exist_ok=True)
    incoming_dir = cfg.root_dir / cfg.remote_dir.lstrip("/")
    incoming_dir.mkdir(parents=True, exist_ok=True)

    authorizer = DummyAuthorizer()
    authorizer.add_user(cfg.user, cfg.password, str(cfg.root_dir), perm="elradfmwMT")

    if cfg.use_ftps:
        ensure_self_signed_cert(cfg.cert_file, cfg.key_file)
        handler_cls = TLS_FTPHandler
        handler_cls.certfile = str(cfg.cert_file)
        handler_cls.keyfile = str(cfg.key_file)
        handler_cls.tls_control_required = True
        handler_cls.tls_data_required = True
    else:
        handler_cls = FTPHandler

    handler_cls.authorizer = authorizer
    start_port, end_port = cfg.passive_ports
    handler_cls.passive_ports = range(start_port, end_port + 1)

    return FTPServer((cfg.host, cfg.port), handler_cls)


def _make_sample_onix_xml(book_id: str) -> str:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<ONIXMessage release="3.0">\n'
        f"  <Product><RecordReference>{book_id}</RecordReference></Product>\n"
        "</ONIXMessage>\n"
    )


def _create_valid_zip(path: Path, batch: str, nested: bool = False) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        prefix = f"batch_{batch}/" if nested else ""
        zf.writestr(f"{prefix}codes_{batch}.add", f"ADD|CODE_{batch}|ACTIVE\n")
        zf.writestr(f"{prefix}onix_{batch}.xml", _make_sample_onix_xml(f"BOOK-{batch}-1"))
        if nested:
            zf.writestr(
                f"{prefix}sub/onix_{batch}_extra.xml",
                _make_sample_onix_xml(f"BOOK-{batch}-2"),
            )
        zf.writestr(f"{prefix}ONIX_{batch}.dd", f"DD|{batch}|DEFINITION\n")
        zf.writestr(f"{prefix}ONIX_{batch}.upd", f"UPD|{batch}|DELTA\n")


def _create_corrupt_zip(path: Path) -> None:
    path.write_bytes(b"PK\x03\x04CORRUPTED_NOT_A_VALID_ZIP_ARCHIVE_DATA")


def _create_zip_slip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("../evil.txt", "zip-slip payload\n")


def _create_backslash_traversal(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for raw_name, payload in [
            ("..\\evil_backslash.txt", "backslash traversal payload\n"),
            ("sub\\..\\..\\evil_nested.txt", "nested backslash traversal\n"),
        ]:
            info = zipfile.ZipInfo("placeholder.txt")
            info.filename = raw_name
            zf.writestr(info, payload)


def _create_symlink_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        info = zipfile.ZipInfo("evil_symlink.xml")
        info.create_system = 3
        info.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(info, "/etc/passwd")


def _create_duplicate_entry_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("dup.xml", _make_sample_onix_xml("DUP-1"))
        zf.writestr("dup.xml", _make_sample_onix_xml("DUP-2"))


def _create_normalized_collision_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("a/./b.xml", _make_sample_onix_xml("NORM-DOT-1"))
        zf.writestr("a/b.xml", _make_sample_onix_xml("NORM-DOT-2"))
        zf.writestr("CaseFile.XML", _make_sample_onix_xml("NORM-CASE-1"))
        zf.writestr("casefile.xml", _make_sample_onix_xml("NORM-CASE-2"))
        zf.writestr("caf\u00e9.xml", _make_sample_onix_xml("NORM-NFC"))
        zf.writestr("cafe\u0301.xml", _make_sample_onix_xml("NORM-NFD"))


def _create_encrypted_zip(path: Path) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("secret.xml", _make_sample_onix_xml("ENCRYPTED-1"))

    data = bytearray(path.read_bytes())
    lfh_idx = data.find(b"PK\x03\x04")
    if lfh_idx != -1:
        flags = int.from_bytes(data[lfh_idx + 6 : lfh_idx + 8], "little") | 0x1
        data[lfh_idx + 6 : lfh_idx + 8] = flags.to_bytes(2, "little")
    cdh_idx = data.find(b"PK\x01\x02")
    if cdh_idx != -1:
        flags = int.from_bytes(data[cdh_idx + 8 : cdh_idx + 10], "little") | 0x1
        data[cdh_idx + 8 : cdh_idx + 10] = flags.to_bytes(2, "little")
    path.write_bytes(bytes(data))


def _create_zip_bomb_like(path: Path) -> None:
    payload = b"\x00" * (2 * 1024 * 1024)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("zeros_bomb.xml", payload)


def _set_mtime(path: Path, timestamp: float) -> None:
    os.utime(path, (timestamp, timestamp))


def generate_dummy_files(target_dir: Path, clean: bool = False) -> list[Path]:
    """Generate valid, malformed, malicious, duplicate, and uploading test ZIP fixtures."""
    if clean and target_dir.exists():
        for child in target_dir.iterdir():
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()

    target_dir.mkdir(parents=True, exist_ok=True)
    now = time.time()
    stable_mtime = now - 120.0
    created: list[Path] = []

    for filename, batch, nested in (
        ("ONIX_Daily_001.zip", "001", False),
        ("ONIX_Daily_002.zip", "002", True),
        ("ONIX_Daily_003.zip", "003", True),
    ):
        p = target_dir / filename
        _create_valid_zip(p, batch=batch, nested=nested)
        _set_mtime(p, stable_mtime)
        created.append(p)

    dup_content = target_dir / "content_duplicate_001.zip"
    shutil.copyfile(target_dir / "ONIX_Daily_001.zip", dup_content)
    _set_mtime(dup_content, stable_mtime)
    created.append(dup_content)

    for filename, builder in (
        ("corrupt_bad.zip", _create_corrupt_zip),
        ("zip_slip_traversal.zip", _create_zip_slip),
        ("backslash_traversal.zip", _create_backslash_traversal),
        ("symlink_entry.zip", _create_symlink_zip),
        ("duplicate_entries.zip", _create_duplicate_entry_zip),
        ("normalized_collision.zip", _create_normalized_collision_zip),
        ("encrypted_entry.zip", _create_encrypted_zip),
        ("zip_bomb_like.zip", _create_zip_bomb_like),
    ):
        p = target_dir / filename
        builder(p)
        _set_mtime(p, stable_mtime)
        created.append(p)

    still_uploading = target_dir / "still_uploading.zip"
    _create_valid_zip(still_uploading, batch="999", nested=False)
    _set_mtime(still_uploading, time.time())
    created.append(still_uploading)
    return created


@contextlib.contextmanager
def running_dummy_ftp(
    root_dir: Path,
    *,
    use_ftps: bool = False,
    cert_file: Path | None = None,
    key_file: Path | None = None,
    passive_ports: tuple[int, int] = (60100, 60120),
) -> Iterator[int]:
    """Start a local pyftpdlib FTP/FTPS server in a daemon thread and yield its bound port."""
    srv = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=0,
            user="onix",
            password="onix_secret",
            root_dir=root_dir,
            remote_dir="/incoming",
            passive_ports=passive_ports,
            use_ftps=use_ftps,
            cert_file=cert_file,
            key_file=key_file,
        )
    )
    port = int(srv.socket.getsockname()[1])
    thread = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    try:
        yield port
    finally:
        srv.close_all()
        thread.join(timeout=2)
