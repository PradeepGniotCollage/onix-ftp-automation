"""Stage 6 regression tests: FTP exceptions, idle reconnect, daemon cleanup, and prod config."""

from __future__ import annotations

import ftplib
import hashlib
import logging
import socket
import threading
import time
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server

from onix_automation.config import AppConfig, DummyFtpConfig, FtpConfig
from onix_automation.errors import ConfigError, RetryableError
from onix_automation.ftp_client import FtpClient, RemoteFileInfo
from onix_automation.lock import LockManager
from onix_automation.main import _CLEANUP_LOCK, maybe_run_daemon_cleanup
from onix_automation.steps import StepContext
from onix_automation.steps.download import run_download


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ftp_cfg(port: int = 2121, timeout: int = 2) -> FtpConfig:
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


def test_ftp_connection_refused_and_unavailable_raise_retryable_not_typeerror() -> None:
    """Connection refused, DNS/unavailable, and timeout must raise RetryableError."""
    dead_port = _free_port()
    client = FtpClient(_ftp_cfg(port=dead_port, timeout=2))

    # 1. Connection refused
    with pytest.raises(RetryableError, match="FTP connection failed"):
        client.connect()

    # 2. Server unavailable / DNS error
    bad_cfg = FtpConfig(
        host="nonexistent.invalid.local",
        port=2121,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=2,
        time_source="auto",
        list_timezone="UTC",
    )
    with (
        patch("ftplib.FTP.connect", side_effect=socket.gaierror("Name or service not known")),
        pytest.raises(RetryableError, match="FTP connection failed"),
    ):
        FtpClient(bad_cfg).connect()

    # 3. Connection timeout
    with (
        patch("ftplib.FTP.connect", side_effect=TimeoutError("timed out")),
        pytest.raises(RetryableError, match="FTP connection failed"),
    ):
        client.connect()


@pytest.mark.parametrize(
    "exc",
    [
        EOFError("unexpected EOF"),
        ftplib.error_temp("421 Timeout"),
        TimeoutError("socket timed out"),
        ConnectionResetError("connection reset by peer"),
    ],
)
def test_ftp_download_interrupted_and_timeout_raise_retryable(
    tmp_path: Path, exc: Exception
) -> None:
    """Interrupted or timed-out FTP download must raise RetryableError, never TypeError."""
    client = FtpClient(_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.retrbinary.side_effect = exc
    client._ftp = mock_ftp

    with pytest.raises(RetryableError, match="FTP download failed"):
        client.download_file("/incoming/test.zip", tmp_path / "out.zip.part")


def test_ftp_ensure_connected_reconnects_only_when_needed() -> None:
    """ensure_connected reuses healthy socket and reconnects when NOOP fails."""
    client = FtpClient(_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    client._ftp = mock_ftp

    with patch.object(client, "connect") as mock_connect:
        client.ensure_connected()
        mock_ftp.voidcmd.assert_called_once_with("NOOP")
        mock_connect.assert_not_called()

        mock_ftp.voidcmd.side_effect = ftplib.error_temp("421 Idle timeout")
        client.ensure_connected()
        mock_connect.assert_called_once()


def test_ftp_live_idle_disconnect_reconnects_before_second_file(tmp_path: Path) -> None:
    """After file 1 succeeds and FTP socket is closed, file 2 reconnects and downloads cleanly."""
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    for name in ("file1.zip", "file2.zip"):
        with zipfile.ZipFile(incoming / name, "w") as zf:
            zf.writestr("a.xml", f"<onix>{name}</onix>")

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31400, 31420),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    try:
        with FtpClient(_ftp_cfg(port=port, timeout=5)) as ftp_client:
            entries = {e.name: e for e in ftp_client.list_files("/incoming")}
            assert "file1.zip" in entries and "file2.zip" in entries

            def _make_ctx(file_id: int, info: RemoteFileInfo) -> StepContext:
                from tests.test_stage4_pipeline_and_cli import _make_app_cfg

                cfg = _make_app_cfg(tmp_path, ftp_port=port)
                db = MagicMock()
                mtime_naive = (
                    info.modified_at.replace(tzinfo=None, microsecond=0)
                    if info.modified_at
                    else None
                )

                def _run_with_retry(fn, operation_name=""):  # type: ignore[no-untyped-def]
                    conn = MagicMock()
                    cur = conn.cursor.return_value
                    if operation_name == "download_load_registry":
                        cur.fetchone.return_value = (info.size, mtime_naive, None)
                    elif operation_name == "download_record":
                        cur.fetchone.return_value = None
                    return fn(conn)

                db.run_with_retry.side_effect = _run_with_retry
                return StepContext(
                    app_cfg=cfg,
                    db=db,
                    lock_manager=MagicMock(spec=LockManager),
                    ftp_client=ftp_client,
                    run_id=1,
                    process_id=file_id,
                    file_id=file_id,
                    fencing_token=1,
                    remote_file_name=info.name,
                    remote_file_path=info.remote_path,
                    expected_file_size=info.size,
                    existing_checksum=None,
                    lock_lost_event=threading.Event(),
                )

            ctx1 = _make_ctx(1, entries["file1.zip"])
            assert run_download(ctx1) == 1
            assert ctx1.local_zip_path is not None and ctx1.local_zip_path.exists()

            # Simulate server/network closing the idle FTP control socket between files
            assert ftp_client._ftp is not None
            ftp_client._ftp.close()

            ctx2 = _make_ctx(2, entries["file2.zip"])
            assert run_download(ctx2) == 1
            assert ctx2.local_zip_path is not None and ctx2.local_zip_path.exists()
            expected_sha = hashlib.sha256((incoming / "file2.zip").read_bytes()).hexdigest()
            assert ctx2.source_zip_checksum == expected_sha
    finally:
        server.close_all()
        thread.join(timeout=2)


def test_daemon_cleanup_scheduling_overlap_and_error_isolation(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Cleanup respects interval, prevents overlap, logs outcome, and never crashes daemon."""
    from tests.test_stage4_pipeline_and_cli import _make_app_cfg

    cfg = _make_app_cfg(tmp_path)
    object.__setattr__(cfg.ops, "cleanup_interval_seconds", 60)
    db = MagicMock()

    with patch("onix_automation.main.run_cleanup") as mock_clean:
        mock_clean.return_value = MagicMock(deleted_paths=["a"], events_pruned=2)

        # Interval not yet elapsed -> skipped
        last = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=100.0, now_monotonic=120.0)
        assert last == 100.0
        mock_clean.assert_not_called()

        # Interval elapsed -> runs and logs
        with caplog.at_level(logging.INFO):
            last = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=100.0, now_monotonic=165.0)
        assert last == 165.0
        mock_clean.assert_called_once_with(cfg, db, dry_run=False)
        assert "Scheduled daemon cleanup completed" in caplog.text

        # Overlap guard: lock already held -> skipped
        assert _CLEANUP_LOCK.acquire(blocking=False)
        try:
            last2 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=165.0, now_monotonic=300.0)
            assert last2 == 165.0
            assert mock_clean.call_count == 1
        finally:
            _CLEANUP_LOCK.release()

        # Cleanup failure does not crash daemon
        mock_clean.side_effect = RuntimeError("disk permission error")
        with caplog.at_level(logging.WARNING):
            last3 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=165.0, now_monotonic=300.0)
        assert last3 == 300.0
        assert "Scheduled daemon cleanup failed" in caplog.text

        # Disabled when CLEANUP_INTERVAL_SECONDS=0
        object.__setattr__(cfg.ops, "cleanup_interval_seconds", 0)
        last4 = maybe_run_daemon_cleanup(cfg, db, last_cleanup_at=300.0, now_monotonic=99999.0)
        assert last4 == 300.0


def test_production_config_validation_blocks_root_stubs_and_unverified_ftps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """APP_ENV=production rejects root DB user, stub adapters, and unverified FTPS."""
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "db.internal")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    cfg = AppConfig.from_env()
    assert cfg.db.user == "onix_app"

    # Root DB user blocked
    monkeypatch.setenv("DB_USER", "root")
    with pytest.raises(ConfigError, match="root"):
        AppConfig.from_env()
    monkeypatch.setenv("DB_USER", "onix_app")

    # Stub adapter blocked
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER",
        "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
    )
    with pytest.raises(ConfigError, match="stub adapter"):
        AppConfig.from_env()
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    # Unverified FTPS blocked
    monkeypatch.setenv("FTP_TLS_VERIFY", "false")
    with pytest.raises(ConfigError, match="FTP_TLS_VERIFY"):
        AppConfig.from_env()


def test_docker_compose_restart_policies_present() -> None:
    """Verify mysql, ftp, and app services all declare restart: unless-stopped."""
    compose_path = Path(__file__).resolve().parent.parent / "docker-compose.yml"
    text = compose_path.read_text(encoding="utf-8")
    assert text.count("restart: unless-stopped") == 3
