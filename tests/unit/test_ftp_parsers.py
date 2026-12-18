"""Feature tests: unit/test_ftp_parsers.py."""

from __future__ import annotations

import base64
import ftplib
import hashlib
import io
import socket
import ssl
import stat as _stat
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import paramiko
import pytest

from onix_automation.config import (
    AppConfig,
    FtpConfig,
)
from onix_automation.errors import ConfigError, NonRetryableError, RetryableError
from onix_automation.ftp_client import (
    FtpClient,
    is_safe_remote_filename,
    parse_list_line,
    parse_mdtm_response,
    parse_mlsd_modify,
    verify_ssh_host_key,
)
from onix_automation.scanner import compute_dedupe_key
from tests.helpers import free_port as _free_port
from tests.helpers import ftp_cfg as _local_ftp_cfg


def _make_ftp_cfg(*, time_source: str = "mdtm") -> FtpConfig:
    return FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=False,
        tls_ca_file=None,
        timeout=10,
        time_source=time_source,
        list_timezone="UTC",
    )


def test_dedupe_key_and_content_identity_scenarios() -> None:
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


def test_ftp_client_connect_leak_list_feb29_mlsd_mdtm_and_stat_file() -> None:
    # 1. Feb 29 in leap-year fallback (2025 -> 2024-02-29) and non-leap fallback (2026 -> None)
    parsed_2025 = parse_list_line(
        "-rw-r--r-- 1 ftp ftp 1234 Feb 29 10:00 leap.zip",
        "UTC",
        datetime(2025, 3, 1, 12, 0, tzinfo=UTC),
    )
    assert parsed_2025 == ("leap.zip", 1234, datetime(2024, 2, 29, 10, 0, tzinfo=UTC))
    parsed_2026 = parse_list_line(
        "-rw-r--r-- 1 ftp ftp 1234 Feb 29 10:00 leap.zip",
        "UTC",
        datetime(2026, 3, 1, 12, 0, tzinfo=UTC),
    )
    assert parsed_2026 == ("leap.zip", 1234, None)

    # 2. Failed connect closes local ftp socket
    mock_ftp = MagicMock()
    mock_ftp.login.side_effect = ftplib.error_perm("530 Login incorrect")
    cfg = FtpConfig(
        "ftp.test", 21, "u", "p", "/incoming", True, False, True, None, 5, "auto", "UTC"
    )
    client = FtpClient(cfg)
    with (
        patch("onix_automation.ftp_client.ftplib.FTP", return_value=mock_ftp),
        pytest.raises(RetryableError),
    ):
        client.connect()
    mock_ftp.close.assert_called_once()

    # 3. _list_via_mdtm treats 550 No files found as empty list
    mock_ftp2 = MagicMock()
    mock_ftp2.nlst.side_effect = ftplib.error_perm("550 No files found")
    assert client._list_via_mdtm(mock_ftp2, "/incoming") == []

    # 4. _list_via_mlsd raises RetryableError when size fact missing
    mock_ftp3 = MagicMock()
    mock_ftp3.mlsd.return_value = [("a.zip", {"type": "file"})]
    with pytest.raises(RetryableError, match="missing 'size'"):
        client._list_via_mlsd(mock_ftp3, "/incoming")

    # 5. stat_file in mlsd fallback calls cwd(remote_dir)
    mlsd_cfg = FtpConfig(
        "ftp.test", 21, "u", "p", "/incoming", True, False, True, None, 5, "mlsd", "UTC"
    )
    mlsd_client = FtpClient(mlsd_cfg)
    mock_ftp4 = MagicMock()
    mock_ftp4.sock = object()
    mock_ftp4.sendcmd.side_effect = ftplib.error_perm("502 MLST not implemented")
    mock_ftp4.mlsd.return_value = [("target.zip", {"type": "file", "size": "42"})]
    mlsd_client._ftp = mock_ftp4
    res = mlsd_client.stat_file("/incoming/target.zip")
    assert res is not None and res.size == 42
    mock_ftp4.cwd.assert_called_once_with("/incoming")


def test_ftp_client_invalid_dates_mlst_size_and_stat_network_error() -> None:
    # DOS LIST invalid date -> (name, size, None), no ValueError
    parsed = parse_list_line("99-99-2026  10:00AM       1234 bad_dos.zip", "UTC")
    assert parsed == ("bad_dos.zip", 1234, None)

    cfg = AppConfig.from_env  # unused
    assert cfg is not None
    from onix_automation.config import FtpConfig

    fcfg = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="u",
        password="p",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=False,
        tls_ca_file=None,
        timeout=5,
        time_source="auto",
        list_timezone="UTC",
        clock_offset_seconds=0,
    )
    client = FtpClient(fcfg)
    mock_ftp = MagicMock()
    client._ftp = mock_ftp

    # Bad MLST size -> RetryableError (not KeyError/ValueError)
    mock_ftp.sendcmd.return_value = (
        "250-Listing\n type=file;size=abc;modify=20261210100000; /incoming/a.zip\n250 End"
    )
    with pytest.raises(RetryableError, match="invalid 'size'"):
        client._stat_via_mlst(mock_ftp, "/incoming/a.zip")

    # Missing MLST size -> RetryableError (not KeyError)
    mock_ftp.sendcmd.return_value = (
        "250-Listing\n type=file;modify=20261210100000; /incoming/a.zip\n250 End"
    )
    with pytest.raises(RetryableError, match="missing 'size'"):
        client._stat_via_mlst(mock_ftp, "/incoming/a.zip")

    # Bad MLST modify -> RetryableError (not ValueError)
    mock_ftp.sendcmd.return_value = (
        "250-Listing\n type=file;size=10;modify=20260230100000; /incoming/a.zip\n250 End"
    )
    with pytest.raises(RetryableError, match="invalid 'modify'"):
        client._stat_via_mlst(mock_ftp, "/incoming/a.zip")

    # Network error in stat_file -> RetryableError
    mock_ftp.sendcmd.side_effect = OSError("socket reset")
    with pytest.raises(RetryableError, match="stat_file"):
        client.stat_file("/incoming/a.zip")


def test_list_via_mdtm_invalid_date_and_stat_file_ssl_error() -> None:
    """_list_via_mdtm raises RetryableError on bad MDTM date; stat_file handles OSError/SSLError."""

    class _FakeFtp:
        def cwd(self, _path: str) -> None:
            return None

        def nlst(self) -> list[str]:
            return ["bad_mdtm.add.zip"]

        def voidcmd(self, cmd: str) -> str:
            if cmd == "TYPE I":
                return "200 Type set to I"
            if cmd.startswith("MDTM "):
                return "213 not-a-timestamp"
            return "200 OK"

        def size(self, _name: str) -> int:
            return 123

        def sendcmd(self, cmd: str) -> str:
            if cmd.startswith("MLST "):
                raise ssl.SSLError("tls read failure")
            return "200 OK"

    client = FtpClient(_make_ftp_cfg(time_source="mdtm"))
    client._ftp = _FakeFtp()  # type: ignore[assignment]

    with pytest.raises(RetryableError, match="Invalid MDTM timestamp"):
        client.list_files()

    mlsd_client = FtpClient(_make_ftp_cfg(time_source="mlsd"))
    mlsd_client._ftp = _FakeFtp()  # type: ignore[assignment]
    with pytest.raises(RetryableError, match="FTP stat_file MLST failed"):
        mlsd_client.stat_file("/incoming/bad_mdtm.add.zip")

    # Also verify ftplib.error_temp in MLST raises RetryableError cleanly
    class _TempErrFtp(_FakeFtp):
        def sendcmd(self, cmd: str) -> str:
            if cmd.startswith("MLST "):
                raise ftplib.error_temp("421 Timeout")
            return "200 OK"

    mlsd_client._ftp = _TempErrFtp()  # type: ignore[assignment]
    with pytest.raises(RetryableError, match="FTP stat_file MLST failed"):
        mlsd_client.stat_file("/incoming/bad_mdtm.add.zip")


def test_ftp_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FTP_HOST", "ftp.example.com")
    monkeypatch.setenv("FTP_PORT", "2121")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "secret")
    monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
    monkeypatch.setenv("FTP_PASSIVE", "true")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("FTP_TIME_SOURCE", "auto")

    cfg = FtpConfig.from_env()
    assert cfg.host == "ftp.example.com"
    assert cfg.port == 2121
    assert cfg.use_ftps is False
    assert cfg.tls_verify is True

    monkeypatch.setenv("FTP_TIME_SOURCE", "invalid")
    with pytest.raises(ConfigError):
        FtpConfig.from_env()

    monkeypatch.setenv("FTP_TIME_SOURCE", "auto")
    monkeypatch.delenv("FTP_HOST")
    with pytest.raises(ConfigError):
        FtpConfig.from_env()


def test_ftp_remote_dir_validation_and_mdtm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Relative FTP_REMOTE_DIR rejected; absolute accepted; valid/invalid MDTM handled."""
    from datetime import UTC, datetime

    from onix_automation.config import FtpConfig
    from onix_automation.errors import ConfigError
    from onix_automation.ftp_client import parse_mdtm_response

    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "secret")
    monkeypatch.setenv("FTP_REMOTE_DIR", "incoming")
    with pytest.raises(ConfigError, match="FTP_REMOTE_DIR must be an absolute path"):
        FtpConfig.from_env()

    monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
    cfg = FtpConfig.from_env()
    assert cfg.remote_dir == "/incoming"

    assert parse_mdtm_response("213 20261201102030") == datetime(
        2026, 12, 1, 10, 20, 30, tzinfo=UTC
    )
    with pytest.raises(ValueError):
        parse_mdtm_response("213 bad-date")


def test_mlsd_and_list_skip_bad_entries_keep_good_entries() -> None:
    cfg = FtpConfig(
        host="127.0.0.1",
        port=21,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="UTC",
    )
    client = FtpClient(cfg)
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.return_value = [
        ("good1.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("missing_size.zip", {"type": "file", "modify": "20261201100000"}),
        ("bad_size.zip", {"type": "file", "size": "N/A", "modify": "20261201100000"}),
        ("bad_mod.zip", {"type": "file", "size": "100", "modify": "garbage"}),
        ("good2.zip", {"type": "file", "size": "200", "modify": "20261201100500"}),
    ]
    client._ftp = mock_ftp
    res = client.list_files()
    assert [r.name for r in res] == ["good1.zip", "good2.zip"]
    assert len(client.last_invalid_entries) == 3


def test_listing_rejects_unsafe_names_and_symlinks() -> None:
    assert is_safe_remote_filename("good_001.zip") is True
    for bad in ("../../etc/evil.zip", "sub/x.zip", "bad\\x.zip", "evil\x00.zip", "bad\nname.zip"):
        assert is_safe_remote_filename(bad) is False

    assert (
        parse_list_line("lrwxrwxrwx 1 user group 12 Dec 01 10:00 link.zip -> /etc/passwd", "UTC")
        is None
    )

    cfg = FtpConfig(
        host="127.0.0.1",
        port=21,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="mlsd",
        list_timezone="UTC",
    )
    client = FtpClient(cfg)
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.mlsd.return_value = [
        ("../../etc/evil.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("sub/x.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("nl\nname.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
        ("valid.zip", {"type": "file", "size": "100", "modify": "20261201100000"}),
    ]
    client._ftp = mock_ftp
    res = client.list_files()
    assert [r.name for r in res] == ["valid.zip"]


def test_ftp_list_timezone_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FTP_HOST", "localhost")
    monkeypatch.setenv("FTP_USER", "u")
    monkeypatch.setenv("FTP_PASSWORD", "p")
    monkeypatch.setenv("FTP_LIST_TIMEZONE", "Invalid/Zone")
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE"):
        FtpConfig.from_env()

    monkeypatch.delenv("FTP_LIST_TIMEZONE")
    monkeypatch.setenv("FTP_TIME_SOURCE", "list")
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE is required"):
        FtpConfig.from_env()

    monkeypatch.setenv("FTP_TIME_SOURCE", "auto")
    cfg = FtpConfig.from_env()
    assert cfg.list_timezone is None


def test_mlsd_mdtm_list_time_parsing_and_dedupe_key_precision() -> None:
    mlsd_dt = parse_mlsd_modify("20261205102030.789")
    mdtm_dt = parse_mdtm_response("213 20261205102030")
    assert mlsd_dt == mdtm_dt == datetime(2026, 12, 5, 10, 20, 30, tzinfo=UTC)

    k1 = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, mlsd_dt)
    k2 = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, mdtm_dt)
    assert k1 == k2

    k_none = compute_dedupe_key("/incoming/a.zip", "a.zip", 1024, None)
    assert len(k_none) == 64 and k_none != k1

    # LIST Unix line in America/New_York (EST = UTC-5 in Dec) -> 15:30 UTC
    ref = datetime(2026, 12, 6, 0, 0, 0, tzinfo=UTC)
    parsed = parse_list_line(
        "-rw-r--r-- 1 onix onix 2048 Dec 05 10:30 ONIX_001.zip",
        list_timezone="America/New_York",
        reference_utc=ref,
    )
    assert parsed == (
        "ONIX_001.zip",
        2048,
        datetime(2026, 12, 5, 15, 30, 0, tzinfo=UTC),
    )
    # Directory entry skipped
    assert (
        parse_list_line(
            "drwxr-xr-x 2 onix onix 4096 Dec 05 10:30 subdir",
            list_timezone="UTC",
            reference_utc=ref,
        )
        is None
    )


def test_ftp_client_auto_fallback_chain_and_missing_list_timezone() -> None:
    import ftplib

    cfg_with_tz = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="u",
        password="p",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="America/New_York",
    )
    client = FtpClient(cfg_with_tz)
    fake_ftp = MagicMock()
    fake_ftp.mlsd.side_effect = ftplib.error_perm("500 MLSD not supported")
    fake_ftp.nlst.return_value = ["a.zip"]
    fake_ftp.size.return_value = 512
    fake_ftp.voidcmd.side_effect = ftplib.error_perm("502 MDTM not supported")

    def fake_retrlines(_cmd: str, cb: object) -> None:
        cb("-rw-r--r-- 1 onix onix 512 Dec 05 10:30 a.zip")  # type: ignore[operator]

    fake_ftp.retrlines.side_effect = fake_retrlines
    client._ftp = fake_ftp

    files = client.list_files()
    assert len(files) == 1
    assert files[0].name == "a.zip"
    assert files[0].time_source == "list"

    # Without FTP_LIST_TIMEZONE, falling back to LIST must fail with ConfigError
    cfg_no_tz = FtpConfig(
        host="127.0.0.1",
        port=2121,
        user="u",
        password="p",
        remote_dir="/incoming",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone=None,
    )
    client_no_tz = FtpClient(cfg_no_tz)
    client_no_tz._ftp = fake_ftp
    with pytest.raises(ConfigError, match="FTP_LIST_TIMEZONE"):
        client_no_tz.list_files()


def test_ftp_connection_refused_and_unavailable_raise_retryable_not_typeerror() -> None:
    """Connection refused, DNS/unavailable, and timeout must raise RetryableError."""
    dead_port = _free_port()
    client = FtpClient(_local_ftp_cfg(port=dead_port, timeout=2))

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
    client = FtpClient(_local_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.retrbinary.side_effect = exc
    client._ftp = mock_ftp

    with pytest.raises(RetryableError, match="FTP download failed"):
        client.download_file("/incoming/test.zip", tmp_path / "out.zip.part")


def test_ftp_ensure_connected_reconnects_only_when_needed() -> None:
    """ensure_connected reuses healthy socket and reconnects when NOOP fails."""
    client = FtpClient(_local_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    client._ftp = mock_ftp

    with patch.object(client, "connect") as mock_connect:
        client.ensure_connected()
        mock_ftp.voidcmd.assert_called_once_with("NOOP")
        mock_connect.assert_not_called()

        mock_ftp.voidcmd.side_effect = ftplib.error_temp("421 Idle timeout")
        client.ensure_connected()
        mock_connect.assert_called_once()


def test_unsupported_ftp_list_format_raises_retryable() -> None:
    from tests.helpers import ftp_cfg as _local_ftp_cfg

    client = FtpClient(_local_ftp_cfg())
    mock_ftp = MagicMock(spec=ftplib.FTP)
    mock_ftp.retrlines.side_effect = lambda _cmd, cb: cb("UNSUPPORTED_FORMAT_LINE 123 abc.zip")
    with pytest.raises(RetryableError, match="unparseable"):
        client._list_via_list(mock_ftp, "/incoming")


def test_sftp_verify_host_key_winscp_openssh_md5_and_known_hosts(tmp_path: Path) -> None:
    key = paramiko.RSAKey.generate(2048)
    raw = key.asbytes()
    sha256_b64 = base64.b64encode(hashlib.sha256(raw).digest()).decode("ascii").rstrip("=")
    md5_colon = ":".join(f"{b:02x}" for b in hashlib.md5(raw).digest())

    # 1. WinSCP format ("ssh-rsa 2048 <base64>") and OpenSSH SHA256
    verify_ssh_host_key(
        key,
        host="sftp.example.com",
        port=21222,
        expected_fingerprint=f"ssh-rsa 2048 {sha256_b64}",
    )
    verify_ssh_host_key(
        key,
        host="sftp.example.com",
        port=21222,
        expected_fingerprint=f"SHA256:{sha256_b64}",
    )
    verify_ssh_host_key(
        key,
        host="sftp.example.com",
        port=21222,
        expected_fingerprint=f"ssh-rsa 2048 {md5_colon}",
    )

    # 2. Mismatch / wrong bit length / wrong algo rejected cleanly
    with pytest.raises(NonRetryableError, match="verification failed"):
        verify_ssh_host_key(
            key,
            host="sftp.example.com",
            port=21222,
            expected_fingerprint="ssh-rsa 2048 WRONGFINGERPRINT",
        )
    with pytest.raises(NonRetryableError, match="bit length mismatch"):
        verify_ssh_host_key(
            key,
            host="sftp.example.com",
            port=21222,
            expected_fingerprint=f"ssh-rsa 4096 {sha256_b64}",
        )
    with pytest.raises(NonRetryableError, match="algorithm mismatch"):
        verify_ssh_host_key(
            key,
            host="sftp.example.com",
            port=21222,
            expected_fingerprint=f"ssh-ed25519 256 {sha256_b64}",
        )

    # 3. Missing fingerprint/known_hosts rejected unless allow_unknown=True
    with pytest.raises(NonRetryableError, match="verification required"):
        verify_ssh_host_key(key, host="sftp.example.com", port=21222)
    verify_ssh_host_key(key, host="sftp.example.com", port=21222, allow_unknown=True)

    # 4. known_hosts file verification
    kh_file = tmp_path / "known_hosts"
    kh_file.write_text(
        f"[sftp.example.com]:21222 {key.get_name()} {key.get_base64()}\n",
        encoding="utf-8",
    )
    verify_ssh_host_key(
        key,
        host="sftp.example.com",
        port=21222,
        known_hosts_file=str(kh_file),
    )


def test_sftp_client_readonly_connect_list_stat_download_and_no_writes(tmp_path: Path) -> None:
    key = paramiko.RSAKey.generate(2048)
    sha256_b64 = (
        base64.b64encode(hashlib.sha256(key.asbytes()).digest()).decode("ascii").rstrip("=")
    )
    cfg = FtpConfig(
        host="sftp.example.com",
        port=21222,
        user="onix",
        password="onix_secret",
        remote_dir="/outgoing",
        passive=True,
        use_ftps=False,
        tls_verify=True,
        tls_ca_file=None,
        timeout=5,
        time_source="auto",
        list_timezone="UTC",
        clock_offset_auto=True,
        clock_probe_allow_upload=True,
        recursive_dirs=("sub",),
        protocol="sftp",
        sftp_host_key_fingerprint=f"ssh-rsa 2048 {sha256_b64}",
    )

    attr_file = paramiko.SFTPAttributes()
    attr_file.filename = "ONIX_001.zip"
    attr_file.st_mode = _stat.S_IFREG | 0o644
    attr_file.st_size = 11
    attr_file.st_mtime = 1766000000

    attr_dir = paramiko.SFTPAttributes()
    attr_dir.filename = "other_dir"
    attr_dir.st_mode = _stat.S_IFDIR | 0o755

    attr_sub = paramiko.SFTPAttributes()
    attr_sub.filename = "ONIX_002.zip"
    attr_sub.st_mode = _stat.S_IFREG | 0o644
    attr_sub.st_size = 5
    attr_sub.st_mtime = 1766000010

    mock_sock = MagicMock()
    mock_transport = MagicMock()
    mock_transport.get_remote_server_key.return_value = key
    mock_transport.is_active.return_value = True

    mock_sftp = MagicMock()
    mock_sftp.listdir_attr.side_effect = [
        [attr_file, attr_dir],
        [attr_sub],
    ]
    mock_sftp.stat.return_value = attr_file

    class _FakeRemoteFile(io.BytesIO):
        def set_pipelined(self, _flag: bool) -> None:
            return None

    mock_sftp.open.return_value = _FakeRemoteFile(b"HELLO_SFTP!")

    with (
        patch("onix_automation.ftp_client.socket.create_connection", return_value=mock_sock),
        patch("onix_automation.ftp_client.paramiko.Transport", return_value=mock_transport),
        patch(
            "onix_automation.ftp_client.paramiko.SFTPClient.from_transport", return_value=mock_sftp
        ),
    ):
        client = FtpClient(cfg)
        with client:
            # 1. Host key checked and password auth performed; probe upload NEVER occurs on SFTP
            mock_transport.auth_password.assert_called_once_with("onix", "onix_secret")
            assert client.detect_clock_offset_seconds() == 0

            # 2. List & recursive dirs + ignored dirs
            files = client.list_files()
            assert [f.remote_path for f in files] == [
                "/outgoing/ONIX_001.zip",
                "/outgoing/sub/ONIX_002.zip",
            ]
            assert all(f.time_source == "sftp" for f in files)
            assert client.last_ignored_dirs == ["/outgoing/other_dir"]

            # 3. stat_file
            st = client.stat_file("/outgoing/ONIX_001.zip")
            assert st is not None and st.size == 11 and st.time_source == "sftp"

            # 4. download_file (read-only binary stream)
            dest = tmp_path / "dl" / "ONIX_001.zip"
            client.download_file("/outgoing/ONIX_001.zip", dest)
            assert dest.read_bytes() == b"HELLO_SFTP!"

            # 5. REMOTE_ACTION=none performs ZERO remote writes/deletes/renames
            client.apply_remote_action(
                "/outgoing/ONIX_001.zip",
                action="none",
                archive_dir="/archive",
            )
            mock_sftp.remove.assert_not_called()
            mock_sftp.posix_rename.assert_not_called()
            mock_sftp.rename.assert_not_called()
            mock_sftp.mkdir.assert_not_called()
            mock_sftp.open.assert_called_once_with("/outgoing/ONIX_001.zip", "rb")

        mock_sftp.close.assert_called()
        mock_transport.close.assert_called()
