"""Stage 1 verification tests: config, dummy file generator, and live dummy FTP/FTPS server."""

from __future__ import annotations

import ftplib
import hashlib
import io
import socket
import ssl
import stat
import threading
import time
import zipfile
from pathlib import Path

import pytest
from scripts.dummy_ftp_server import build_ftp_server
from scripts.generate_dummy_files import generate_dummy_files

from onix_automation.config import DummyFtpConfig, FtpConfig
from onix_automation.errors import ConfigError


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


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


def test_generate_dummy_files_all_cases(tmp_path: Path) -> None:
    incoming = tmp_path / "incoming"
    files = generate_dummy_files(incoming, clean=True)
    names = {p.name for p in files}

    expected_names = {
        "ONIX_Daily_001.zip",
        "ONIX_Daily_002.zip",
        "ONIX_Daily_003.zip",
        "content_duplicate_001.zip",
        "corrupt_bad.zip",
        "zip_slip_traversal.zip",
        "backslash_traversal.zip",
        "symlink_entry.zip",
        "duplicate_entries.zip",
        "normalized_collision.zip",
        "encrypted_entry.zip",
        "zip_bomb_like.zip",
        "still_uploading.zip",
    }
    assert expected_names.issubset(names)

    # Valid ZIPs have .add, .xml, .dd, .upd; 002/003 have subfolders
    for valid_name, expect_nested in [
        ("ONIX_Daily_001.zip", False),
        ("ONIX_Daily_002.zip", True),
        ("ONIX_Daily_003.zip", True),
    ]:
        with zipfile.ZipFile(incoming / valid_name, "r") as zf:
            assert zf.testzip() is None
            entry_names = zf.namelist()
            assert any(n.endswith(".add") for n in entry_names)
            assert any(n.endswith(".xml") for n in entry_names)
            assert any(n.endswith(".dd") for n in entry_names)
            assert any(n.endswith(".upd") for n in entry_names)
            if expect_nested:
                assert any("/" in n for n in entry_names)

    # Content duplicate matches ONIX_Daily_001.zip SHA-256
    h1 = hashlib.sha256((incoming / "ONIX_Daily_001.zip").read_bytes()).hexdigest()
    h2 = hashlib.sha256((incoming / "content_duplicate_001.zip").read_bytes()).hexdigest()
    assert h1 == h2

    # Corrupt ZIP fails ZipFile
    with pytest.raises(zipfile.BadZipFile):
        zipfile.ZipFile(incoming / "corrupt_bad.zip", "r")

    # Zip-slip traversal
    with zipfile.ZipFile(incoming / "zip_slip_traversal.zip", "r") as zf:
        assert any(".." in n for n in zf.namelist())

    # Backslash traversal (raw ZIP headers contain literal backslashes)
    raw_backslash_zip = (incoming / "backslash_traversal.zip").read_bytes()
    assert b"..\\evil_backslash.txt" in raw_backslash_zip
    assert b"sub\\..\\..\\evil_nested.txt" in raw_backslash_zip

    # Symlink entry
    with zipfile.ZipFile(incoming / "symlink_entry.zip", "r") as zf:
        assert any(stat.S_ISLNK(info.external_attr >> 16) for info in zf.infolist())

    # Duplicate entry names
    with zipfile.ZipFile(incoming / "duplicate_entries.zip", "r") as zf:
        assert len(zf.namelist()) == 2
        assert len(set(zf.namelist())) == 1

    # Normalized collisions (dot-segment, case, NFC/NFD)
    with zipfile.ZipFile(incoming / "normalized_collision.zip", "r") as zf:
        raw = zf.namelist()
        assert "a/./b.xml" in raw and "a/b.xml" in raw
        assert "CaseFile.XML" in raw and "casefile.xml" in raw
        assert "caf\u00e9.xml" in raw and "cafe\u0301.xml" in raw

    # Encrypted entry flag
    with zipfile.ZipFile(incoming / "encrypted_entry.zip", "r") as zf:
        assert any(info.flag_bits & 0x1 for info in zf.infolist())

    # Zip-bomb-like ratio
    with zipfile.ZipFile(incoming / "zip_bomb_like.zip", "r") as zf:
        info = zf.infolist()[0]
        assert info.file_size >= 1024 * 1024
        ratio = info.file_size / max(info.compress_size, 1)
        assert ratio > 100.0

    # Still uploading has fresh mtime compared to stable files
    stable_mtime = (incoming / "ONIX_Daily_001.zip").stat().st_mtime
    fresh_mtime = (incoming / "still_uploading.zip").stat().st_mtime
    assert fresh_mtime - stable_mtime >= 60.0


def test_dummy_ftp_server_plain_mlsd_mdtm_download(tmp_path: Path) -> None:
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)

    port = _free_port()
    cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=port,
        user="onix",
        password="onix_secret",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(31000, 31020),
        use_ftps=False,
        cert_file=tmp_path / "certs" / "cert.pem",
        key_file=tmp_path / "certs" / "key.pem",
    )
    server = build_ftp_server(cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    try:
        with ftplib.FTP() as ftp:
            ftp.connect("127.0.0.1", port, timeout=5)
            ftp.login("onix", "onix_secret")
            ftp.set_pasv(True)
            ftp.cwd("/incoming")

            entries = dict(ftp.mlsd())
            assert "ONIX_Daily_001.zip" in entries
            assert "modify" in entries["ONIX_Daily_001.zip"]

            mdtm_resp = ftp.voidcmd("MDTM ONIX_Daily_001.zip")
            assert mdtm_resp.startswith("213 ")

            buf = io.BytesIO()
            ftp.retrbinary("RETR ONIX_Daily_001.zip", buf.write)
            assert buf.getvalue() == (incoming / "ONIX_Daily_001.zip").read_bytes()
    finally:
        server.close_all()
        thread.join(timeout=2)


def test_dummy_ftps_server_explicit_tls(tmp_path: Path) -> None:
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)

    port = _free_port()
    cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=port,
        user="onix",
        password="onix_secret",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(31100, 31120),
        use_ftps=True,
        cert_file=tmp_path / "certs" / "cert.pem",
        key_file=tmp_path / "certs" / "key.pem",
    )
    server = build_ftp_server(cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    try:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        with ftplib.FTP_TLS(context=ctx) as ftps:
            ftps.connect("127.0.0.1", port, timeout=5)
            ftps.login("onix", "onix_secret")
            ftps.prot_p()
            ftps.cwd("/incoming")
            names = [name for name, _facts in ftps.mlsd()]
            assert "ONIX_Daily_001.zip" in names
    finally:
        server.close_all()
        thread.join(timeout=2)
