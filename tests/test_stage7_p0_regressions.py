"""Stage 7 P0 regression tests: P0-1, P0-2, P0-3, P0-4."""

from __future__ import annotations

import ftplib
import json
import os
import random
import socket
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path
from unittest.mock import patch

import pytest
from pyftpdlib.handlers import FTPHandler
from scripts.dummy_ftp_server import build_ftp_server
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

from onix_automation.config import (
    ComponentConfig,
    FtpConfig,
    OrchestratorConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient
from onix_automation.main import main as cli_main
from onix_automation.scanner import create_automation_run
from onix_automation.worker import Worker


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _make_pseudo_random_onix_bytes(target_bytes: int, seed: int) -> bytes:
    """Generate pseudo-random ONIX-like XML (~10-18x deflate ratio) of exact target_bytes."""
    rng = random.Random(seed)
    buf = bytearray(b'<?xml version="1.0" encoding="UTF-8"?>\n<ONIXMessage release="3.0">\n')
    words = [
        b"<Product><RecordReference>",
        b"</RecordReference><NotificationType>03</NotificationType>",
        b"<TitleText>",
        b"</TitleText><Contributor><PersonName>",
        b"</PersonName></Contributor></Product>\n",
    ]
    alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 "
    chunk = bytearray()
    while len(chunk) < 65536:
        token = bytes(rng.choice(alphabet) for _ in range(24))
        chunk.extend(words[0])
        chunk.extend(token)
        chunk.extend(words[1])
        chunk.extend(words[2])
        chunk.extend(bytes(rng.choice(alphabet) for _ in range(32)))
        chunk.extend(words[3])
        chunk.extend(bytes(rng.choice(alphabet) for _ in range(20)))
        chunk.extend(words[4])
    chunk_bytes = bytes(chunk)
    while len(buf) + len(chunk_bytes) < target_bytes:
        # Vary a few bytes per block so deflate ratio stays ~10-18x rather than 1000x
        block = bytearray(chunk_bytes)
        for idx in range(0, len(block), 512):
            block[idx] = rng.choice(alphabet)
        buf.extend(block)
    rem = target_bytes - len(buf)
    if rem > 0:
        buf.extend(b"<!--" + b"X" * max(0, rem - 7) + b"-->")
    return bytes(buf[:target_bytes])


# ---------------------------------------------------------------------------
# P0-1: Real ONIX file sizes & single-component routing
# ---------------------------------------------------------------------------
def test_p0_1_default_limits_and_component_routing_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default config supports >=2 GiB files, 1800s timeout, and optional per-component items."""
    for k in (
        "MAX_FILE_BYTES",
        "MAX_UNCOMPRESSED_BYTES",
        "REQUIRE_ITEMS_PER_COMPONENT",
        "ITEM_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(k, raising=False)

    zcfg = ZipValidationConfig.from_env()
    ccfg = ComponentConfig.from_env()
    assert zcfg.max_file_bytes == 2147483648
    assert zcfg.max_uncompressed_bytes == 4294967296
    assert zcfg.max_compression_ratio == 100.0
    assert ccfg.require_items_per_component is False
    assert ccfg.item_timeout_seconds == 1800


@pytest.mark.slow
@pytest.mark.mysql_integration
def test_p0_1_real_onix_sizes_and_single_component_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """~112 MB .add.zip and ~96 MB .upd.zip reach COMPLETED with 0 retries under defaults."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    add_payload = _make_pseudo_random_onix_bytes(115_000_000, seed=101)
    upd_payload = _make_pseudo_random_onix_bytes(98_000_000, seed=202)

    add_zip = incoming / "760725_15689_20261120_00000.add.zip"
    with zipfile.ZipFile(add_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("760725_15689_20261120_00000.add", add_payload)

    upd_zip = incoming / "760725_15689_20261120_00000.upd.zip"
    with zipfile.ZipFile(upd_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("760725_15689_20261120_00000.upd", upd_payload)

    port = _free_port()
    server = build_ftp_server(
        _make_app_cfg(tmp_path, ftp_port=port).ftp
        and __import__("onix_automation.config", fromlist=["DummyFtpConfig"]).DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31500, 31520),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    # Use default ZipValidationConfig & ComponentConfig from env
    for k in (
        "MAX_FILE_BYTES",
        "MAX_UNCOMPRESSED_BYTES",
        "REQUIRE_ITEMS_PER_COMPONENT",
        "ITEM_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(k, raising=False)
    base_cfg = _make_app_cfg(tmp_path, ftp_port=port)
    app_cfg = type(base_cfg)(
        db=base_cfg.db,
        ftp=base_cfg.ftp,
        orch=OrchestratorConfig(
            max_retries=3,
            backoff_base=1,
            backoff_cap=5,
            lease_timeout_seconds=300,
            heartbeat_seconds=30,
            heartbeat_fail_limit_seconds=90,
            stable_check_seconds=0,
            stable_age_seconds=0,
            ordering_mode="skip_blocked",
        ),
        storage=base_cfg.storage,
        zip_val=ZipValidationConfig.from_env(),
        components=ComponentConfig.from_env(),
        ops=base_cfg.ops,
        business_db=None,
    )
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 2
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT fr.remote_file_name, pm.process_status, pm.retry_count "
                "FROM ftp_file_registry fr JOIN process_manager pm ON pm.file_id = fr.file_id "
                "ORDER BY fr.file_id ASC"
            )
            rows = cur.fetchall()
            assert len(rows) == 2
            for _name, status, retries in rows:
                assert status == "COMPLETED"
                assert retries == 0
            cur.close()

        archives = list(app_cfg.storage.archive_dir.glob("*.zip"))
        assert len(archives) == 2
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# P0-2: FTP server without MLSD + TYPE I before SIZE + silent-zero guard
# ---------------------------------------------------------------------------
def _build_no_mlsd_server(tmp_path: Path, incoming: Path, port: int) -> object:
    from pyftpdlib.authorizers import DummyAuthorizer
    from pyftpdlib.servers import FTPServer

    class NoMlsdHandler(FTPHandler):
        proto_cmds = {k: v for k, v in FTPHandler.proto_cmds.items() if k not in {"MLSD", "MLST"}}

    auth = DummyAuthorizer()
    auth.add_user("onix", "onix_secret", str(tmp_path / "ftp_root"), perm="elradfmwMT")
    handler = NoMlsdHandler
    handler.authorizer = auth
    handler.passive_ports = range(31521, 31540)
    return FTPServer(("127.0.0.1", port), handler)


def test_p0_2_ftp_without_mlsd_discovers_files_and_silent_zero_guard(tmp_path: Path) -> None:
    """Without MLSD/MLST, auto & mdtm & list all discover files, and silent-zero guard fires."""
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    for i in range(1, 4):
        with zipfile.ZipFile(incoming / f"batch_{i}.zip", "w") as zf:
            zf.writestr("book.xml", f"<book>{i}</book>")

    port = _free_port()
    server = _build_no_mlsd_server(tmp_path, incoming, port)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    try:
        for mode in ("auto", "mdtm", "list"):
            cfg = FtpConfig(
                host="127.0.0.1",
                port=port,
                user="onix",
                password="onix_secret",
                remote_dir="/incoming",
                passive=True,
                use_ftps=False,
                tls_verify=True,
                tls_ca_file=None,
                timeout=5,
                time_source=mode,
                list_timezone="UTC",
            )
            with FtpClient(cfg) as client:
                listed = client.list_files("/incoming")
                assert len(listed) == 3, f"Expected 3 files in mode={mode}, got {len(listed)}"

                if mode in {"auto", "mdtm"}:
                    # stat_file must NOT call list_files for the whole directory
                    with patch.object(
                        client, "list_files", side_effect=AssertionError("full list")
                    ):
                        st = client.stat_file("/incoming/batch_1.zip")
                        assert st is not None
                        assert st.name == "batch_1.zip"
                        assert st.size > 0
                else:
                    st = client.stat_file("/incoming/batch_1.zip")
                    assert st is not None
                    assert st.name == "batch_1.zip"
                    assert st.size > 0

        # Silent-zero guard: NLST returns names, SIZE fails for every entry -> RetryableError
        cfg_mdtm = FtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=True,
            tls_ca_file=None,
            timeout=5,
            time_source="mdtm",
            list_timezone="UTC",
        )
        with FtpClient(cfg_mdtm) as client:
            assert client._ftp is not None
            with (
                patch.object(
                    client._ftp,
                    "size",
                    side_effect=ftplib.error_perm("550 SIZE not allowed in ASCII mode"),
                ),
                patch.object(
                    client._ftp,
                    "cwd",
                    side_effect=lambda d: (
                        None
                        if d == "/incoming"
                        else (_ for _ in ()).throw(ftplib.error_perm("550"))
                    ),
                ),
                pytest.raises(RetryableError, match="NLST returned"),
            ):
                client.list_files("/incoming")
    finally:
        server.close_all()  # type: ignore[attr-defined]
        thread.join(timeout=2)


def _run_no_mlsd_mode(tmp_path: Path, mode: str) -> None:
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True, exist_ok=True)
    for i in range(1, 4):
        with zipfile.ZipFile(incoming / f"batch_{i}.zip", "w") as zf:
            zf.writestr("book.xml", f"<book>{i}</book>")

    port = _free_port()
    server = _build_no_mlsd_server(tmp_path, incoming, port)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)
    try:
        cfg = FtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=True,
            tls_ca_file=None,
            timeout=5,
            time_source=mode,
            list_timezone="UTC",
        )
        with FtpClient(cfg) as client:
            listed = client.list_files("/incoming")
            assert len(listed) == 3
    finally:
        server.close_all()  # type: ignore[attr-defined]
        thread.join(timeout=2)


def test_p0_2_no_mlsd_auto_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "auto")


def test_p0_2_no_mlsd_mdtm_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "mdtm")


def test_p0_2_no_mlsd_list_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "list")


def test_p0_2_silent_zero_guard_fires_alert_webhook(tmp_path: Path) -> None:
    """Silent-zero guard raises RetryableError and actually POSTs SCAN_EMPTY_SUSPECT webhook."""
    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "batch_1.zip", "w") as zf:
        zf.writestr("book.xml", "<book>1</book>")

    port = _free_port()
    server = _build_no_mlsd_server(tmp_path, incoming, port)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    posted_payloads: list[dict[str, object]] = []

    class _Resp:
        status = 200

        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    def _fake_urlopen(req: object, timeout: float = 3.0) -> _Resp:
        posted_payloads.append(json.loads(req.data.decode("utf-8")))  # type: ignore[attr-defined]
        return _Resp()

    try:
        cfg = FtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=True,
            tls_ca_file=None,
            timeout=5,
            time_source="mdtm",
            list_timezone="UTC",
        )
        with (
            FtpClient(cfg, alert_webhook_url="http://127.0.0.1:9999/hook") as client,
            patch("urllib.request.urlopen", side_effect=_fake_urlopen),
            patch.object(
                client._ftp,
                "size",
                side_effect=ftplib.error_perm("550 SIZE not allowed in ASCII mode"),
            ),
            patch.object(
                client._ftp,
                "cwd",
                side_effect=lambda d: (
                    None if d == "/incoming" else (_ for _ in ()).throw(ftplib.error_perm("550"))
                ),
            ),
            pytest.raises(RetryableError, match="NLST returned"),
        ):
            client.list_files("/incoming")

        assert len(posted_payloads) == 1
        assert posted_payloads[0]["event_type"] == "SCAN_EMPTY_SUSPECT"
    finally:
        server.close_all()  # type: ignore[attr-defined]
        thread.join(timeout=2)


# ---------------------------------------------------------------------------
# P0-3: automation_runs never left RUNNING on failure or crash
# ---------------------------------------------------------------------------
@pytest.mark.mysql_integration
def test_p0_3_automation_runs_never_left_running_on_failure_or_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FTP-down run-once marks run FAILED with error_message; startup cleans orphan RUNNING runs."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    dead_port = _free_port()
    app_cfg = _make_app_cfg(tmp_path, ftp_port=dead_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 1. FTP down during CLI run-once -> run must be FAILED, not stuck RUNNING
        monkeypatch.setenv("DB_HOST", app_cfg.db.host)
        monkeypatch.setenv("DB_PORT", str(app_cfg.db.port))
        monkeypatch.setenv("DB_NAME", app_cfg.db.database)
        monkeypatch.setenv("DB_USER", app_cfg.db.user)
        monkeypatch.setenv("DB_PASSWORD", app_cfg.db.password)
        monkeypatch.setenv("FTP_HOST", "127.0.0.1")
        monkeypatch.setenv("FTP_PORT", str(dead_port))
        monkeypatch.setenv("FTP_USER", "onix")
        monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
        monkeypatch.setenv("FTP_REMOTE_DIR", "/incoming")
        monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(app_cfg.storage.download_dir))
        monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(app_cfg.storage.extracted_dir))
        monkeypatch.setenv("ARCHIVE_DIR", str(app_cfg.storage.archive_dir))
        monkeypatch.setenv("LOG_DIR", str(app_cfg.storage.log_dir))

        rc = cli_main(["run-once"])
        assert rc == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT run_status, completed_at, error_message "
                "FROM automation_runs ORDER BY run_id DESC LIMIT 1"
            )
            status, completed_at, err_msg = cur.fetchone()
            assert status == "FAILED"
            assert completed_at is not None
            assert err_msg is not None and "FTP" in err_msg

            # 2. Simulate an old orphaned RUNNING run (e.g. kill -9)
            cur.execute(
                "INSERT INTO automation_runs (run_reference, run_status, started_at) "
                "VALUES ('RUN-ORPHAN-CRASH', 'RUNNING', "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 60 MINUTE))"
            )
            conn.commit()
            cur.close()

        from onix_automation.worker import cleanup_orphaned_runs

        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned >= 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT run_status, completed_at, error_message "
                "FROM automation_runs WHERE run_reference = 'RUN-ORPHAN-CRASH'"
            )
            st, comp, msg = cur.fetchone()
            assert st == "FAILED"
            assert comp is not None
            assert msg == "orphaned by crash/restart"
            cur.close()
    finally:
        _cleanup_db(db)


def _print_run_status_counts(db: DatabaseManager, label: str) -> dict[str, int]:
    with db.connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT run_status, COUNT(*) FROM automation_runs GROUP BY 1")
        counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}
        cur.close()
    print(f"[{label}] automation_runs status counts: {counts}")
    return counts


@pytest.mark.mysql_integration
def test_p0_3_ftp_down_3_cycles_no_stuck_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    dead_port = _free_port()
    app_cfg = _make_app_cfg(tmp_path, ftp_port=dead_port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        for _ in range(3):
            run_id, run_ref = create_automation_run(db)
            with pytest.raises(RetryableError):
                Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        counts = _print_run_status_counts(db, "FTP_DOWN_3_CYCLES")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 3
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_p0_3_mysql_blip_during_processing_no_stuck_running(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.errors import DatabaseError

    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True)
    port = _free_port()
    server = build_ftp_server(
        __import__("onix_automation.config", fromlist=["DummyFtpConfig"]).DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31561, 31580),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    app_cfg = _make_app_cfg(tmp_path, ftp_port=port)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        run_id, run_ref = create_automation_run(db)
        with (
            patch(
                "onix_automation.worker.scan_and_register",
                side_effect=DatabaseError("Lost connection to MySQL server during query"),
            ),
            pytest.raises(DatabaseError),
        ):
            Worker(app_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        counts = _print_run_status_counts(db, "MYSQL_BLIP")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 1
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_p0_3_hard_kill_then_restart_cleans_orphan_running(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.worker import cleanup_orphaned_runs

    app_cfg = _make_app_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        env = dict(os.environ)
        env.update(
            {
                "ONIX_SKIP_DOTENV": "1",
                "PYTHONPATH": str(Path(__file__).resolve().parent.parent / "src"),
                "DB_HOST": app_cfg.db.host,
                "DB_PORT": str(app_cfg.db.port),
                "DB_NAME": app_cfg.db.database,
                "DB_USER": app_cfg.db.user,
                "DB_PASSWORD": app_cfg.db.password,
            }
        )
        script = (
            "import time; "
            "from onix_automation.config import DbConfig; "
            "from onix_automation.db import DatabaseManager; "
            "from onix_automation.scanner import create_automation_run; "
            "db = DatabaseManager(DbConfig.from_env()); "
            "create_automation_run(db); "
            "time.sleep(30)"
        )
        proc = subprocess.Popen([sys.executable, "-c", script], env=env)
        try:
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                with db.connection() as conn:
                    cur = conn.cursor()
                    cur.execute("SELECT COUNT(*) FROM automation_runs WHERE run_status = 'RUNNING'")
                    cnt = int(cur.fetchone()[0])
                    cur.close()
                if cnt >= 1:
                    break
                time.sleep(0.1)
            assert cnt == 1
        finally:
            proc.kill()
            proc.wait(timeout=5)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE automation_runs "
                "SET started_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 30 MINUTE)"
            )
            conn.commit()
            cur.close()

        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned == 1
        counts = _print_run_status_counts(db, "HARD_KILL_RESTART")
        assert counts.get("RUNNING", 0) == 0
        assert counts.get("FAILED", 0) == 1
    finally:
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_p0_3_two_concurrent_daemons_live_lock_not_marked_failed(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.events import record_event
    from onix_automation.lock import LockManager
    from onix_automation.worker import cleanup_orphaned_runs

    app_cfg = _make_app_cfg(tmp_path, ftp_port=_free_port())
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        # Daemon 1 starts a long-running job (>20 min old) and holds live ONIX_GLOBAL_LOCK
        run1_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "discovered_at, file_status, dedupe_key) "
                "VALUES (%s, 'long.zip', '/incoming/long.zip', 100, UTC_TIMESTAMP(), 'QUEUED', %s)",
                (run1_id, "a" * 64),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
            )
            conn.commit()
            cur.close()

        acq = LockManager(db, app_cfg.orch, worker_id="daemon-1").acquire_and_pick(run_id=run1_id)
        assert acq is not None

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE automation_runs "
                "SET started_at = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 30 MINUTE) "
                "WHERE run_id = %s",
                (run1_id,),
            )
            record_event(
                cur,
                file_id=fid,
                process_id=acq.process_id,
                run_id=run1_id,
                event_type="STEP_STARTED",
                event_message="long running parse",
            )
            conn.commit()
            cur.close()

        # Daemon 2 starts up and runs cleanup_orphaned_runs -> MUST NOT mark daemon 1's run FAILED
        cleaned = cleanup_orphaned_runs(
            db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
        )
        assert cleaned == 0

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT run_status FROM automation_runs WHERE run_id = %s", (run1_id,))
            assert cur.fetchone()[0] == "RUNNING"
            cur.close()
    finally:
        _cleanup_db(db)


# ---------------------------------------------------------------------------
# P0-4: Post-success housekeeping failure must not crash run or block next file
# ---------------------------------------------------------------------------
@pytest.mark.mysql_integration
def test_p0_4_housekeeping_failure_does_not_crash_run_or_block_next_file(
    tmp_path: Path,
) -> None:
    """Unusable ARCHIVE_DIR logs HOUSEKEEPING_FAILED but completes all 5 files with exit 0."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    for i in range(1, 6):
        with zipfile.ZipFile(incoming / f"ok_{i}.zip", "w") as zf:
            zf.writestr(f"a_{i}.add", f"ADD {i}")
            zf.writestr(f"b_{i}.xml", f"<xml>{i}</xml>")
            zf.writestr(f"c_{i}.dd", f"DD {i}")
            zf.writestr(f"d_{i}.upd", f"UPD {i}")

    port = _free_port()
    server = build_ftp_server(
        __import__("onix_automation.config", fromlist=["DummyFtpConfig"]).DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31541, 31560),
            use_ftps=False,
            cert_file=tmp_path / "c.pem",
            key_file=tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    # Make ARCHIVE_DIR a regular file so archive_dir.mkdir / shutil.move fails!
    bad_archive = tmp_path / "unusable_archive_file"
    bad_archive.write_text("not a directory", encoding="utf-8")

    base_cfg = _make_app_cfg(tmp_path, ftp_port=port)
    object.__setattr__(base_cfg.storage, "archive_dir", bad_archive)
    object.__setattr__(base_cfg.orch, "stable_age_seconds", 0)
    object.__setattr__(base_cfg.orch, "stable_check_seconds", 0)
    db = DatabaseManager(base_cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        summary = Worker(base_cfg, db).run_once(run_id=run_id, run_reference=run_ref)
        assert summary.files_completed == 5
        assert summary.files_failed == 0
        assert summary.run_status == "COMPLETED"

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT COUNT(*) FROM process_manager WHERE process_status = 'COMPLETED'")
            assert int(cur.fetchone()[0]) == 5

            cur.execute(
                "SELECT COUNT(*) FROM file_processing_events "
                "WHERE event_type = 'HOUSEKEEPING_FAILED'"
            )
            assert int(cur.fetchone()[0]) == 5
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
