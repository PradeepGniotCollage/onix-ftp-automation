"""Feature tests: e2e/test_ftp_server_e2e.py."""

from __future__ import annotations

import ftplib
import hashlib
import io
import json
import os
import socket
import ssl
import stat
import sys
import threading
import time
import zipfile
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pytest
from pyftpdlib.handlers import FTPHandler
from scripts.dummy_ftp_server import build_ftp_server
from scripts.generate_dummy_files import generate_dummy_files

from onix_automation.config import (
    AppConfig,
    ComponentConfig,
    DbConfig,
    DummyFtpConfig,
    EmailConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    ScanScheduleConfig,
    StorageConfig,
    ZipValidationConfig,
)
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import (
    FtpClient,
    RemoteFileInfo,
    _SessionReuseFTP_TLS,
)
from onix_automation.lock import LockManager
from onix_automation.scanner import (
    create_automation_run,
)
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.steps import StepContext
from onix_automation.steps.download import run_download
from onix_automation.worker import Worker
from tests.helpers import cleanup_db as _cleanup_db
from tests.helpers import free_port as _free_port
from tests.helpers import ftp_cfg as _local_ftp_cfg
from tests.helpers import (
    make_pipeline_cfg,
    make_scheduler_cfg,
)
from tests.helpers import write_zip_entries as _write_zip


def _cleanup_mysql_tables(db: Any) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL, "
                "LOCKED_AT = NULL, HEARTBEAT_AT = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute("DELETE FROM tab_update_logs")
            cur.execute("DELETE FROM tab_file_items")
            cur.execute("DELETE FROM tab_file_history")
            cur.execute("DELETE FROM tab_ftp_files")
            cur.execute("DELETE FROM tab_scan")
            conn.commit()
        finally:
            cur.close()


def _mysql_test_db() -> Any:
    import os

    from onix_automation.db import DatabaseManager

    cfg = DbConfig(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        database=os.getenv("DB_NAME", "onix_tracking_stage2_test"),
        user=os.getenv("DB_USER", "onix_app_s2"),
        password=os.getenv("DB_PASSWORD", "S2App!Pass#2026"),
        pool_size=4,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.05,
    )
    return DatabaseManager(cfg)


_VALID_ONIX_21_SHORT = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXmessage release="2.1">\n'
    "  <header><m174>Bookswagon</m174></header>\n"
    "  <product><a001>BOOK-002</a001></product>\n"
    "</ONIXmessage>\n"
)

_VALID_ONIX_30 = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<ONIXMessage release="3.0" xmlns="http://ns.editeur.org/onix/3.0/reference">\n'
    "  <Header><Sender><SenderName>Bookswagon</SenderName></Sender></Header>\n"
    "  <Product><RecordReference>BOOK-001</RecordReference></Product>\n"
    "</ONIXMessage>\n"
)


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


def _ftp_cfg(*, use_ftps: bool = False, tls_verify: bool = True) -> FtpConfig:
    return FtpConfig(
        host="ftp.example.com",
        port=21,
        user="onix",
        password="secret",
        remote_dir="/incoming",
        passive=True,
        use_ftps=use_ftps,
        tls_verify=tls_verify,
        tls_ca_file=None,
        timeout=10,
        time_source="auto",
        list_timezone="UTC",
    )


def _build_no_mlsd_server(tmp_path: Path, _incoming: Path, port: int) -> object:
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


def test_clock_probe_upload_gated_behind_explicit_flag(
    tmp_path: Path,
) -> None:
    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    srv = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            0,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (60200, 60220),
            False,
            None,
            None,
        )
    )
    port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()
    try:
        base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port).ftp
        # Patch voidcmd to simulate server without TIME while logging STOR attempts
        with FtpClient(replace(base_cfg, clock_probe_allow_upload=False)) as fc:
            assert fc.cfg.clock_probe_allow_upload is False
            real_voidcmd = fc._ftp.voidcmd
            stor_calls: list[str] = []
            orig_stor = fc._ftp.storbinary

            def _void_no_time(cmd: str) -> str:
                if cmd.strip().upper() == "TIME":
                    raise OSError("502 Command TIME not implemented")
                return real_voidcmd(cmd)

            def _rec_stor(cmd: str, fp: object) -> str:
                stor_calls.append(cmd)
                return orig_stor(cmd, fp)

            with (
                patch.object(fc._ftp, "voidcmd", side_effect=_void_no_time),
                patch.object(fc._ftp, "storbinary", side_effect=_rec_stor),
            ):
                assert fc.detect_clock_offset_seconds() == 0
                assert stor_calls == []

        with FtpClient(replace(base_cfg, clock_probe_allow_upload=True)) as fc_allow:
            real_voidcmd2 = fc_allow._ftp.voidcmd
            stor_calls2: list[str] = []
            orig_stor2 = fc_allow._ftp.storbinary

            def _void_no_time2(cmd: str) -> str:
                if cmd.strip().upper() == "TIME":
                    raise OSError("502 Command TIME not implemented")
                return real_voidcmd2(cmd)

            def _rec_stor2(cmd: str, fp: object) -> str:
                stor_calls2.append(cmd)
                return orig_stor2(cmd, fp)

            with (
                patch.object(fc_allow._ftp, "voidcmd", side_effect=_void_no_time2),
                patch.object(fc_allow._ftp, "storbinary", side_effect=_rec_stor2),
            ):
                offset = fc_allow.detect_clock_offset_seconds()
                assert isinstance(offset, int)
                assert len(stor_calls2) == 1
                assert not list((ftp_root / "incoming").glob(".onix_clock_probe_*"))
    finally:
        srv.close_all()
        th.join(timeout=2)


@pytest.mark.mysql_integration
def test_mysql_ftp_download_disconnect_cleans_part_reconnects_and_completes(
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

    cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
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
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files")
            assert cur.fetchone() == ("FAILED", 1)
            cur.execute("UPDATE tab_ftp_files SET RETRY_AT = UTC_TIMESTAMP()")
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


@pytest.mark.mysql_integration
def test_mysql_scheduler_with_real_ftp_concurrency_and_restart(tmp_path: Any) -> None:
    """Verify ScheduledFtpScanner against real MySQL 8 + real pyftpdlib server."""
    import os
    import socket
    import threading
    import time
    import zipfile

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.dummy_ftp_server import build_ftp_server

    from onix_automation.config import DummyFtpConfig

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        ftp_port = int(s.getsockname()[1])

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    for name in ("ONIX_Daily_010.zip", "ONIX_Daily_002.zip", "ONIX_Daily_001.zip"):
        p = incoming / name
        with zipfile.ZipFile(p, "w") as zf:
            zf.writestr("book.xml", "<ONIXMessage/>")
        old_ts = time.time() - 120
        os.utime(p, (old_ts, old_ts))

    dummy_cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=ftp_port,
        user="onix",
        password="onix_secret_test",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(30100, 30110),
        use_ftps=False,
        cert_file=tmp_path / "c.pem",
        key_file=tmp_path / "k.pem",
    )

    db = _mysql_test_db()
    _cleanup_mysql_tables(db)
    app_cfg = make_scheduler_cfg(tmp_path, email_enabled=True, email_test_mode=True)
    app_cfg = AppConfig(
        db=db.cfg,
        ftp=FtpConfig(
            "127.0.0.1",
            ftp_port,
            "onix",
            "onix_secret_test",
            "/incoming",
            True,
            False,
            True,
            None,
            10,
            "auto",
            "UTC",
        ),
        orch=app_cfg.orch,
        storage=app_cfg.storage,
        zip_val=app_cfg.zip_val,
        components=app_cfg.components,
        ops=app_cfg.ops,
        business_db=None,
        scan_schedule=app_cfg.scan_schedule,
        email=app_cfg.email,
    )

    ist = ZoneInfo("Asia/Kolkata")
    captured: list[dict[str, Any]] = []
    server = build_ftp_server(dummy_cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)
    try:
        # Concurrent scheduler instances racing on the same 10:00 slot
        sched_a = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        sched_b = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        outcomes: list[str] = []

        def _run_a() -> None:
            o = sched_a.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
            outcomes.append(o.scan_status)

        def _run_b() -> None:
            o = sched_b.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")
            outcomes.append(o.scan_status)

        t1 = threading.Thread(target=_run_a)
        t2 = threading.Thread(target=_run_b)
        t1.start()
        t2.start()
        t1.join(timeout=15)
        t2.join(timeout=15)

        assert "COMPLETED" in outcomes
        assert any(s in {"SKIPPED_OVERLAP", "SKIPPED_ALREADY_DONE"} for s in outcomes)
        assert len(captured) == 1
        assert captured[0]["subject"] == "ONIX FTP Scan \u2013 New Files Found"

        # Verify DB registered files in sequence order 1, 2, 10
        with db.connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), FILE_SEQ "
                    "FROM tab_ftp_files ORDER BY FILE_ID ASC"
                )
                assert cur.fetchall() == [
                    ("ONIX_Daily_001.zip", 1),
                    ("ONIX_Daily_002.zip", 2),
                    ("ONIX_Daily_010.zip", 10),
                ]
            finally:
                cur.close()

        # Second scan (14:00) sees same 3 files -> Case B No New Files Found
        sched_14 = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 14, 0, 0, tzinfo=ist),
            captured_email_sink=captured,
        )
        out_14 = sched_14.tick()
        assert out_14 is not None and out_14.scan_status == "COMPLETED"
        assert len(captured) == 2
        assert captured[1]["subject"] == "ONIX FTP Scan \u2013 No New Files Found"
        assert captured[1]["body"] == "No new eligible files found during this scheduled FTP scan."
    finally:
        server.close_all()
        _cleanup_mysql_tables(db)


@pytest.mark.mysql_integration
def test_mysql_e2e_sequential_onix_validation_cli_adapter_and_archival(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from scripts.dummy_ftp_server import build_ftp_server

    # External CLI parser script simulating real ONIX extraction + business DB confirmation
    parser_script = tmp_path / "ext_onix_cli.py"
    marker_log = tmp_path / "ext_calls.log"
    parser_script.write_text(
        "import json, sys\n"
        f"with open({str(marker_log)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(' '.join(sys.argv[1:]) + '\\n')\n"
        "print(json.dumps({'status': 'SUCCESS', "
        "'counts': [{'target_table': 'onix_titles', 'inserted': 1, 'updated': 0, 'skipped': 0}], "
        "'records_processed': 1}))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("CODE_UPDATER_CLI_CMD", f'"{sys.executable}" "{parser_script}"')
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{parser_script}"')

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    for idx, fname in enumerate(("ONIX_001.zip", "ONIX_002.zip"), start=1):
        p = incoming / fname
        with zipfile.ZipFile(p, "w") as zf:
            zf.writestr("items.add", _VALID_ONIX_30.replace("BOOK-001", f"BOOK-00{idx}"))
            zf.writestr("delta.upd", _VALID_ONIX_21_SHORT.replace("BOOK-002", f"UPD-00{idx}"))
        old_ts = time.time() - 120
        os.utime(p, (old_ts, old_ts))

    # Third ZIP with non-ONIX .add content -> must fail ONIX validation & stay HOLD
    bad_p = incoming / "ONIX_003.zip"
    with zipfile.ZipFile(bad_p, "w") as zf:
        zf.writestr("bad.add", "<html><not_onix/></html>")
    old_ts = time.time() - 120
    os.utime(bad_p, (old_ts, old_ts))

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        ftp_port = int(s.getsockname()[1])

    dummy_cfg = DummyFtpConfig(
        host="127.0.0.1",
        port=ftp_port,
        user="onix",
        password="onix_secret",
        root_dir=ftp_root,
        remote_dir="/incoming",
        passive_ports=(31600, 31620),
        use_ftps=False,
        cert_file=tmp_path / "c.pem",
        key_file=tmp_path / "k.pem",
    )
    server = build_ftp_server(dummy_cfg)
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    cfg = _make_cfg(
        tmp_path,
        ftp_port=ftp_port,
        validate_add_upd_xml=True,
        require_archive_before_complete=True,
        cu_adapter="onix_automation.adapters.cli.CliAdapter",
        oe_adapter="onix_automation.adapters.cli.CliAdapter",
    )
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        run_id, run_ref = create_automation_run(db)
        worker = Worker(cfg, db)
        summary = worker.run_once(run_id=run_id, run_reference=run_ref)

        assert summary.files_completed == 2
        assert summary.files_failed == 1

        # Verify ONIX_001.zip and ONIX_002.zip archived and ONIX_003.zip preserved in downloads
        archived_files = list(cfg.storage.archive_dir.glob("*.zip"))
        assert len(archived_files) == 2
        dl_files = list(cfg.storage.download_dir.glob("*.zip"))
        assert len(dl_files) == 1 and "ONIX_003.zip" in dl_files[0].name

        # Verify external CLI was invoked only for the 2 valid ZIPs (not ONIX_003.zip)
        calls = marker_log.read_text(encoding="utf-8").splitlines()
        assert len(calls) == 4  # 2 ZIPs x (1 .add + 1 .upd)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            assert cur.fetchall() == [
                ("ONIX_001.zip", "COMPLETED"),
                ("ONIX_002.zip", "COMPLETED"),
                ("ONIX_003.zip", "HOLD"),
            ]
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_items " "WHERE KIND = 'SOURCE_ZIP' AND PATH LIKE %s",
                (f"%{cfg.storage.archive_dir.name}%",),
            )
            assert int(cur.fetchone()[0]) == 2
            cur.close()

        # Verify sequential lock: while ONIX_GLOBAL_LOCK is held, second worker cannot pick
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'LOCKED', "
                "worker_id = 'busy', heartbeat_at = UTC_TIMESTAMP(), locked_at = UTC_TIMESTAMP() "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()
        lm = LockManager(db, cfg.orch, worker_id="other")
        assert lm.acquire_and_pick(run_id=run_id) is None
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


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


def test_ftps_tls_session_reuse_plain_unchanged_and_errors() -> None:
    """_SessionReuseFTP_TLS passes control TLS session to data wrap_socket; plain FTP unchanged."""
    mock_ctx = MagicMock(spec=ssl.SSLContext)
    ftp = _SessionReuseFTP_TLS(context=mock_ctx)
    ftp.host = "ftp.example.com"
    ftp._prot_p = True
    fake_session = object()
    ftp.sock = MagicMock()
    ftp.sock.session = fake_session

    raw_data_sock = MagicMock()
    wrapped_sock = MagicMock()
    mock_ctx.wrap_socket.return_value = wrapped_sock

    with patch.object(ftplib.FTP, "ntransfercmd", return_value=(raw_data_sock, 42)):
        conn, size = ftp.ntransfercmd("RETR file.zip")

    assert conn is wrapped_sock
    assert size == 42
    mock_ctx.wrap_socket.assert_called_once_with(
        raw_data_sock,
        server_hostname="ftp.example.com",
        session=fake_session,
    )

    # Plain FTP uses ftplib.FTP directly, not _SessionReuseFTP_TLS
    plain_client = FtpClient(_ftp_cfg(use_ftps=False))
    with patch("onix_automation.ftp_client.ftplib.FTP") as mock_plain:
        plain_client.connect()
        mock_plain.assert_called_once_with()

    # FTPS connection error still raises RetryableError
    ftps_client = FtpClient(_ftp_cfg(use_ftps=True, tls_verify=False))
    with (
        patch.object(_SessionReuseFTP_TLS, "connect", side_effect=ssl.SSLError("tls failed")),
        pytest.raises(RetryableError, match="FTP connection failed"),
    ):
        ftps_client.connect()


def test_ftp_recursive_dirs_scans_configured_subfolders(tmp_path: Path) -> None:
    ftp_root = tmp_path / "ftp_root"
    inc = ftp_root / "incoming"
    sub_a = inc / "partner_a"
    sub_ignored = inc / "other_sub"
    sub_a.mkdir(parents=True)
    sub_ignored.mkdir(parents=True)
    sample_xml = "<ONIXMessage><Header/><Product/></ONIXMessage>"
    _write_zip(inc / "root_001.upd.zip", {"a.upd": sample_xml})
    _write_zip(sub_a / "sub_002.upd.zip", {"b.upd": sample_xml})
    _write_zip(
        sub_ignored / "ignored_003.upd.zip",
        {"c.upd": "<ONIXMessage><Header/><Product/></ONIXMessage>"},
    )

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
    try:
        cfg = FtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=False,
            tls_ca_file=None,
            timeout=10,
            time_source="auto",
            list_timezone="UTC",
            recursive_dirs=("partner_a",),
        )
        with FtpClient(cfg) as client:
            found = client.list_files()
        assert sorted(e.remote_path for e in found) == [
            "/incoming/partner_a/sub_002.upd.zip",
            "/incoming/root_001.upd.zip",
        ]
        assert client.last_ignored_dirs == ["/incoming/other_sub"]
    finally:
        server.close_all()
        thread.join(timeout=2)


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
        with FtpClient(_local_ftp_cfg(port=port, timeout=5)) as ftp_client:
            entries = {e.name: e for e in ftp_client.list_files("/incoming")}
            assert "file1.zip" in entries and "file2.zip" in entries

            def _make_ctx(file_id: int, info: RemoteFileInfo) -> StepContext:
                from tests.helpers import make_pipeline_cfg

                cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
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


def test_ftp_without_mlsd_discovers_files_and_silent_zero_guard(tmp_path: Path) -> None:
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


def test_ftp_no_mlsd_auto_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "auto")


def test_ftp_no_mlsd_mdtm_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "mdtm")


def test_ftp_no_mlsd_list_mode(tmp_path: Path) -> None:
    _run_no_mlsd_mode(tmp_path, "list")


def test_ftp_silent_zero_guard_fires_alert_webhook(tmp_path: Path) -> None:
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
        _ = timeout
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
            FtpClient(cfg, alert_webhook_url="https://hooks.example.com/onix") as client,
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


@pytest.mark.mysql_integration
def test_mysql_e2e_1135_startup_healthcheck_stop_and_fast_sftp_abort(tmp_path: Path) -> None:
    """Issues 1, 2, 3, 6 E2E: 11:35 missed-slot catchup, intentional stop healthcheck,

    and cooperative fast SFTP/FTP transfer cancellation + prefetch pipelining.
    """
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    from onix_automation.errors import TransferAbortedError
    from onix_automation.main import evaluate_healthcheck, write_daemon_lifecycle_state

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "760725_001.upd.zip", "w") as zf:
        zf.writestr("760725_001.upd", "<ONIXMessage><Header/><Product/></ONIXMessage>")
    old_ts = time.time() - 120
    os.utime(incoming / "760725_001.upd.zip", (old_ts, old_ts))

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            port,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (31601, 31620),
            False,
            tmp_path / "c.pem",
            tmp_path / "k.pem",
        )
    )
    thread = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    thread.start()
    time.sleep(0.2)

    ist = ZoneInfo("Asia/Kolkata")
    base_cfg = make_pipeline_cfg(tmp_path, ftp_port=port)
    sched_tpl = make_scheduler_cfg(
        tmp_path,
        scan_times=("10:00", "14:00", "18:00"),
        missed_grace=60,
    )
    cfg = replace(
        base_cfg,
        orch=replace(base_cfg.orch, stable_age_seconds=0),
        scan_schedule=replace(
            sched_tpl.scan_schedule,
            scan_on_startup=True,
            max_scan_interval_seconds=14400,
        ),
    )
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)
    db = _mysql_test_db()
    _cleanup_mysql_tables(db)

    try:
        # 1. Start at 11:35 -> catches missed 10:00 slot against real MySQL + Dummy FTP
        sched1 = ScheduledFtpScanner(
            cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 19, 11, 35, 0, tzinfo=ist),
            captured_email_sink=[],
        )
        out1 = sched1.tick()
        assert (
            out1 is not None
            and out1.slot_time == "10:00"
            and out1.scan_result is not None
            and out1.scan_result.newly_registered == 1
        )

        # Restart 5 min later at 11:40 -> no duplicate scan!
        sched2 = ScheduledFtpScanner(
            cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 19, 11, 40, 0, tzinfo=ist),
            captured_email_sink=[],
        )
        assert sched2.tick() is None

        # 2. Intentional stop healthcheck vs unexpected stale crash in real MySQL
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks "
                "SET STATUS = 'RELEASED', "
                "LAST_LOOP_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND), "
                "HEARTBEAT_AT = DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND) "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            cur.execute(
                "UPDATE tab_ftp_files SET STATUS = 'COMPLETED', COMPLETED_AT = UTC_TIMESTAMP()"
            )
            conn.commit()
            cur.close()

        write_daemon_lifecycle_state(cfg, state="running", reason="e2e_started")
        crash_code, crash_payload = evaluate_healthcheck(cfg, db)
        assert crash_code == 2
        assert any(c.startswith("daemon_loop_stale:") for c in crash_payload["criticals"])

        write_daemon_lifecycle_state(cfg, state="stopped_gracefully", reason="signal_shutdown")
        stop_code, stop_payload = evaluate_healthcheck(cfg, db)
        assert stop_code == 0
        assert stop_payload["status"] == "stopped"
        assert stop_payload["stopped_gracefully"] is True

        # 3. Real FtpClient SFTP mode: verifies prefetch() + cooperative chunk shutdown
        sftp_cfg = FtpConfig(
            host="127.0.0.1",
            port=22,
            user="onix",
            password="onix_secret",
            remote_dir="/incoming",
            passive=True,
            use_ftps=False,
            tls_verify=True,
            tls_ca_file=None,
            timeout=10,
            time_source="sftp",
            list_timezone="UTC",
            protocol="sftp",
        )
        client = FtpClient(sftp_cfg)
        fake_sftp = MagicMock()
        fake_transport = MagicMock()
        fake_transport.is_active.return_value = True
        client._sftp = fake_sftp
        client._ssh_transport = fake_transport
        payload = b"SFTP_DATA" * 40000  # ~360 KB
        read_pos = {"i": 0}
        prefetch_calls: list[tuple[int | None, int]] = []
        shutdown_ev = threading.Event()

        class _MockSftpFile:
            def set_pipelined(self, flag: bool = True) -> None:
                _ = flag

            def prefetch(
                self, file_size: int | None = None, max_concurrent_requests: int = 32
            ) -> None:
                prefetch_calls.append((file_size, max_concurrent_requests))

            def read(self, n: int) -> bytes:
                if read_pos["i"] > 0:
                    shutdown_ev.set()
                if read_pos["i"] >= len(payload):
                    return b""
                chunk = payload[read_pos["i"] : min(read_pos["i"] + min(n, 65536), len(payload))]
                read_pos["i"] += len(chunk)
                return chunk

            def close(self) -> None:
                pass

            def __enter__(self) -> _MockSftpFile:
                return self

            def __exit__(self, *_a: object) -> None:
                pass

        fake_sftp.open.return_value = _MockSftpFile()
        dest = tmp_path / "dl" / "aborted.upd.zip"
        dest.parent.mkdir(parents=True, exist_ok=True)
        t0 = time.monotonic()
        with pytest.raises(TransferAbortedError):
            client.download_file(
                "/incoming/760725_001.upd.zip",
                dest,
                shutdown_event=shutdown_ev,
                expected_size=len(payload),
            )
        assert (time.monotonic() - t0) < 2.0
        assert prefetch_calls == [(len(payload), 32)]
        assert not dest.exists()
        assert not dest.with_name(dest.name + ".part").exists()
    finally:
        server.close_all()  # type: ignore[attr-defined]
        thread.join(timeout=2)
        _cleanup_mysql_tables(db)
