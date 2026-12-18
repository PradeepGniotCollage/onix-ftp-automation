"""Final regression tests for F1-F10 and F12 fixes."""

from __future__ import annotations

import ast
import os
import re
import sys
import threading
import time
import zipfile
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import mysql.connector
import pytest
from scripts.dummy_ftp_server import build_ftp_server
from scripts.upgrade_schema import (
    find_mysqldump_binary,
    run_rollback,
    run_upgrade,
    run_v005_rollback,
    run_v005_upgrade,
)

from onix_automation.adapters.base import ItemContext
from onix_automation.adapters.cli import CliAdapter
from onix_automation.alerts import clear_alert_dedupe_cache
from onix_automation.config import (
    ConfigError,
    DbConfig,
    DummyFtpConfig,
    EmailConfig,
    OperationalConfig,
    validate_webhook_url,
)
from onix_automation.db import DatabaseManager
from onix_automation.ftp_client import FtpClient
from onix_automation.lock import LockManager
from onix_automation.main import evaluate_healthcheck, maybe_run_download_worker
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.sql_utils import split_sql_statements
from onix_automation.worker import Worker
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def slow_blocking_python_parser(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object = None,
) -> dict[str, object]:
    """Module-level slow parser callable for spawn multiprocessing SIGTERM test."""
    del item_path, item_type, idempotency_key, fencing_token, db_conn_factory
    time.sleep(20)
    return {"status": "SUCCESS", "records_processed": 1}


def _recreate_legacy_v001_v003(conn: mysql.connector.MySQLConnection) -> None:
    cur = conn.cursor()
    for tbl in (
        "tab_update_logs",
        "tab_app_locks",
        "tab_file_items",
        "tab_file_history",
        "tab_ftp_files",
        "tab_fto_files",
        "tab_scan",
        "update_logs",
        "app_locks",
        "file_items",
        "file_history",
        "ftp_files",
        "scan_runs",
        "schema_migrations",
    ):
        cur.execute(f"DROP TABLE IF EXISTS `{tbl}`")
    cur.execute(
        "CREATE TABLE schema_migrations ("
        "version INT NOT NULL, filename VARCHAR(255) NOT NULL, "
        "checksum CHAR(64) NOT NULL, status VARCHAR(20) NOT NULL, "
        "applied_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()), "
        "error_message TEXT NULL, PRIMARY KEY (version), "
        "CONSTRAINT chk_schema_migrations_status CHECK (status IN ('STARTED','APPLIED','FAILED'))"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )
    import hashlib

    mig_dir = PROJECT_ROOT / "db" / "migrations"
    for ver, fname in (
        (1, "V001__core_schema.sql"),
        (2, "V002__audit_fixes.sql"),
        (3, "V003__audit_phase2_fixes.sql"),
    ):
        sql_txt = (mig_dir / fname).read_text(encoding="utf-8")
        for stmt in split_sql_statements(sql_txt):
            cur.execute(stmt)
        csum = hashlib.sha256(
            sql_txt.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
        ).hexdigest()
        cur.execute(
            "INSERT INTO schema_migrations (version, filename, checksum, status) "
            "VALUES (%s, %s, %s, 'APPLIED')",
            (ver, fname, csum),
        )
    conn.commit()
    cur.close()


def test_f2_dockerfile_targets_and_f12_env_key_parity() -> None:
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "AS tools" in dockerfile
    assert "default-mysql-client" in dockerfile
    assert "AS dummy-ftp" in dockerfile
    assert "AS runtime" in dockerfile
    assert not (PROJECT_ROOT / ".env.app.example").exists()

    # Every key in .env.example (commented optional or uncommented) matches src/ or compose keys
    env_example = (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8")
    example_keys: set[str] = set()
    for line in env_example.splitlines():
        m = re.match(r"^#?\s*([A-Z][A-Z0-9_]+)=", line.strip())
        if m:
            example_keys.add(m.group(1))

    src_keys: set[str] = set()
    for py in (PROJECT_ROOT / "src" / "onix_automation").rglob("*.py"):
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "attr", "") in ("getenv", "get")
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
                and node.args[0].value.isupper()
                and "_" in node.args[0].value
            ):
                src_keys.add(node.args[0].value)

    legacy_or_test_only = {
        "PYTEST_CURRENT_TEST",
        "DB_MIGRATION_LOCK_TIMEOUT",
        "MIGRATION_LOCK_TIMEOUT",
    }
    missing_from_example = (src_keys - legacy_or_test_only) - example_keys
    assert (
        not missing_from_example
    ), f"Keys read in src/ missing from .env.example: {missing_from_example}"


def test_f6_webhook_url_ssrf_and_scheme_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ConfigError):
        validate_webhook_url("file:///etc/passwd")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://169.254.169.254/latest/meta-data")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://127.0.0.1:8080/hook")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://10.0.0.5/hook")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://localhost:9000/hook")
    with pytest.raises(ConfigError, match="https://"):
        validate_webhook_url("http://hooks.example.com/onix", require_https=True)

    assert (
        validate_webhook_url("https://hooks.example.com/onix", require_https=True)
        == "https://hooks.example.com/onix"
    )
    assert (
        validate_webhook_url("http://127.0.0.1:8080/hook", allow_private=True)
        == "http://127.0.0.1:8080/hook"
    )

    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://hooks.example.com/onix")
    monkeypatch.delenv("ALERT_WEBHOOK_ALLOW_PRIVATE", raising=False)
    with pytest.raises(ConfigError, match="https://"):
        OperationalConfig.from_env()


def test_f4_clock_probe_upload_gated_behind_explicit_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
        base_cfg = _make_app_cfg(tmp_path, ftp_port=port).ftp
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


def test_f7_cli_adapter_caps_50mb_output_and_kills_pg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" -c "print(\'X\' * (5 * 1024 * 1024))"'
    )
    monkeypatch.setenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", "65536")
    adapter = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=10)
    res = adapter.process_item(ItemContext(1, 1, 1, tmp_path / "a.xml", "XML", "k", 1, None))
    assert res.status == "FAILED"
    assert "exceeded limit" in (res.error_message or "")

    monkeypatch.delenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", raising=False)
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" -c "import time; time.sleep(10)"',
    )
    adapter_to = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"XML"}, item_timeout_seconds=1)
    res_to = adapter_to.process_item(ItemContext(1, 1, 1, tmp_path / "a.xml", "XML", "k", 1, None))
    assert res_to.status == "FAILED"
    assert "timed out" in (res_to.error_message or "")


@pytest.mark.mysql_integration
def test_f1_rollback_then_reupgrade_idempotent_roundtrip(tmp_path: Path) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")
    try:
        find_mysqldump_binary()
    except Exception:
        pytest.skip("mysqldump binary unavailable")

    app_cfg = _make_app_cfg(tmp_path)
    mig_cfg = DbConfig(
        host=app_cfg.db.host,
        port=app_cfg.db.port,
        database=app_cfg.db.database,
        user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
        password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
        pool_size=2,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.1,
        migration_lock_timeout=5,
    )
    conn = mysql.connector.connect(
        host=mig_cfg.host,
        port=mig_cfg.port,
        database=mig_cfg.database,
        user=mig_cfg.user,
        password=mig_cfg.password,
    )
    try:
        _recreate_legacy_v001_v003(conn)
        cur = conn.cursor()
        cur.execute("INSERT INTO scan_runs (run_ref, status) VALUES ('RUN-1', 'COMPLETED')")
        rid = int(cur.lastrowid)
        cur.execute(
            "INSERT INTO ftp_files "
            "(run_id, file_name, file_path, file_size, dedupe_key, file_status, status) "
            "VALUES (%s, 'sample.zip', '/incoming/sample.zip', 123, %s, 'QUEUED', 'QUEUED')",
            (rid, "a" * 64),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    try:
        bkp_dir = tmp_path / "backups"
        res1 = run_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert res1.last_completed_step == "completed"
        assert res1.converted_rows == 1

        rb = run_rollback(
            mig_cfg, backup_file=res1.backup_file, confirm_maintenance=True, confirm_rollback=True
        )
        assert rb.last_completed_step == "rollback_completed"
        assert rb.converted_rows == 1

        res2 = run_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert res2.last_completed_step == "completed"
        assert res2.post_counts["tab_ftp_files"] == 1
        assert res2.post_status_counts == {"SCHEDULED": 1}

        # F3/F13 V005 roundtrip: 74-col -> rollback-v005 -> v005 (74-col)
        rb5 = run_v005_rollback(
            mig_cfg,
            backup_file=res2.backup_file,
            confirm_maintenance=True,
            confirm_rollback=True,
        )
        assert rb5.last_completed_step == "rollback_v005_completed"
        up5 = run_v005_upgrade(mig_cfg, backup_dir=bkp_dir, confirm_maintenance=True)
        assert up5.last_completed_step == "v005_completed"
        assert up5.post_counts["tab_ftp_files"] == 1
        assert up5.converted_rows == 1
    finally:
        # Leave test DB cleanly back on canonical 75-column schema
        conn2 = mysql.connector.connect(
            host=mig_cfg.host,
            port=mig_cfg.port,
            database=mig_cfg.database,
            user=mig_cfg.user,
            password=mig_cfg.password,
        )
        try:
            cur2 = conn2.cursor()
            for t in (
                "tab_update_logs",
                "tab_app_locks",
                "tab_file_items",
                "tab_file_history",
                "tab_ftp_files",
                "tab_fto_files",
                "tab_scan",
                "update_logs",
                "app_locks",
                "file_items",
                "file_history",
                "ftp_files",
                "scan_runs",
                "schema_migrations",
            ):
                cur2.execute(f"DROP TABLE IF EXISTS `{t}`")
            for stmt in split_sql_statements(
                (PROJECT_ROOT / "db" / "schema" / "schema.sql").read_text(encoding="utf-8")
            ):
                cur2.execute(stmt)
            conn2.commit()
            cur2.close()
        finally:
            conn2.close()


@pytest.mark.mysql_integration
def test_f5_persistent_db_alert_dedupe_f8_python_sigterm_f9_null_loop_and_f10_strict_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    # F5: Stray unexpected FTP entry suppresses duplicate email after cache clear (restart)
    ftp_root = tmp_path / "ftp_root"
    (ftp_root / "incoming").mkdir(parents=True, exist_ok=True)
    stray = ftp_root / "incoming" / "stray.txt"
    stray.write_text("stray", encoding="utf-8")
    old_ts = datetime.now(UTC).timestamp() - 300
    os.utime(stray, (old_ts, old_ts))

    srv = build_ftp_server(
        DummyFtpConfig(
            "127.0.0.1",
            0,
            "onix",
            "onix_secret",
            ftp_root,
            "/incoming",
            (60230, 60250),
            False,
            None,
            None,
        )
    )
    port = int(srv.socket.getsockname()[1])
    th = threading.Thread(target=srv.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    th.start()

    base_cfg = _make_app_cfg(tmp_path, ftp_port=port)
    email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="smtp.example.org",
        internal_smtp_port=587,
        internal_email_user="onix@example.org",
        internal_email_pass="StrongPass!1234",
        email_from="onix@example.org",
        email_to=("ops@example.org",),
    )
    cfg = replace(base_cfg, email=email_cfg)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)
    clear_alert_dedupe_cache()
    try:
        sent_subjects: list[str] = []

        def _fake_send(subject: str, body: str, ecfg: EmailConfig, **_kw: object) -> object:
            del body, ecfg
            sent_subjects.append(subject)
            return type("R", (), {"status": "SENT", "error": None})()

        with patch("onix_automation.email_notifier.send_alert_email", side_effect=_fake_send):
            r1, _ = create_automation_run(db)
            with FtpClient(cfg.ftp, email_cfg=email_cfg, db=db) as fc:
                scan_and_register(db, fc, run_id=r1, orch_cfg=cfg.orch, email_cfg=email_cfg)
            assert len(sent_subjects) == 1

            # Simulate daemon restart by clearing in-memory cache
            clear_alert_dedupe_cache()
            r2, _ = create_automation_run(db)
            with FtpClient(cfg.ftp, email_cfg=email_cfg, db=db) as fc:
                scan_and_register(db, fc, run_id=r2, orch_cfg=cfg.orch, email_cfg=email_cfg)
            assert len(sent_subjects) == 1  # suppressed via DB tab_scan NOTIF_HASH

        # F9: LAST_LOOP_AT NULL within 2m grace = ok; past 2m grace = warning
        _cleanup_db(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) "
                "VALUES ('COMPLETED', DATE_SUB(UTC_TIMESTAMP(), INTERVAL 5 MINUTE))"
            )
            conn.commit()
            cur.close()
        rc9, p9 = evaluate_healthcheck(cfg, db)
        assert rc9 == 1 and "daemon_loop_never_started" in p9["warnings"]

        # F10: strict mode escalates stale blocking FAILED head and proceeds
        _cleanup_db(db)
        strict_cfg = replace(
            cfg,
            orch=replace(cfg.orch, ordering_mode="strict", strict_mode_max_block_minutes=30),
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("INSERT INTO tab_scan (STATUS) VALUES ('COMPLETED')")
            s_id = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, STARTED_AT, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/001.zip', 100, 1, "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 90 MINUTE), 'FAILED', 'FAILED', 2, 3, %s)",
                (s_id, "1" * 64),
            )
            f_blk = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, FILE_STATUS, STATUS, "
                "RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/002.zip', 100, 2, 'SCHEDULED', 'SCHEDULED', 0, 3, %s)",
                (s_id, "2" * 64),
            )
            f_next = int(cur.lastrowid)
            conn.commit()
            cur.close()

        lm = LockManager(db, strict_cfg.orch, worker_id="w-strict-esc", email_cfg=email_cfg)
        acq = lm.acquire_and_pick(run_id=s_id)
        assert acq is not None and acq.file_id == f_next
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, ERROR_MSG FROM tab_ftp_files WHERE FILE_ID = %s", (f_blk,))
            row_blk = cur.fetchone()
            assert (
                row_blk is not None
                and row_blk[0] == "HOLD"
                and "[STRICT_BLOCK_TIMEOUT]" in row_blk[1]
            )
            lm.release_lock(conn, acq.fencing_token)
            conn.commit()
            cur.close()

        # F8: Slow PythonServiceAdapter + SIGTERM -> exits fast, FAILED/interrupted, retries=0
        _cleanup_db(db)
        stray.unlink(missing_ok=True)
        good_zip = ftp_root / "incoming" / "ONIX_PY_SIG_001.zip"
        with zipfile.ZipFile(good_zip, "w") as zf:
            zf.writestr("001.add", "ADD|ISBN|1\n")
            zf.writestr(
                "001.xml",
                '<?xml version="1.0"?><ONIXMessage release="3.0">'
                "<Header><Sender><SenderName>T</SenderName></Sender>"
                "<SentDateTime>20261217</SentDateTime></Header>"
                "<Product><RecordReference>R1</RecordReference>"
                "<NotificationType>03</NotificationType></Product></ONIXMessage>",
            )
        os.utime(good_zip, (old_ts, old_ts))

        monkeypatch.setenv(
            "ONIX_ENGINE_PYTHON_TARGET",
            f"{__name__}.slow_blocking_python_parser",
        )
        py_cfg = replace(
            cfg,
            components=replace(
                cfg.components,
                onix_engine_adapter="onix_automation.adapters.python_service.PythonServiceAdapter",
                item_timeout_seconds=60,
            ),
        )
        r_sig, _ = create_automation_run(db)
        with FtpClient(py_cfg.ftp, db=db) as fc:
            scan_and_register(db, fc, run_id=r_sig, orch_cfg=py_cfg.orch)
        w = Worker(py_cfg, db)
        t0 = time.monotonic()

        def _trigger_sigterm() -> None:
            time.sleep(2.0)
            w.request_shutdown()

        trig = threading.Thread(target=_trigger_sigterm, daemon=True)
        trig.start()
        maybe_run_download_worker(py_cfg, db, w, last_poll_at=None)
        trig.join(timeout=2)
        elapsed = time.monotonic() - t0
        assert elapsed < 12.0
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT STATUS, ERROR_MSG, RETRIES FROM tab_ftp_files ORDER BY FILE_ID DESC LIMIT 1"
            )
            st_sig, err_sig, ret_sig = cur.fetchone()
            assert st_sig == "FAILED"
            assert err_sig == "interrupted"
            assert int(ret_sig) == 0
            cur.close()
    finally:
        clear_alert_dedupe_cache()
        srv.close_all()
        th.join(timeout=2)
        _cleanup_db(db)
