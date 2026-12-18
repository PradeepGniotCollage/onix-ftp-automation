"""Regression tests for Stage 20 production audit fixes."""

from __future__ import annotations

import ftplib
import ssl
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.config import FtpConfig
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient, _SessionReuseFTP_TLS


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


def test_issue1_ftps_tls_session_reuse_plain_unchanged_and_errors() -> None:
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


def test_issue2_docker_secrets_isolation_and_allowlist_child_env(
    tmp_path: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Docker separates MYSQL_ROOT_PASSWORD from app env; adapters use explicit allowlist."""
    from pathlib import Path

    from onix_automation.adapters.base import ItemContext, build_sanitized_child_env
    from onix_automation.adapters.cli import CliAdapter

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "MYSQL_ROOT_PASSWORD:?MYSQL_ROOT_PASSWORD is required" in compose
    assert "APP_ENV_FILE:-.env" in compose
    assert "target: runtime" in compose
    assert "target: dummy-ftp" in compose
    assert "STOP_GRACE_PERIOD" in compose

    from dotenv import dotenv_values

    ex_keys = set(dotenv_values(Path(".env.example")).keys())
    assert "MYSQL_ROOT_PASSWORD" in ex_keys
    assert "FTP_CLOCK_PROBE_ALLOW_UPLOAD" in ex_keys

    env = build_sanitized_child_env(
        {
            "PATH": "/usr/bin",
            "BUSINESS_DB_HOST": "biz-host",
            "BUSINESS_DB_PASSWORD": "biz-pass",
            "MYSQL_ROOT_PASSWORD": "root-secret",
            "FTP_PASSWORD": "ftp-secret",
            "DB_PASSWORD": "db-secret",
            "DB_MIGRATOR_PASSWORD": "mig-secret",
            "DB_REPORT_PASSWORD": "rep-secret",
            "INTERNAL_EMAIL_PASS": "smtp-secret",
            "UNRELATED_APP_SECRET": "nope",
        }
    )
    assert env == {
        "PATH": "/usr/bin",
        "BUSINESS_DB_HOST": "biz-host",
        "BUSINESS_DB_PASSWORD": "biz-pass",
    }

    # CliAdapter also uses the allowlist
    import json
    import sys

    item_file = Path(str(tmp_path)) / "item.upd"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")
    script_file = Path(str(tmp_path)) / "cli_env_probe.py"
    script_file.write_text(
        "import json, os\n"
        "print(json.dumps({'status': 'SUCCESS', 'records_processed': 1, "
        "'error_message': json.dumps(sorted(os.environ.keys()))}))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" "{script_file}"',
    )
    monkeypatch.setenv("MYSQL_ROOT_PASSWORD", "root-secret")
    monkeypatch.setenv("UNRELATED_SECRET", "hidden")
    monkeypatch.setenv("BUSINESS_DB_NAME", "bizdb")

    cli = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    res = cli.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=item_file,
            item_type="UPD",
            idempotency_key="k",
            fencing_token=1,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "SUCCESS"
    child_keys = set(json.loads(res.error_message or "[]"))
    assert "MYSQL_ROOT_PASSWORD" not in child_keys
    assert "UNRELATED_SECRET" not in child_keys
    assert "BUSINESS_DB_NAME" in child_keys


def test_issue14_env_example_complete_and_parses(monkeypatch: pytest.MonkeyPatch) -> None:
    """All documented variables exist in .env.example with safe placeholders and parse cleanly."""
    from pathlib import Path

    from dotenv import dotenv_values

    from onix_automation.config import AppConfig

    raw = dotenv_values(Path(".env.example"))
    for required_key in (
        "MYSQL_ROOT_PASSWORD",
        "CONTENT_DETECT_ONIX_XML",
        "FILTER_ELIGIBLE_ZIP_EXTENSIONS",
        "REMOTE_ACTION_ON_SKIPPED",
        "FTP_WARN_FILE_COUNT",
        "FTP_SCAN_MAX_SECONDS",
    ):
        assert required_key in raw
    text = Path(".env.example").read_text(encoding="utf-8")
    assert "DB_REPORT_USER" in text
    assert "DB_REPORT_PASSWORD" in text

    for k, v in raw.items():
        if v is not None:
            monkeypatch.setenv(k, v)
    cfg = AppConfig.from_env()
    assert cfg.ftp.warn_file_count == 5000
    assert cfg.ftp.scan_max_seconds == 120
    assert cfg.ops.content_detect_onix_xml is True
    assert cfg.ops.filter_eligible_zip_extensions is True
    assert cfg.ops.remote_action_on_skipped is False


def test_issue3_hold_and_worker_lost_email_alerts_dedupe_and_smtp_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """HOLD and WORKER_LOST send deduped email alerts; missing config logs warning."""
    import logging

    from onix_automation.alerts import clear_alert_dedupe_cache, send_event_alert_email
    from onix_automation.config import EmailConfig

    clear_alert_dedupe_cache()
    sink: list[dict] = []
    test_email_cfg = EmailConfig(
        enabled=True,
        test_mode=True,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("ops@bookswagon.in",),
    )

    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="MOVED_TO_HOLD",
            file_id=10,
            file_name="bad.add.zip",
            error_summary="permanent error",
            dedupe_key="MOVED_TO_HOLD:10",
            captured_sink=sink,
        )
        is True
    )
    # Duplicate suppressed
    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="MOVED_TO_HOLD",
            file_id=10,
            file_name="bad.add.zip",
            error_summary="permanent error",
            dedupe_key="MOVED_TO_HOLD:10",
            captured_sink=sink,
        )
        is False
    )
    assert len(sink) == 1
    assert "MOVED_TO_HOLD" in sink[0]["subject"]

    # WORKER_LOST alert
    assert (
        send_event_alert_email(
            test_email_cfg,
            event_type="WORKER_LOST",
            file_id=11,
            file_name="lost.upd.zip",
            error_summary="lease expired",
            dedupe_key="WORKER_LOST:11:9",
            captured_sink=sink,
        )
        is True
    )
    assert len(sink) == 2
    assert "WORKER_LOST" in sink[1]["subject"]

    # Disabled/missing email config logs clear warning
    with caplog.at_level(logging.WARNING):
        assert (
            send_event_alert_email(
                None,
                event_type="MOVED_TO_HOLD",
                file_id=12,
                file_name="x.zip",
                error_summary="err",
            )
            is False
        )
    assert "email notifications disabled or unconfigured" in caplog.text

    # SMTP failure handled safely without raising
    live_cfg = EmailConfig(
        enabled=True,
        test_mode=False,
        internal_smtp_server="mail.bookswagon.in",
        internal_smtp_port=587,
        internal_email_user="pradeep.jaiswal@bookswagon.in",
        internal_email_pass="ipass",
        email_from="pradeep.jaiswal@bookswagon.in",
        email_to=("ops@bookswagon.in",),
    )
    with patch(
        "onix_automation.email_notifier.smtplib.SMTP",
        side_effect=OSError("SMTP unreachable"),
    ):
        assert (
            send_event_alert_email(
                live_cfg,
                event_type="WORKER_LOST",
                file_id=13,
                file_name="z.zip",
                error_summary="crash",
                dedupe_key="WORKER_LOST:13:1",
            )
            is False
        )


def test_issue4_db_error_classification_and_run_once_isolation(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """Transient DB errors retry; permanent errors raise PermanentDatabaseError."""
    import contextlib
    from datetime import UTC, datetime

    from mysql.connector import Error as MySQLError

    from onix_automation.config import DbConfig, OrchestratorConfig
    from onix_automation.db import DatabaseManager
    from onix_automation.errors import (
        DatabaseError,
        NonRetryableError,
        PermanentDatabaseError,
        RetryableError,
    )
    from onix_automation.ftp_client import RemoteFileInfo
    from onix_automation.scanner import scan_and_register

    class _FakeDb(DatabaseManager):
        def __init__(self, attempts: int = 3) -> None:
            self.cfg = DbConfig("127.0.0.1", 3306, "t", "u", "p", 1, 5, attempts, 0.0, 5)
            self.calls = 0

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            self.calls += 1
            yield MagicMock()

    # 1. Deadlock (1213) is retryable and raises DatabaseError (RetryableError) if exhausted
    db_deadlock = _FakeDb(attempts=2)
    with pytest.raises(DatabaseError) as exc_dl:
        db_deadlock.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1213, msg="Deadlock")),
            operation_name="op_dl",
        )
    assert isinstance(exc_dl.value, RetryableError)
    assert db_deadlock.calls == 2

    # 2. Temporary connection failure (2006) is retryable
    db_conn = _FakeDb(attempts=2)
    with pytest.raises(DatabaseError) as exc_conn:
        db_conn.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=2006, msg="Server gone away")),
            operation_name="op_conn",
        )
    assert isinstance(exc_conn.value, RetryableError)
    assert db_conn.calls == 2

    # 3. Data-too-long (1406) is permanent and NOT retried
    db_long = _FakeDb(attempts=3)
    with pytest.raises(PermanentDatabaseError) as exc_long:
        db_long.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1406, msg="Data too long")),
            operation_name="op_long",
        )
    assert isinstance(exc_long.value, NonRetryableError)
    assert db_long.calls == 1

    # 4. Constraint violation (1452) is permanent and NOT retried
    db_fk = _FakeDb(attempts=3)
    with pytest.raises(PermanentDatabaseError) as exc_fk:
        db_fk.run_with_retry(
            lambda _c: (_ for _ in ()).throw(MySQLError(errno=1452, msg="FK constraint")),
            operation_name="op_fk",
        )
    assert isinstance(exc_fk.value, NonRetryableError)
    assert db_fk.calls == 1

    # 5. One registration failure does not stop registration of unrelated files
    class _RegDb(DatabaseManager):
        def __init__(self) -> None:
            self.cfg = DbConfig("127.0.0.1", 3306, "t", "u", "p", 1, 5, 1, 0.0, 5)
            self.inserted: list[str] = []

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            conn = MagicMock()
            cur = MagicMock()

            def _exec(sql: str, params=None) -> None:
                if "INSERT INTO tab_ftp_files" in sql and params:
                    import posixpath

                    fname = posixpath.basename(str(params[1]))
                    if "bad" in fname:
                        raise MySQLError(errno=1406, msg="Data too long")
                    self.inserted.append(fname)

            cur.execute.side_effect = _exec
            cur.fetchall.return_value = []
            cur.rowcount = 1
            cur.lastrowid = 1
            conn.cursor.return_value = cur
            yield conn

    now = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)
    f_bad = RemoteFileInfo(
        name="bad.add.zip",
        remote_path="/incoming/bad.add.zip",
        size=10,
        modified_at=now,
        time_source="mlsd",
    )
    f_ok = RemoteFileInfo(
        name="good.add.zip",
        remote_path="/incoming/good.add.zip",
        size=10,
        modified_at=now,
        time_source="mlsd",
    )
    ftp = MagicMock()
    ftp.alert_webhook_url = None
    ftp.list_files.side_effect = [[f_bad, f_ok], [f_bad, f_ok]]
    orch = OrchestratorConfig(
        max_retries=2,
        backoff_base=1,
        backoff_cap=10,
        lease_timeout_seconds=60,
        heartbeat_seconds=10,
        heartbeat_fail_limit_seconds=30,
        stable_check_seconds=0,
        stable_age_seconds=0,
        ordering_mode="fifo",
    )
    reg_db = _RegDb()
    res = scan_and_register(
        reg_db,
        ftp,
        run_id=1,
        orch_cfg=orch,
        continue_on_registration_error=True,
    )
    assert res.newly_registered == 1
    assert len(res.failed_registrations) == 1
    assert reg_db.inserted == ["good.add.zip"]


def test_issue5_housekeeping_failure_recorded_recovered_and_remote_action_none(
    tmp_path: pytest.TempPathFactory,
) -> None:
    """HOUSEKEEPING_FAILED is recovered locally without any FTP mutation when REMOTE_ACTION=none."""
    import contextlib
    from dataclasses import replace

    from onix_automation.cleanup import recover_failed_local_housekeeping
    from onix_automation.db import DatabaseManager
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    app_cfg = replace(app_cfg, ops=replace(app_cfg.ops, remote_action="none"))
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.extracted_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)

    leftover_zip = app_cfg.storage.download_dir / "42_sample.add.zip"
    leftover_zip.write_bytes(b"zipbytes")
    leftover_ext = app_cfg.storage.extracted_dir / "42"
    leftover_ext.mkdir()
    (leftover_ext / "a.xml").write_text("<ONIXMessage/>", encoding="utf-8")

    events_recorded: list[str] = []

    class _HkDb(DatabaseManager):
        def __init__(self) -> None:
            pass

        @contextlib.contextmanager
        def connection(self):  # type: ignore[override]
            conn = MagicMock()
            cur = MagicMock()
            cur.fetchall.return_value = [(42, "sample.add.zip")]
            conn.cursor.return_value = cur
            yield conn

        def run_with_retry(self, operation, *, operation_name="db_operation"):  # type: ignore[override]
            if operation_name == "mark_housekeeping_recovered":
                events_recorded.append("HOUSEKEEPING_RECOVERED")
                return None
            with self.connection() as conn:
                return operation(conn)

    recovered = recover_failed_local_housekeeping(app_cfg, _HkDb())
    assert recovered == 1
    assert events_recorded == ["HOUSEKEEPING_RECOVERED"]
    assert not leftover_zip.exists()
    assert (app_cfg.storage.archive_dir / "42_sample.add.zip").is_file()
    assert not leftover_ext.exists()
    assert app_cfg.ops.remote_action == "none"


def test_issue6_silent_exception_suppression_removed_and_logged(
    tmp_path: pytest.TempPathFactory,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Defensive finalization and item reset log exceptions while preserving original errors."""
    import logging
    import threading
    from dataclasses import replace
    from pathlib import Path

    from onix_automation.adapters.base import ComponentAdapter, ItemResult
    from onix_automation.steps import StepContext
    from onix_automation.steps._component_runner import run_component_step
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    app_cfg = replace(app_cfg, ops=replace(app_cfg.ops, remote_action="none"))
    db = MagicMock()
    lock_mgr = MagicMock()

    # Item reset failure is logged and original adapter exception is preserved
    ext_dir = app_cfg.storage.extracted_dir / "9"
    ext_dir.mkdir(parents=True, exist_ok=True)
    (ext_dir / "item.upd").write_text("<ONIXMessage/>", encoding="utf-8")

    call_idx = {"n": 0}

    def _run_with_retry(fn, *, operation_name="op"):
        call_idx["n"] += 1
        if operation_name.endswith("_prepare_items"):
            return [(100, "item.upd", "UPD", "item.upd", "h1", "c1")]
        if operation_name == "reset_item_processing":
            raise RuntimeError("DB reset boom")
        return None

    db.run_with_retry.side_effect = _run_with_retry

    class _BoomAdapter(ComponentAdapter):
        def process_item(self, ctx) -> ItemResult:
            raise ValueError("original parser boom")

    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=lock_mgr,
        ftp_client=None,
        run_id=1,
        process_id=2,
        file_id=9,
        fencing_token=1,
        remote_file_name="x.upd.zip",
        remote_file_path="/incoming/x.upd.zip",
        expected_file_size=10,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
    )

    with (
        caplog.at_level(logging.WARNING),
        patch(
            "onix_automation.steps._component_runner.load_adapter",
            return_value=_BoomAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"}),
        ),
        pytest.raises(ValueError, match="original parser boom"),
    ):
        run_component_step(
            ctx,
            component_name="ONIX_ENGINE",
            adapter_path="dummy.Adapter",
            accepted_types_order=("UPD",),
        )
    assert "Failed to reset item_id=100" in caplog.text
    assert "DB reset boom" in caplog.text

    # Also verify worker.py has no `except Exception:\n ... pass` in defensive finalization
    worker_src = Path("src/onix_automation/worker.py").read_text(encoding="utf-8")
    assert "Defensive finalization failed for file_id=%s process_id=%s" in worker_src


def test_issue7_consistent_found_rows_pooled_and_direct(
    tmp_path: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pooled and direct connections both set ClientFlag.FOUND_ROWS; same-value UPDATE returns 1."""
    import os

    from mysql.connector import ClientFlag

    from onix_automation.config import DbConfig
    from onix_automation.db import _conn_kwargs

    cfg = DbConfig("127.0.0.1", 3306, "onix_tracking_stage2_test", "u", "p", 1, 5, 1, 0.0, 5)
    assert ClientFlag.FOUND_ROWS in _conn_kwargs(cfg)["client_flags"]

    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    from pathlib import Path

    from onix_automation.db import DatabaseManager, create_direct_connection
    from tests.test_stage18_bugfixes import _cleanup_db, _make_cfg

    app_cfg = _make_cfg(Path(str(tmp_path)), ftp_port=2121, monkeypatch=monkeypatch)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)
    try:
        with db.connection() as pconn:
            pcur = pconn.cursor()
            pcur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(pcur.lastrowid)
            pcur.execute(
                "INSERT INTO tab_ftp_files "
                "(RUN_ID, FILE_PATH, FILE_SIZE, FOUND_AT, FILE_STATUS, "
                "STATUS, RETRIES, MAX_RETRIES, DEDUPE_KEY) "
                "VALUES (%s, '/incoming/f7.add.zip', 10, "
                "UTC_TIMESTAMP(), 'SCHEDULED', 'SCHEDULED', 0, 2, 'dk-f7')",
                (run_id,),
            )
            file_id = int(pcur.lastrowid)
            pcur.execute(
                "INSERT INTO tab_file_items (FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS) "
                "VALUES (%s, 'SOURCE_ZIP', 'f7.add.zip', "
                "'/arch/f7.add.zip', 10, 'abc', 'COMPLETED')",
                (file_id,),
            )
            pconn.commit()
            # Same-value UPDATE on pooled connection must return rowcount == 1
            pcur.execute(
                "UPDATE tab_file_items SET PATH = %s WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                ("/arch/f7.add.zip", file_id),
            )
            assert pcur.rowcount == 1
            pcur.close()

        dconn = create_direct_connection(app_cfg.db)
        try:
            dcur = dconn.cursor()
            dcur.execute(
                "UPDATE tab_file_items SET PATH = %s WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                ("/arch/f7.add.zip", file_id),
            )
            assert dcur.rowcount == 1
            dcur.close()
        finally:
            dconn.close()
    finally:
        _cleanup_db(db)


def test_issue8_signal_handler_only_sets_event_no_abort_or_lock() -> None:
    """Signal handler only sets shutdown_event; normal shutdown calls request_shutdown()."""
    import signal

    from onix_automation.worker import Worker, install_signal_handlers

    worker = MagicMock(spec=Worker)
    worker.shutdown_event = MagicMock()
    captured_handlers: dict[int, object] = {}

    with patch(
        "onix_automation.worker.signal.signal",
        side_effect=lambda s, h: captured_handlers.__setitem__(s, h),
    ):
        install_signal_handlers(worker)

    handler = captured_handlers[signal.SIGINT]
    handler(signal.SIGINT, None)  # type: ignore[operator]
    worker.shutdown_event.set.assert_called_once()
    worker.request_shutdown.assert_not_called()


def test_issue9_ftp_remote_dir_validation_and_mdtm(monkeypatch: pytest.MonkeyPatch) -> None:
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
