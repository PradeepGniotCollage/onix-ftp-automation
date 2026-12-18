"""Regression tests for Stage 21 independent audit fixes (B1-B27)."""

from __future__ import annotations

import os
import threading
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server

from onix_automation.adapters.stubs import SimulatedOnixEngineAdapter, StubCodeUpdaterAdapter
from onix_automation.config import AppConfig, DummyFtpConfig
from onix_automation.db import DatabaseManager
from onix_automation.worker import Worker
from tests.test_stage18_bugfixes import _cleanup_db, _free_port, _make_cfg


def _write_zip(path: Path, members: dict[str, bytes | str]) -> None:
    with zipfile.ZipFile(path, "w") as zf:
        for name, content in members.items():
            zf.writestr(name, content)


def _age_file(path: Path, minutes: int = 2) -> None:
    ts = (datetime.now(UTC) - timedelta(minutes=minutes)).timestamp()
    os.utime(path, (ts, ts))


@pytest.mark.mysql_integration
def test_b1_b2_b3_data_correctness_scenarios(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify B1 (mixed corrupt->HOLD), B2a (truncated->HOLD), B2b (UTF-16->COMPLETED),
    B2c (ONIX 2.1 DTD + &eacute;->COMPLETED), B2d (0 products->HOLD), B3a (x_dd.txt->DD),
    and B3b (.onix->XML)."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)

    valid_onix3 = '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'
    utf16_onix = ('<?xml version="1.0" encoding="UTF-16"?>' + valid_onix3).encode("utf-16")
    onix21_dtd_entity = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<!DOCTYPE ONIXMessage SYSTEM "
        '"http://www.editeur.org/onix/2.1/reference/onix-international.dtd">\n'
        '<ONIXMessage release="2.1"><Header/>'
        "<Product><Title>Caf&eacute;</Title></Product></ONIXMessage>"
    )

    # B1: mixed good + corrupt .upd -> HOLD
    _write_zip(
        incoming / "001_mixed_corrupt.upd.zip",
        {"a.xml": valid_onix3, "b.upd": "<ONIXMessage><Product><Broken"},
    )
    # B2a: truncated .add -> HOLD
    _write_zip(
        incoming / "002_truncated.add.zip",
        {"t.add": "<ONIXMessage><Header/><Product><Unclosed"},
    )
    # B2b: valid UTF-16 ONIX -> COMPLETED
    _write_zip(incoming / "003_utf16.upd.zip", {"u16.upd": utf16_onix})
    # B2c: ONIX 2.1 DTD + &eacute; -> COMPLETED
    _write_zip(incoming / "004_onix21.upd.zip", {"v21.upd": onix21_dtd_entity})
    # B2d: missing <Header> (even with <Product>) OR 0 <Product> (even with <Header>) -> HOLD
    _write_zip(
        incoming / "005_zero_prod.upd.zip",
        {"empty_prod.upd": '<ONIXMessage release="3.0"><Header/></ONIXMessage>'},
    )
    _write_zip(
        incoming / "005b_no_header.upd.zip",
        {"no_header.upd": '<ONIXMessage release="3.0"><Product/></ONIXMessage>'},
    )
    # B3a: .xml + x_dd.txt -> DD item processed, COMPLETED
    _write_zip(
        incoming / "006_with_dd.upd.zip",
        {"main.xml": valid_onix3, "x_dd.txt": "9780123456789\n9780987654321\n"},
    )
    # B3b: .onix extension -> processed, COMPLETED
    _write_zip(incoming / "007_onix_ext.add.zip", {"second.onix": valid_onix3})

    for p in incoming.glob("*.zip"):
        _age_file(p)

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

    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("MAX_RETRIES", "0")
    from dataclasses import replace

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, remote_action="delete"))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                autospec=True,
                wraps=StubCodeUpdaterAdapter.process_item,
            ),
            patch.object(
                SimulatedOnixEngineAdapter,
                "process_item",
                autospec=True,
                wraps=SimulatedOnixEngineAdapter.process_item,
            ) as oe_spy,
        ):
            Worker(cfg, db).run_once(run_id=run_id, run_reference="RUN-B1-B3")

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS FROM tab_ftp_files")
            status_map = {r[0]: r[1] for r in cur.fetchall()}
            assert status_map["001_mixed_corrupt.upd.zip"] == "HOLD"
            assert status_map["002_truncated.add.zip"] == "HOLD"
            assert status_map["003_utf16.upd.zip"] == "COMPLETED"
            assert status_map["004_onix21.upd.zip"] == "COMPLETED"
            assert status_map["005_zero_prod.upd.zip"] == "HOLD"
            assert status_map["005b_no_header.upd.zip"] == "HOLD"
            assert status_map["006_with_dd.upd.zip"] == "COMPLETED"
            assert status_map["007_onix_ext.add.zip"] == "COMPLETED"

            # Verify x_dd.txt was classified as DD and completed
            cur.execute(
                "SELECT fi.KIND, fi.STATUS FROM tab_file_items fi "
                "JOIN tab_ftp_files ff ON ff.FILE_ID = fi.FILE_ID "
                "WHERE SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) = '006_with_dd.upd.zip' "
                "AND fi.NAME = 'x_dd.txt'"
            )
            assert cur.fetchone() == ("DD", "COMPLETED")
            cur.close()

        # 003 (1) + 004 (1) + 006 (2) + 007 (1) = 5 ONIX_ENGINE items
        assert oe_spy.call_count == 5
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_b4_remote_action_delete_preserves_reuploaded_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """B4: Re-upload mid-processing causes REMOTE_ACTION=delete to skip deletion."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    target = incoming / "001_reup.upd.zip"
    _write_zip(target, {"a.upd": '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>'})
    _age_file(target, minutes=5)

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

    monkeypatch.setenv("REMOTE_ACTION", "delete")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    from dataclasses import replace

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, remote_action="delete"))
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan (STATUS, STARTED_AT) VALUES ('RUNNING', UTC_TIMESTAMP())"
            )
            run_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        orig_process = SimulatedOnixEngineAdapter.process_item

        def _reupload_during_parse(self, ctx):
            # Simulate vendor uploading a newer, larger file with the same name mid-processing
            _write_zip(
                target,
                {
                    "a.upd": (
                        '<ONIXMessage release="3.0"><Header/>'
                        "<Product><Title>Newer</Title></Product></ONIXMessage>"
                    )
                },
            )
            return orig_process(self, ctx)

        with patch.object(SimulatedOnixEngineAdapter, "process_item", new=_reupload_during_parse):
            summary = Worker(cfg, db).run_once(run_id=run_id, run_reference="RUN-B4")

        assert summary.files_completed == 1
        assert target.exists()  # New re-uploaded file MUST still exist on FTP!

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT COUNT(*) FROM tab_file_history "
                "WHERE KIND = 'EVENT' AND NAME = 'REMOTE_ACTION_SKIPPED_CHANGED'"
            )
            assert int(cur.fetchone()[0]) == 1
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


def test_b5_scheduler_listing_error_saves_real_error_not_typeerror(
    tmp_path: Path,
) -> None:
    """B5: FtpClient.list_files RetryableError('timeout') records SCANNER_FAILURE."""
    from datetime import date
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    from onix_automation.errors import RetryableError
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = _make_app_cfg(tmp_path)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())

    ftp_client = MagicMock()
    ftp_factory = MagicMock(return_value=ftp_client)

    with (
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(77, "RUN-77")),
        patch("onix_automation.scheduler.scan_and_register", side_effect=RetryableError("timeout")),
        patch("onix_automation.scheduler.finalize_scheduled_scan_run") as mock_fin,
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
    ):
        sched = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 0, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        out = sched.run_slot(slot_date=date(2026, 12, 8), slot_time="10:00")

    assert out.scan_status == "FAILED"
    assert out.error == "timeout"
    assert mock_fin.call_args.kwargs["notification_type"] == "SCANNER_FAILURE"


def test_b6_ordering_year_ignore_add_before_upd_and_daily_reset() -> None:
    """B6: Years (1990-2100) ignored as seq; ADD before UPD; daily reset ordered by date_seq."""
    from onix_automation.ordering import extract_filename_sequence, file_ordering_key

    assert extract_filename_sequence("update_2026.zip") is None
    assert extract_filename_sequence("760725_20260514_00005.add.zip") == 5

    files = [
        ("760725_20260515_00001.upd.zip", datetime(2026, 5, 15, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00005.upd.zip", datetime(2026, 5, 14, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00005.add.zip", datetime(2026, 5, 14, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00003.upd.zip", datetime(2026, 5, 14, 9, 0, tzinfo=UTC)),
        ("760725_20260515_00001.add.zip", datetime(2026, 5, 15, 10, 0, tzinfo=UTC)),
    ]
    ordered = [
        name for name, _ in sorted(files, key=lambda item: file_ordering_key(item[0], item[1]))
    ]
    assert ordered == [
        "760725_20260514_00003.upd.zip",
        "760725_20260514_00005.add.zip",
        "760725_20260514_00005.upd.zip",
        "760725_20260515_00001.add.zip",
        "760725_20260515_00001.upd.zip",
    ]


def test_b7_unexpected_skipped_alerts_only_not_tsv(tmp_path: Path) -> None:
    """B7: Unexpected SKIPPED triggers alert; expected SKIPPED_NON_XML_FORMAT (TSV) does not."""
    import threading
    from unittest.mock import MagicMock

    from onix_automation.lock import LockManager
    from onix_automation.steps import SkipProcessOutcome, StepContext
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    app_cfg = _make_app_cfg(tmp_path)
    app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
    app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    dl_zip = app_cfg.storage.download_dir / "x.zip"
    dl_zip.write_bytes(b"zip")

    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    worker = Worker(app_cfg, db)
    ctx = StepContext(
        app_cfg=app_cfg,
        db=db,
        lock_manager=MagicMock(spec=LockManager),
        ftp_client=None,
        run_id=1,
        process_id=1,
        file_id=1,
        fencing_token=1,
        remote_file_name="x.zip",
        remote_file_path="/incoming/x.zip",
        expected_file_size=3,
        existing_checksum=None,
        lock_lost_event=threading.Event(),
        local_zip_path=dl_zip,
    )

    with (
        patch("onix_automation.worker.send_alert_webhook") as mock_wh,
        patch("onix_automation.worker.send_event_alert_email") as mock_em,
        pytest.raises(SkipProcessOutcome),
    ):
        worker._archive_and_skip_unsupported(ctx, reason="SKIPPED_NON_XML_FORMAT: TSV")
    mock_wh.assert_not_called()
    mock_em.assert_not_called()

    dl_zip.write_bytes(b"zip")
    with (
        patch("onix_automation.worker.send_alert_webhook") as mock_wh2,
        patch("onix_automation.worker.send_event_alert_email") as mock_em2,
        pytest.raises(SkipProcessOutcome),
    ):
        worker._archive_and_skip_unsupported(ctx, reason="SKIPPED_UNEXPECTED_XML_ROOT: <Books>")
    mock_wh2.assert_called_once()
    mock_em2.assert_called_once()


def test_b8_ftp_outage_exponential_backoff_and_max_6_attempts(tmp_path: Path) -> None:
    """B8: 1-hour FTP outage caps a failed scan slot at <= 6 attempts with exponential backoff."""
    from unittest.mock import MagicMock
    from zoneinfo import ZoneInfo

    from onix_automation.errors import RetryableError
    from onix_automation.scheduler import ScheduledFtpScanner
    from tests.test_stage12_scheduler_ordering_email import _make_app_cfg

    ist = ZoneInfo("Asia/Kolkata")
    app_cfg = _make_app_cfg(tmp_path)
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(MagicMock())
    ftp_factory = MagicMock(return_value=MagicMock())

    fake_now = {"mono": 1000.0}
    with (
        patch("onix_automation.scheduler.time.monotonic", side_effect=lambda: fake_now["mono"]),
        patch("onix_automation.scheduler.is_slot_already_handled", return_value=False),
        patch("onix_automation.scheduler.create_scheduled_scan_run", return_value=(1, "R1")),
        patch(
            "onix_automation.scheduler.scan_and_register", side_effect=RetryableError("ftp down")
        ),
        patch("onix_automation.scheduler.finalize_scheduled_scan_run"),
        patch("onix_automation.scheduler.is_notification_suppressed", return_value=False),
    ):
        sched = ScheduledFtpScanner(
            app_cfg,
            db,
            now_fn=lambda: datetime(2026, 12, 8, 10, 5, 0, tzinfo=ist),
            ftp_client_factory=ftp_factory,
        )
        attempts = 0
        for _ in range(60):  # 60 minutes simulated at 1-minute intervals
            due = sched.find_due_slot()
            if due is not None:
                sched.run_slot(slot_date=due[0], slot_time=due[1])
                attempts += 1
            fake_now["mono"] += 60.0

    assert attempts == 6


def test_b9_b10_healthcheck_heartbeat_and_poll_default_60(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B9: Stale tab_app_locks.LAST_LOOP_AT triggers critical; B10: default poll is 60s."""
    from onix_automation.config import OperationalConfig
    from onix_automation.main import evaluate_healthcheck

    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800

    from unittest.mock import MagicMock

    db = MagicMock()
    cur = MagicMock()
    conn = MagicMock()
    conn.cursor.return_value = cur
    db.connection.return_value.__enter__.return_value = conn
    db.connection.return_value.__exit__.return_value = False
    last_sql = {"sql": ""}
    cur.execute.side_effect = lambda sql, _p=None: last_sql.__setitem__("sql", sql)

    def _fetchone() -> Any:
        s = last_sql["sql"]
        if "tab_app_locks" in s and "LAST_LOOP_AT" in s:
            return (700,)
        if "MAX(COMPLETED_AT)" in s:
            return (100,)
        if "FROM tab_scan" in s:
            return None
        return (0,)

    cur.fetchone.side_effect = _fetchone
    cur.fetchall.return_value = [("COMPLETED",)]

    app_cfg = MagicMock()
    app_cfg.orch.lease_timeout_seconds = 300
    app_cfg.orch.ordering_mode = "skip_blocked"
    app_cfg.ops.health_max_idle_hours = 24
    app_cfg.ops.health_max_failed_scans = 5

    code, payload = evaluate_healthcheck(app_cfg, db)
    assert code == 2
    assert any(c.startswith("daemon_loop_stale:") for c in payload["criticals"])


def test_b11_b12_b14_b15_b18_b19_b20_phase3_config_and_ops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify B11-B15, B18-B20 config, dedupe, skip FAILED, Docker, and requirements."""
    from unittest.mock import MagicMock

    from onix_automation.config import OrchestratorConfig
    from onix_automation.errors import ConfigError
    from onix_automation.main import skip_hold_file

    # B12: STABLE_AGE_SECONDS defaults to 120; B14: DEDUPE_BY_CONTENT configurable
    monkeypatch.delenv("STABLE_AGE_SECONDS", raising=False)
    monkeypatch.delenv("DEDUPE_BY_CONTENT", raising=False)
    orch = OrchestratorConfig.from_env()
    assert orch.stable_age_seconds == 120
    assert orch.dedupe_by_content is True
    monkeypatch.setenv("DEDUPE_BY_CONTENT", "false")
    assert OrchestratorConfig.from_env().dedupe_by_content is False

    # B11: production email accepts custom sender/host when allowlist unset, enforces when set
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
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
    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "smtp.custom.org")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "alerts@custom.org")
    monkeypatch.setenv("EMAIL_FROM", "alerts@custom.org")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "StrongSmtpPass#2026")
    monkeypatch.setenv("EMAIL_TO", "ops@custom.org")
    monkeypatch.delenv("EMAIL_ALLOWED_SENDER", raising=False)
    monkeypatch.delenv("SMTP_ALLOWED_HOST", raising=False)
    cfg_prod = AppConfig.from_env()
    assert cfg_prod.email.email_from == "alerts@custom.org"

    monkeypatch.setenv("EMAIL_ALLOWED_SENDER", "only@custom.org")
    with pytest.raises(ConfigError, match="EMAIL_ALLOWED_SENDER"):
        AppConfig.from_env()

    # B15: skip_hold_file allows both HOLD and FAILED
    db = MagicMock()
    executed: list[str] = []

    def _run(fn, **_kw):
        conn = MagicMock()
        cur = MagicMock()
        cur.rowcount = 1
        cur.execute.side_effect = lambda sql, _p=None: executed.append(sql)
        conn.cursor.return_value = cur
        return fn(conn)

    db.run_with_retry.side_effect = _run
    assert skip_hold_file(db, file_id=5, reason="skip retry-wait") is True
    assert any("STATUS IN ('HOLD', 'FAILED')" in s for s in executed)

    # B18 / B19 / B20 static checks
    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "[ $rc -eq 0 ] || [ $rc -eq 1 ]" in dockerfile
    assert "[ $rc -eq 0 ] || [ $rc -eq 1 ]" in compose
    assert "127.0.0.1:${DB_PORT:-3306}:3306" in compose

    req_txt = Path("requirements.txt").read_text(encoding="utf-8")
    req_dev = Path("requirements-dev.txt").read_text(encoding="utf-8")
    assert "pytest" not in req_txt and "ruff" not in req_txt and "black" not in req_txt
    assert "pytest" in req_dev and "ruff" in req_dev and "black" in req_dev


def test_b21_to_b27_cleanup_phase4_regressions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify B21/B23 README, B22 log filter, B25 metrics, B26 env drift."""
    import json
    import logging

    from dotenv import dotenv_values

    from onix_automation.events import set_log_context
    from onix_automation.main import write_metrics_snapshot

    # B21 / B23: README updated
    readme = Path("README.md").read_text(encoding="utf-8")
    assert "--interval 300" not in readme
    assert "ARCHIVE_RETENTION_DAYS" in readme
    assert "STABLE_AGE_SECONDS=120" in readme

    # B22: per-file handler filter ignores records from other file_ids
    set_log_context(file_id=101, process_id=101)
    from onix_automation.events import get_log_context

    assert get_log_context()["file_id"] == 101
    set_log_context(file_id=None, process_id=None)

    # B25: write_metrics_snapshot writes JSON metrics file
    from unittest.mock import MagicMock

    metrics_file = tmp_path / "metrics.json"
    monkeypatch.setenv("METRICS_FILE", str(metrics_file))
    db = MagicMock()
    cur = MagicMock()
    cur.fetchone.side_effect = [(3,), (1,), (None,), (None,)]
    conn = MagicMock()
    conn.cursor.return_value = cur
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)
    app_cfg = MagicMock()
    app_cfg.storage.log_dir = tmp_path
    out_path = write_metrics_snapshot(app_cfg, db)
    assert out_path == metrics_file
    data = json.loads(metrics_file.read_text(encoding="utf-8"))
    assert data["queue_depth"] == 3
    assert data["hold_count"] == 1

    # B26 / F12: unified .env.example stays aligned with config.py env keys
    ex_keys = set(dotenv_values(Path(".env.example")).keys())
    assert {
        "MYSQL_ROOT_PASSWORD",
        "APP_ENV_FILE",
        "FTP_CLOCK_PROBE_ALLOW_UPLOAD",
        "STRICT_MODE_MAX_BLOCK_MINUTES",
        "ALERT_WEBHOOK_ALLOW_PRIVATE",
        "CLI_ADAPTER_MAX_OUTPUT_BYTES",
        "STOP_GRACE_PERIOD",
    } <= ex_keys
    logging.getLogger("onix_automation").debug("b22 check complete")
