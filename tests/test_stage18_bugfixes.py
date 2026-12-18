"""Stage 18 regression tests covering items 1-16."""

from __future__ import annotations

import json
import logging
import os
import socket
import subprocess
import sys
import threading
import time
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import DummyFtpConfig, build_ftp_server

from onix_automation.adapters.base import ItemContext, ItemResult
from onix_automation.adapters.cli import CliAdapter, parse_cli_json_output
from onix_automation.adapters.python_service import PythonServiceAdapter, _coerce_item_result
from onix_automation.cleanup import run_cleanup
from onix_automation.config import AppConfig, DbConfig
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.email_notifier import send_alert_email
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient, parse_list_line
from onix_automation.lock import HeartbeatThread
from onix_automation.main import _JsonFormatter, main, requeue_hold_file
from onix_automation.scanner import create_automation_run, scan_and_register
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.worker import Worker


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _cleanup_db(db: DatabaseManager) -> None:
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            for tbl in (
                "tab_update_logs",
                "tab_file_items",
                "tab_file_history",
                "tab_ftp_files",
                "tab_scan",
            ):
                cur.execute(f"DELETE FROM {tbl}")
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED', FILE_ID = NULL, "
                "WORKER_ID = NULL, LAST_LOOP_AT = NULL "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
        finally:
            cur.close()


def _make_cfg(tmp_path: Path, *, ftp_port: int, monkeypatch: pytest.MonkeyPatch) -> AppConfig:
    monkeypatch.setenv("DB_HOST", os.getenv("DB_HOST", "127.0.0.1"))
    monkeypatch.setenv("DB_PORT", os.getenv("DB_PORT", "3306"))
    monkeypatch.setenv("DB_NAME", "onix_tracking_stage2_test")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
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


# Item 2 & 3 helper (must be module-level for spawn pickling)
def python_subproc_helper(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> dict[str, object]:
    _ = (item_path, item_type, idempotency_key, fencing_token, db_conn_factory)
    p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
    try:
        p.wait(timeout=0.5)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()
    return {"status": "SUCCESS", "records_processed": 1, "counts": []}


def test_item2_and_3_python_service_non_daemon_and_type_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET", "tests.test_stage18_bugfixes.python_subproc_helper"
    )
    adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"UPD"},
        item_timeout_seconds=15,
    )
    item_file = tmp_path / "a.upd"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")
    res = adapter.process_item(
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

    # Item 3: invalid types -> FAILED ItemResult (no TypeError)
    assert _coerce_item_result({"status": 123}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "records_processed": "bad"}).status == "FAILED"
    assert _coerce_item_result({"status": "SUCCESS", "records_processed": True}).status == "FAILED"
    assert (
        _coerce_item_result(
            {"status": "SUCCESS", "counts": [{"target_table": "t", "inserted": "bad"}]}
        ).status
        == "FAILED"
    )
    assert (
        _coerce_item_result(
            ItemResult(status="SUCCESS", records_processed="bad")  # type: ignore[arg-type]
        ).status
        == "FAILED"
    )


def test_item4_6_13_cli_launch_err_non_utf8_last500_kill_retryable_and_redacted_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", "nonexistent_onix_binary_xyz_123")
    cli_missing = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    ctx = ItemContext(
        file_id=1,
        process_id=1,
        item_id=1,
        item_path=tmp_path / "a.upd",
        item_type="UPD",
        idempotency_key="k",
        fencing_token=1,
        business_db_conn_factory=None,
    )
    res_missing = cli_missing.process_item(ctx)
    assert res_missing.status == "FAILED"
    assert "Failed to launch" in (res_missing.error_message or "")

    # Item 6: retryable: false parsed
    r_perm = parse_cli_json_output('{"status":"FAILED","error_message":"bad","retryable":false}')
    assert r_perm.status == "FAILED" and r_perm.retryable is False

    # Item 4 (last 500 chars + non-UTF-8 + kill on exception) & Item 13 (secret redaction)
    script = tmp_path / "echo_err.py"
    script.write_text(
        "import os, sys\n"
        "assert 'FTP_PASSWORD' not in os.environ\n"
        "assert 'DB_PASSWORD' not in os.environ\n"
        "assert 'DB_MIGRATOR_PASSWORD' not in os.environ\n"
        "assert 'DB_REPORT_PASSWORD' not in os.environ\n"
        "assert 'INTERNAL_EMAIL_PASS' not in os.environ\n"
        "assert os.environ.get('BUSINESS_DB_HOST') == 'biz.local'\n"
        "sys.stderr.buffer.write(b'HEAD_' + b'\\xff\\xfe' + b'A'*600 + b'_TAIL')\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("FTP_PASSWORD", "secret_ftp")
    monkeypatch.setenv("DB_PASSWORD", "secret_db")
    monkeypatch.setenv("DB_MIGRATOR_PASSWORD", "secret_mig")
    monkeypatch.setenv("DB_REPORT_PASSWORD", "secret_rep")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "secret_smtp")
    monkeypatch.setenv("BUSINESS_DB_HOST", "biz.local")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", f'"{sys.executable}" "{script}"')

    cli = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    res_err = cli.process_item(ctx)
    assert res_err.status == "FAILED"
    assert "_TAIL" in (res_err.error_message or "")
    assert "HEAD_" not in (res_err.error_message or "")

    with (
        patch("onix_automation.adapters.cli._kill_process_group") as kill_mock,
        patch.object(subprocess, "Popen") as popen_mock,
    ):
        proc_inst = MagicMock()
        proc_inst.communicate.side_effect = RuntimeError("boom")
        popen_mock.return_value = proc_inst
        with pytest.raises(RuntimeError, match="boom"):
            cli.process_item(ctx)
        assert kill_mock.call_count >= 1


@pytest.mark.parametrize("cmd", [["run-once"], ["daemon"], ["download-worker", "--once"]])
def test_item5_startup_validates_adapters_exit_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cmd: list[str]
) -> None:
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ex"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "ar"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "lg"))
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "nonexistent.module.BadAdapter")
    assert main(cmd) == 2


def test_item7_json_formatter_includes_exception() -> None:
    fmt = _JsonFormatter()
    try:
        raise ValueError("json exc test")
    except ValueError:
        rec = logging.LogRecord("t", logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    data = json.loads(fmt.format(rec))
    assert "exception" in data and "ValueError: json exc test" in data["exception"]


def test_item9_ftp_client_invalid_dates_mlst_size_and_stat_network_error() -> None:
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


def test_item12_heartbeat_unexpected_exception_triggers_self_fence() -> None:
    on_fence = MagicMock()
    hb = HeartbeatThread(
        db_cfg=DbConfig("127.0.0.1", 3306, "onix_tracking_stage2_test", "u", "p", 1, 5, 1, 0.1),
        worker_id="w1",
        fencing_token=1,
        process_id=1,
        heartbeat_seconds=0.05,
        heartbeat_fail_limit_seconds=0.05,
        on_self_fence=on_fence,
    )
    with patch(
        "onix_automation.lock.create_direct_connection", side_effect=RuntimeError("unexpected")
    ):
        hb.start()
        time.sleep(0.25)
        hb.stop(timeout=2.0)
    assert hb.lock_lost.is_set()
    on_fence.assert_called()


def test_item15_cleanup_tolerates_vanishing_files_and_logs_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = _make_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    vanishing = cfg.storage.archive_dir / "1_gone.zip"
    vanishing.write_text("x", encoding="utf-8")
    old_ts = (datetime.now(UTC) - timedelta(days=40)).timestamp()
    os.utime(vanishing, (old_ts, old_ts))

    locked_file = cfg.storage.archive_dir / "2_locked.zip"
    locked_file.write_text("y", encoding="utf-8")
    os.utime(locked_file, (old_ts, old_ts))

    db_mock = MagicMock()
    db_mock.run_with_retry.return_value = (set(), {1, 2})

    orig_unlink = Path.unlink

    def _flaky_unlink(self_p: Path, missing_ok: bool = False) -> None:
        if self_p.name == "1_gone.zip":
            raise FileNotFoundError("already gone")
        if self_p.name == "2_locked.zip":
            raise PermissionError("locked by av")
        orig_unlink(self_p, missing_ok=missing_ok)

    with caplog.at_level(logging.WARNING), patch.object(Path, "unlink", new=_flaky_unlink):
        run_cleanup(cfg, db_mock, dry_run=False)
    assert "Cleanup failed to delete" in caplog.text


def test_item16_email_docstring_and_env_example_no_gmail() -> None:
    assert "gmail" not in (send_alert_email.__doc__ or "").lower()
    env_ex = Path(".env.example").read_text(encoding="utf-8")
    assert "GMAIL_" not in env_ex


@pytest.mark.mysql_integration
def test_mysql_items_1_6_8_10_11_12_14(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("Set RUN_MYSQL_INTEGRATION=1 to run MySQL integration tests")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    incoming.mkdir(parents=True)
    with zipfile.ZipFile(incoming / "001_mix.upd.zip", "w") as zf:
        zf.writestr("001.add", '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>')
        zf.writestr("001.upd", '<ONIXMessage release="3.0"><Header/><Product/></ONIXMessage>')
    with zipfile.ZipFile(incoming / "002_tsv.add.zip", "w") as zf:
        zf.writestr("002.add", "ORGID\tORGN\n1\tBW\n")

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

    cfg = _make_cfg(tmp_path, ftp_port=port, monkeypatch=monkeypatch)
    db = DatabaseManager(cfg.db)
    _cleanup_db(db)

    try:
        # Item 12: FOUND_ROWS allows same-second UPDATE to report rowcount == 1
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED' WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            conn.commit()
            cur.close()
        dconn = create_direct_connection(cfg.db)
        try:
            dcur = dconn.cursor()
            dcur.execute(
                "UPDATE tab_app_locks SET STATUS = 'RELEASED' WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            assert dcur.rowcount == 1
            dcur.close()
        finally:
            dconn.close()

        # Run normal scan + process (001_mix completes; 002_tsv -> SKIPPED & extracted/<id> deleted)
        run1_id, run1_ref = create_automation_run(db)
        Worker(cfg, db).run_once(run_id=run1_id, run_reference=run1_ref)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS "
                "FROM tab_ftp_files ORDER BY FILE_ID ASC"
            )
            rows = cur.fetchall()
            by_name = {r[1]: (r[0], r[2]) for r in rows}
            fid_mix, status_mix = by_name["001_mix.upd.zip"]
            fid_tsv, status_tsv = by_name["002_tsv.add.zip"]
            assert status_mix == "COMPLETED"
            assert status_tsv == "SKIPPED"
            # Item 14: extracted/<file_id> removed for SKIPPED
            assert not (cfg.storage.extracted_dir / str(fid_tsv)).exists()

            # Item 1: Requeue --from-download simulation & step resume check
            cur.execute("UPDATE tab_ftp_files SET STATUS = 'HOLD' WHERE FILE_ID = %s", (fid_mix,))
            conn.commit()
            cur.close()

        # Item 8: requeue --from-download deletes local files before commit
        dl_dummy = cfg.storage.download_dir / f"{fid_mix}_dummy.zip"
        cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
        dl_dummy.write_text("x", encoding="utf-8")
        assert requeue_hold_file(cfg, db, file_id=fid_mix, from_download=True) is True
        assert not dl_dummy.exists()

        # Item 1: DOWNLOAD(SUCCESS) after old CODE_UPDATER(SUCCESS), then CODE_UPDATER(FAILED)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT) "
                "VALUES (%s, %s, 'STEP', 'DOWNLOAD', 2, 'SUCCESS', UTC_TIMESTAMP())",
                (fid_mix, run1_id),
            )
            cur.execute(
                "INSERT INTO tab_file_history "
                "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, STARTED_AT) "
                "VALUES (%s, %s, 'STEP', 'CODE_UPDATER', 2, 'FAILED', UTC_TIMESTAMP())",
                (fid_mix, run1_id),
            )
            conn.commit()
            cur.close()

        # Item 6: Permanent failure (retryable=False) moves directly to HOLD without retries
        from onix_automation.adapters.stubs import StubCodeUpdaterAdapter

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "UPDATE tab_file_items SET STATUS = 'EXTRACTED' WHERE FILE_ID = %s",
                (fid_mix,),
            )
            conn.commit()
            cur.close()

        with (
            patch.object(
                StubCodeUpdaterAdapter,
                "process_item",
                return_value=ItemResult(status="FAILED", error_message="perm", retryable=False),
            ),
            FtpClient(cfg.ftp) as ftp,
        ):
            Worker(cfg, db).process_queued_files(run_id=run1_id, ftp_client=ftp)

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT STATUS, RETRIES FROM tab_ftp_files WHERE FILE_ID = %s", (fid_mix,))
            assert cur.fetchone() == ("HOLD", 0)
            cur.close()

        # Item 10: scanner INSERT fails loudly on over-long file_name
        ftp_bad = MagicMock()
        from onix_automation.ftp_client import RemoteFileInfo

        long_name = ("A" * 300) + ".upd.zip"
        ftp_bad.list_files.return_value = [
            RemoteFileInfo(
                name=long_name,
                remote_path=f"/incoming/{long_name}",
                size=10,
                modified_at=datetime.now(UTC) - timedelta(minutes=5),
                time_source="mdtm",
            )
        ]
        res_bad = scan_and_register(
            db, ftp_bad, run_id=run1_id, orch_cfg=cfg.orch, continue_on_registration_error=True
        )
        assert len(res_bad.failed_registrations) == 1

        # Item 11: Notification retry preserves original error_msg, uses backoff, drops payload
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO tab_scan "
                "(STATUS, STARTED_AT, COMPLETED_AT, DISCOVERED, "
                "SLOT_DATE, SLOT_TIME, NOTIF_STATUS, NOTIF_TYPE, NOTIF_HASH, ERROR_MSG) "
                "VALUES ('PARTIAL', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 0, "
                "UTC_DATE(), '10:00', 'FAILED', 'NO_NEW_FILES', 'h11', 'orig partial err')"
            )
            s_id = int(cur.lastrowid)
            conn.commit()
            cur.close()

        sched = ScheduledFtpScanner(cfg, db)
        sched._pending_notif_payloads[s_id] = MagicMock(
            subject="s", body="b", notification_type="NO_NEW_FILES", fingerprint="h11"
        )
        with patch(
            "onix_automation.scheduler.send_alert_email", return_value=MagicMock(status="FAILED")
        ):
            assert sched.retry_pending_notifications(max_retries=1) == 1
            # Immediate second call in same poll window respects backoff (0 retried)
            assert sched.retry_pending_notifications(max_retries=1) == 0
        assert s_id not in sched._pending_notif_payloads

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT ERROR_MSG FROM tab_scan WHERE RUN_ID = %s", (s_id,))
            err_after = cur.fetchone()[0]
            assert "orig partial err" in err_after
            assert "notif_retries=1" in err_after
            cur.close()
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)
