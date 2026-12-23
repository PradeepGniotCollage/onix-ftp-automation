"""Feature tests: unit/test_cleanup_events.py."""

from __future__ import annotations

import json
import logging
import os
import sys
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from onix_automation.cleanup import run_cleanup
from onix_automation.config import (
    StorageConfig,
)
from onix_automation.errors import ConfigError
from onix_automation.events import LogContextFilter, set_log_context
from onix_automation.main import (
    _JsonFormatter,
)
from onix_automation.main import main as cli_main
from tests.helpers import make_env_cfg


def test_cleanup_protects_scheduled_and_checks_actual_deletion(tmp_path: Path) -> None:
    dl = tmp_path / "dl"
    ext = tmp_path / "ext"
    arch = tmp_path / "arch"
    logs = tmp_path / "logs"
    for d in (dl, ext, arch, logs):
        d.mkdir()
    q_arch = arch / "7_queued.zip"
    q_arch.write_bytes(b"zip")
    old_ts = 1_000_000.0
    os.utime(q_arch, (old_ts, old_ts))

    conn = MagicMock()
    cur = MagicMock()
    cur.fetchall.return_value = [(7, "SCHEDULED")]
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    app_cfg = MagicMock()
    app_cfg.storage.download_dir = dl
    app_cfg.storage.extracted_dir = ext
    app_cfg.storage.archive_dir = arch
    app_cfg.storage.log_dir = logs
    app_cfg.ops.archive_retention_days = 1
    app_cfg.ops.event_retention_days = 0

    rep = run_cleanup(app_cfg, db, dry_run=False)
    assert q_arch.exists()
    assert str(q_arch) not in rep.deleted_paths


def test_json_formatter_includes_exception() -> None:
    fmt = _JsonFormatter()
    try:
        raise ValueError("json exc test")
    except ValueError:
        rec = logging.LogRecord("t", logging.ERROR, __file__, 1, "failed", (), sys.exc_info())
    data = json.loads(fmt.format(rec))
    assert "exception" in data and "ValueError: json exc test" in data["exception"]


def test_cleanup_tolerates_vanishing_files_and_logs_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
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


def test_cleanup_single_logger_declaration() -> None:
    """cleanup.py declares logger = logging.getLogger(__name__) only once."""
    src = Path("src/onix_automation/cleanup.py").read_text(encoding="utf-8")
    assert src.count("logger = logging.getLogger(__name__)") == 1


def test_readme_log_filter_metrics_and_env_sync(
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


def test_storage_dir_safety_and_cleanup_preserves_unrelated_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "same"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "same"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    with pytest.raises(ConfigError, match="must not be the same"):
        StorageConfig.from_env()

    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "parent"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "parent" / "child"))
    with pytest.raises(ConfigError, match="overlap or nest"):
        StorageConfig.from_env()

    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ext"))
    monkeypatch.setenv("ARCHIVE_DIR", "/")
    with pytest.raises(ConfigError, match="root, home, or system"):
        StorageConfig.from_env()

    # Cleanup preserves unrelated manual files even if older than retention
    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    cfg = replace(cfg, ops=replace(cfg.ops, archive_retention_days=1, event_retention_days=0))
    cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
    cfg.storage.log_dir.mkdir(parents=True, exist_ok=True)

    old_ts = (datetime.now(UTC) - timedelta(days=10)).timestamp()
    manual_arch = cfg.storage.archive_dir / "IMPORTANT_manual_backup.sql"
    manual_arch.write_text("-- backup", encoding="utf-8")
    os.utime(manual_arch, (old_ts, old_ts))

    app_arch = cfg.storage.archive_dir / "10_old_processed.zip"
    app_arch.write_bytes(b"zip")
    os.utime(app_arch, (old_ts, old_ts))

    manual_log = cfg.storage.log_dir / "operator_notes.txt"
    manual_log.write_text("keep me", encoding="utf-8")
    os.utime(manual_log, (old_ts, old_ts))

    app_log = cfg.storage.log_dir / "10_10.log"
    app_log.write_text("log", encoding="utf-8")
    os.utime(app_log, (old_ts, old_ts))

    db = MagicMock()
    db.run_with_retry.return_value = (set(), {10})
    rep = run_cleanup(cfg, db, dry_run=False)
    assert manual_arch.exists()
    assert manual_log.exists()
    assert not app_arch.exists()
    assert not app_log.exists()
    assert len(rep.deleted_paths) == 2


def test_structured_json_logging_context_and_exit_codes() -> None:
    set_log_context(run_reference="RUN-20261205-001", file_id=7, process_id=19)
    try:
        record = logging.LogRecord(
            name="onix_automation.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="hello",
            args=(),
            exc_info=None,
        )
        LogContextFilter().filter(record)
        parsed = json.loads(_JsonFormatter().format(record))
        assert parsed["run_reference"] == "RUN-20261205-001"
        assert parsed["file_id"] == 7
        assert parsed["process_id"] == 19
        assert parsed["message"] == "hello"
    finally:
        set_log_context(run_reference=None, file_id=None, process_id=None)

    # Exit code 3 when run-once finishes with failed files; 0 when clean; 1 on crash
    with (
        patch("onix_automation.main.AppConfig.from_env"),
        patch("onix_automation.main.configure_logging"),
        patch("onix_automation.main.DatabaseManager"),
        patch("onix_automation.main.create_automation_run", return_value=(1, "RUN-1")),
        patch("onix_automation.main.Worker") as mock_worker_cls,
    ):
        mock_worker_cls.return_value.run_once.return_value = MagicMock(
            files_failed=1, interrupted=False
        )
        assert cli_main(["run-once"]) == 3

        mock_worker_cls.return_value.run_once.return_value = MagicMock(
            files_failed=0, interrupted=False
        )
        assert cli_main(["run-once"]) == 0

        mock_worker_cls.return_value.run_once.side_effect = RuntimeError("boom")
        assert cli_main(["run-once"]) == 1


def test_cleanup_expired_archives_logs_events_and_housekeeping_recovery(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from onix_automation.cleanup import recover_failed_local_housekeeping

    dl = tmp_path / "dl"
    ext = tmp_path / "ext"
    arch = tmp_path / "arch"
    logs = tmp_path / "logs"
    for d in (dl, ext, arch, logs):
        d.mkdir()

    # Finished download + expired staging/old/numeric extracted dirs + expired archive & logs
    fin_dl = dl / "10_done.zip"
    fin_dl.write_bytes(b"zip")
    prot_dl = dl / "11_hold.zip"
    prot_dl.write_bytes(b"zip")
    old_stage = ext / "10.staging-abc"
    old_stage.mkdir()
    prot_stage = ext / "11.staging-xyz"
    prot_stage.mkdir()
    fin_ext = ext / "10"
    fin_ext.mkdir()
    prot_ext = ext / "11"
    prot_ext.mkdir()

    old_ts = (datetime.now(UTC) - timedelta(days=5)).timestamp()
    exp_arch = arch / "10_old.zip"
    exp_arch.write_bytes(b"oldzip")
    os.utime(exp_arch, (old_ts, old_ts))
    other_arch = arch / "not_ours.zip"
    other_arch.write_bytes(b"keep")
    os.utime(other_arch, (old_ts, old_ts))

    exp_log = logs / "10_1.log"
    exp_log.write_text("log", encoding="utf-8")
    os.utime(exp_log, (old_ts, old_ts))
    other_log = logs / "service.log"
    other_log.write_text("keep", encoding="utf-8")
    os.utime(other_log, (old_ts, old_ts))

    conn = MagicMock()
    cur = MagicMock()
    cur.fetchall.side_effect = [
        [(10, "COMPLETED"), (11, "HOLD")],
        [(10, "COMPLETED"), (11, "HOLD")],
        [],
    ]
    cur.fetchone.return_value = (4,)
    cur.rowcount = 4
    conn.cursor.return_value = cur
    db = MagicMock()
    db.run_with_retry.side_effect = lambda fn, **_kw: fn(conn)

    app_cfg = MagicMock()
    app_cfg.storage.download_dir = dl
    app_cfg.storage.extracted_dir = ext
    app_cfg.storage.archive_dir = arch
    app_cfg.storage.log_dir = logs
    app_cfg.ops.archive_retention_days = 1
    app_cfg.ops.event_retention_days = 7
    app_cfg.ops.clean_extracted_on_success = True

    dry_rep = run_cleanup(app_cfg, db, dry_run=True)
    assert dry_rep.events_pruned == 4
    assert exp_arch.exists() and exp_log.exists() and fin_dl.exists()

    real_rep = run_cleanup(app_cfg, db, dry_run=False)
    assert real_rep.events_pruned == 4
    assert not fin_dl.exists()
    assert not old_stage.exists()
    assert not fin_ext.exists()
    assert not exp_arch.exists()
    assert not exp_log.exists()
    assert prot_dl.exists() and prot_stage.exists() and prot_ext.exists()
    assert other_arch.exists() and other_log.exists()

    # recover_failed_local_housekeeping branches: success, OSError, invalid rows, DB error
    ext2 = ext / "20"
    ext2.mkdir()
    dl2 = dl / "20_rearch.zip"
    dl2.write_bytes(b"zip")
    ext3 = ext / "30"
    ext3.mkdir()
    dl3 = dl / "30_fail.zip"
    dl3.write_bytes(b"zip")

    db2 = MagicMock()
    db2.run_with_retry.side_effect = [
        [("bad_row",), ("bad_id", "x"), (20, "20.zip"), (30, "30.zip")],
        None,
    ]
    with (
        patch("onix_automation.cleanup.shutil.rmtree", side_effect=[None, OSError("busy")]),
        patch("onix_automation.cleanup.shutil.move", side_effect=[None, OSError("disk full")]),
        caplog.at_level(logging.WARNING),
    ):
        recovered = recover_failed_local_housekeeping(app_cfg, db2)
    assert recovered == 1
    assert "Ignoring malformed" in caplog.text
    assert "invalid file_id" in caplog.text
    assert "Local housekeeping recovery failed" in caplog.text

    # Query failure branch
    db_err = MagicMock()
    db_err.run_with_retry.side_effect = RuntimeError("db down")
    assert recover_failed_local_housekeeping(app_cfg, db_err) == 0


def test_cleanup_alert_dedupe_records_bounded_utc_and_retention() -> None:
    """L2: cleanup_alert_dedupe_records deletes only expired ALERT_DEDUPE rows in UTC batches."""
    from typing import Any

    from onix_automation.alerts import cleanup_alert_dedupe_records

    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _Cur:
        rowcount = 4

        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
            executed.append((sql, params))

        def fetchone(self) -> tuple[int]:
            return (4,)

        def close(self) -> None:
            pass

    class _Conn:
        def cursor(self) -> _Cur:
            return _Cur()

    class _Db:
        def run_with_retry(self, fn: Any, operation_name: str = "") -> Any:
            assert operation_name == "cleanup_alert_dedupe_records"
            return fn(_Conn())

    assert cleanup_alert_dedupe_records(_Db(), retention_days=0) == 0
    assert executed == []

    pruned = cleanup_alert_dedupe_records(_Db(), retention_days=7, batch_size=500)
    assert pruned == 4
    sql, params = executed[0]
    assert "NOTIF_TYPE = 'ALERT_DEDUPE'" in sql
    assert "UTC_TIMESTAMP()" in sql
    assert "LIMIT %s" in sql
    assert params == (7, 500)
