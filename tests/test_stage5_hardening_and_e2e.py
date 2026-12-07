"""Stage 5 tests: remaining edge-case unit tests, adapter semantics, and MySQL 8 E2E."""

from __future__ import annotations

import json
import logging
import os
import shutil
import socket
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from scripts.dummy_ftp_server import build_ftp_server
from scripts.generate_dummy_files import generate_dummy_files
from tests.test_stage4_pipeline_and_cli import _cleanup_db, _make_app_cfg

from onix_automation.adapters.base import ComponentAdapter, ItemContext, ItemResult
from onix_automation.adapters.cli import CliAdapter
from onix_automation.adapters.python_service import PythonServiceAdapter
from onix_automation.config import DbConfig, DummyFtpConfig, ZipValidationConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import MigrationError, NonRetryableError, RetryableError
from onix_automation.events import LogContextFilter, set_log_context
from onix_automation.lock import LockManager
from onix_automation.main import _JsonFormatter, requeue_hold_file
from onix_automation.main import main as cli_main
from onix_automation.migrations import MigrationRunner
from onix_automation.scanner import compute_dedupe_key, create_automation_run
from onix_automation.steps import StepContext
from onix_automation.steps._component_runner import run_component_step
from onix_automation.steps.download import run_download
from onix_automation.steps.zip_validate import validate_zip_archive
from onix_automation.worker import (
    Worker,
    _create_serialized_attempt,
    recompute_run_counters,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_zip_validate_size_path_name_and_entry_limits(tmp_path: Path) -> None:
    base_cfg = ZipValidationConfig(
        max_file_bytes=50,
        max_path_length=20,
        max_name_length=12,
        max_zip_entries=2,
        max_uncompressed_bytes=60,
        max_compression_ratio=100.0,
        min_ratio_check_bytes=1048576,
    )

    # Oversize file
    z1 = tmp_path / "big_file.zip"
    with zipfile.ZipFile(z1, "w") as zf:
        zf.writestr("a.xml", "X" * 51)
    with pytest.raises(NonRetryableError, match="MAX_FILE_BYTES"):
        validate_zip_archive(z1, base_cfg)

    # Oversize path
    z2 = tmp_path / "long_path.zip"
    with zipfile.ZipFile(z2, "w") as zf:
        zf.writestr("very_long_folder/a.xml", "ok")
    with pytest.raises(NonRetryableError, match="MAX_PATH_LENGTH"):
        validate_zip_archive(z2, base_cfg)

    # Oversize name
    z3 = tmp_path / "long_name.zip"
    with zipfile.ZipFile(z3, "w") as zf:
        zf.writestr("toolongname123.xml", "ok")
    with pytest.raises(NonRetryableError, match="MAX_NAME_LENGTH"):
        validate_zip_archive(z3, base_cfg)

    # Oversize entries
    z4 = tmp_path / "many_entries.zip"
    with zipfile.ZipFile(z4, "w") as zf:
        zf.writestr("a.xml", "1")
        zf.writestr("b.xml", "2")
        zf.writestr("c.xml", "3")
    with pytest.raises(NonRetryableError, match="MAX_ZIP_ENTRIES"):
        validate_zip_archive(z4, base_cfg)

    # Oversize total uncompressed
    z5 = tmp_path / "big_total.zip"
    with zipfile.ZipFile(z5, "w") as zf:
        zf.writestr("a.xml", "X" * 35)
        zf.writestr("b.xml", "Y" * 35)
    with pytest.raises(NonRetryableError, match="MAX_UNCOMPRESSED_BYTES"):
        validate_zip_archive(z5, base_cfg)


def test_structured_json_logging_context_and_exit_codes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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


class _NoneCountsAdapter(ComponentAdapter):
    def process_item(self, ctx: ItemContext) -> ItemResult:
        return ItemResult(status="SUCCESS", counts=None, records_processed=1)


class _EmptyCountsAdapter(ComponentAdapter):
    def process_item(self, ctx: ItemContext) -> ItemResult:
        return ItemResult(status="SUCCESS", counts=[], records_processed=0)


class _PartialAdapter(ComponentAdapter):
    def process_item(self, ctx: ItemContext) -> ItemResult:
        return ItemResult(status="PARTIAL", counts=[], error_message="partial err")


def test_adapter_result_semantics_none_empty_and_partial(tmp_path: Path) -> None:
    (tmp_path / "extracted" / "1").mkdir(parents=True, exist_ok=True)
    (tmp_path / "extracted" / "1" / "a.add").write_text("x", encoding="utf-8")

    def _run_with(adapter_cls: type[ComponentAdapter], allow_partial: bool) -> list[tuple]:
        executed: list[tuple] = []
        conn = MagicMock()
        cur = MagicMock()
        conn.cursor.return_value = cur
        cur.fetchone.return_value = (1,)
        cur.fetchall.return_value = [
            (10, "a.add", "ADD", "a.add", "ph", "cs", "EXTRACTED"),
        ]

        def _exec(sql: str, params: tuple = ()) -> None:
            if "INSERT INTO file_update_log" in sql:
                executed.append((sql, params))

        cur.execute.side_effect = _exec

        db = MagicMock()
        db.run_with_retry.side_effect = lambda fn, operation_name="": fn(conn)
        cfg = _make_app_cfg(tmp_path)
        object.__setattr__(cfg.components, "allow_partial", allow_partial)

        ctx = StepContext(
            app_cfg=cfg,
            db=db,
            lock_manager=MagicMock(spec=LockManager),
            ftp_client=None,
            run_id=1,
            process_id=1,
            file_id=1,
            fencing_token=1,
            remote_file_name="a.zip",
            remote_file_path="/incoming/a.zip",
            expected_file_size=10,
            existing_checksum="zipcs",
            lock_lost_event=threading.Event(),
            step_attempt_id=99,
            source_zip_checksum="zipcs",
        )
        path = f"{adapter_cls.__module__}.{adapter_cls.__qualname__}"
        run_component_step(
            ctx,
            component_name="CODE_UPDATER",
            adapter_path=path,
            accepted_types_order=("ADD",),
        )
        return executed

    # counts=None writes 1 NULL row
    none_inserts = _run_with(_NoneCountsAdapter, allow_partial=False)
    assert len(none_inserts) == 1
    assert "NULL, NULL, NULL, NULL" in none_inserts[0][0]

    # counts=[] writes 1 summary row with 0, 0, 0
    empty_inserts = _run_with(_EmptyCountsAdapter, allow_partial=False)
    assert len(empty_inserts) == 1
    assert "NULL, 0, 0, 0" in empty_inserts[0][0]

    # PARTIAL fails when ALLOW_PARTIAL=false, succeeds when ALLOW_PARTIAL=true
    with pytest.raises(RetryableError, match="partial err"):
        _run_with(_PartialAdapter, allow_partial=False)
    _run_with(_PartialAdapter, allow_partial=True)


def python_service_sample(
    item_path: str,
    *,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    db_conn_factory: object,
) -> dict:
    """Top-level picklable callable for PythonServiceAdapter spawn test."""
    if Path(item_path).name == "slow.xml":
        time.sleep(5)
    return {
        "status": "SUCCESS",
        "counts": [{"target_table": "py_books", "inserted": 1, "updated": 0, "skipped": 0}],
        "records_processed": 1,
    }


def test_python_service_and_cli_adapter_timeout_and_abort(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys

    item_file = tmp_path / "fast.xml"
    item_file.write_text("<xml/>", encoding="utf-8")
    slow_file = tmp_path / "slow.xml"
    slow_file.write_text("<xml/>", encoding="utf-8")

    # PythonServiceAdapter happy path + timeout in spawn child
    target = f"{python_service_sample.__module__}.{python_service_sample.__qualname__}"
    monkeypatch.setenv("ONIX_ENGINE_PYTHON_TARGET", target)
    py_adapter = PythonServiceAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=1,
    )
    res_ok = py_adapter.process_item(ItemContext(1, 1, 1, item_file, "XML", "k", 1, None))
    assert res_ok.status == "SUCCESS" and res_ok.records_processed == 1

    res_to = py_adapter.process_item(ItemContext(1, 1, 2, slow_file, "XML", "k", 1, None))
    assert res_to.status == "FAILED" and "timed out" in (res_to.error_message or "")

    # CliAdapter abort_active kills sleeping subprocess cleanly
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" -c "import time; time.sleep(30)"',
    )
    cli_adapter = CliAdapter(
        name="ONIX_ENGINE",
        accepted_item_types={"XML"},
        item_timeout_seconds=10,
    )
    results: list[ItemResult] = []

    def _run_cli() -> None:
        results.append(
            cli_adapter.process_item(ItemContext(1, 1, 3, item_file, "XML", "k", 1, None))
        )

    t = threading.Thread(target=_run_cli)
    t.start()
    time.sleep(0.3)
    cli_adapter.abort_active()
    t.join(timeout=5)
    assert len(results) == 1 and results[0].status == "FAILED"


@pytest.mark.mysql_integration
def test_mysql_stage5_superseded_source_changed_and_requeue_from_download(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    ftp_root = tmp_path / "ftp_root"
    incoming = ftp_root / "incoming"
    generate_dummy_files(incoming, clean=True)
    for p in list(incoming.iterdir()):
        if p.name != "ONIX_Daily_001.zip":
            p.unlink()

    port = _free_port()
    server = build_ftp_server(
        DummyFtpConfig(
            host="127.0.0.1",
            port=port,
            user="onix",
            password="onix_secret",
            root_dir=ftp_root,
            remote_dir="/incoming",
            passive_ports=(31300, 31320),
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
        # 1. Source file changed on FTP after checksum stored -> HOLD -> requeue --from-download
        run1_id, _ = create_automation_run(db)
        zip_path = incoming / "ONIX_Daily_001.zip"
        from datetime import UTC, datetime

        mtime_dt = datetime.fromtimestamp(int(zip_path.stat().st_mtime), tz=UTC)
        real_dedupe = compute_dedupe_key(
            "/incoming/ONIX_Daily_001.zip",
            "ONIX_Daily_001.zip",
            zip_path.stat().st_size,
            mtime_dt,
        )
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "remote_modified_at, checksum, file_status, dedupe_key) "
                "VALUES (%s, 'ONIX_Daily_001.zip', '/incoming/ONIX_Daily_001.zip', %s, "
                "%s, %s, 'QUEUED', %s)",
                (
                    run1_id,
                    zip_path.stat().st_size,
                    mtime_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "0" * 64,  # stale/different stored checksum
                    real_dedupe,
                ),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (fid,),
            )
            conn.commit()
            cur.close()

        worker = Worker(app_cfg, db)
        s1 = worker.run_once(run_id=run1_id, run_reference="RUN-SRC-CHG")
        assert s1.files_failed == 1

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute("SELECT process_status FROM process_manager WHERE file_id = %s", (fid,))
            assert cur.fetchone()[0] == "HOLD"
            cur.close()

        assert requeue_hold_file(app_cfg, db, file_id=fid, from_download=True) is True
        run2_id, run2_ref = create_automation_run(db)
        s2 = worker.run_once(run_id=run2_id, run_reference=run2_ref)
        assert s2.files_completed == 1

        # 2. Remote file replaced after registration -> SUPERSEDED + new version registered
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, "
                "file_status, dedupe_key) "
                "VALUES (%s, 'ONIX_Daily_001.zip', '/incoming/ONIX_Daily_001.zip', 123, "
                "'QUEUED', %s)",
                (run2_id, "m" * 64),
            )
            f_sup = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'QUEUED', 0, 3)",
                (f_sup,),
            )
            conn.commit()
            cur.close()

        acq = worker.lock_manager.acquire_and_pick(run_id=run2_id)
        assert acq is not None and acq.file_id == f_sup
        from onix_automation.ftp_client import FtpClient

        with FtpClient(app_cfg.ftp) as fc:
            outcome = worker.process_acquired_file(acq, run_id=run2_id, ftp_client=fc)
        assert outcome == "SKIPPED"
    finally:
        server.close_all()
        thread.join(timeout=2)
        _cleanup_db(db)


@pytest.mark.mysql_integration
def test_mysql_stage5_low_disk_concurrent_attempts_cross_day_and_migrations(
    tmp_path: Path,
) -> None:
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        pytest.skip("MySQL 8 instance not available (set RUN_MYSQL_INTEGRATION=1 to run)")

    app_cfg = _make_app_cfg(tmp_path)
    db = DatabaseManager(app_cfg.db)
    _cleanup_db(db)

    try:
        # 1. Low disk space -> RetryableError
        ctx_disk = StepContext(
            app_cfg=app_cfg,
            db=db,
            lock_manager=MagicMock(spec=LockManager),
            ftp_client=MagicMock(),
            run_id=1,
            process_id=1,
            file_id=1,
            fencing_token=1,
            remote_file_name="a.zip",
            remote_file_path="/incoming/a.zip",
            expected_file_size=10_000_000,
            existing_checksum=None,
            lock_lost_event=threading.Event(),
        )
        with (
            patch("onix_automation.steps.download.shutil.disk_usage") as mock_du,
            pytest.raises(RetryableError, match="Insufficient disk space"),
        ):
            mock_du.return_value = shutil._ntuple_diskusage(100, 50, 50)
            run_download(ctx_disk)

        # 2. Concurrent serialized attempt creation + cross-day run counters
        run1_id, _ = create_automation_run(db)
        run2_id, _ = create_automation_run(db)
        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "INSERT INTO ftp_file_registry "
                "(run_id, remote_file_name, remote_file_path, file_size, file_status, dedupe_key) "
                "VALUES (%s, 'day1.zip', '/incoming/day1.zip', 100, 'QUEUED', %s)",
                (run1_id, "y" * 64),
            )
            fid = int(cur.lastrowid)
            cur.execute(
                "INSERT INTO process_manager (file_id, process_status, retry_count, max_retries) "
                "VALUES (%s, 'RUNNING', 0, 3)",
                (fid,),
            )
            pid = int(cur.lastrowid)
            cur.execute(
                "UPDATE automation_lock "
                "SET lock_status = 'LOCKED', process_id = %s, worker_id = 'w-conc', "
                "fencing_token = fencing_token + 1, "
                "locked_at = UTC_TIMESTAMP(), heartbeat_at = UTC_TIMESTAMP() "
                "WHERE lock_name = 'ONIX_GLOBAL_LOCK'",
                (pid,),
            )
            cur.execute(
                "SELECT fencing_token FROM automation_lock WHERE lock_name = 'ONIX_GLOBAL_LOCK'"
            )
            token = int(cur.fetchone()[0])
            # Day 1 events: DISCOVERED + QUEUED; Day 2 event: COMPLETED
            cur.execute(
                "INSERT INTO file_processing_events "
                "(file_id, process_id, run_id, event_type, created_at) "
                "VALUES (%s, NULL, %s, 'DISCOVERED', UTC_TIMESTAMP()), "
                "(%s, %s, %s, 'QUEUED', UTC_TIMESTAMP()), "
                "(%s, %s, %s, 'COMPLETED', UTC_TIMESTAMP())",
                (fid, run1_id, fid, pid, run1_id, fid, pid, run2_id),
            )
            conn.commit()
            cur.close()

        lm = LockManager(db, app_cfg.orch, worker_id="w-conc")
        ctx_att = StepContext(
            app_cfg=app_cfg,
            db=db,
            lock_manager=lm,
            ftp_client=None,
            run_id=run1_id,
            process_id=pid,
            file_id=fid,
            fencing_token=token,
            remote_file_name="day1.zip",
            remote_file_path="/incoming/day1.zip",
            expected_file_size=100,
            existing_checksum=None,
            lock_lost_event=threading.Event(),
        )
        barrier = threading.Barrier(2)

        def _make_att() -> int:
            barrier.wait(timeout=5)
            return _create_serialized_attempt(ctx_att, "DOWNLOAD")

        with ThreadPoolExecutor(max_workers=2) as pool:
            a1 = pool.submit(_make_att)
            a2 = pool.submit(_make_att)
            ids = [a1.result(), a2.result()]
        assert len(set(ids)) == 2

        with db.connection() as conn:
            cur = conn.cursor()
            cur.execute(
                "SELECT attempt_number FROM process_step_attempts "
                "WHERE process_id = %s AND step_name = 'DOWNLOAD' ORDER BY attempt_number ASC",
                (pid,),
            )
            assert [r[0] for r in cur.fetchall()] == [1, 2]
            cur.close()

        s_day1 = recompute_run_counters(db, run1_id)
        s_day2 = recompute_run_counters(db, run2_id)
        assert (s_day1.files_discovered, s_day1.files_queued, s_day1.files_completed) == (1, 1, 0)
        assert (s_day2.files_discovered, s_day2.files_queued, s_day2.files_completed) == (0, 0, 1)

        # 3. Two migration runners racing + changed checksum abort
        mig_cfg = DbConfig(
            host=app_cfg.db.host,
            port=app_cfg.db.port,
            database=app_cfg.db.database,
            user=os.getenv("DB_MIGRATOR_USER", "onix_migrator_s2"),
            password=os.getenv("DB_MIGRATOR_PASSWORD", "S2Mig!Pass#2026"),
            pool_size=2,
            connect_timeout=5,
            lock_retry_attempts=3,
            lock_retry_base_seconds=0.05,
            migration_lock_timeout=10,
        )
        migs_dir = Path(__file__).resolve().parent.parent / "db" / "migrations"
        with ThreadPoolExecutor(max_workers=2) as pool:
            r1 = pool.submit(MigrationRunner(mig_cfg, migs_dir).run)
            r2 = pool.submit(MigrationRunner(mig_cfg, migs_dir).run)
            assert r1.result() == [] and r2.result() == []

        tampered_dir = tmp_path / "tampered_migs"
        tampered_dir.mkdir()
        (tampered_dir / "V001__core_run_and_registry.sql").write_text(
            "-- tampered\nSELECT 1;", encoding="utf-8"
        )
        with pytest.raises(MigrationError, match="Checksum mismatch"):
            MigrationRunner(mig_cfg, tampered_dir).run()
    finally:
        _cleanup_db(db)
