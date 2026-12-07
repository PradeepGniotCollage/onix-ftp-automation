"""Worker loop, fenced step runner, resume logic, signal handling, and run accounting."""

from __future__ import annotations

import json
import logging
import shutil
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mysql.connector import Error as MySQLError

from onix_automation.alerts import send_alert_webhook
from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import LockLostError, NonRetryableError
from onix_automation.events import get_log_context, record_event, set_log_context
from onix_automation.ftp_client import FtpClient
from onix_automation.lock import (
    HeartbeatThread,
    LockAcquisition,
    LockManager,
    apply_process_failure_in_tx,
)
from onix_automation.scanner import scan_and_register
from onix_automation.steps import (
    PIPELINE_STEPS,
    SkipComponentStepOutcome,
    SkipProcessOutcome,
    StepContext,
    sha256_file,
)
from onix_automation.steps.code_updater import run_code_updater
from onix_automation.steps.download import run_download
from onix_automation.steps.extract import run_extract
from onix_automation.steps.onix_engine import run_onix_engine
from onix_automation.steps.verify import run_verify
from onix_automation.steps.zip_validate import run_zip_validate

logger = logging.getLogger(__name__)

_STEP_FUNCTIONS: dict[str, Callable[[StepContext], int | None]] = {
    "DOWNLOAD": run_download,
    "ZIP_VALIDATE": run_zip_validate,
    "EXTRACT": run_extract,
    "CODE_UPDATER": run_code_updater,
    "ONIX_ENGINE": run_onix_engine,
    "VERIFY": run_verify,
}


class InterruptedBySignalError(Exception):
    """Raised when SIGTERM/SIGINT interrupts active processing."""


@dataclass(frozen=True)
class RunSummary:
    """Outcome summary for a single automation run."""

    run_id: int
    run_reference: str
    run_status: str
    files_discovered: int
    files_queued: int
    files_completed: int
    files_failed: int
    interrupted: bool = False


# Idempotently recompute automation_runs counters from file_processing_events.
def recompute_run_counters(db: DatabaseManager, run_id: int) -> RunSummary:
    """Idempotently recompute automation_runs counters from file_processing_events."""

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> RunSummary:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT run_reference FROM automation_runs WHERE run_id = %s",
                (run_id,),
            )
            row = cur.fetchone()
            run_ref = str(row[0]) if row else f"RUN-{run_id}"

            cur.execute(
                "SELECT COUNT(DISTINCT file_id) FROM file_processing_events "
                "WHERE run_id = %s AND event_type = 'DISCOVERED'",
                (run_id,),
            )
            files_discovered = int(cur.fetchone()[0])

            cur.execute(
                "SELECT COUNT(DISTINCT file_id) FROM file_processing_events "
                "WHERE run_id = %s AND event_type = 'QUEUED'",
                (run_id,),
            )
            files_queued = int(cur.fetchone()[0])

            cur.execute(
                "SELECT COUNT(DISTINCT process_id) FROM file_processing_events "
                "WHERE run_id = %s AND process_id IS NOT NULL "
                "AND event_type = 'COMPLETED' "
                "AND process_id NOT IN ("
                "  SELECT DISTINCT process_id FROM file_processing_events "
                "  WHERE run_id = %s AND process_id IS NOT NULL "
                "  AND event_type IN ('DUPLICATE_SKIPPED', 'SUPERSEDED')"
                ")",
                (run_id, run_id),
            )
            files_completed = int(cur.fetchone()[0])

            cur.execute(
                "SELECT COUNT(DISTINCT process_id) FROM file_processing_events "
                "WHERE run_id = %s AND process_id IS NOT NULL "
                "AND event_type IN ('RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST') "
                "AND process_id NOT IN ("
                "  SELECT DISTINCT process_id FROM file_processing_events "
                "  WHERE run_id = %s AND process_id IS NOT NULL "
                "  AND event_type IN ('COMPLETED', 'DUPLICATE_SKIPPED', 'SUPERSEDED')"
                ")",
                (run_id, run_id),
            )
            files_failed = int(cur.fetchone()[0])

            if files_failed == 0:
                run_status = "COMPLETED"
            elif files_completed == 0:
                run_status = "FAILED"
            else:
                run_status = "PARTIAL"

            cur.execute(
                "UPDATE automation_runs "
                "SET run_status = %s, completed_at = UTC_TIMESTAMP(), "
                "files_discovered = %s, files_queued = %s, "
                "files_completed = %s, files_failed = %s "
                "WHERE run_id = %s",
                (
                    run_status,
                    files_discovered,
                    files_queued,
                    files_completed,
                    files_failed,
                    run_id,
                ),
            )
            return RunSummary(
                run_id=run_id,
                run_reference=run_ref,
                run_status=run_status,
                files_discovered=files_discovered,
                files_queued=files_queued,
                files_completed=files_completed,
                files_failed=files_failed,
            )
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="recompute_run_counters")


# Ensure a crashed/failed automation_runs row is finalized as FAILED with error_mes...
def finalize_failed_run(db: DatabaseManager, run_id: int, error_message: str) -> None:
    """Ensure a crashed/failed automation_runs row is finalized as FAILED with error_message."""
    try:
        recompute_run_counters(db, run_id)
    except Exception as exc:
        logger.warning("Could not recompute counters for failed run_id=%s: %s", run_id, exc)

    truncated = (error_message or "run failed")[:4000]

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE automation_runs "
                "SET run_status = 'FAILED', completed_at = UTC_TIMESTAMP(), "
                "error_message = %s "
                "WHERE run_id = %s",
                (truncated, run_id),
            )
        finally:
            cur.close()

    db.run_with_retry(_op, operation_name="finalize_failed_run")


# Mark stale RUNNING automation_runs (not held by a live lock) as FAILED on startup.
def cleanup_orphaned_runs(db: DatabaseManager, *, lease_timeout_seconds: int) -> int:
    """Mark stale RUNNING automation_runs (not held by a live lock) as FAILED on startup."""
    threshold_seconds = max(2 * lease_timeout_seconds, 900)

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> int:
        cur = conn.cursor()
        try:
            cur.execute(
                "UPDATE automation_runs ar "
                "SET ar.run_status = 'FAILED', "
                "ar.completed_at = UTC_TIMESTAMP(), "
                "ar.error_message = 'orphaned by crash/restart' "
                "WHERE ar.run_status = 'RUNNING' "
                "AND ar.started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) "
                "AND NOT EXISTS ("
                "  SELECT 1 FROM automation_lock al "
                "  JOIN file_processing_events fpe ON fpe.process_id = al.process_id "
                "  WHERE al.lock_name = 'ONIX_GLOBAL_LOCK' "
                "    AND al.lock_status = 'LOCKED' "
                "    AND fpe.run_id = ar.run_id "
                "    AND COALESCE(al.heartbeat_at, al.locked_at) >= "
                "        DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)"
                ")",
                (threshold_seconds, lease_timeout_seconds),
            )
            return int(cur.rowcount)
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="cleanup_orphaned_runs")


# Create a step attempt row under FOR UPDATE + fencing with duplicate-key retry.
def _create_serialized_attempt(
    ctx: StepContext,
    step_name: str,
    *,
    initial_status: str = "RUNNING",
) -> int:
    """Create a step attempt row under FOR UPDATE + fencing with duplicate-key retry."""
    for try_idx in range(2):
        try:

            # Run this database operation inside a retryable transaction.
            def _op(conn: Any) -> int:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        "SELECT process_status FROM process_manager "
                        "WHERE process_id = %s FOR UPDATE",
                        (ctx.process_id,),
                    )
                    cur.fetchone()
                    cur.execute(
                        "SELECT COALESCE(MAX(attempt_number), 0) + 1 "
                        "FROM process_step_attempts "
                        "WHERE process_id = %s AND step_name = %s",
                        (ctx.process_id, step_name),
                    )
                    next_num = int(cur.fetchone()[0])
                    cur.execute(
                        "INSERT INTO process_step_attempts "
                        "(process_id, run_id, step_name, attempt_number, step_status, "
                        "started_at, completed_at) "
                        "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(), "
                        "IF(%s = 'SKIPPED', UTC_TIMESTAMP(), NULL))",
                        (
                            ctx.process_id,
                            ctx.run_id,
                            step_name,
                            next_num,
                            initial_status,
                            initial_status,
                        ),
                    )
                    attempt_id = int(cur.lastrowid)
                    cur.execute(
                        "UPDATE process_manager SET current_step = %s WHERE process_id = %s",
                        (step_name, ctx.process_id),
                    )
                    event_type = "STEP_SKIPPED" if initial_status == "SKIPPED" else "STEP_STARTED"
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type=event_type,
                        event_message=f"{step_name} attempt #{next_num} {initial_status}",
                    )
                    return attempt_id
                finally:
                    cur.close()

            return ctx.db.run_with_retry(_op, operation_name=f"create_attempt_{step_name}")
        except Exception as exc:
            cause = exc.__cause__
            if isinstance(cause, MySQLError) and getattr(cause, "errno", None) == 1062:
                if try_idx == 0:
                    continue
                raise LockLostError(
                    f"Duplicate step attempt conflict for {step_name} after retry"
                ) from exc
            raise
    raise LockLostError(f"Failed to create attempt for {step_name}")


# Finish attempt.
def _finish_attempt(
    ctx: StepContext,
    *,
    step_name: str,
    attempt_id: int,
    step_status: str,
    duration_seconds: int,
    records_processed: int | None = None,
    error_message: str | None = None,
) -> None:
    if step_status == "SUCCESS":
        event_type = "STEP_SUCCESS"
    elif step_status == "SKIPPED":
        event_type = "STEP_SKIPPED"
    else:
        event_type = "STEP_FAILED"

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
            cur.execute(
                "UPDATE process_step_attempts "
                "SET step_status = %s, completed_at = UTC_TIMESTAMP(), "
                "duration_seconds = %s, records_processed = %s, error_message = %s "
                "WHERE step_attempt_id = %s",
                (
                    step_status,
                    duration_seconds,
                    records_processed,
                    error_message,
                    attempt_id,
                ),
            )
            record_event(
                cur,
                file_id=ctx.file_id,
                process_id=ctx.process_id,
                run_id=ctx.run_id,
                event_type=event_type,
                event_message=error_message or f"{step_name} {step_status}",
            )
        finally:
            cur.close()

    ctx.db.run_with_retry(_op, operation_name=f"finish_attempt_{step_name}")


# Check if local ZIP or extracted files are missing on disk, requiring full restart.
def _needs_full_restart_from_download(ctx: StepContext, succeeded_steps: set[str]) -> bool:
    """Check if local ZIP or extracted files are missing on disk, requiring full restart."""
    if "DOWNLOAD" in succeeded_steps:
        zip_path = ctx.app_cfg.storage.download_dir / f"{ctx.file_id}_{ctx.remote_file_name}"
        if not zip_path.exists():
            return True
        ctx.local_zip_path = zip_path
        if ctx.existing_checksum:
            ctx.source_zip_checksum = ctx.existing_checksum
        else:
            ctx.source_zip_checksum = sha256_file(zip_path)

    if "EXTRACT" in succeeded_steps:
        extracted_dir = ctx.app_cfg.storage.extracted_dir / str(ctx.file_id)
        if not extracted_dir.is_dir():
            return True

        # Check items.
        def _check_items(conn: Any) -> list[str]:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT storage_path FROM extracted_file_items WHERE file_id = %s",
                    (ctx.file_id,),
                )
                return [str(r[0]) for r in cur.fetchall()]
            finally:
                cur.close()

        rel_paths = ctx.db.run_with_retry(_check_items, operation_name="check_extracted_paths")
        if not rel_paths:
            return True
        for rel in rel_paths:
            if not (extracted_dir / rel).is_file():
                return True

    return False


# Register log artifact.
def _register_log_artifact(ctx: StepContext, log_path: Path) -> None:
    if not log_path.exists():
        return
    size = log_path.stat().st_size
    digest = sha256_file(log_path)

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                "INSERT INTO file_artifacts "
                "(file_id, process_id, artifact_type, artifact_name, "
                "storage_path, file_size, checksum, created_at) "
                "VALUES (%s, %s, 'LOG', %s, %s, %s, %s, UTC_TIMESTAMP())",
                (
                    ctx.file_id,
                    ctx.process_id,
                    log_path.name,
                    str(log_path),
                    size,
                    digest,
                ),
            )
        finally:
            cur.close()

    try:
        ctx.db.run_with_retry(_op, operation_name="register_log_artifact")
    except Exception as exc:
        logger.warning("Could not register LOG artifact %s: %s", log_path, exc)


# Write completion report.
def _write_completion_report(ctx: StepContext) -> None:
    report_path = ctx.app_cfg.storage.log_dir / f"{ctx.file_id}_{ctx.process_id}_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)

    # Fetch summary.
    def _fetch_summary(conn: Any) -> dict[str, Any]:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT step_name, attempt_number, step_status, duration_seconds, "
                "records_processed FROM process_step_attempts "
                "WHERE process_id = %s ORDER BY step_attempt_id ASC",
                (ctx.process_id,),
            )
            steps = [
                {
                    "step": r[0],
                    "attempt": r[1],
                    "status": r[2],
                    "duration_seconds": r[3],
                    "records_processed": r[4],
                }
                for r in cur.fetchall()
            ]
            cur.execute(
                "SELECT item_name, item_type, item_status FROM extracted_file_items "
                "WHERE file_id = %s ORDER BY item_id ASC",
                (ctx.file_id,),
            )
            items = [{"name": r[0], "type": r[1], "status": r[2]} for r in cur.fetchall()]
            return {
                "file_id": ctx.file_id,
                "process_id": ctx.process_id,
                "remote_file_name": ctx.remote_file_name,
                "steps": steps,
                "items": items,
            }
        finally:
            cur.close()

    summary = ctx.db.run_with_retry(_fetch_summary, operation_name="fetch_report_summary")
    report_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    size = report_path.stat().st_size
    digest = sha256_file(report_path)

    # Save.
    def _save(conn: Any) -> None:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
            cur.execute(
                "INSERT INTO file_artifacts "
                "(file_id, process_id, artifact_type, artifact_name, "
                "storage_path, file_size, checksum, created_at) "
                "VALUES (%s, %s, 'REPORT', %s, %s, %s, %s, UTC_TIMESTAMP())",
                (
                    ctx.file_id,
                    ctx.process_id,
                    report_path.name,
                    str(report_path),
                    size,
                    digest,
                ),
            )
        finally:
            cur.close()

    ctx.db.run_with_retry(_save, operation_name="register_report_artifact")


class Worker:
    """Orchestrates scanning, lock acquisition, step execution, and run accounting."""

    # Initialize the object with its configuration and state.
    def __init__(self, app_cfg: AppConfig, db: DatabaseManager) -> None:
        self.app_cfg = app_cfg
        self.db = db
        self.lock_manager = LockManager(db, app_cfg.orch)
        self.shutdown_event = threading.Event()
        self._active_ctx: StepContext | None = None

    # Signal cooperative shutdown and abort any active child parser.
    def request_shutdown(self) -> None:
        """Signal cooperative shutdown and abort any active child parser."""
        self.shutdown_event.set()
        ctx = self._active_ctx
        if ctx is not None:
            for adapter in list(ctx.active_adapters):
                adapter.abort_active()  # type: ignore[attr-defined]

    # Process one locked file through the 6-step pipeline.
    def process_acquired_file(
        self,
        acq: LockAcquisition,
        *,
        run_id: int,
        ftp_client: FtpClient | None,
    ) -> str:
        """Process one locked file through the 6-step pipeline.

        Returns 'COMPLETED' | 'SKIPPED' | 'FAILED' | 'HOLD' | 'INTERRUPTED' | 'LOCK_LOST'.
        """
        log_dir = self.app_cfg.storage.log_dir
        log_dir.mkdir(parents=True, exist_ok=True)
        proc_log_path = log_dir / f"{acq.file_id}_{acq.process_id}.log"
        file_handler = logging.FileHandler(proc_log_path, encoding="utf-8")
        file_handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        root_logger = logging.getLogger("onix_automation")
        root_logger.addHandler(file_handler)

        prev_ctx = get_log_context()
        set_log_context(
            run_reference=prev_ctx.get("run_reference"),
            file_id=acq.file_id,
            process_id=acq.process_id,
        )

        ctx = StepContext(
            app_cfg=self.app_cfg,
            db=self.db,
            lock_manager=self.lock_manager,
            ftp_client=ftp_client,
            run_id=run_id,
            process_id=acq.process_id,
            file_id=acq.file_id,
            fencing_token=acq.fencing_token,
            remote_file_name=acq.remote_file_name,
            remote_file_path=acq.remote_file_path,
            expected_file_size=acq.file_size,
            existing_checksum=acq.checksum,
            lock_lost_event=threading.Event(),
        )
        self._active_ctx = ctx

        # Stop active parser adapters when the lock is lost.
        def _on_self_fence() -> None:
            ctx.lock_lost_event.set()
            for adapter in list(ctx.active_adapters):
                adapter.abort_active()  # type: ignore[attr-defined]

        hb = HeartbeatThread(
            db_cfg=self.app_cfg.db,
            worker_id=acq.worker_id,
            fencing_token=acq.fencing_token,
            process_id=acq.process_id,
            heartbeat_seconds=self.app_cfg.orch.heartbeat_seconds,
            heartbeat_fail_limit_seconds=self.app_cfg.orch.heartbeat_fail_limit_seconds,
            on_self_fence=_on_self_fence,
        )
        hb.start()
        ctx.lock_lost_event = hb.lock_lost

        outcome = "FAILED"
        finalized = False
        current_attempt_id: int | None = None

        try:
            # Query prior SUCCESS steps for resume check
            def _load_succeeded(conn: Any) -> set[str]:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        "SELECT DISTINCT step_name FROM process_step_attempts "
                        "WHERE process_id = %s AND step_status = 'SUCCESS'",
                        (ctx.process_id,),
                    )
                    return {str(r[0]) for r in cur.fetchall()}
                finally:
                    cur.close()

            succeeded_steps = self.db.run_with_retry(
                _load_succeeded, operation_name="load_succeeded_steps"
            )
            force_restart = _needs_full_restart_from_download(ctx, succeeded_steps)
            if force_restart:
                logger.info(
                    "Missing local/extracted files for file_id=%s; forcing restart from DOWNLOAD",
                    ctx.file_id,
                )

            for step_name in PIPELINE_STEPS:
                if self.shutdown_event.is_set():
                    raise InterruptedBySignalError("Interrupted before step start")
                if ctx.lock_lost_event.is_set():
                    raise LockLostError("Lock lost before step start")

                if not force_restart and step_name in succeeded_steps:
                    _create_serialized_attempt(ctx, step_name, initial_status="SKIPPED")
                    continue

                attempt_id = _create_serialized_attempt(ctx, step_name, initial_status="RUNNING")
                ctx.step_attempt_id = attempt_id
                current_attempt_id = attempt_id
                started_mono = time.monotonic()

                try:
                    records = _STEP_FUNCTIONS[step_name](ctx)
                    if self.shutdown_event.is_set():
                        raise InterruptedBySignalError(f"Interrupted during {step_name}")
                    if ctx.lock_lost_event.is_set():
                        raise LockLostError(f"Lock lost during {step_name}")

                    dur = max(0, int(time.monotonic() - started_mono))
                    _finish_attempt(
                        ctx,
                        step_name=step_name,
                        attempt_id=attempt_id,
                        step_status="SUCCESS",
                        duration_seconds=dur,
                        records_processed=records,
                    )
                    current_attempt_id = None
                except (InterruptedBySignalError, LockLostError):
                    raise
                except SkipComponentStepOutcome as skip_comp:
                    dur = max(0, int(time.monotonic() - started_mono))
                    _finish_attempt(
                        ctx,
                        step_name=step_name,
                        attempt_id=attempt_id,
                        step_status="SKIPPED",
                        duration_seconds=dur,
                        records_processed=0,
                        error_message=skip_comp.reason,
                    )
                    current_attempt_id = None
                    continue
                except SkipProcessOutcome as inner_skip:
                    dur = max(0, int(time.monotonic() - started_mono))
                    _finish_attempt(
                        ctx,
                        step_name=step_name,
                        attempt_id=attempt_id,
                        step_status="SUCCESS",
                        duration_seconds=dur,
                        records_processed=0,
                    )
                    current_attempt_id = None
                    raise inner_skip
                except Exception as step_exc:
                    dur = max(0, int(time.monotonic() - started_mono))
                    _finish_attempt(
                        ctx,
                        step_name=step_name,
                        attempt_id=attempt_id,
                        step_status="FAILED",
                        duration_seconds=dur,
                        error_message=str(step_exc)[:4000],
                    )
                    current_attempt_id = None
                    raise

            # Write and register REPORT under fencing BEFORE releasing the lock
            _write_completion_report(ctx)

            # All 6 steps succeeded -> mark COMPLETED and release lock in ONE transaction
            def _complete(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        "UPDATE process_manager "
                        "SET process_status = 'COMPLETED', completed_at = UTC_TIMESTAMP(), "
                        "last_heartbeat_at = NULL, error_message = NULL "
                        "WHERE process_id = %s",
                        (ctx.process_id,),
                    )
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type="COMPLETED",
                        event_message=f"Completed {ctx.remote_file_name}",
                    )
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                finally:
                    cur.close()

            self.db.run_with_retry(_complete, operation_name="mark_completed")
            finalized = True
            outcome = "COMPLETED"
            try:
                self._post_success_housekeeping(ctx)
            except Exception as hk_exc:
                logger.warning(
                    "Post-success housekeeping failed for file_id=%s: %s",
                    ctx.file_id,
                    hk_exc,
                )
                self._record_housekeeping_failed(ctx, str(hk_exc))

        except SkipProcessOutcome as skip_exc:
            skip_reason = skip_exc.reason
            skip_event_type = skip_exc.event_type
            skip_registry_status = skip_exc.registry_status

            # Skip.
            def _skip(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        "UPDATE process_manager "
                        "SET process_status = 'SKIPPED', completed_at = UTC_TIMESTAMP(), "
                        "last_heartbeat_at = NULL, error_message = %s "
                        "WHERE process_id = %s",
                        (skip_reason, ctx.process_id),
                    )
                    cur.execute(
                        "UPDATE ftp_file_registry SET file_status = %s WHERE file_id = %s",
                        (skip_registry_status, ctx.file_id),
                    )
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type=skip_event_type,
                        event_message=skip_reason,
                    )
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                finally:
                    cur.close()

            self.db.run_with_retry(_skip, operation_name="mark_skipped")
            finalized = True
            outcome = "SKIPPED"

        except InterruptedBySignalError:

            # Interrupt.
            def _interrupt(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    if current_attempt_id is not None:
                        cur.execute(
                            "UPDATE process_step_attempts "
                            "SET step_status = 'FAILED', completed_at = UTC_TIMESTAMP(), "
                            "error_message = 'interrupted' "
                            "WHERE step_attempt_id = %s",
                            (current_attempt_id,),
                        )
                    cur.execute(
                        "UPDATE extracted_file_items "
                        "SET item_status = 'EXTRACTED' "
                        "WHERE process_id = %s AND item_status = 'PROCESSING'",
                        (ctx.process_id,),
                    )
                    apply_process_failure_in_tx(
                        cur,
                        process_id=ctx.process_id,
                        file_id=ctx.file_id,
                        run_id=ctx.run_id,
                        error_message="interrupted",
                        backoff_base=self.app_cfg.orch.backoff_base,
                        backoff_cap=self.app_cfg.orch.backoff_cap,
                        event_type="INTERRUPTED",
                        increment_retry=False,
                    )
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                finally:
                    cur.close()

            self.db.run_with_retry(_interrupt, operation_name="mark_interrupted")
            finalized = True
            outcome = "INTERRUPTED"

        except LockLostError as lock_exc:
            logger.error("Aborted due to lost lock: %s", lock_exc)
            outcome = "LOCK_LOST"

        except NonRetryableError as nr_exc:
            err_text = str(nr_exc)[:4000]

            # Hold.
            def _hold(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        "UPDATE process_manager "
                        "SET process_status = 'HOLD', next_retry_at = NULL, "
                        "error_message = %s, last_heartbeat_at = NULL "
                        "WHERE process_id = %s",
                        (err_text, ctx.process_id),
                    )
                    cur.execute(
                        "UPDATE ftp_file_registry SET file_status = 'FAILED' WHERE file_id = %s",
                        (ctx.file_id,),
                    )
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type="MOVED_TO_HOLD",
                        event_message=err_text,
                    )
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                finally:
                    cur.close()

            self.db.run_with_retry(_hold, operation_name="mark_hold")
            finalized = True
            send_alert_webhook(
                self.app_cfg.ops.alert_webhook_url,
                event_type="MOVED_TO_HOLD",
                file_id=ctx.file_id,
                file_name=ctx.remote_file_name,
                error_summary=err_text,
            )
            outcome = "HOLD"

        except Exception as retry_exc:
            err_text = str(retry_exc)[:4000]

            # Fail.
            def _fail(conn: Any) -> str:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    res = apply_process_failure_in_tx(
                        cur,
                        process_id=ctx.process_id,
                        file_id=ctx.file_id,
                        run_id=ctx.run_id,
                        error_message=err_text,
                        backoff_base=self.app_cfg.orch.backoff_base,
                        backoff_cap=self.app_cfg.orch.backoff_cap,
                    )
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                    return res
                finally:
                    cur.close()

            outcome = self.db.run_with_retry(_fail, operation_name="mark_retry_or_hold")
            finalized = True
            if outcome == "HOLD":
                send_alert_webhook(
                    self.app_cfg.ops.alert_webhook_url,
                    event_type="MOVED_TO_HOLD",
                    file_id=ctx.file_id,
                    file_name=ctx.remote_file_name,
                    error_summary=err_text,
                )

        finally:
            hb.stop(timeout=5.0)
            self._active_ctx = None
            set_log_context(
                run_reference=prev_ctx.get("run_reference"),
                file_id=None,
                process_id=None,
            )
            root_logger.removeHandler(file_handler)
            file_handler.close()
            # Best-effort LOG artifact registration after handler flush/close (runs across
            # success, failure, and HOLD; lock may already be released).
            _register_log_artifact(ctx, proc_log_path)

            # Defensive finally lock release (if still owner and not already finalized)
            if not finalized and outcome != "LOCK_LOST":
                try:
                    with self.db.connection() as conn:
                        self.lock_manager.release_lock(conn, ctx.fencing_token)
                        conn.commit()
                except Exception:
                    pass

        return outcome

    # Record housekeeping failed.
    def _record_housekeeping_failed(self, ctx: StepContext, error_message: str) -> None:
        truncated = (error_message or "housekeeping failed")[:4000]

        # Run this database operation inside a retryable transaction.
        def _op(conn: Any) -> None:
            cur = conn.cursor()
            try:
                record_event(
                    cur,
                    file_id=ctx.file_id,
                    process_id=ctx.process_id,
                    run_id=ctx.run_id,
                    event_type="HOUSEKEEPING_FAILED",
                    event_message=truncated,
                )
            finally:
                cur.close()

        try:
            self.db.run_with_retry(_op, operation_name="record_housekeeping_failed")
        except Exception as exc:
            logger.warning("Could not record HOUSEKEEPING_FAILED event: %s", exc)

    # Post success housekeeping.
    def _post_success_housekeeping(self, ctx: StepContext) -> None:
        errors: list[str] = []
        if ctx.local_zip_path is not None and ctx.local_zip_path.exists():
            try:
                archive_dir = self.app_cfg.storage.archive_dir
                archive_dir.mkdir(parents=True, exist_ok=True)
                shutil.move(str(ctx.local_zip_path), str(archive_dir / ctx.local_zip_path.name))
            except Exception as exc:
                errors.append(f"archive move failed: {exc}")

        if self.app_cfg.ops.clean_extracted_on_success:
            try:
                ext_dir = self.app_cfg.storage.extracted_dir / str(ctx.file_id)
                if ext_dir.exists():
                    shutil.rmtree(ext_dir)
            except Exception as exc:
                errors.append(f"extracted cleanup failed: {exc}")

        if ctx.ftp_client is not None and self.app_cfg.ops.remote_action != "none":
            try:
                ctx.ftp_client.ensure_connected()
                ctx.ftp_client.apply_remote_action(
                    ctx.remote_file_path,
                    action=self.app_cfg.ops.remote_action,
                    archive_dir=self.app_cfg.ops.remote_archive_dir,
                )
            except Exception as exc:
                errors.append(f"remote action failed: {exc}")

        if errors:
            raise RuntimeError("; ".join(errors))

    # Scan FTP once and process eligible files until queue empty or MAX_FILES_PER_RUN.
    def run_once(self, *, run_id: int, run_reference: str) -> RunSummary:
        """Scan FTP once and process eligible files until queue empty or MAX_FILES_PER_RUN."""
        set_log_context(run_reference=run_reference, file_id=None, process_id=None)
        try:
            ftp_client = FtpClient(
                self.app_cfg.ftp,
                alert_webhook_url=self.app_cfg.ops.alert_webhook_url,
            )
            with ftp_client:
                scan_and_register(
                    self.db,
                    ftp_client,
                    run_id=run_id,
                    orch_cfg=self.app_cfg.orch,
                    ftp_clock_offset_seconds=self.app_cfg.ftp.clock_offset_seconds,
                    ftp_scan_max_seconds=self.app_cfg.ftp.scan_max_seconds,
                    ftp_warn_file_count=self.app_cfg.ftp.warn_file_count,
                )

                processed = 0
                interrupted = False
                while processed < self.app_cfg.ops.max_files_per_run:
                    if self.shutdown_event.is_set():
                        interrupted = True
                        break
                    acq = self.lock_manager.acquire_and_pick(run_id=run_id)
                    if acq is None:
                        break
                    outcome = self.process_acquired_file(acq, run_id=run_id, ftp_client=ftp_client)
                    processed += 1
                    if outcome == "INTERRUPTED" or self.shutdown_event.is_set():
                        interrupted = True
                        break

            summary = recompute_run_counters(self.db, run_id)
            return RunSummary(
                run_id=summary.run_id,
                run_reference=run_reference,
                run_status=summary.run_status,
                files_discovered=summary.files_discovered,
                files_queued=summary.files_queued,
                files_completed=summary.files_completed,
                files_failed=summary.files_failed,
                interrupted=interrupted,
            )
        except Exception as exc:
            try:
                finalize_failed_run(self.db, run_id, str(exc))
            except Exception as fin_exc:
                logger.warning("Failed to finalize run_id=%s as FAILED: %s", run_id, fin_exc)
            raise


# Install SIGTERM and SIGINT handlers for cooperative shutdown.
def install_signal_handlers(worker: Worker) -> None:
    """Install SIGTERM and SIGINT handlers for cooperative shutdown."""

    # Handle OS shutdown signals (SIGTERM/SIGINT) gracefully.
    def _handle(signum: int, _frame: Any) -> None:
        logger.warning("Received signal %s; requesting graceful shutdown", signum)
        worker.request_shutdown()

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)
