"""Worker loop, fenced step runner, resume logic, signal handling, and run accounting."""

from __future__ import annotations

import contextlib
import ftplib
import hashlib
import json
import logging
import posixpath
import re
import shutil
import signal
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from pathlib import Path
from typing import Any

from mysql.connector import Error as MySQLError

from onix_automation.alerts import send_alert_webhook, send_event_alert_email
from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import (
    DatabaseError,
    LockLostError,
    NetworkRetryableError,
    NonRetryableError,
    RetryableError,
    TransferAbortedError,
)
from onix_automation.events import (
    get_log_context,
    get_log_file_id,
    record_event,
    set_log_context,
)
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
from onix_automation.steps.extract import classify_item_with_content, run_extract
from onix_automation.steps.onix_engine import run_onix_engine
from onix_automation.steps.onix_validate import (
    SKIPPED_NON_XML_FORMAT,
    SKIPPED_UNEXPECTED_XML_ROOT,
    _detect_bom_encoding,
    detect_onix_xml_file,
    identify_and_validate_onix_zip,
)
from onix_automation.steps.verify import run_verify
from onix_automation.steps.zip_validate import run_zip_validate
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
)

logger = logging.getLogger(__name__)

_STEP_FUNCTIONS: dict[str, Callable[[StepContext], int | None]] = {
    "DOWNLOAD": run_download,
    "ZIP_VALIDATE": run_zip_validate,
    "EXTRACT": run_extract,
    "CODE_UPDATER": run_code_updater,
    "ONIX_ENGINE": run_onix_engine,
    "VERIFY": run_verify,
}

DEFAULT_ELIGIBLE_ZIP_EXTENSIONS: tuple[str, ...] = (".add.zip", ".upd.zip", ".del.zip")
UNSUPPORTED_FILE_TYPE_REASON = (
    "UNSUPPORTED_FILE_TYPE: Only .add.zip, .upd.zip, and .del.zip files are eligible "
    "for ONIX processing."
)


def _format_unsupported_file_type_reason(eligible_extensions: tuple[str, ...]) -> str:
    if tuple(ext.strip().lower() for ext in eligible_extensions) == DEFAULT_ELIGIBLE_ZIP_EXTENSIONS:
        return UNSUPPORTED_FILE_TYPE_REASON
    exts = ", ".join(eligible_extensions)
    return f"UNSUPPORTED_FILE_TYPE: Only {exts} files are eligible for ONIX processing."


def is_eligible_onix_archive_filename(
    filename: str,
    eligible_extensions: tuple[str, ...] = DEFAULT_ELIGIBLE_ZIP_EXTENSIONS,
) -> bool:
    """Return True if filename ends with a configured ONIX archive suffix (case-insensitive)."""
    exts = tuple(ext.strip().lower() for ext in eligible_extensions if ext.strip())
    if not exts:
        return False
    return filename.strip().lower().endswith(exts)


class InterruptedBySignalError(Exception):
    """Raised when SIGTERM/SIGINT interrupts active processing."""


class NetworkCircuitBreaker:
    """Consecutive-failure circuit breaker to prevent retry storms during outages."""

    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"

    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        cooldown_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown_seconds = max(0.0, float(cooldown_seconds))
        self._clock = clock
        self._state: str = self.CLOSED
        self._consecutive_failures: int = 0
        self._opened_until: float = 0.0

    @property
    def state(self) -> str:
        return self._state

    @property
    def consecutive_failures(self) -> int:
        return self._consecutive_failures

    def remaining_cooldown_seconds(self) -> float:
        if self._state != self.OPEN:
            return 0.0
        return max(0.0, self._opened_until - self._clock())

    def check_ready(self) -> tuple[bool, float]:
        """Return (allowed, remaining_cooldown_seconds) and advance OPEN -> HALF_OPEN when due."""
        if self._state == self.CLOSED or self._state == self.HALF_OPEN:
            return True, 0.0
        remaining = self._opened_until - self._clock()
        if remaining > 0.0:
            return False, remaining
        self._state = self.HALF_OPEN
        logger.warning("Network circuit breaker transition: OPEN -> HALF_OPEN (probing recovery)")
        return True, 0.0

    def record_success(self) -> None:
        """Reset consecutive failures and transition back to CLOSED."""
        prev = self._state
        self._consecutive_failures = 0
        self._opened_until = 0.0
        self._state = self.CLOSED
        if prev != self.CLOSED:
            logger.info("Network circuit breaker transition: %s -> CLOSED", prev)

    def record_network_failure(self) -> bool:
        """Record a retryable network failure; return True if circuit is now OPEN."""
        self._consecutive_failures += 1
        prev = self._state
        if prev == self.HALF_OPEN or self._consecutive_failures >= self.failure_threshold:
            self._state = self.OPEN
            self._opened_until = self._clock() + self.cooldown_seconds
            if prev != self.OPEN:
                logger.warning(
                    "Network circuit breaker transition: %s -> OPEN "
                    "(consecutive_failures=%d, cooldown=%.1fs)",
                    prev,
                    self._consecutive_failures,
                    self.cooldown_seconds,
                )
            return True
        return False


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


def record_scan_completed(
    db: DatabaseManager,
    *,
    run_id: int,
    files_discovered: int,
    files_queued: int,
) -> None:
    """Persist actual FTP scan completion time immediately after scan_and_register()."""

    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_SCAN} "
                "SET COMPLETED_AT = COALESCE(COMPLETED_AT, UTC_TIMESTAMP()), "
                "DISCOVERED = %s, SCHEDULED_COUNT = %s "
                "WHERE RUN_ID = %s",
                (files_discovered, files_queued, run_id),
            )
        finally:
            cur.close()

    db.run_with_retry(_op, operation_name="record_scan_completed")


# Idempotently recompute automation_runs counters from file_processing_events.
def recompute_run_counters(db: DatabaseManager, run_id: int) -> RunSummary:
    """Idempotently recompute automation_runs counters from file_processing_events."""

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> RunSummary:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT SLOT_DATE FROM {TAB_SCAN} WHERE RUN_ID = %s",
                (run_id,),
            )
            row = cur.fetchone()
            run_ref = f"SCAN-{run_id}" if (row and row[0] is not None) else f"RUN-{run_id}"

            cur.execute(
                "SELECT "
                "COALESCE(SUM(has_disc), 0), "
                "COALESCE(SUM(has_queued), 0), "
                "COALESCE(SUM(CASE WHEN has_comp = 1 AND has_excl = 0 THEN 1 ELSE 0 END), 0), "
                "COALESCE(SUM(CASE WHEN has_fail = 1 AND has_comp = 0 AND has_excl = 0 "
                "THEN 1 ELSE 0 END), 0) "
                "FROM ("
                "  SELECT FILE_ID, "
                "    MAX(CASE WHEN NAME = 'DISCOVERED' THEN 1 ELSE 0 END) AS has_disc, "
                "    MAX(CASE WHEN NAME = 'QUEUED' THEN 1 ELSE 0 END) AS has_queued, "
                "    MAX(CASE WHEN NAME = 'COMPLETED' THEN 1 ELSE 0 END) AS has_comp, "
                "    MAX(CASE WHEN NAME IN ('RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST') "
                "        THEN 1 ELSE 0 END) AS has_fail, "
                "    MAX(CASE WHEN NAME IN ('DUPLICATE_SKIPPED', 'SUPERSEDED') "
                "        THEN 1 ELSE 0 END) AS has_excl "
                f"  FROM {TAB_FILE_HISTORY} "
                "  WHERE RUN_ID = %s AND KIND = 'EVENT' AND FILE_ID IS NOT NULL "
                "  GROUP BY FILE_ID"
                ") per_file",
                (run_id,),
            )
            agg = cur.fetchone() or (0, 0, 0, 0)
            files_discovered = int(agg[0])
            files_queued = int(agg[1])
            files_completed = int(agg[2])
            files_failed = int(agg[3])

            if files_failed == 0:
                run_status = "COMPLETED"
            elif files_completed == 0:
                run_status = "FAILED"
            else:
                run_status = "PARTIAL"

            cur.execute(
                f"UPDATE {TAB_SCAN} "
                "SET STATUS = %s, COMPLETED_AT = COALESCE(COMPLETED_AT, UTC_TIMESTAMP()), "
                "DISCOVERED = %s, SCHEDULED_COUNT = %s "
                "WHERE RUN_ID = %s",
                (
                    run_status,
                    files_discovered,
                    files_queued,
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
                f"UPDATE {TAB_SCAN} "
                "SET STATUS = 'FAILED', COMPLETED_AT = COALESCE(COMPLETED_AT, UTC_TIMESTAMP()), "
                "ERROR_MSG = %s "
                "WHERE RUN_ID = %s",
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
                f"UPDATE {TAB_SCAN} sr "
                "SET sr.STATUS = 'FAILED', "
                "sr.COMPLETED_AT = UTC_TIMESTAMP(), "
                "sr.ERROR_MSG = 'orphaned by crash/restart' "
                "WHERE sr.STATUS = 'RUNNING' "
                "AND sr.STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) "
                "AND NOT EXISTS ("
                f"  SELECT 1 FROM {TAB_APP_LOCKS} al "
                f"  JOIN {TAB_FILE_HISTORY} fh ON fh.FILE_ID = al.FILE_ID "
                "  WHERE al.LOCK_NAME = 'ONIX_GLOBAL_LOCK' "
                "    AND al.STATUS = 'LOCKED' "
                "    AND fh.KIND = 'EVENT' "
                "    AND fh.RUN_ID = sr.RUN_ID "
                "    AND COALESCE(al.HEARTBEAT_AT, al.LOCKED_AT) >= "
                "        DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)"
                ") "
                "AND COALESCE(sr.NOTIF_TYPE, '') <> 'ALERT_DEDUPE'",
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
                        f"SELECT STATUS FROM {TAB_FTP_FILES} WHERE FILE_ID = %s FOR UPDATE",
                        (ctx.process_id,),
                    )
                    cur.fetchone()
                    cur.execute(
                        "SELECT COALESCE(MAX(ATTEMPT_NO), 0) + 1 "
                        f"FROM {TAB_FILE_HISTORY} "
                        "WHERE FILE_ID = %s AND KIND = 'STEP' AND NAME = %s",
                        (ctx.process_id, step_name),
                    )
                    next_num = int(cur.fetchone()[0])
                    cur.execute(
                        f"INSERT INTO {TAB_FILE_HISTORY} "
                        "(FILE_ID, RUN_ID, KIND, NAME, ATTEMPT_NO, STATUS, "
                        "STARTED_AT, COMPLETED_AT) "
                        "VALUES (%s, %s, 'STEP', %s, %s, %s, UTC_TIMESTAMP(), "
                        "IF(%s = 'SKIPPED', UTC_TIMESTAMP(), NULL))",
                        (
                            ctx.file_id,
                            ctx.run_id,
                            step_name,
                            next_num,
                            initial_status,
                            initial_status,
                        ),
                    )
                    attempt_id = int(cur.lastrowid)
                    cur.execute(
                        f"UPDATE {TAB_FTP_FILES} SET STEP = %s WHERE FILE_ID = %s",
                        (step_name, ctx.file_id),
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
                f"UPDATE {TAB_FILE_HISTORY} "
                "SET STATUS = %s, COMPLETED_AT = UTC_TIMESTAMP(), "
                "DURATION_SEC = %s, RECORDS = %s, MESSAGE = %s "
                "WHERE HISTORY_ID = %s",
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


# Locate an already-archived ZIP in archive_dir and verify its identity via checksum/size.
def _find_verified_archive_zip(ctx: StepContext) -> Path | None:
    """Return verified archived ZIP path if present in archive_dir and matching metadata."""
    archive_dir = ctx.app_cfg.storage.archive_dir
    if not archive_dir.is_dir():
        return None

    expected_sha = ctx.existing_checksum
    artifact_paths: list[Path] = []

    def _load_artifact_meta(conn: Any) -> tuple[str | None, list[str]]:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT PATH, CHECKSUM FROM {TAB_FILE_ITEMS} "
                "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP' "
                "ORDER BY ITEM_ID DESC",
                (ctx.file_id,),
            )
            paths: list[str] = []
            art_sha: str | None = None
            for sp, cs in cur.fetchall():
                if sp:
                    paths.append(str(sp))
                if cs and art_sha is None:
                    art_sha = str(cs)
            return art_sha, paths
        finally:
            cur.close()

    try:
        art_sha, raw_paths = ctx.db.run_with_retry(
            _load_artifact_meta, operation_name="load_source_zip_artifact"
        )
        if expected_sha is None and art_sha is not None:
            expected_sha = art_sha
        archive_resolved = archive_dir.resolve()
        for rp in raw_paths:
            p = Path(rp)
            if p.parent.resolve() == archive_resolved:
                artifact_paths.append(p)
    except Exception as exc:
        logger.debug("Could not query SOURCE_ZIP artifact for file_id=%s: %s", ctx.file_id, exc)

    zip_name = f"{ctx.file_id}_{ctx.remote_file_name}"
    stem = Path(zip_name).stem
    suffix = Path(zip_name).suffix
    candidates: list[Path] = []
    seen: set[Path] = set()
    for p in [*artifact_paths, *sorted(archive_dir.glob(f"{stem}*{suffix}"))]:
        rp = p.resolve()
        if rp not in seen:
            seen.add(rp)
            candidates.append(p)

    for cand in candidates:
        if not cand.is_file():
            continue
        if expected_sha is not None:
            actual_sha = sha256_file(cand)
            if actual_sha == expected_sha:
                return cand
            logger.warning(
                "Archived ZIP checksum mismatch for file_id=%s at %s "
                "(expected=%s, actual=%s); ignoring",
                ctx.file_id,
                cand,
                expected_sha,
                actual_sha,
            )
        elif cand.stat().st_size == ctx.expected_file_size:
            return cand
    return None


# Check if local ZIP or extracted files are missing on disk, requiring full restart.
def _needs_full_restart_from_download(ctx: StepContext, succeeded_steps: set[str]) -> bool:
    """Check if local ZIP or extracted files are missing on disk, requiring full restart."""
    if "DOWNLOAD" in succeeded_steps:
        zip_path = ctx.app_cfg.storage.download_dir / f"{ctx.file_id}_{ctx.remote_file_name}"
        if zip_path.exists():
            ctx.local_zip_path = zip_path
            if ctx.existing_checksum:
                ctx.source_zip_checksum = ctx.existing_checksum
            else:
                ctx.source_zip_checksum = sha256_file(zip_path)
        elif (
            (ctx.app_cfg.ops.require_archive_before_complete and "VERIFY" in succeeded_steps)
            or (
                ctx.app_cfg.ops.filter_eligible_zip_extensions
                and not is_eligible_onix_archive_filename(
                    ctx.remote_file_name,
                    eligible_extensions=ctx.app_cfg.ops.eligible_zip_extensions,
                )
            )
            or (ctx.app_cfg.ops.content_detect_onix_xml and "EXTRACT" in succeeded_steps)
        ):
            archived = _find_verified_archive_zip(ctx)
            if archived is not None:
                ctx.local_zip_path = archived
                ctx.source_zip_checksum = ctx.existing_checksum or sha256_file(archived)
                logger.info(
                    "Verified archived ZIP at %s with VERIFY=SUCCESS for file_id=%s; "
                    "resuming directly from completion",
                    archived,
                    ctx.file_id,
                )
                return False
            return True
        else:
            return True

    if "EXTRACT" in succeeded_steps:
        extracted_dir = ctx.app_cfg.storage.extracted_dir / str(ctx.file_id)
        if not extracted_dir.is_dir():
            return True

        # Check items.
        def _check_items(conn: Any) -> list[str]:
            cur = conn.cursor()
            try:
                cur.execute(
                    f"SELECT PATH FROM {TAB_FILE_ITEMS} "
                    "WHERE FILE_ID = %s AND KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER')",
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
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS, CREATED_AT) "
                "VALUES (%s, 'LOG', %s, %s, %s, %s, 'COMPLETED', UTC_TIMESTAMP())",
                (
                    ctx.file_id,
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
                "SELECT NAME, ATTEMPT_NO, STATUS, DURATION_SEC, "
                f"RECORDS FROM {TAB_FILE_HISTORY} "
                "WHERE FILE_ID = %s AND KIND = 'STEP' ORDER BY HISTORY_ID ASC",
                (ctx.file_id,),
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
                f"SELECT NAME, KIND, STATUS FROM {TAB_FILE_ITEMS} "
                "WHERE FILE_ID = %s AND KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER') "
                "ORDER BY ITEM_ID ASC",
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
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS, CREATED_AT) "
                "VALUES (%s, 'REPORT', %s, %s, %s, %s, 'COMPLETED', UTC_TIMESTAMP())",
                (
                    ctx.file_id,
                    report_path.name,
                    str(report_path),
                    size,
                    digest,
                ),
            )
        finally:
            cur.close()

    ctx.db.run_with_retry(_save, operation_name="register_report_artifact")


def _hold_alert_dedupe_key(file_id: int, error_summary: str) -> str:
    """Build a systemic dedupe key for repeated DB/type HOLD failures, per-file otherwise."""
    text = (error_summary or "").strip()
    m_mysql = re.search(r"MySQL error (\d+):\s*(.+)", text, flags=re.IGNORECASE)
    if m_mysql:
        errno_str = m_mysql.group(1)
        normalized = re.sub(r"\bat row \d+\b", "at row *", m_mysql.group(2).strip())
        normalized = re.sub(r"\b(file_id|item_id)=\d+\b", r"\1=*", normalized)
        digest = hashlib.sha256(f"{errno_str}|{normalized}".encode()).hexdigest()[:16]
        return f"MOVED_TO_HOLD:MYSQL:{errno_str}:{digest}"
    m_unsup = re.search(r"Unsupported item_type\s+(.+)", text)
    if m_unsup:
        digest = hashlib.sha256(m_unsup.group(1).strip().encode()).hexdigest()[:16]
        return f"MOVED_TO_HOLD:UNSUPPORTED:{digest}"
    return f"MOVED_TO_HOLD:{file_id}"


class Worker:
    """Orchestrates scanning, lock acquisition, step execution, and run accounting."""

    # Initialize the object with its configuration and state.
    def __init__(self, app_cfg: AppConfig, db: DatabaseManager) -> None:
        self.app_cfg = app_cfg
        self.db = db
        self.lock_manager = LockManager(
            db,
            app_cfg.orch,
            alert_webhook_url=app_cfg.ops.alert_webhook_url,
            email_cfg=app_cfg.email,
        )
        self.shutdown_event = threading.Event()
        self._active_ctx: StepContext | None = None
        self.network_circuit_breaker = NetworkCircuitBreaker(
            failure_threshold=app_cfg.orch.network_circuit_failure_threshold,
            cooldown_seconds=app_cfg.orch.network_circuit_cooldown_seconds,
        )

    # Signal cooperative shutdown and abort any active child parser.
    def request_shutdown(self) -> None:
        """Signal cooperative shutdown and abort any active child parser."""
        self.shutdown_event.set()
        ctx = self._active_ctx
        if ctx is not None:
            for adapter in list(ctx.active_adapters):
                adapter.abort_active()  # type: ignore[attr-defined]

    def _emit_hold_alerts(self, ctx: StepContext, err_text: str) -> None:
        """Send webhook and email notifications for MOVED_TO_HOLD with systemic dedupe."""
        hold_dedupe_key = _hold_alert_dedupe_key(ctx.file_id, err_text)
        send_alert_webhook(
            self.app_cfg.ops.alert_webhook_url,
            event_type="MOVED_TO_HOLD",
            file_id=ctx.file_id,
            file_name=ctx.remote_file_name,
            error_summary=err_text,
            dedupe_key=hold_dedupe_key,
            db=self.db,
        )
        send_event_alert_email(
            self.app_cfg.email,
            event_type="MOVED_TO_HOLD",
            file_id=ctx.file_id,
            file_name=ctx.remote_file_name,
            error_summary=err_text,
            dedupe_key=hold_dedupe_key,
            db=self.db,
        )

    # Process one locked file through the 6-step pipeline.
    def process_acquired_file(
        self,
        acq: LockAcquisition,
        *,
        run_id: int | None = None,
        ftp_client: FtpClient | None = None,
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

        target_file_id = acq.file_id

        class _FileIdFilter(logging.Filter):
            def filter(self, _record: logging.LogRecord) -> bool:
                return get_log_file_id() == target_file_id

        file_handler.addFilter(_FileIdFilter())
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
            shutdown_event=self.shutdown_event,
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
        current_step_name: str | None = None

        try:
            logger.info(
                "Processing file_id=%s (%s, size=%s bytes)",
                ctx.file_id,
                ctx.remote_file_name,
                ctx.expected_file_size,
            )

            # Query prior SUCCESS steps for resume check:
            # a step is done only if its latest non-SKIPPED attempt is SUCCESS
            # and is not older than the latest successful DOWNLOAD.
            def _load_succeeded(conn: Any) -> set[str]:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        f"SELECT NAME, STATUS, HISTORY_ID FROM {TAB_FILE_HISTORY} "
                        "WHERE FILE_ID = %s AND KIND = 'STEP' AND STATUS <> 'SKIPPED' "
                        "ORDER BY HISTORY_ID ASC",
                        (ctx.file_id,),
                    )
                    latest: dict[str, tuple[str, int]] = {}
                    for step_n, st, hid in cur.fetchall():
                        latest[str(step_n)] = (str(st), int(hid))
                    dl_info = latest.get("DOWNLOAD")
                    if dl_info is None or dl_info[0] != "SUCCESS":
                        return set()
                    min_hid = dl_info[1]
                    return {
                        step_n
                        for step_n, (st, hid) in latest.items()
                        if st == "SUCCESS" and hid >= min_hid
                    }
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
                else:
                    attempt_id = _create_serialized_attempt(
                        ctx, step_name, initial_status="RUNNING"
                    )
                    ctx.step_attempt_id = attempt_id
                    current_attempt_id = attempt_id
                    current_step_name = step_name
                    started_mono = time.monotonic()

                    try:
                        records = _STEP_FUNCTIONS[step_name](ctx)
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
                        if step_name == "DOWNLOAD":
                            self.network_circuit_breaker.record_success()
                        current_attempt_id = None
                        if self.shutdown_event.is_set():
                            raise InterruptedBySignalError(f"Interrupted after {step_name}")
                    except (InterruptedBySignalError, LockLostError):
                        raise
                    except TransferAbortedError as abort_exc:
                        dur = max(0, int(time.monotonic() - started_mono))
                        _finish_attempt(
                            ctx,
                            step_name=step_name,
                            attempt_id=attempt_id,
                            step_status="FAILED",
                            duration_seconds=dur,
                            error_message="interrupted",
                        )
                        current_attempt_id = None
                        if ctx.ftp_client is not None:
                            with contextlib.suppress(Exception):
                                ctx.ftp_client.close()
                        raise InterruptedBySignalError(
                            f"Transfer aborted on shutdown during {step_name}"
                        ) from abort_exc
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
                        if self.shutdown_event.is_set():
                            _finish_attempt(
                                ctx,
                                step_name=step_name,
                                attempt_id=attempt_id,
                                step_status="FAILED",
                                duration_seconds=dur,
                                error_message="interrupted",
                            )
                            current_attempt_id = None
                            raise InterruptedBySignalError(
                                f"Interrupted during {step_name}"
                            ) from step_exc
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

                eligible_exts = self.app_cfg.ops.eligible_zip_extensions
                if (
                    step_name == "DOWNLOAD"
                    and self.app_cfg.ops.filter_eligible_zip_extensions
                    and not is_eligible_onix_archive_filename(
                        ctx.remote_file_name,
                        eligible_extensions=eligible_exts,
                    )
                ):
                    self._archive_and_skip_unsupported(
                        ctx,
                        reason=_format_unsupported_file_type_reason(eligible_exts),
                        unexpected=False,
                    )

                if step_name == "EXTRACT" and self.app_cfg.ops.content_detect_onix_xml:
                    self._detect_and_route_extracted_content(ctx)

                if (
                    step_name == "ZIP_VALIDATE"
                    and self.app_cfg.components.validate_add_upd_xml
                    and not self.app_cfg.ops.content_detect_onix_xml
                    and ctx.local_zip_path is not None
                ):
                    onix_rep = identify_and_validate_onix_zip(
                        ctx.local_zip_path,
                        max_uncompressed_bytes=self.app_cfg.zip_val.max_uncompressed_bytes,
                    )
                    summary_msg = ", ".join(
                        f"{f.archive_path}(v{f.onix_version},products={f.product_count})"
                        for f in onix_rep.files
                    )

                    def _rec_onix(conn: Any, _msg: str = summary_msg) -> None:
                        cur = conn.cursor()
                        try:
                            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                            record_event(
                                cur,
                                file_id=ctx.file_id,
                                process_id=ctx.process_id,
                                run_id=ctx.run_id,
                                event_type="STEP_SUCCESS",
                                event_message=f"ONIX_VALIDATE: {_msg}"[:4000],
                            )
                        finally:
                            cur.close()

                    self.db.run_with_retry(_rec_onix, operation_name="record_onix_validated")

            # Write and register REPORT under fencing BEFORE releasing the lock
            _write_completion_report(ctx)

            archived_path: Path | None = None
            if self.app_cfg.ops.require_archive_before_complete:
                archived_path = self._archive_local_zip(ctx)

            # All 6 steps (+ archival when required) succeeded -> mark COMPLETED and release lock
            def _complete(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    if archived_path is not None:
                        cur.execute(
                            f"UPDATE {TAB_FILE_ITEMS} SET PATH = %s "
                            "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                            (str(archived_path), ctx.file_id),
                        )
                        if cur.rowcount == 0:
                            cur.execute(
                                f"INSERT INTO {TAB_FILE_ITEMS} "
                                "(FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS) "
                                "VALUES (%s, 'SOURCE_ZIP', %s, %s, %s, %s, 'COMPLETED')",
                                (
                                    ctx.file_id,
                                    archived_path.name,
                                    str(archived_path),
                                    archived_path.stat().st_size,
                                    ctx.source_zip_checksum,
                                ),
                            )
                    cur.execute(
                        f"UPDATE {TAB_FTP_FILES} "
                        "SET STATUS = 'COMPLETED', COMPLETED_AT = UTC_TIMESTAMP(), "
                        "HEARTBEAT_AT = NULL, ERROR_MSG = NULL "
                        "WHERE FILE_ID = %s",
                        (ctx.file_id,),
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

            hb.request_stop()
            self.db.run_with_retry(_complete, operation_name="mark_completed")
            finalized = True
            outcome = "COMPLETED"
            logger.info("Completed file_id=%s (%s)", ctx.file_id, ctx.remote_file_name)
            try:
                self._post_success_housekeeping(ctx, already_archived=archived_path is not None)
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
                        f"UPDATE {TAB_FTP_FILES} "
                        "SET STATUS = 'SKIPPED', COMPLETED_AT = UTC_TIMESTAMP(), "
                        "HEARTBEAT_AT = NULL, ERROR_MSG = %s, FILE_STATUS = %s "
                        "WHERE FILE_ID = %s",
                        (skip_reason, skip_registry_status, ctx.file_id),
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

            hb.request_stop()
            self.db.run_with_retry(_skip, operation_name="mark_skipped")
            finalized = True
            outcome = "SKIPPED"
            logger.info(
                "Skipped file_id=%s (%s): event=%s reason=%s",
                ctx.file_id,
                ctx.remote_file_name,
                skip_event_type,
                skip_reason,
            )
            if skip_event_type == "REMOTE_GONE":
                send_alert_webhook(
                    self.app_cfg.ops.alert_webhook_url,
                    event_type="REMOTE_GONE",
                    file_id=ctx.file_id,
                    file_name=ctx.remote_file_name,
                    error_summary=skip_reason,
                    dedupe_key=f"REMOTE_GONE:{ctx.file_id}",
                    db=self.db,
                )
                send_event_alert_email(
                    self.app_cfg.email,
                    event_type="REMOTE_GONE",
                    file_id=ctx.file_id,
                    file_name=ctx.remote_file_name,
                    error_summary=skip_reason,
                    dedupe_key=f"REMOTE_GONE:{ctx.file_id}",
                    db=self.db,
                )
            ext_dir = self.app_cfg.storage.extracted_dir / str(ctx.file_id)
            if ext_dir.exists():
                shutil.rmtree(ext_dir, ignore_errors=True)

        except InterruptedBySignalError as int_exc:
            with contextlib.suppress(Exception):
                logger.warning(
                    "Processing interrupted on shutdown: file_id=%s process_id=%s "
                    "step=%s attempt_id=%s shutdown_interrupted=true reason=%s "
                    "next_retry_at=immediate",
                    ctx.file_id,
                    ctx.process_id,
                    current_step_name or "PRE_STEP",
                    current_attempt_id,
                    int_exc,
                )

            # Interrupt.
            def _interrupt(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    if current_attempt_id is not None:
                        cur.execute(
                            f"UPDATE {TAB_FILE_HISTORY} "
                            "SET STATUS = 'FAILED', COMPLETED_AT = UTC_TIMESTAMP(), "
                            "MESSAGE = 'interrupted' "
                            "WHERE HISTORY_ID = %s",
                            (current_attempt_id,),
                        )
                    cur.execute(
                        f"UPDATE {TAB_FILE_ITEMS} "
                        "SET STATUS = 'EXTRACTED' "
                        "WHERE FILE_ID = %s AND KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER') "
                        "AND STATUS = 'PROCESSING'",
                        (ctx.file_id,),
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

            hb.request_stop()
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
                        f"UPDATE {TAB_FTP_FILES} "
                        "SET STATUS = 'HOLD', RETRY_AT = NULL, "
                        "ERROR_MSG = %s, HEARTBEAT_AT = NULL, FILE_STATUS = 'FAILED' "
                        "WHERE FILE_ID = %s",
                        (err_text, ctx.file_id),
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

            hb.request_stop()
            self.db.run_with_retry(_hold, operation_name="mark_hold")
            finalized = True
            self._emit_hold_alerts(ctx, err_text)
            outcome = "HOLD"

        except Exception as retry_exc:
            err_text = str(retry_exc)[:4000]
            err_errno = getattr(retry_exc, "errno", None) or getattr(
                getattr(retry_exc, "__cause__", None), "errno", None
            )
            is_network_err = isinstance(retry_exc, NetworkRetryableError | DatabaseError) or (
                current_step_name == "DOWNLOAD"
                and isinstance(retry_exc, RetryableError)
                and "disk space" not in err_text.lower()
                and "remote file missing" not in err_text.lower()
            )
            error_class = "NETWORK" if is_network_err else "PROCESSING"

            # Fail.
            def _fail(conn: Any) -> tuple[str, int, Any]:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    interrupted_by_signal = self.shutdown_event.is_set()
                    res = apply_process_failure_in_tx(
                        cur,
                        process_id=ctx.process_id,
                        file_id=ctx.file_id,
                        run_id=ctx.run_id,
                        error_message="interrupted" if interrupted_by_signal else err_text,
                        backoff_base=self.app_cfg.orch.backoff_base,
                        backoff_cap=self.app_cfg.orch.backoff_cap,
                        event_type="INTERRUPTED" if interrupted_by_signal else "RETRY_SCHEDULED",
                        increment_retry=not interrupted_by_signal,
                        error_class=error_class,
                        network_max_retries=self.app_cfg.orch.network_max_retries,
                        network_backoff_base=self.app_cfg.orch.network_backoff_base,
                        network_backoff_cap=self.app_cfg.orch.network_backoff_cap,
                    )
                    cur.execute(
                        f"SELECT RETRIES, RETRY_AT FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
                        (ctx.file_id,),
                    )
                    rinfo = cur.fetchone()
                    ctx.lock_manager.release_lock(conn, ctx.fencing_token)
                    ret_cnt = (
                        int(rinfo[0])
                        if rinfo and len(rinfo) >= 1 and isinstance(rinfo[0], int)
                        else 0
                    )
                    ret_at = rinfo[1] if rinfo and len(rinfo) >= 2 else None
                    return res, ret_cnt, ret_at
                finally:
                    cur.close()

            hb.request_stop()
            outcome, total_retries, next_retry_at = self.db.run_with_retry(
                _fail, operation_name="mark_retry_or_hold"
            )
            finalized = True
            with contextlib.suppress(Exception):
                logger.warning(
                    "File attempt %s: file_id=%s process_id=%s step=%s attempt_id=%s "
                    "error_class=%s errno=%s retries=%d next_retry_at=%s "
                    "shutdown_interrupted=%s reason=%s",
                    outcome,
                    ctx.file_id,
                    ctx.process_id,
                    current_step_name or "UNKNOWN",
                    current_attempt_id,
                    error_class,
                    err_errno,
                    total_retries,
                    next_retry_at,
                    self.shutdown_event.is_set(),
                    err_text[:500],
                )
            if is_network_err and not self.shutdown_event.is_set():
                if ctx.ftp_client is not None:
                    with contextlib.suppress(Exception):
                        ctx.ftp_client.close()
                self.network_circuit_breaker.record_network_failure()
            if outcome == "HOLD":
                self._emit_hold_alerts(ctx, err_text)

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

            # Defensive finally failure-mark + lock release if finalization failed
            if not finalized and outcome != "LOCK_LOST":
                try:
                    with self.db.connection() as conn:
                        cur = conn.cursor()
                        try:
                            self.lock_manager.assert_fenced(conn, ctx.fencing_token)
                            apply_process_failure_in_tx(
                                cur,
                                process_id=ctx.process_id,
                                file_id=ctx.file_id,
                                run_id=ctx.run_id,
                                error_message="Worker finalization failed unexpectedly",
                                backoff_base=self.app_cfg.orch.backoff_base,
                                backoff_cap=self.app_cfg.orch.backoff_cap,
                            )
                            self.lock_manager.release_lock(conn, ctx.fencing_token)
                        finally:
                            cur.close()
                        conn.commit()
                except Exception as fin_exc:
                    logger.warning(
                        "Defensive finalization failed for file_id=%s process_id=%s: %s",
                        ctx.file_id,
                        ctx.process_id,
                        fin_exc,
                        exc_info=True,
                    )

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

    # Inspect extracted files by actual content and route non-ONIX files to archive+SKIPPED.
    def _detect_and_route_extracted_content(self, ctx: StepContext) -> None:
        def _load_items(conn: Any) -> list[tuple[int, str, str, str, int, str]]:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                cur.execute(
                    f"SELECT ITEM_ID, NAME, KIND, PATH, SIZE, COALESCE(CHECKSUM, '') "
                    f"FROM {TAB_FILE_ITEMS} "
                    "WHERE FILE_ID = %s AND KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER') "
                    "ORDER BY ITEM_ID ASC",
                    (ctx.file_id,),
                )
                return [
                    (int(r[0]), str(r[1]), str(r[2]), str(r[3]), int(r[4] or 0), str(r[5]))
                    for r in cur.fetchall()
                ]
            finally:
                cur.close()

        items = self.db.run_with_retry(_load_items, operation_name="load_items_for_content_detect")
        if not items:
            return

        extracted_base = self.app_cfg.storage.extracted_dir / str(ctx.file_id)
        valid_items: list[tuple[int, str, str]] = []
        invalid_items: list[tuple[int, str, str, str]] = []
        reclassified_items: list[tuple[str, int]] = []
        new_xml_items: list[tuple[str, str, int, str]] = []
        has_tsv_item = False
        onix_extensions = (".add", ".upd", ".del", ".xml", ".onix")
        dd_format = self.app_cfg.components.dd_file_format
        dd_patterns = self.app_cfg.components.dd_file_patterns
        upd_patterns = self.app_cfg.components.upd_file_patterns

        for item_id, item_name, item_kind, rel_path, item_size, item_checksum in items:
            item_path = extracted_base / rel_path
            if item_kind == "DD":
                if not item_path.is_file() or item_path.stat().st_size == 0:
                    raise NonRetryableError(f"DD item {item_name!r} is missing or empty")
                if dd_format == "text":
                    valid_items.append((item_id, item_name, "DD text"))
                    continue
                if dd_format == "auto":
                    with item_path.open("rb") as fh:
                        prefix = fh.read(4096)
                    enc, bom_len = _detect_bom_encoding(prefix)
                    decoded = prefix[bom_len:].decode(enc, errors="ignore").lstrip()
                    if not decoded.startswith("<"):
                        valid_items.append((item_id, item_name, "DD text"))
                        continue
                # DD XML is validated separately from ONIX ADD/UPD (Header/Product not forced)
                dd_res = detect_onix_xml_file(item_path)
                if dd_res.is_valid_onix_xml:
                    valid_items.append((item_id, item_name, f"DD XML ({dd_res.reason})"))
                else:
                    raise NonRetryableError(f"Invalid DD XML {item_name!r}: {dd_res.reason}")
                continue

            target_kind, res = classify_item_with_content(
                item_path,
                rel_path=rel_path,
                dd_patterns=dd_patterns,
                upd_patterns=upd_patterns,
                require_onix_header_and_products=True,
            )
            is_onix_ext = item_name.lower().endswith(onix_extensions)
            if res.content_type == "ONIX_XML":
                if target_kind != item_kind:
                    reclassified_items.append((target_kind, item_id))
                    if target_kind == "XML":
                        new_xml_items.append((item_name, str(item_path), item_size, item_checksum))
                valid_items.append((item_id, item_name, f"ONIX_XML -> ONIX_ENGINE ({res.reason})"))
            elif res.content_type == "CODE_TABLE":
                has_tsv_item = True
                tsv_reason = (
                    f"{SKIPPED_NON_XML_FORMAT}: File {item_name!r} contains TSV data "
                    "and is not a valid XML file"
                )
                invalid_items.append((item_id, item_name, SKIPPED_NON_XML_FORMAT, tsv_reason))
            else:
                if res.content_type == "INVALID_XML" and (
                    is_onix_ext or item_kind in {"ADD", "XML", "UPD"}
                ):
                    raise NonRetryableError(res.reason)
                if (
                    is_onix_ext
                    and res.status_code == SKIPPED_UNEXPECTED_XML_ROOT
                    and (res.local_root or "").lower() == "html"
                ):
                    raise NonRetryableError(
                        f"HTML error page detected in ONIX file {item_name!r}: {res.reason}"
                    )
                if (
                    is_onix_ext
                    and res.status_code == SKIPPED_NON_XML_FORMAT
                    and (res.is_empty or res.is_binary)
                ):
                    raise NonRetryableError(
                        f"Empty or binary content in ONIX file {item_name!r}: {res.reason}"
                    )
                invalid_items.append((item_id, item_name, res.status_code, res.reason))

        def _apply_reclassifications(cur: Any) -> None:
            if reclassified_items:
                cur.executemany(
                    f"UPDATE {TAB_FILE_ITEMS} SET KIND = %s WHERE ITEM_ID = %s",
                    reclassified_items,
                )
            if new_xml_items:
                cur.execute(
                    f"SELECT PATH FROM {TAB_FILE_ITEMS} "
                    "WHERE FILE_ID = %s AND KIND = 'EXTRACTED_XML'",
                    (ctx.file_id,),
                )
                existing_paths = {str(r[0]) for r in cur.fetchall()}
                missing_xml = [
                    (ctx.file_id, nm, path_str, sz, chk)
                    for nm, path_str, sz, chk in new_xml_items
                    if path_str not in existing_paths
                ]
                if missing_xml:
                    cur.executemany(
                        f"INSERT INTO {TAB_FILE_ITEMS} "
                        "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, "
                        "CHECKSUM, STATUS, CREATED_AT) "
                        "VALUES (%s, 'EXTRACTED_XML', %s, %s, NULL, %s, %s, NULL, UTC_TIMESTAMP())",
                        missing_xml,
                    )

        if not invalid_items:
            summary_msg = ", ".join(f"{name}({msg})" for _, name, msg in valid_items)

            def _rec_valid(conn: Any, _msg: str = summary_msg) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    _apply_reclassifications(cur)
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type="STEP_SUCCESS",
                        event_message=f"CONTENT_DETECT_ONIX_XML: {_msg}"[:4000],
                    )
                finally:
                    cur.close()

            self.db.run_with_retry(_rec_valid, operation_name="record_content_detect_valid")
            return

        if valid_items:
            for _item_id, item_name, code, reason in invalid_items:
                if item_name.lower().endswith(onix_extensions) and code != SKIPPED_NON_XML_FORMAT:
                    raise NonRetryableError(reason)

            if not has_tsv_item:
                # Mixed ZIP without TSV: process valid routed ONIX items, exclude companion noise.
                def _mark_mixed_non_onix(conn: Any) -> None:
                    cur = conn.cursor()
                    try:
                        ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                        _apply_reclassifications(cur)
                        cur.executemany(
                            f"UPDATE {TAB_FILE_ITEMS} SET KIND = 'OTHER', ERROR_MSG = %s "
                            "WHERE ITEM_ID = %s",
                            [(reason[:4000], item_id) for item_id, _, _, reason in invalid_items],
                        )
                        cur.executemany(
                            f"INSERT INTO {TAB_FILE_HISTORY} "
                            "(FILE_ID, RUN_ID, KIND, NAME, STARTED_AT, MESSAGE) "
                            "VALUES (%s, %s, 'EVENT', 'STEP_SKIPPED', UTC_TIMESTAMP(), %s)",
                            [
                                (ctx.file_id, ctx.run_id, reason[:4000])
                                for _item_id, _iname, _code, reason in invalid_items
                            ],
                        )
                    finally:
                        cur.close()

                self.db.run_with_retry(
                    _mark_mixed_non_onix, operation_name="mark_mixed_non_onix_items"
                )
                return

        # All items unsupported OR ZIP contains TSV (including mixed TSV+XML) -> skip entire ZIP.
        def _mark_all_invalid(conn: Any) -> None:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                _apply_reclassifications(cur)
                cur.executemany(
                    f"UPDATE {TAB_FILE_ITEMS} SET KIND = 'OTHER', ERROR_MSG = %s "
                    "WHERE ITEM_ID = %s",
                    [(reason[:4000], item_id) for item_id, _, _, reason in invalid_items],
                )
            finally:
                cur.close()

        self.db.run_with_retry(_mark_all_invalid, operation_name="mark_all_invalid_items")
        combined_reason = "; ".join(dict.fromkeys(r for _, _, _, r in invalid_items))[:4000]
        self._archive_and_skip_unsupported(
            ctx,
            reason=combined_reason,
            event_type="STEP_SKIPPED",
            unexpected=False if has_tsv_item else None,
        )

    # Archive an unsupported/non-ONIX downloaded file and skip remaining ONIX pipeline steps.
    def _archive_and_skip_unsupported(
        self,
        ctx: StepContext,
        *,
        reason: str = UNSUPPORTED_FILE_TYPE_REASON,
        event_type: str = "STEP_SKIPPED",
        unexpected: bool | None = None,
    ) -> None:
        archived_path = self._archive_local_zip(ctx)
        if archived_path is not None:

            def _record_archived_source(conn: Any, _arch: Path = archived_path) -> None:
                cur = conn.cursor()
                try:
                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                    cur.execute(
                        f"UPDATE {TAB_FILE_ITEMS} SET PATH = %s "
                        "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP'",
                        (str(_arch), ctx.file_id),
                    )
                    if cur.rowcount == 0:
                        cur.execute(
                            f"INSERT INTO {TAB_FILE_ITEMS} "
                            "(FILE_ID, KIND, NAME, PATH, SIZE, CHECKSUM, STATUS) "
                            "VALUES (%s, 'SOURCE_ZIP', %s, %s, %s, %s, NULL)",
                            (
                                ctx.file_id,
                                _arch.name,
                                str(_arch),
                                _arch.stat().st_size,
                                ctx.source_zip_checksum,
                            ),
                        )
                finally:
                    cur.close()

            self.db.run_with_retry(
                _record_archived_source, operation_name="record_excluded_archive"
            )
        if self.app_cfg.ops.remote_action != "none" and self.app_cfg.ops.remote_action_on_skipped:
            self._apply_excluded_remote_action(ctx)
        is_unexpected = (
            unexpected
            if unexpected is not None
            else reason.startswith(("SKIPPED_MALFORMED_XML", "SKIPPED_UNEXPECTED_XML_ROOT"))
        )
        if is_unexpected:
            send_alert_webhook(
                self.app_cfg.ops.alert_webhook_url,
                event_type="UNEXPECTED_SKIPPED",
                file_id=ctx.file_id,
                file_name=ctx.remote_file_name,
                error_summary=reason,
                dedupe_key=f"UNEXPECTED_SKIPPED:{ctx.file_id}",
                db=self.db,
            )
            send_event_alert_email(
                self.app_cfg.email,
                event_type="UNEXPECTED_SKIPPED",
                file_id=ctx.file_id,
                file_name=ctx.remote_file_name,
                error_summary=reason,
                dedupe_key=f"UNEXPECTED_SKIPPED:{ctx.file_id}",
                db=self.db,
            )
        raise SkipProcessOutcome(
            reason=reason,
            event_type=event_type,
            registry_status="DOWNLOADED",
        )

    # Execute configured FTP remote action for an excluded file idempotently.
    def _apply_excluded_remote_action(self, ctx: StepContext) -> None:
        action = self.app_cfg.ops.remote_action

        def _already_done(conn: Any) -> bool:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                cur.execute(
                    f"SELECT 1 FROM {TAB_FILE_HISTORY} "
                    "WHERE FILE_ID = %s AND KIND = 'EVENT' AND NAME = 'STEP_SUCCESS' "
                    "AND MESSAGE LIKE 'REMOTE_ACTION_DONE:%' LIMIT 1",
                    (ctx.file_id,),
                )
                return cur.fetchone() is not None
            finally:
                cur.close()

        if self.db.run_with_retry(_already_done, operation_name="check_excluded_remote_action"):
            return

        if ctx.ftp_client is None:
            raise RetryableError(f"FTP client unavailable for REMOTE_ACTION={action}")

        try:
            ctx.ftp_client.ensure_connected()
            if not self._verify_remote_unchanged_before_action(ctx, action=action):
                return
            ctx.ftp_client.apply_remote_action(
                ctx.remote_file_path,
                action=action,
                archive_dir=self.app_cfg.ops.remote_archive_dir,
            )
        except (ftplib.error_perm, FileNotFoundError) as exc:
            if not self._is_excluded_remote_action_already_applied(ctx, action):
                raise RetryableError(
                    f"Remote action {action!r} failed for {ctx.remote_file_path!r}: {exc}"
                ) from exc
        except Exception as exc:
            raise RetryableError(
                f"Remote action {action!r} failed for {ctx.remote_file_path!r}: {exc}"
            ) from exc

        def _record_done(conn: Any) -> None:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                record_event(
                    cur,
                    file_id=ctx.file_id,
                    process_id=ctx.process_id,
                    run_id=ctx.run_id,
                    event_type="STEP_SUCCESS",
                    event_message=f"REMOTE_ACTION_DONE:{action}:{ctx.remote_file_path}"[:4000],
                )
            finally:
                cur.close()

        self.db.run_with_retry(_record_done, operation_name="record_excluded_remote_action")

    # Confirm whether a prior crashed attempt already completed the FTP move/delete.
    def _is_excluded_remote_action_already_applied(self, ctx: StepContext, action: str) -> bool:
        if ctx.ftp_client is None:
            return False
        try:
            if ctx.ftp_client.stat_file(ctx.remote_file_path) is not None:
                return False
            if action == "delete":
                return True
            if action == "move":
                dest = posixpath.join(
                    self.app_cfg.ops.remote_archive_dir,
                    posixpath.basename(ctx.remote_file_path),
                )
                return ctx.ftp_client.stat_file(dest) is not None
        except Exception:
            return False
        return False

    # Archive local ZIP collision-safely and verify destination exists.
    def _archive_local_zip(self, ctx: StepContext, *, verify_fencing: bool = True) -> Path | None:
        if ctx.local_zip_path is None:
            return None
        if verify_fencing:
            self.db.run_with_retry(
                lambda conn: ctx.lock_manager.assert_fenced(conn, ctx.fencing_token),
                operation_name="assert_fenced_before_archive",
            )
        archive_dir = self.app_cfg.storage.archive_dir
        archive_dir.mkdir(parents=True, exist_ok=True)
        src = ctx.local_zip_path
        if src.parent.resolve() == archive_dir.resolve() and src.is_file():
            return src
        if not src.exists():
            verified_archived = _find_verified_archive_zip(ctx)
            if verified_archived is not None:
                ctx.local_zip_path = verified_archived
                return verified_archived
            raise RetryableError(f"Downloaded ZIP missing before archival: {src}")
        dest = archive_dir / src.name
        if dest.exists():
            dest = archive_dir / f"{src.stem}__{uuid.uuid4().hex[:8]}{src.suffix}"
        shutil.move(str(src), str(dest))
        if not dest.is_file():
            raise RetryableError(f"Archive verification failed; file missing at {dest}")
        ctx.local_zip_path = dest
        return dest

    # Post success housekeeping.
    def _post_success_housekeeping(
        self, ctx: StepContext, *, already_archived: bool = False
    ) -> None:
        errors: list[str] = []
        if not already_archived and ctx.local_zip_path is not None and ctx.local_zip_path.exists():
            try:
                self._archive_local_zip(ctx, verify_fencing=False)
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
                if self._verify_remote_unchanged_before_action(
                    ctx, action=self.app_cfg.ops.remote_action
                ):
                    ctx.ftp_client.apply_remote_action(
                        ctx.remote_file_path,
                        action=self.app_cfg.ops.remote_action,
                        archive_dir=self.app_cfg.ops.remote_archive_dir,
                    )
            except Exception as exc:
                errors.append(f"remote action failed: {exc}")

        if errors:
            raise RuntimeError("; ".join(errors))

    def _verify_remote_unchanged_before_action(self, ctx: StepContext, *, action: str) -> bool:
        """Verify remote file size and mtime match registry before delete/move (B4)."""
        assert ctx.ftp_client is not None

        def _load_reg(conn: Any) -> tuple[int, Any]:
            cur = conn.cursor()
            try:
                cur.execute(
                    f"SELECT FILE_SIZE, REMOTE_MTIME FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
                    (ctx.file_id,),
                )
                row = cur.fetchone()
                if row is None:
                    return ctx.expected_file_size, None
                return int(row[0]), row[1]
            finally:
                cur.close()

        reg_size, reg_mtime = self.db.run_with_retry(
            _load_reg, operation_name="load_reg_for_remote"
        )
        remote_stat = ctx.ftp_client.stat_file(ctx.remote_file_path)
        remote_mtime_naive = (
            remote_stat.modified_at.astimezone(UTC).replace(tzinfo=None, microsecond=0)
            if remote_stat is not None and remote_stat.modified_at is not None
            else None
        )
        if remote_stat is None or remote_stat.size != reg_size or remote_mtime_naive != reg_mtime:
            detail = (
                f"Skipped REMOTE_ACTION={action} for {ctx.remote_file_path}: "
                f"remote changed or missing (reg={reg_size}/{reg_mtime}, "
                f"remote={remote_stat.size if remote_stat else None}/{remote_mtime_naive})"
            )
            logger.warning(detail)

            def _rec_skip(conn: Any) -> None:
                cur = conn.cursor()
                try:
                    record_event(
                        cur,
                        file_id=ctx.file_id,
                        process_id=ctx.process_id,
                        run_id=ctx.run_id,
                        event_type="REMOTE_ACTION_SKIPPED_CHANGED",
                        event_message=detail[:4000],
                    )
                finally:
                    cur.close()

            with contextlib.suppress(Exception):
                self.db.run_with_retry(_rec_skip, operation_name="record_remote_action_skipped")
            send_alert_webhook(
                self.app_cfg.ops.alert_webhook_url,
                event_type="REMOTE_ACTION_SKIPPED_CHANGED",
                file_id=ctx.file_id,
                file_name=ctx.remote_file_name,
                error_summary=detail,
                dedupe_key=f"REMOTE_ACTION_SKIPPED:{ctx.file_id}",
                db=self.db,
            )
            return False
        return True

    # Process eligible queued files under the global lock without scanning FTP.
    def process_queued_files(
        self,
        *,
        run_id: int | None = None,
        ftp_client: FtpClient | None = None,
        on_progress: Callable[[], None] | None = None,
    ) -> tuple[int, bool]:
        """Process eligible queued files up to MAX_FILES_PER_RUN without scanning FTP."""
        allowed, remaining = self.network_circuit_breaker.check_ready()
        if not allowed:
            logger.debug(
                "Skipping queued file batch while network circuit breaker is OPEN (%.1fs left)",
                remaining,
            )
            return 0, False

        processed = 0
        interrupted = False
        while processed < self.app_cfg.ops.max_files_per_run:
            if self.shutdown_event.is_set():
                interrupted = True
                break
            allowed, remaining = self.network_circuit_breaker.check_ready()
            if not allowed:
                logger.warning(
                    "Pausing queued batch: network circuit breaker OPEN (cooldown %.1fs)",
                    remaining,
                )
                break
            acq = self.lock_manager.acquire_and_pick(run_id=run_id)
            if acq is None:
                break
            outcome = self.process_acquired_file(acq, run_id=run_id, ftp_client=ftp_client)
            processed += 1
            if on_progress is not None:
                with contextlib.suppress(Exception):
                    on_progress()
            if outcome == "INTERRUPTED" or self.shutdown_event.is_set():
                interrupted = True
                break
        return processed, interrupted

    # Scan FTP once and process eligible files until queue empty or MAX_FILES_PER_RUN.
    def run_once(self, *, run_id: int, run_reference: str) -> RunSummary:
        """Scan FTP once and process eligible files until queue empty or MAX_FILES_PER_RUN."""
        set_log_context(run_reference=run_reference, file_id=None, process_id=None)
        try:
            ftp_client = FtpClient(
                self.app_cfg.ftp,
                alert_webhook_url=self.app_cfg.ops.alert_webhook_url,
                email_cfg=self.app_cfg.email,
                db=self.db,
            )
            with ftp_client:
                scan_res = scan_and_register(
                    self.db,
                    ftp_client,
                    run_id=run_id,
                    orch_cfg=self.app_cfg.orch,
                    ftp_clock_offset_seconds=self.app_cfg.ftp.clock_offset_seconds,
                    ftp_scan_max_seconds=self.app_cfg.ftp.scan_max_seconds,
                    ftp_warn_file_count=self.app_cfg.ftp.warn_file_count,
                    continue_on_registration_error=True,
                    ftp_clock_offset_auto=self.app_cfg.ftp.clock_offset_auto,
                    ftp_allowed_extensions=self.app_cfg.ftp.allowed_extensions,
                    email_cfg=self.app_cfg.email,
                )
                if isinstance(getattr(scan_res, "newly_registered", None), int) and isinstance(
                    getattr(scan_res, "already_registered", None), int
                ):
                    with contextlib.suppress(Exception):
                        record_scan_completed(
                            self.db,
                            run_id=run_id,
                            files_discovered=(
                                scan_res.newly_registered + scan_res.already_registered
                            ),
                            files_queued=scan_res.newly_registered,
                        )
                self.network_circuit_breaker.record_success()

                _, interrupted = self.process_queued_files(
                    run_id=run_id,
                    ftp_client=ftp_client,
                )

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
    def _handle(_signum: int, _frame: Any) -> None:
        # Only set the shutdown event in the signal handler; never acquire locks or abort here.
        worker.shutdown_event.set()

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, _handle)
