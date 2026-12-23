"""CLI entry points for ONIX FTP Automation."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import shutil
import sys
import threading
import time
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

from onix_automation.adapters.base import load_adapter
from onix_automation.cleanup import run_cleanup
from onix_automation.config import AppConfig, DbConfig, load_env, validate_storage_writable
from onix_automation.db import DatabaseManager
from onix_automation.email_notifier import validate_internal_sender_config
from onix_automation.errors import ConfigError, NetworkRetryableError, RetryableError
from onix_automation.events import LogContextFilter, record_event
from onix_automation.file_scheduler import find_newer_completed_file
from onix_automation.ftp_client import FtpClient
from onix_automation.init_db import SchemaInitError, init_database
from onix_automation.scanner import create_automation_run
from onix_automation.scheduler import ScheduledFtpScanner
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
)
from onix_automation.worker import (
    NetworkCircuitBreaker,
    Worker,
    cleanup_orphaned_runs,
    install_signal_handlers,
)

logger = logging.getLogger(__name__)
_PROCESS_START_MONO = time.monotonic()


class _JsonFormatter(logging.Formatter):
    # Format.	Log ko JSON format mein convert karna
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "run_reference": getattr(record, "run_reference", None),
            "file_id": getattr(record, "file_id", None),
            "process_id": getattr(record, "process_id", None),
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload)


# Configure root logging with console + rotating file handler. Logging setup karna
def configure_logging(log_dir: Path, level: str, fmt: str) -> None:
    """Configure root logging with console + rotating file handler."""
    log_dir.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger()
    root.setLevel(getattr(logging, level, logging.INFO))
    for existing in list(root.handlers):
        root.removeHandler(existing)
        with contextlib.suppress(Exception):
            existing.close()

    ctx_filter = LogContextFilter()
    formatter: logging.Formatter
    if fmt == "json":
        formatter = _JsonFormatter()
    else:
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s "
            "[run=%(run_reference)s file=%(file_id)s proc=%(process_id)s]: %(message)s"
        )

    console = logging.StreamHandler()
    console.setFormatter(formatter)
    console.addFilter(ctx_filter)
    root.addHandler(console)

    rotating = RotatingFileHandler(
        log_dir / "automation.log",
        maxBytes=5 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    rotating.setFormatter(formatter)
    rotating.addFilter(ctx_filter)
    root.addHandler(rotating)


# Requeue a file ONLY if process_status='HOLD'.
def requeue_hold_file(
    app_cfg: AppConfig,
    db: DatabaseManager,
    *,
    file_id: int,
    from_download: bool,
) -> bool:
    """Requeue a file ONLY if process_status='HOLD'. Returns True if updated."""

    # Run this database operation inside a retryable transaction.Database transaction execute karna
    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT STATUS FROM {TAB_FTP_FILES} WHERE FILE_ID = %s FOR UPDATE",
                (file_id,),
            )
            row = cur.fetchone()
            if row is None or str(row[0]) != "HOLD":
                return False

            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET STATUS = 'SCHEDULED', RETRIES = 0, NETWORK_RETRIES = 0, "
                "RETRY_AT = NULL, ERROR_MSG = NULL, "
                "CHECKSUM = IF(%s, NULL, CHECKSUM), "
                "FILE_STATUS = IF(%s OR CHECKSUM IS NULL, 'SCHEDULED', 'DOWNLOADED') "
                "WHERE FILE_ID = %s AND STATUS = 'HOLD'",
                (from_download, from_download, file_id),
            )
            if cur.rowcount != 1:
                return False

            process_id = file_id

            record_event(
                cur,
                file_id=file_id,
                process_id=process_id,
                event_type="REQUEUED",
                event_message=(
                    "Requeued by operator (--from-download)"
                    if from_download
                    else "Requeued by operator"
                ),
            )
            return True
        finally:
            cur.close()

    updated = db.run_with_retry(_op, operation_name="requeue_hold_file")
    if updated and from_download:
        # Delete local artifacts ONLY after the DB transaction commits so a failed
        # commit can never leave the DB pointing at missing local files.
        for p in app_cfg.storage.download_dir.glob(f"{file_id}_*"):
            try:
                p.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning("Requeue local cleanup failed removing %s: %s", p, exc)
        ext_dir = app_cfg.storage.extracted_dir / str(file_id)
        if ext_dir.exists():
            try:
                shutil.rmtree(ext_dir)
            except OSError as exc:
                logger.warning("Requeue local cleanup failed removing %s: %s", ext_dir, exc)
    return updated


def reprocess_completed_file(
    app_cfg: AppConfig,
    db: DatabaseManager,
    *,
    file_id: int,
    reason: str,
    allow_older: bool = False,
) -> bool:
    """Safely schedule an already COMPLETED file for full reprocessing.

    - Requires non-empty reason and records a REPROCESSED audit event.
    - Refuses to proceed if ONIX_GLOBAL_LOCK is currently held for this file_id.
    - Clears CHECKSUM (keeping NOT NULL UNIQUE DEDUPE_KEY) so all steps re-run cleanly.
    - Resets non-LOG/SOURCE_ZIP item rows so all steps and items run fresh.
    - Restores archived ZIP into download_dir after DB commit when present.
    """
    clean_reason = reason.strip()
    if not clean_reason:
        raise ValueError("reprocess requires a non-empty --reason")

    restored_archive_name: str | None = None

    def _op(conn: Any) -> bool:
        nonlocal restored_archive_name
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT STATUS, FILE_ID FROM {TAB_APP_LOCKS} WHERE LOCK_NAME = %s FOR UPDATE",
                ("ONIX_GLOBAL_LOCK",),
            )
            lock_row = cur.fetchone()
            if (
                lock_row is not None
                and str(lock_row[0]) == "LOCKED"
                and lock_row[1] is not None
                and int(lock_row[1]) == file_id
            ):
                return False

            cur.execute(
                f"SELECT STATUS, SUBSTRING_INDEX(FILE_PATH, '/', -1) "
                f"FROM {TAB_FTP_FILES} WHERE FILE_ID = %s FOR UPDATE",
                (file_id,),
            )
            row = cur.fetchone()
            if row is None or str(row[0]) != "COMPLETED":
                return False

            if not allow_older:
                key_mode = getattr(getattr(app_cfg, "orch", None), "ordering_key_mode", "date_seq")
                newer = find_newer_completed_file(cur, file_id, key_mode=key_mode)
                if newer is not None:
                    newer_fid, newer_name = newer
                    logger.warning(
                        "Refusing to reprocess older file_id=%s because newer file_id=%s (%s) "
                        "is already COMPLETED; pass --allow-older to override",
                        file_id,
                        newer_fid,
                        newer_name,
                    )
                    return False

            file_name = str(row[1])
            archive_path = app_cfg.storage.archive_dir / f"{file_id}_{file_name}"
            if archive_path.is_file():
                restored_archive_name = archive_path.name

            # Remove prior extracted/item/report rows so every item is re-extracted
            # and re-processed fresh (including items previously marked COMPLETED).
            cur.execute(
                f"DELETE FROM {TAB_FILE_ITEMS} "
                "WHERE FILE_ID = %s AND KIND NOT IN ('SOURCE_ZIP', 'LOG')",
                (file_id,),
            )

            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET STATUS = 'SCHEDULED', FILE_STATUS = 'SCHEDULED', STEP = NULL, "
                "RETRIES = 0, NETWORK_RETRIES = 0, RETRY_AT = NULL, ERROR_MSG = NULL, "
                "CHECKSUM = NULL, COMPLETED_AT = NULL "
                "WHERE FILE_ID = %s AND STATUS = 'COMPLETED'",
                (file_id,),
            )
            if cur.rowcount != 1:
                return False

            record_event(
                cur,
                file_id=file_id,
                process_id=file_id,
                event_type="REQUEUED",
                event_message=f"Reprocessed by operator: {clean_reason}",
            )
            return True
        finally:
            cur.close()

    updated = db.run_with_retry(_op, operation_name="reprocess_completed_file")
    if updated and restored_archive_name is not None:
        src = app_cfg.storage.archive_dir / restored_archive_name
        dst = app_cfg.storage.download_dir / restored_archive_name
        try:
            app_cfg.storage.download_dir.mkdir(parents=True, exist_ok=True)
            if src.is_file() and not dst.exists():
                shutil.copy2(str(src), str(dst))
        except OSError as exc:
            logger.warning("Could not restore archived ZIP %s to %s: %s", src, dst, exc)
    return updated


# Skip a HOLD file permanently ONLY if process_status='HOLD'.HOLD file ko permanently skip karna
def skip_hold_file(
    db: DatabaseManager,
    *,
    file_id: int,
    reason: str,
) -> bool:
    """Skip a HOLD or FAILED (retry-wait) file permanently."""

    # Run this database operation inside a retryable transaction.
    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET STATUS = 'SKIPPED', COMPLETED_AT = UTC_TIMESTAMP(), "
                "RETRY_AT = NULL, ERROR_MSG = %s "
                "WHERE FILE_ID = %s AND STATUS IN ('HOLD', 'FAILED')",
                (reason, file_id),
            )
            if cur.rowcount != 1:
                return False
            process_id = file_id
            record_event(
                cur,
                file_id=file_id,
                process_id=process_id,
                event_type="SKIPPED_BY_OPERATOR",
                event_message=reason,
            )
            return True
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="skip_hold_file")


# Automation ki current status report lena
def get_status_snapshot(
    db: DatabaseManager,
    *,
    lease_timeout_seconds: int = 300,
) -> dict[str, Any]:
    """Read-only status summary (active file, queue length, HOLD files, last run, health)."""
    stuck_threshold = max(2 * lease_timeout_seconds, 900)
    with db.connection() as conn:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT al.STATUS, al.WORKER_ID, al.FENCE_TOKEN, "
                "ff.FILE_ID, SUBSTRING_INDEX(ff.FILE_PATH, '/', -1), ff.STEP "
                f"FROM {TAB_APP_LOCKS} al "
                f"LEFT JOIN {TAB_FTP_FILES} ff ON ff.FILE_ID = al.FILE_ID "
                "WHERE al.LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
            lock_row = cur.fetchone()
            cur.execute(
                "SELECT COUNT(*), TIMESTAMPDIFF(SECOND, MIN(FOUND_AT), UTC_TIMESTAMP()) "
                f"FROM {TAB_FTP_FILES} "
                "WHERE STATUS IN ('SCHEDULED', 'FAILED')"
            )
            q_row = cur.fetchone()
            queue_len = int(q_row[0]) if q_row else 0
            oldest_queued_age_seconds = int(q_row[1]) if q_row and q_row[1] is not None else None
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_SCAN} "
                "WHERE STATUS = 'RUNNING' "
                "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                "AND STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)",
                (stuck_threshold,),
            )
            stuck_running_runs = int(cur.fetchone()[0])
            cur.execute(f"SELECT MAX(COMPLETED_AT) FROM {TAB_FTP_FILES} WHERE STATUS = 'COMPLETED'")
            last_completed_row = cur.fetchone()
            last_completed_at = (
                str(last_completed_row[0])
                if last_completed_row and last_completed_row[0] is not None
                else None
            )
            cur.execute(
                "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1), ERROR_MSG "
                f"FROM {TAB_FTP_FILES} "
                "WHERE STATUS = 'HOLD' ORDER BY FILE_ID ASC"
            )
            hold_files = [
                {"file_id": r[0], "file_name": r[1], "error": r[2]} for r in cur.fetchall()
            ]
            cur.execute(
                "SELECT RUN_ID, STATUS, STARTED_AT, COMPLETED_AT, "
                "DISCOVERED, SCHEDULED_COUNT, CLOCK_SKEW, SLOT_DATE "
                f"FROM {TAB_SCAN} "
                "WHERE COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                "ORDER BY RUN_ID DESC LIMIT 1"
            )
            lr = cur.fetchone()
            ftp_clock_skew_suspected = bool(lr and lr[6] and int(lr[6]) > 0)
            last_run = None
            if lr:
                lr_id = int(lr[0])
                lr_ref = f"SCAN-{lr_id}" if lr[7] is not None else f"RUN-{lr_id}"
                cur.execute(
                    "SELECT "
                    "COALESCE(SUM(CASE WHEN STATUS = 'COMPLETED' THEN 1 ELSE 0 END), 0), "
                    "COALESCE(SUM(CASE WHEN STATUS IN ('FAILED', 'HOLD') THEN 1 ELSE 0 END), 0) "
                    f"FROM {TAB_FTP_FILES} WHERE RUN_ID = %s",
                    (lr_id,),
                )
                agg_row = cur.fetchone()
                reg_completed = int(agg_row[0]) if agg_row else 0
                reg_failed = int(agg_row[1]) if agg_row else 0
                cur.execute(
                    "SELECT COALESCE("
                    "  SUM(CASE WHEN has_fail = 1 AND has_done = 0 THEN 1 ELSE 0 END), 0"
                    ") "
                    "FROM ("
                    "  SELECT FILE_ID, "
                    "    MAX(CASE WHEN NAME IN ('RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST') "
                    "        THEN 1 ELSE 0 END) AS has_fail, "
                    "    MAX(CASE WHEN NAME IN ('COMPLETED', 'DUPLICATE_SKIPPED', 'SUPERSEDED') "
                    "        THEN 1 ELSE 0 END) AS has_done "
                    f"  FROM {TAB_FILE_HISTORY} "
                    "  WHERE RUN_ID = %s AND KIND = 'EVENT' AND FILE_ID IS NOT NULL "
                    "  GROUP BY FILE_ID"
                    ") per_file",
                    (lr_id,),
                )
                hist_failed = int(cur.fetchone()[0])
                last_run = {
                    "run_reference": lr_ref,
                    "run_status": lr[1],
                    "started_at": str(lr[2]),
                    "completed_at": str(lr[3]) if lr[3] else None,
                    "files_discovered": lr[4],
                    "files_queued": lr[5],
                    "files_completed": reg_completed,
                    "files_failed": max(reg_failed, hist_failed),
                }
            return {
                "active_lock": {
                    "status": lock_row[0] if lock_row else None,
                    "worker_id": lock_row[1] if lock_row else None,
                    "fencing_token": lock_row[2] if lock_row else None,
                    "file_id": lock_row[3] if lock_row else None,
                    "file_name": lock_row[4] if lock_row else None,
                    "current_step": lock_row[5] if lock_row else None,
                },
                "queue_length": queue_len,
                "oldest_queued_age_seconds": oldest_queued_age_seconds,
                "stuck_running_runs": stuck_running_runs,
                "ftp_clock_skew_suspected": ftp_clock_skew_suspected,
                "last_completed_at": last_completed_at,
                "hold_files": hold_files,
                "last_run": last_run,
            }
        finally:
            cur.close()


def _daemon_state_path(app_cfg: AppConfig) -> Path | None:
    storage = getattr(app_cfg, "storage", None)
    log_dir = getattr(storage, "log_dir", None)
    if isinstance(log_dir, Path):
        return log_dir / "daemon_state.json"
    return None


def write_daemon_lifecycle_state(
    app_cfg: AppConfig,
    *,
    state: str,
    reason: str | None = None,
) -> Path | None:
    """Persist atomic daemon lifecycle marker (running | stopped_gracefully) in LOG_DIR."""
    state_path = _daemon_state_path(app_cfg)
    if state_path is None:
        return None
    payload = {
        "state": state,
        "pid": os.getpid(),
        "reason": reason,
        "updated_at_utc": datetime.now(UTC).isoformat(),
    }
    try:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = state_path.with_name(
            f".{state_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        tmp_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
        os.replace(tmp_path, state_path)
        return state_path
    except Exception:
        return None


def read_daemon_lifecycle_state(app_cfg: AppConfig) -> dict[str, Any] | None:
    """Read persisted daemon lifecycle state marker if present and valid JSON."""
    state_path = _daemon_state_path(app_cfg)
    if state_path is None or not state_path.is_file():
        return None
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except Exception:
        return None


# Read-only healthcheck returning (exit_code, json_payload).
def evaluate_healthcheck(app_cfg: AppConfig, db: DatabaseManager) -> tuple[int, dict[str, Any]]:
    """Read-only healthcheck returning (exit_code, json_payload).

    0 = ok/stopped, 1 = warning, 2 = critical.
    """
    criticals: list[str] = []
    warnings: list[str] = []
    stopped_gracefully = False
    daemon_state = read_daemon_lifecycle_state(app_cfg)

    try:
        with db.connection() as conn:
            cur = conn.cursor()
            try:
                # 1. Stale lock beyond lease (configured LEASE_TIMEOUT_SECONDS is source of truth)
                cur.execute(
                    f"SELECT WORKER_ID, FILE_ID FROM {TAB_APP_LOCKS} "
                    "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK' AND STATUS = 'LOCKED' "
                    "AND COALESCE(HEARTBEAT_AT, LOCKED_AT) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)",
                    (app_cfg.orch.lease_timeout_seconds,),
                )
                if cur.fetchone() is not None:
                    criticals.append("stale_lock_beyond_lease")

                # 2. Stuck RUNNING process without heartbeat
                cur.execute(
                    f"SELECT COUNT(*) FROM {TAB_FTP_FILES} "
                    "WHERE STATUS = 'RUNNING' "
                    "AND COALESCE(HEARTBEAT_AT, STARTED_AT) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)",
                    (app_cfg.orch.lease_timeout_seconds,),
                )
                if int(cur.fetchone()[0]) > 0:
                    criticals.append("process_stuck_running")

                # 3. HOLD files
                cur.execute(f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS = 'HOLD'")
                hold_count = int(cur.fetchone()[0])
                if hold_count > 0:
                    warnings.append(f"hold_files_exist:{hold_count}")

                # 4. Strict-mode block
                if app_cfg.orch.ordering_mode == "strict":
                    cur.execute(
                        "SELECT FILE_ID, STATUS, RETRY_AT "
                        f"FROM {TAB_FTP_FILES} "
                        "WHERE STATUS NOT IN ('COMPLETED', 'SKIPPED') "
                        "AND NOT ("
                        "  STATUS = 'HOLD' "
                        "  AND COALESCE(ERROR_MSG, '') LIKE '[STRICT_BLOCK_TIMEOUT]%'"
                        ") "
                        "ORDER BY (FILE_SEQ IS NULL) ASC, FILE_SEQ ASC, "
                        "COALESCE(REMOTE_MTIME, FOUND_AT) ASC, "
                        "FILE_ID ASC LIMIT 1"
                    )
                    head = cur.fetchone()
                    if head is not None:
                        head_fid, head_status, head_retry = head
                        if head_status == "HOLD":
                            warnings.append(f"strict_mode_blocked_by_file_id:{head_fid}")
                        elif head_status == "FAILED":
                            if head_retry is None:
                                warnings.append(f"strict_mode_blocked_by_file_id:{head_fid}")
                            else:
                                cur.execute("SELECT %s > UTC_TIMESTAMP()", (head_retry,))
                                if int(cur.fetchone()[0]) == 1:
                                    warnings.append(f"strict_mode_blocked_by_file_id:{head_fid}")

                # 5. Idle too long while files scheduled/queued
                cur.execute(f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS = 'SCHEDULED'")
                queued_count = int(cur.fetchone()[0])
                if queued_count > 0:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {TAB_FTP_FILES} "
                        "WHERE STATUS = 'COMPLETED' "
                        "AND COMPLETED_AT >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s HOUR)",
                        (app_cfg.ops.health_max_idle_hours,),
                    )
                    if int(cur.fetchone()[0]) == 0:
                        warnings.append("no_recent_success_while_queued")

                # 6. Consecutive failed scans
                cur.execute(
                    f"SELECT STATUS FROM {TAB_SCAN} "
                    "WHERE COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                    "ORDER BY RUN_ID DESC LIMIT %s",
                    (app_cfg.ops.health_max_failed_scans,),
                )
                recent_statuses = [str(r[0]) for r in cur.fetchall()]
                if len(recent_statuses) == app_cfg.ops.health_max_failed_scans and all(
                    s == "FAILED" for s in recent_statuses
                ):
                    criticals.append("consecutive_failed_scans")

                # 7. Latest scan clock skew (raw FTP entry counter retired)
                cur.execute(
                    f"SELECT CLOCK_SKEW FROM {TAB_SCAN} "
                    "WHERE COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                    "ORDER BY RUN_ID DESC LIMIT 1"
                )
                latest_run = cur.fetchone()
                if latest_run is not None and latest_run[0] and int(latest_run[0]) > 0:
                    warnings.append("ftp_clock_skew_suspected")

                # 8. Daemon loop heartbeat (tab_app_locks.LAST_LOOP_AT):
                #    - warn when LAST_LOOP_AT IS NULL past the 2-min startup grace window
                #    - critical when stale (>10m) without an active healthy lock heartbeat
                try:
                    cur.execute(
                        "SELECT TIMESTAMPDIFF(SECOND, LAST_LOOP_AT, UTC_TIMESTAMP()), "
                        "STATUS, TIMESTAMPDIFF(SECOND, HEARTBEAT_AT, UTC_TIMESTAMP()), LEASE_SEC "
                        f"FROM {TAB_APP_LOCKS} WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
                    )
                    hb_row = cur.fetchone()
                    lock_st = (
                        str(hb_row[1])
                        if hb_row is not None and len(hb_row) > 1 and hb_row[1]
                        else ""
                    )
                    is_intentionally_stopped = (
                        daemon_state is not None
                        and daemon_state.get("state") == "stopped_gracefully"
                        and lock_st == "RELEASED"
                    )
                    if is_intentionally_stopped and hb_row is not None:
                        stopped_gracefully = True
                    elif hb_row is not None and hb_row[0] is None:
                        uptime_past_grace = (time.monotonic() - _PROCESS_START_MONO) > 120.0
                        cur.execute(
                            f"SELECT 1 FROM {TAB_SCAN} "
                            "WHERE COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                            "AND STARTED_AT < "
                            "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 120 SECOND) LIMIT 1"
                        )
                        old_scan = cur.fetchone() is not None
                        cur.execute(
                            f"SELECT 1 FROM {TAB_FTP_FILES} "
                            "WHERE FOUND_AT < "
                            "DATE_SUB(UTC_TIMESTAMP(), INTERVAL 120 SECOND) LIMIT 1"
                        )
                        old_file = cur.fetchone() is not None
                        if uptime_past_grace or old_scan or old_file:
                            warnings.append("daemon_loop_never_started")
                    elif hb_row is not None and hb_row[0] is not None and int(hb_row[0]) > 600:
                        hb_age = (
                            int(hb_row[2]) if len(hb_row) > 2 and hb_row[2] is not None else None
                        )
                        lease_s = int(hb_row[3]) if len(hb_row) > 3 and hb_row[3] is not None else 0
                        active_healthy_worker = (
                            lock_st == "LOCKED"
                            and hb_age is not None
                            and lease_s > 0
                            and hb_age <= lease_s
                        )
                        if not active_healthy_worker:
                            criticals.append(f"daemon_loop_stale:{int(hb_row[0])}s")
                except Exception:
                    pass

                # 9. Last successful scan age (>8h)
                cur.execute(
                    "SELECT TIMESTAMPDIFF(SECOND, MAX(COMPLETED_AT), UTC_TIMESTAMP()) "
                    f"FROM {TAB_SCAN} "
                    "WHERE STATUS IN ('COMPLETED', 'PARTIAL') "
                    "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE'"
                )
                last_ok = cur.fetchone()
                if last_ok is not None and last_ok[0] is not None and int(last_ok[0]) > 28800:
                    warnings.append(f"no_recent_successful_scan:{int(last_ok[0])}s")
            finally:
                cur.close()
    except Exception as exc:
        return 2, {"status": "critical", "criticals": [f"db_unreachable:{exc}"], "warnings": []}

    if criticals:
        return 2, {"status": "critical", "criticals": criticals, "warnings": warnings}
    if stopped_gracefully:
        code = 1 if warnings else 0
        return code, {
            "status": "stopped",
            "stopped_gracefully": True,
            "criticals": [],
            "warnings": warnings,
        }
    if warnings:
        return 1, {"status": "warning", "criticals": [], "warnings": warnings}
    return 0, {"status": "ok", "criticals": [], "warnings": []}


# Format status snapshot as concise human-readable text.
def format_status_text(snap: dict[str, Any]) -> str:
    """Format status snapshot as concise human-readable text."""
    lock = snap["active_lock"]
    active = (
        f"file_id={lock['file_id']} ({lock['file_name']}, step={lock['current_step']}, "
        f"worker={lock['worker_id']}, token={lock['fencing_token']})"
        if lock["status"] == "LOCKED"
        else "none (RELEASED)"
    )
    lines = [
        f"Active file : {active}",
        f"Queue length: {snap['queue_length']}",
        f"HOLD files  : {len(snap['hold_files'])}",
    ]
    for hf in snap["hold_files"]:
        lines.append(f"  - file_id={hf['file_id']} ({hf['file_name']}): {hf['error']}")
    lr = snap["last_run"]
    if lr:
        lines.append(
            f"Last run    : {lr['run_reference']} [{lr['run_status']}] "
            f"discovered={lr['files_discovered']} completed={lr['files_completed']} "
            f"failed={lr['files_failed']}"
        )
    else:
        lines.append("Last run    : none")
    return "\n".join(lines)


_CLEANUP_LOCK = threading.Lock()
_DOWNLOAD_WORKER_LOCK = threading.Lock()
_DAEMON_HB_THREAD_GUARD = threading.Lock()
_ACTIVE_DAEMON_HB_THREAD: threading.Thread | None = None


def write_metrics_snapshot(app_cfg: AppConfig, db: DatabaseManager) -> Path | None:
    """Write a JSON metrics/status snapshot (queue depth, HOLD count, last scan/completion)."""
    raw_path = os.getenv("METRICS_FILE", "").strip()
    metrics_path = Path(raw_path) if raw_path else (app_cfg.storage.log_dir / "metrics.json")

    def _query(conn: Any) -> dict[str, Any]:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS IN ('SCHEDULED', 'FAILED')"
            )
            queue_depth = int(cur.fetchone()[0])
            cur.execute(f"SELECT COUNT(*) FROM {TAB_FTP_FILES} WHERE STATUS = 'HOLD'")
            hold_count = int(cur.fetchone()[0])
            cur.execute(
                "SELECT MAX(COMPLETED_AT), "
                "COUNT(*), "
                "(SELECT TIMESTAMPDIFF(SECOND, STARTED_AT, COMPLETED_AT) "
                f" FROM {TAB_SCAN} "
                " WHERE STATUS IN ('COMPLETED', 'PARTIAL') "
                " AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                " AND COMPLETED_AT IS NOT NULL "
                " ORDER BY RUN_ID DESC LIMIT 1) "
                f"FROM {TAB_SCAN} "
                "WHERE STATUS IN ('COMPLETED', 'PARTIAL') "
                "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE'"
            )
            scan_row = cur.fetchone()
            last_scan = scan_row[0] if scan_row else None
            total_scans = (
                int(scan_row[1])
                if scan_row and len(scan_row) > 1 and scan_row[1] is not None
                else 0
            )
            last_scan_dur = (
                int(scan_row[2])
                if scan_row and len(scan_row) > 2 and scan_row[2] is not None
                else None
            )
            cur.execute(f"SELECT MAX(COMPLETED_AT) FROM {TAB_FTP_FILES} WHERE STATUS = 'COMPLETED'")
            last_comp = cur.fetchone()[0]
            return {
                "queue_depth": queue_depth,
                "hold_count": hold_count,
                "total_scans": total_scans,
                "last_scan_at": last_scan.isoformat() if last_scan else None,
                "last_scan_duration_seconds": last_scan_dur,
                "last_completed_at": last_comp.isoformat() if last_comp else None,
                "updated_at_utc": datetime.now(UTC).isoformat(),
            }
        finally:
            cur.close()

    try:
        payload = db.run_with_retry(_query, operation_name="write_metrics_snapshot")
        metrics_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = metrics_path.with_name(
            f".{metrics_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        tmp_path.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
        os.replace(tmp_path, metrics_path)
        return metrics_path
    except Exception:
        return None


def _wait_for_cycle_or_shutdown(
    shutdown_event: Any,
    wake_event: threading.Event,
    timeout_seconds: float,
) -> None:
    """Wait until timeout_seconds elapses OR shutdown_event/wake_event is set."""
    if not isinstance(shutdown_event, threading.Event):
        shutdown_event.wait(timeout_seconds)
        return
    if shutdown_event.is_set() or wake_event.is_set():
        return
    combined = threading.Event()
    stop_watch = threading.Event()

    def _watch(ev: threading.Event) -> None:
        while not stop_watch.is_set():
            if ev.wait(0.05):
                combined.set()
                return

    t1 = threading.Thread(target=_watch, args=(shutdown_event,), daemon=True)
    t2 = threading.Thread(target=_watch, args=(wake_event,), daemon=True)
    t1.start()
    t2.start()
    try:
        combined.wait(timeout_seconds)
    finally:
        stop_watch.set()
        t1.join(timeout=0.2)
        t2.join(timeout=0.2)


def record_daemon_heartbeat(db: DatabaseManager) -> None:
    """Persist daemon loop heartbeat timestamp on tab_app_locks (best-effort)."""

    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_APP_LOCKS} SET LAST_LOOP_AT = UTC_TIMESTAMP() "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'"
            )
        finally:
            cur.close()

    with contextlib.suppress(Exception):
        db.run_with_retry(_op, operation_name="record_daemon_heartbeat")


class _DaemonStatusRefresher:
    """Periodically refreshes daemon heartbeat and metrics during long worker execution."""

    def __init__(
        self,
        app_cfg: AppConfig,
        db: DatabaseManager,
        shutdown_event: Any,
        *,
        interval_seconds: float | None = None,
    ) -> None:
        raw_hb = getattr(getattr(app_cfg, "orch", None), "heartbeat_seconds", 30)
        default_interval = (
            float(min(raw_hb, 30))
            if isinstance(raw_hb, int | float) and not isinstance(raw_hb, bool) and raw_hb > 0
            else 30.0
        )
        self.app_cfg = app_cfg
        self.db = db
        self.shutdown_event = shutdown_event
        self.interval_seconds = max(0.05, float(interval_seconds or default_interval))
        self._stop_event = threading.Event()
        self._refresh_lock = threading.Lock()
        self._last_refresh_mono: float = time.monotonic()
        self._thread: threading.Thread | None = None

    def refresh(self, *, force: bool = False) -> None:
        with self._refresh_lock:
            now = time.monotonic()
            if not force and (now - self._last_refresh_mono) < self.interval_seconds:
                return
            self._last_refresh_mono = now
            with contextlib.suppress(Exception):
                record_daemon_heartbeat(self.db)
            with contextlib.suppress(Exception):
                write_metrics_snapshot(self.app_cfg, self.db)

    def _run(self) -> None:
        while not self._stop_event.wait(self.interval_seconds):
            if self.shutdown_event.is_set():
                break
            self.refresh(force=True)

    def start(self) -> None:
        global _ACTIVE_DAEMON_HB_THREAD
        with _DAEMON_HB_THREAD_GUARD:
            if _ACTIVE_DAEMON_HB_THREAD is not None and _ACTIVE_DAEMON_HB_THREAD.is_alive():
                return
            thread = threading.Thread(
                target=self._run,
                name="onix-daemon-heartbeat",
                daemon=True,
            )
            _ACTIVE_DAEMON_HB_THREAD = thread
            self._thread = thread
            thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        global _ACTIVE_DAEMON_HB_THREAD
        self._stop_event.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        with _DAEMON_HB_THREAD_GUARD:
            if _ACTIVE_DAEMON_HB_THREAD is thread:
                _ACTIVE_DAEMON_HB_THREAD = None


# Poll and run sequential download/processing worker every DOWNLOAD_POLL_INTERVAL_SECONDS.
def maybe_run_download_worker(
    app_cfg: AppConfig,
    db: DatabaseManager,
    worker: Worker,
    *,
    last_poll_at: float | None,
    now_monotonic: float | None = None,
    force: bool = False,
) -> float:
    """Poll DB for eligible queued ZIPs on DOWNLOAD_POLL_INTERVAL_SECONDS without overlap."""
    interval = app_cfg.ops.download_poll_interval_seconds
    now = time.monotonic() if now_monotonic is None else now_monotonic
    if not force and last_poll_at is not None and (now - last_poll_at) < interval:
        return last_poll_at
    cb = getattr(worker, "network_circuit_breaker", None)
    if isinstance(cb, NetworkCircuitBreaker):
        allowed, remaining = cb.check_ready()
        if not allowed:
            logger.debug(
                "Skipping download worker poll: network circuit breaker OPEN (%.1fs left)",
                remaining,
            )
            return last_poll_at if last_poll_at is not None else now
    if not _DOWNLOAD_WORKER_LOCK.acquire(blocking=False):
        logger.debug("Skipping download worker poll: previous poll still running")
        return last_poll_at if last_poll_at is not None else now
    refresher = _DaemonStatusRefresher(app_cfg, db, worker.shutdown_event)
    ran_any_batch = False
    try:
        while not worker.shutdown_event.is_set() and _has_eligible_queued_files(
            db,
            app_cfg.orch.ordering_mode,
            lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds,
        ):
            if isinstance(cb, NetworkCircuitBreaker):
                allowed, _remaining = cb.check_ready()
                if not allowed:
                    break
            ran_any_batch = True
            refresher.start()
            ftp_client = FtpClient(
                app_cfg.ftp,
                alert_webhook_url=app_cfg.ops.alert_webhook_url,
                email_cfg=app_cfg.email,
                db=db,
            )
            try:
                with ftp_client:
                    processed, interrupted = worker.process_queued_files(
                        run_id=None,
                        ftp_client=ftp_client,
                        on_progress=refresher.refresh,
                    )
            except (NetworkRetryableError, RetryableError, OSError) as exc:
                if isinstance(cb, NetworkCircuitBreaker):
                    cb.record_network_failure()
                logger.warning("Download worker FTP connect failed: %s", exc)
                break

            refresher.refresh()
            if isinstance(cb, NetworkCircuitBreaker) and cb.state == NetworkCircuitBreaker.OPEN:
                break
            if interrupted or processed < app_cfg.ops.max_files_per_run:
                break
        return now
    finally:
        refresher.stop()
        if ran_any_batch:
            refresher.refresh(force=True)
        _DOWNLOAD_WORKER_LOCK.release()


# Scheduled cleanup chalana.
def maybe_run_daemon_cleanup(
    app_cfg: AppConfig,
    db: DatabaseManager,
    *,
    last_cleanup_at: float,
    now_monotonic: float | None = None,
) -> float:
    """Run retention cleanup if interval has elapsed, without overlapping or crashing."""
    interval = app_cfg.ops.cleanup_interval_seconds
    if interval <= 0:
        return last_cleanup_at
    now = time.monotonic() if now_monotonic is None else now_monotonic
    if (now - last_cleanup_at) < interval:
        return last_cleanup_at
    if not _CLEANUP_LOCK.acquire(blocking=False):
        logger.debug("Skipping scheduled cleanup: previous cleanup still running")
        return last_cleanup_at
    try:
        rep = run_cleanup(app_cfg, db, dry_run=False)
        logger.info(
            "Scheduled daemon cleanup completed: deleted=%d events_pruned=%d",
            len(rep.deleted_paths),
            rep.events_pruned,
        )
        return now
    except Exception as exc:
        logger.warning("Scheduled daemon cleanup failed (daemon continues): %s", exc)
        return now
    finally:
        _CLEANUP_LOCK.release()


# Build parser.CLI commands aur arguments define karna
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="onix_automation")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("run-once")
    p_daemon = sub.add_parser("daemon")
    p_daemon.add_argument("--interval", type=int, default=None)
    p_dl = sub.add_parser("download-worker")
    p_dl.add_argument("--once", action="store_true")

    sub.add_parser("init-db")

    p_req = sub.add_parser("requeue")
    p_req.add_argument("--file-id", type=int, required=True)
    p_req.add_argument("--from-download", action="store_true")

    p_skip = sub.add_parser("skip")
    p_skip.add_argument("--file-id", type=int, required=True)
    p_skip.add_argument("--reason", type=str, required=True)

    p_reproc = sub.add_parser("reprocess")
    p_reproc.add_argument("--file-id", type=int, required=True)
    p_reproc.add_argument("--reason", type=str, required=True)
    p_reproc.add_argument(
        "--allow-older",
        action="store_true",
        help="Allow reprocessing even if a newer file is already COMPLETED.",
    )

    p_status = sub.add_parser("status")
    p_status.add_argument("--json", action="store_true")

    p_clean = sub.add_parser("cleanup")
    p_clean.add_argument("--dry-run", action="store_true")

    sub.add_parser("healthcheck")
    return parser


# Main command-line entry point for running this tool.Application ka main entry point
def _has_eligible_queued_files(
    db: DatabaseManager,
    ordering_mode: str,
    *,
    lease_timeout_seconds: int = 300,
) -> bool:
    """Return True if at least one QUEUED/retry-due FAILED file or stale lock/RUNNING row exists."""

    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT 1 FROM {TAB_APP_LOCKS} "
                "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK' AND STATUS = 'LOCKED' "
                "AND COALESCE(HEARTBEAT_AT, LOCKED_AT) < "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) LIMIT 1",
                (lease_timeout_seconds,),
            )
            if cur.fetchone() is not None:
                return True

            cur.execute(
                f"SELECT 1 FROM {TAB_FTP_FILES} "
                "WHERE STATUS = 'RUNNING' "
                "AND COALESCE(HEARTBEAT_AT, STARTED_AT) < "
                "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) LIMIT 1",
                (lease_timeout_seconds,),
            )
            if cur.fetchone() is not None:
                return True

            if ordering_mode == "strict":
                cur.execute(
                    "SELECT STATUS, RETRY_AT, RETRIES, MAX_RETRIES, NETWORK_RETRIES "
                    f"FROM {TAB_FTP_FILES} "
                    "WHERE STATUS NOT IN ('COMPLETED', 'SKIPPED') "
                    "AND NOT ("
                    "  STATUS = 'HOLD' "
                    "  AND COALESCE(ERROR_MSG, '') LIKE '[STRICT_BLOCK_TIMEOUT]%'"
                    ") "
                    "ORDER BY (FILE_SEQ IS NULL) ASC, FILE_SEQ ASC, "
                    "COALESCE(REMOTE_MTIME, FOUND_AT) ASC, FILE_ID ASC LIMIT 1"
                )
                row = cur.fetchone()
                if row is None:
                    return False
                status, next_retry_at, retry_count, max_retries = row[:4]
                net_retries = int(row[4]) if len(row) > 4 and row[4] is not None else 0
                proc_retries = max(0, int(retry_count) - net_retries)
                if status == "SCHEDULED":
                    return True
                if status == "FAILED" and proc_retries <= max_retries and next_retry_at is not None:
                    cur.execute("SELECT %s <= UTC_TIMESTAMP()", (next_retry_at,))
                    return int(cur.fetchone()[0]) == 1
                return False

            cur.execute(
                f"SELECT 1 FROM {TAB_FTP_FILES} "
                "WHERE STATUS = 'SCHEDULED' "
                "   OR (STATUS = 'FAILED' "
                "       AND (RETRIES <= MAX_RETRIES OR NETWORK_RETRIES > 0) "
                "       AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES "
                "       AND RETRY_AT <= UTC_TIMESTAMP()) "
                "LIMIT 1"
            )
            return cur.fetchone() is not None
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="has_eligible_queued_files")


def _has_due_retry_files(db: DatabaseManager, *, ordering_mode: str) -> bool:
    """Return True if a FAILED file's RETRY_AT is currently due for retry processing."""

    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            if ordering_mode == "strict":
                cur.execute(
                    "SELECT STATUS, RETRY_AT, RETRIES, MAX_RETRIES, NETWORK_RETRIES "
                    f"FROM {TAB_FTP_FILES} "
                    "WHERE STATUS NOT IN ('COMPLETED', 'SKIPPED') "
                    "AND NOT ("
                    "  STATUS = 'HOLD' "
                    "  AND COALESCE(ERROR_MSG, '') LIKE '[STRICT_BLOCK_TIMEOUT]%'"
                    ") "
                    "ORDER BY (FILE_SEQ IS NULL) ASC, FILE_SEQ ASC, "
                    "COALESCE(REMOTE_MTIME, FOUND_AT) ASC, FILE_ID ASC LIMIT 1"
                )
                row = cur.fetchone()
                if row is None:
                    return False
                status, next_retry_at, retry_count, max_retries = row[:4]
                net_retries = int(row[4]) if len(row) > 4 and row[4] is not None else 0
                proc_retries = max(0, int(retry_count) - net_retries)
                if status == "FAILED" and proc_retries <= max_retries and next_retry_at is not None:
                    cur.execute("SELECT %s <= UTC_TIMESTAMP()", (next_retry_at,))
                    return int(cur.fetchone()[0]) == 1
                return False

            cur.execute(
                f"SELECT 1 FROM {TAB_FTP_FILES} "
                "WHERE STATUS = 'FAILED' "
                "AND (RETRIES <= MAX_RETRIES OR NETWORK_RETRIES > 0) "
                "AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES "
                "AND RETRY_AT IS NOT NULL "
                "AND RETRY_AT <= UTC_TIMESTAMP() "
                "LIMIT 1"
            )
            return cur.fetchone() is not None
        finally:
            cur.close()

    try:
        return bool(db.run_with_retry(_op, operation_name="has_due_retry_files"))
    except Exception:
        return False


def _should_force_retry_wakeup(
    app_cfg: AppConfig,
    db: DatabaseManager,
    worker: Worker,
    *,
    last_poll_at: float | None,
    now_monotonic: float,
    woken: bool = False,
) -> bool:
    """Return True when the download worker should wake up before the normal poll interval."""
    if woken:
        return True
    if last_poll_at is None:
        return False
    interval = app_cfg.ops.download_poll_interval_seconds
    if (now_monotonic - last_poll_at) >= interval:
        return False
    cb = getattr(worker, "network_circuit_breaker", None)
    if isinstance(cb, NetworkCircuitBreaker) and cb.state == NetworkCircuitBreaker.OPEN:
        return cb.remaining_cooldown_seconds() <= 0.0
    return _has_due_retry_files(db, ordering_mode=app_cfg.orch.ordering_mode)


def _compute_daemon_wait_seconds(
    db: DatabaseManager,
    base_wait_seconds: int,
    *,
    circuit_breaker: NetworkCircuitBreaker | None = None,
) -> float:
    """Shorten daemon sleep when a FAILED file's retry_at is due before base_wait_seconds."""
    if (
        isinstance(circuit_breaker, NetworkCircuitBreaker)
        and circuit_breaker.state == NetworkCircuitBreaker.OPEN
    ):
        remaining = circuit_breaker.remaining_cooldown_seconds()
        if remaining > 0.0:
            return float(min(base_wait_seconds, max(remaining, 0.5)))

    try:

        def _query(conn: Any) -> int | None:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(), MIN(RETRY_AT)) "
                    f"FROM {TAB_FTP_FILES} "
                    "WHERE STATUS = 'FAILED' "
                    "AND (RETRIES <= MAX_RETRIES OR NETWORK_RETRIES > 0) "
                    "AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES "
                    "AND RETRY_AT IS NOT NULL"
                )
                row = cur.fetchone()
                if row is None or row[0] is None:
                    return None
                return int(row[0])
            finally:
                cur.close()

        delta = db.run_with_retry(_query, operation_name="next_retry_wait")
        if delta is None:
            return float(base_wait_seconds)
        if delta <= 0:
            return 0.1
        return float(min(base_wait_seconds, delta))
    except Exception:
        return float(base_wait_seconds)


def _run_daemon_iteration(
    app_cfg: AppConfig,
    db: DatabaseManager,
    worker: Worker,
    *,
    wake_event: threading.Event,
    last_download_poll_at: float | None,
    last_cleanup_at: float,
    daemon_wait_seconds: int,
    now_monotonic: float | None = None,
) -> tuple[float | None, float, float]:
    """Execute one daemon loop cycle and return poll/cleanup timestamps and next wait seconds."""
    now = time.monotonic() if now_monotonic is None else now_monotonic
    record_daemon_heartbeat(db)
    write_metrics_snapshot(app_cfg, db)
    woken = wake_event.is_set()
    wake_event.clear()
    force_poll = _should_force_retry_wakeup(
        app_cfg,
        db,
        worker,
        last_poll_at=last_download_poll_at,
        now_monotonic=now,
        woken=woken,
    )
    last_download_poll_at = maybe_run_download_worker(
        app_cfg,
        db,
        worker,
        last_poll_at=last_download_poll_at,
        now_monotonic=now_monotonic,
        force=force_poll,
    )
    last_cleanup_at = maybe_run_daemon_cleanup(
        app_cfg, db, last_cleanup_at=last_cleanup_at, now_monotonic=now_monotonic
    )
    cb = getattr(worker, "network_circuit_breaker", None)
    wait_sec = _compute_daemon_wait_seconds(
        db,
        daemon_wait_seconds,
        circuit_breaker=cb if isinstance(cb, NetworkCircuitBreaker) else None,
    )
    return last_download_poll_at, last_cleanup_at, wait_sec


def main(argv: list[str] | None = None) -> int:
    """Main CLI entry point returning POSIX exit codes."""
    load_env()
    args = _build_parser().parse_args(argv)

    if args.command == "init-db":
        try:
            db_cfg = DbConfig.from_env(prefer_migrator=True)
        except ConfigError as exc:
            print(f"Configuration error: {exc}", file=sys.stderr)
            return 2
        try:
            created = init_database(db_cfg=db_cfg)
        except (SchemaInitError, Exception) as exc:
            print(f"Database initialization failed: {exc}", file=sys.stderr)
            return 1
        print(f"Database initialized cleanly. Verified tables: {created}")
        return 0

    if (
        args.command in {"run-once", "daemon", "download-worker"}
        and not os.getenv("APP_ENV", "").strip()
    ):
        print(
            "Configuration error: APP_ENV must be explicitly set "
            "(development|staging|production|test)",
            file=sys.stderr,
        )
        return 2

    try:
        app_cfg = AppConfig.from_env()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    if args.command in {"run-once", "daemon", "download-worker"}:
        try:
            validate_storage_writable(app_cfg.storage)
        except ConfigError as exc:
            print(f"Storage permission error: {exc}", file=sys.stderr)
            return 2

    configure_logging(app_cfg.storage.log_dir, app_cfg.ops.log_level, app_cfg.ops.log_format)

    if args.command in {"run-once", "daemon", "download-worker"}:
        try:
            for comp_name, adapter_path, item_types in (
                (
                    "CODE_UPDATER",
                    app_cfg.components.code_updater_adapter,
                    app_cfg.components.code_updater_item_types,
                ),
                (
                    "ONIX_ENGINE",
                    app_cfg.components.onix_engine_adapter,
                    app_cfg.components.onix_engine_item_types,
                ),
            ):
                if isinstance(adapter_path, str):
                    load_adapter(
                        adapter_path,
                        name=comp_name,
                        accepted_item_types=set(item_types),
                        item_timeout_seconds=app_cfg.components.item_timeout_seconds,
                        business_db_cfg=app_cfg.business_db,
                    )
        except ConfigError as exc:
            logger.error("Adapter configuration error: %s", exc)
            return 2

    try:
        db = DatabaseManager(app_cfg.db)
    except Exception as exc:
        if args.command == "healthcheck":
            print(json.dumps({"status": "critical", "criticals": [f"db_unreachable:{exc}"]}))
            return 2
        logger.exception("Database pool initialization failed")
        return 1

    if args.command == "healthcheck":
        code, payload = evaluate_healthcheck(app_cfg, db)
        print(json.dumps(payload, indent=2))
        return code

    if args.command == "status":
        try:
            snap = get_status_snapshot(db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds)
        except Exception:
            logger.exception("status command failed")
            return 1
        if args.json:
            print(json.dumps(snap, indent=2))
        else:
            print(format_status_text(snap))
        return 0

    if args.command == "requeue":
        try:
            ok = requeue_hold_file(
                app_cfg, db, file_id=args.file_id, from_download=args.from_download
            )
        except Exception:
            logger.exception("requeue command failed")
            return 1
        print("Requeued" if ok else "Not requeued (file not in HOLD status)")
        return 0 if ok else 1

    if args.command == "skip":
        try:
            ok = skip_hold_file(db, file_id=args.file_id, reason=args.reason)
        except Exception:
            logger.exception("skip command failed")
            return 1
        print("Skipped" if ok else "Not skipped (file not in HOLD status)")
        return 0 if ok else 1

    if args.command == "reprocess":
        try:
            ok = reprocess_completed_file(app_cfg, db, file_id=args.file_id, reason=args.reason)
        except Exception:
            logger.exception("reprocess command failed")
            return 1
        print(
            "Reprocess scheduled"
            if ok
            else "Not reprocessed (file not COMPLETED or currently locked)"
        )
        return 0 if ok else 1

    if args.command == "reprocess":
        try:
            ok = reprocess_completed_file(
                app_cfg,
                db,
                file_id=args.file_id,
                reason=args.reason,
                allow_older=bool(args.allow_older),
            )
        except Exception:
            logger.exception("reprocess command failed")
            return 1
        print(
            "Reprocess scheduled"
            if ok
            else "Not reprocessed (file not COMPLETED or currently locked)"
        )
        return 0 if ok else 1

    if args.command == "cleanup":
        try:
            rep = run_cleanup(app_cfg, db, dry_run=args.dry_run)
        except Exception:
            logger.exception("cleanup command failed")
            return 1
        print(
            json.dumps(
                {
                    "dry_run": rep.dry_run,
                    "deleted_count": len(rep.deleted_paths),
                    "deleted_paths": rep.deleted_paths,
                    "events_pruned": rep.events_pruned,
                },
                indent=2,
            )
        )
        return 0

    if args.command in {"run-once", "daemon", "download-worker"}:
        try:
            with db.connection() as conn:
                cur = conn.cursor()
                try:
                    cur.execute(
                        f"UPDATE {TAB_APP_LOCKS} SET LEASE_SEC = %s "
                        "WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'",
                        (app_cfg.orch.lease_timeout_seconds,),
                    )
                    conn.commit()
                finally:
                    cur.close()
        except Exception as exc:
            logger.warning("Could not sync tab_app_locks.LEASE_SEC: %s", exc)

    if args.command == "run-once":
        try:
            worker = Worker(app_cfg, db)
            install_signal_handlers(worker)
            run_id, run_ref = create_automation_run(db)
            summary = worker.run_once(run_id=run_id, run_reference=run_ref)
            if summary.interrupted:
                return 0
            return 3 if summary.files_failed > 0 else 0
        except Exception:
            logger.exception("run-once crashed unexpectedly")
            return 1

    if args.command == "daemon":
        worker = Worker(app_cfg, db)
        install_signal_handlers(worker)
        try:
            cleaned = cleanup_orphaned_runs(
                db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
            )
            if cleaned > 0:
                logger.warning("Marked %d orphaned RUNNING run(s) as FAILED on startup", cleaned)
        except Exception as exc:
            logger.warning("Orphaned run cleanup on startup failed: %s", exc)
        scheduler = ScheduledFtpScanner(app_cfg, db)
        logger.info(
            "Daemon started: 3x daily FTP scan=%s (%s, scan_poll=%ss), " "download_worker_poll=%ss",
            ",".join(app_cfg.scan_schedule.scan_times),
            app_cfg.scan_schedule.timezone,
            app_cfg.scan_schedule.poll_interval_seconds,
            app_cfg.ops.download_poll_interval_seconds,
        )
        if not app_cfg.email.enabled:
            logger.info("Email delivery disabled (EMAIL_ENABLED=false)")
        elif app_cfg.email.test_mode:
            logger.warning(
                "Email delivery inactive: EMAIL_TEST_MODE=true "
                "(emails captured in memory only, not sent via SMTP)"
            )
        else:
            email_err = validate_internal_sender_config(app_cfg.email)
            if email_err is not None:
                logger.warning(
                    "Email configuration incomplete (%s); SMTP delivery will fail until fixed",
                    email_err,
                )
        backoff = 5
        last_cleanup_at = time.monotonic()
        last_download_poll_at: float | None = None
        wake_event = threading.Event()

        def _scheduler_loop() -> None:
            sched_backoff = 5
            while not worker.shutdown_event.is_set():
                try:
                    outcome = scheduler.tick()
                    if (
                        outcome is not None
                        and outcome.scan_result is not None
                        and outcome.scan_result.newly_registered > 0
                    ):
                        wake_event.set()
                    sched_backoff = 5
                    worker.shutdown_event.wait(app_cfg.scan_schedule.poll_interval_seconds)
                except Exception as exc:
                    logger.error("Scheduler loop error (%s); backing off %ss", exc, sched_backoff)
                    worker.shutdown_event.wait(sched_backoff)
                    sched_backoff = min(sched_backoff * 2, 300)

        sched_thread = threading.Thread(
            target=_scheduler_loop,
            name="onix-ftp-scheduler",
            daemon=True,
        )
        sched_thread.start()
        daemon_wait_seconds = (
            max(1, int(args.interval))
            if args.interval is not None
            else min(app_cfg.ops.download_poll_interval_seconds, 60)
        )
        write_daemon_lifecycle_state(app_cfg, state="running", reason="daemon_started")
        try:
            while not worker.shutdown_event.is_set():
                try:
                    last_download_poll_at, last_cleanup_at, wait_sec = _run_daemon_iteration(
                        app_cfg,
                        db,
                        worker,
                        wake_event=wake_event,
                        last_download_poll_at=last_download_poll_at,
                        last_cleanup_at=last_cleanup_at,
                        daemon_wait_seconds=daemon_wait_seconds,
                    )
                    backoff = 5
                    _wait_for_cycle_or_shutdown(worker.shutdown_event, wake_event, wait_sec)
                except Exception as exc:
                    if "Missing global lock row" in str(exc):
                        wait_backoff = min(backoff, 30)
                        logger.error(
                            "Daemon loop error (%s); retrying in %ss "
                            "(restore tab_app_locks seed row)",
                            exc,
                            wait_backoff,
                        )
                        worker.shutdown_event.wait(wait_backoff)
                        backoff = min(wait_backoff * 2, 30)
                    else:
                        logger.error("Daemon loop error (%s); backing off %ss", exc, backoff)
                        worker.shutdown_event.wait(backoff)
                        backoff = min(backoff * 2, 300)
        finally:
            if worker.shutdown_event.is_set():
                worker.request_shutdown()
            sched_thread.join(timeout=5.0)
            if worker.shutdown_event.is_set():
                write_daemon_lifecycle_state(
                    app_cfg, state="stopped_gracefully", reason="signal_shutdown"
                )
        return 0

    if args.command == "download-worker":
        worker = Worker(app_cfg, db)
        install_signal_handlers(worker)
        try:
            cleaned = cleanup_orphaned_runs(
                db, lease_timeout_seconds=app_cfg.orch.lease_timeout_seconds
            )
            if cleaned > 0:
                logger.warning("Marked %d orphaned RUNNING run(s) as FAILED on startup", cleaned)
        except Exception as exc:
            logger.warning("Orphaned run cleanup on startup failed: %s", exc)
        if args.once:
            try:
                maybe_run_download_worker(app_cfg, db, worker, last_poll_at=None)
                return 0
            except Exception:
                logger.exception("download-worker --once failed")
                return 1
        last_poll_at: float | None = None
        base_wait = min(app_cfg.ops.download_poll_interval_seconds, 60)
        while not worker.shutdown_event.is_set():
            try:
                now_mono = time.monotonic()
                force_retry = _should_force_retry_wakeup(
                    app_cfg,
                    db,
                    worker,
                    last_poll_at=last_poll_at,
                    now_monotonic=now_mono,
                )
                last_poll_at = maybe_run_download_worker(
                    app_cfg,
                    db,
                    worker,
                    last_poll_at=last_poll_at,
                    now_monotonic=now_mono,
                    force=force_retry,
                )
            except Exception as exc:
                logger.error("Download worker error: %s", exc)
            cb = getattr(worker, "network_circuit_breaker", None)
            wait_sec = _compute_daemon_wait_seconds(
                db,
                base_wait,
                circuit_breaker=cb if isinstance(cb, NetworkCircuitBreaker) else None,
            )
            worker.shutdown_event.wait(wait_sec)
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
