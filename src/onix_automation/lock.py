"""Global DB lock, stale takeover, fencing checks, and dedicated-connection heartbeat."""

from __future__ import annotations

import contextlib
import logging
import os
import socket
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from onix_automation.alerts import send_alert_webhook, send_event_alert_email
from onix_automation.config import DbConfig, EmailConfig, OrchestratorConfig
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.errors import LockLostError
from onix_automation.events import record_event
from onix_automation.file_scheduler import (
    compute_backoff_seconds,
    find_newer_completed_file,
    pick_next_candidate,
)
from onix_automation.tables import (
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
)

logger = logging.getLogger(__name__)

GLOBAL_LOCK_NAME = "ONIX_GLOBAL_LOCK"


# Generate a unique worker identifier (hostname-pid-uuid).
def make_worker_id() -> str:
    """Generate a unique worker identifier (hostname-pid-uuid)."""
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"[:100]


@dataclass(frozen=True)
class LockAcquisition:
    """Result of successfully acquiring ONIX_GLOBAL_LOCK and picking a file."""

    process_id: int
    file_id: int
    worker_id: str
    fencing_token: int
    remote_file_name: str
    remote_file_path: str
    file_size: int
    checksum: str | None
    retry_count: int
    max_retries: int


# Transition a failed/lost/interrupted process to FAILED (retry scheduled) or HOLD.
def apply_process_failure_in_tx(
    cur: Any,
    *,
    process_id: int,
    file_id: int,
    run_id: int | None,
    error_message: str,
    backoff_base: int,
    backoff_cap: int,
    event_type: str = "RETRY_SCHEDULED",
    hold_event_type: str = "MOVED_TO_HOLD",
    increment_retry: bool = True,
    error_class: str = "PROCESSING",
    network_max_retries: int = 12,
    network_backoff_base: int = 120,
    network_backoff_cap: int = 3600,
) -> str:
    """Transition a failed/lost/interrupted process to FAILED (retry scheduled) or HOLD.

    When increment_retry=False (e.g. SIGTERM), leaves retry_count unchanged and sets
    next_retry_at = UTC_TIMESTAMP(). Never leaves FAILED with NULL next_retry_at.
    NETWORK errors use their own extended retry budget (network_retries / network_max_retries).
    Returns the resulting process_status ('FAILED' or 'HOLD').
    """
    cur.execute(
        f"SELECT RETRIES, MAX_RETRIES, NETWORK_RETRIES FROM {TAB_FTP_FILES} "
        "WHERE FILE_ID = %s FOR UPDATE",
        (file_id,),
    )
    row = cur.fetchone()
    if row is None:
        return "HOLD"

    retry_count = int(row[0])
    max_retries = int(row[1])
    net_retries = int(row[2]) if len(row) > 2 and row[2] is not None else 0
    if not increment_retry:
        cur.execute(
            f"UPDATE {TAB_FTP_FILES} "
            "SET STATUS = 'FAILED', RETRY_AT = UTC_TIMESTAMP(), "
            "ERROR_MSG = %s, HEARTBEAT_AT = NULL "
            "WHERE FILE_ID = %s",
            (error_message, file_id),
        )
        record_event(
            cur,
            file_id=file_id,
            process_id=process_id,
            run_id=run_id,
            event_type=event_type,
            event_message=error_message,
        )
        return "FAILED"

    if error_class == "NETWORK":
        if net_retries < network_max_retries:
            new_net_retry = net_retries + 1
            new_total_retry = retry_count + 1
            delay = compute_backoff_seconds(
                new_net_retry, network_backoff_base, network_backoff_cap
            )
            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET STATUS = 'FAILED', RETRIES = %s, NETWORK_RETRIES = %s, "
                "RETRY_AT = DATE_ADD(UTC_TIMESTAMP(), INTERVAL %s SECOND), "
                "ERROR_MSG = %s, HEARTBEAT_AT = NULL "
                "WHERE FILE_ID = %s",
                (new_total_retry, new_net_retry, delay, error_message, file_id),
            )
            record_event(
                cur,
                file_id=file_id,
                process_id=process_id,
                run_id=run_id,
                event_type=event_type,
                event_message=(
                    f"{error_message} (network retry {new_net_retry}/{network_max_retries} "
                    f"in {delay}s)"
                ),
            )
            return "FAILED"
        exhausted_detail = f"network retries exhausted: {net_retries}/{network_max_retries}"
    else:
        proc_retries = max(0, retry_count - net_retries)
        if proc_retries < max_retries:
            new_proc_retry = proc_retries + 1
            new_total_retry = retry_count + 1
            delay = compute_backoff_seconds(new_proc_retry, backoff_base, backoff_cap)
            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET STATUS = 'FAILED', RETRIES = %s, "
                "RETRY_AT = DATE_ADD(UTC_TIMESTAMP(), INTERVAL %s SECOND), "
                "ERROR_MSG = %s, HEARTBEAT_AT = NULL "
                "WHERE FILE_ID = %s",
                (new_total_retry, delay, error_message, file_id),
            )
            record_event(
                cur,
                file_id=file_id,
                process_id=process_id,
                run_id=run_id,
                event_type=event_type,
                event_message=f"{error_message} (retry {new_proc_retry}/{max_retries} in {delay}s)",
            )
            return "FAILED"
        exhausted_detail = f"retries exhausted: {proc_retries}/{max_retries}"

    if event_type == "WORKER_LOST":
        record_event(
            cur,
            file_id=file_id,
            process_id=process_id,
            run_id=run_id,
            event_type="WORKER_LOST",
            event_message=error_message,
        )

    cur.execute(
        f"UPDATE {TAB_FTP_FILES} "
        "SET STATUS = 'HOLD', FILE_STATUS = 'FAILED', RETRY_AT = NULL, "
        "ERROR_MSG = %s, HEARTBEAT_AT = NULL "
        "WHERE FILE_ID = %s",
        (error_message, file_id),
    )
    record_event(
        cur,
        file_id=file_id,
        process_id=process_id,
        run_id=run_id,
        event_type=hold_event_type,
        event_message=f"{error_message} ({exhausted_detail})",
    )
    return "HOLD"


# Recover lost process.
def _recover_lost_process(
    cur: Any,
    *,
    process_id: int,
    file_id: int,
    run_id: int | None,
    backoff_base: int,
    backoff_cap: int,
) -> tuple[str, str]:
    cur.execute(
        f"SELECT SUBSTRING_INDEX(FILE_PATH, '/', -1) FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
        (file_id,),
    )
    name_row = cur.fetchone()
    file_name = str(name_row[0]) if name_row else f"file_id={file_id}"
    resulting_status = apply_process_failure_in_tx(
        cur,
        process_id=process_id,
        file_id=file_id,
        run_id=run_id,
        error_message="worker lost",
        backoff_base=backoff_base,
        backoff_cap=backoff_cap,
        event_type="WORKER_LOST",
        hold_event_type="MOVED_TO_HOLD",
    )
    cur.execute(
        f"UPDATE {TAB_FILE_HISTORY} "
        "SET STATUS = 'FAILED', COMPLETED_AT = UTC_TIMESTAMP(), "
        "MESSAGE = 'worker lost' "
        "WHERE FILE_ID = %s AND KIND = 'STEP' AND STATUS = 'RUNNING'",
        (file_id,),
    )
    cur.execute(
        f"UPDATE {TAB_FILE_ITEMS} "
        "SET STATUS = 'EXTRACTED' "
        "WHERE FILE_ID = %s AND STATUS = 'PROCESSING'",
        (file_id,),
    )
    return file_name, resulting_status


class LockManager:
    """Manages ONIX_GLOBAL_LOCK acquisition, stale takeover, fencing, and release."""

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        db: DatabaseManager,
        orch_cfg: OrchestratorConfig,
        worker_id: str | None = None,
        alert_webhook_url: str | None = None,
        email_cfg: EmailConfig | None = None,
    ) -> None:
        self.db = db
        self.orch_cfg = orch_cfg
        self.worker_id = worker_id or make_worker_id()
        self.alert_webhook_url = alert_webhook_url
        self.email_cfg = email_cfg

    # Acquire ONIX_GLOBAL_LOCK (or take over stale lock) and pick next file in one tx.
    def acquire_and_pick(self, *, run_id: int | None = None) -> LockAcquisition | None:
        """Acquire ONIX_GLOBAL_LOCK (or take over stale lock) and pick next file in one tx."""

        recovered_alerts: list[tuple[int, str, str]] = []
        strict_hold_alerts: list[tuple[int, str, str]] = []

        # Run this database operation inside a retryable transaction.
        def _op(conn: Any) -> LockAcquisition | None:
            recovered_alerts.clear()
            strict_hold_alerts.clear()
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT FILE_ID, WORKER_ID, FENCE_TOKEN, STATUS, "
                    "LEASE_SEC, "
                    "(COALESCE(HEARTBEAT_AT, LOCKED_AT) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)) AS is_stale "
                    f"FROM {TAB_APP_LOCKS} "
                    "WHERE LOCK_NAME = %s FOR UPDATE",
                    (self.orch_cfg.lease_timeout_seconds, GLOBAL_LOCK_NAME),
                )
                lock_row = cur.fetchone()
                if lock_row is None:
                    raise RuntimeError(f"Missing global lock row {GLOBAL_LOCK_NAME!r}")

                (
                    old_file_id,
                    _old_worker,
                    fencing_token,
                    lock_status,
                    lease_timeout,
                    is_stale,
                ) = lock_row

                if lock_status == "LOCKED" and not is_stale:
                    return None

                if lock_status == "LOCKED" and is_stale and old_file_id is not None:
                    fname, rstatus = _recover_lost_process(
                        cur,
                        process_id=int(old_file_id),
                        file_id=int(old_file_id),
                        run_id=run_id,
                        backoff_base=self.orch_cfg.backoff_base,
                        backoff_cap=self.orch_cfg.backoff_cap,
                    )
                    recovered_alerts.append((int(old_file_id), fname, rstatus))

                # Recover any orphan RUNNING processes not holding the lock
                effective_lease = self.orch_cfg.lease_timeout_seconds
                cur.execute(
                    f"SELECT FILE_ID FROM {TAB_FTP_FILES} "
                    "WHERE STATUS = 'RUNNING' "
                    "AND (%s IS NULL OR FILE_ID <> %s) "
                    "AND COALESCE(HEARTBEAT_AT, STARTED_AT) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) "
                    "FOR UPDATE",
                    (old_file_id, old_file_id, effective_lease),
                )
                for (orphan_fid,) in cur.fetchall():
                    fname, rstatus = _recover_lost_process(
                        cur,
                        process_id=int(orphan_fid),
                        file_id=int(orphan_fid),
                        run_id=run_id,
                        backoff_base=self.orch_cfg.backoff_base,
                        backoff_cap=self.orch_cfg.backoff_cap,
                    )
                    recovered_alerts.append((int(orphan_fid), fname, rstatus))

                # Escalate head FAILED file in strict mode past STRICT_MODE_MAX_BLOCK_MINUTES
                if (
                    self.orch_cfg.ordering_mode == "strict"
                    and self.orch_cfg.strict_mode_max_block_minutes > 0
                ):
                    cur.execute(
                        "SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1), STATUS, ERROR_MSG, "
                        "(COALESCE(STARTED_AT, FOUND_AT) <= "
                        "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s MINUTE)) AS exceeded "
                        f"FROM {TAB_FTP_FILES} "
                        "WHERE STATUS NOT IN ('COMPLETED', 'SKIPPED') "
                        "AND NOT ("
                        "  STATUS = 'HOLD' "
                        "  AND COALESCE(ERROR_MSG, '') LIKE '[STRICT_BLOCK_TIMEOUT]%'"
                        ") "
                        "ORDER BY (FILE_SEQ IS NULL) ASC, FILE_SEQ ASC, "
                        "COALESCE(REMOTE_MTIME, FOUND_AT) ASC, FILE_ID ASC LIMIT 1 FOR UPDATE",
                        (self.orch_cfg.strict_mode_max_block_minutes,),
                    )
                    head_blk = cur.fetchone()
                    if (
                        head_blk is not None
                        and str(head_blk[2]) == "FAILED"
                        and int(head_blk[4] or 0) == 1
                    ):
                        blk_fid = int(head_blk[0])
                        blk_name = str(head_blk[1])
                        cur.execute(
                            f"SELECT 1 FROM {TAB_FTP_FILES} "
                            "WHERE FILE_ID <> %s AND STATUS IN ('SCHEDULED', 'FAILED') LIMIT 1",
                            (blk_fid,),
                        )
                        if cur.fetchone() is not None:
                            max_m = self.orch_cfg.strict_mode_max_block_minutes
                            blk_err = (
                                f"[STRICT_BLOCK_TIMEOUT] Exceeded "
                                f"STRICT_MODE_MAX_BLOCK_MINUTES={max_m}: "
                                f"{head_blk[3] or 'retrying'}"
                            )[:4000]
                            cur.execute(
                                f"UPDATE {TAB_FTP_FILES} "
                                "SET STATUS = 'HOLD', FILE_STATUS = 'FAILED', RETRY_AT = NULL, "
                                "ERROR_MSG = %s, HEARTBEAT_AT = NULL "
                                "WHERE FILE_ID = %s",
                                (blk_err, blk_fid),
                            )
                            record_event(
                                cur,
                                file_id=blk_fid,
                                process_id=blk_fid,
                                run_id=run_id,
                                event_type="MOVED_TO_HOLD",
                                event_message=blk_err,
                            )
                            strict_hold_alerts.append((blk_fid, blk_name, blk_err))

                candidate = None
                for _attempt in range(50):
                    cand = pick_next_candidate(
                        cur,
                        self.orch_cfg.ordering_mode,
                        key_mode=self.orch_cfg.ordering_key_mode,
                    )
                    if cand is None:
                        break
                    if (
                        self.orch_cfg.ordering_mode == "skip_blocked"
                        and cand.process_status == "FAILED"
                    ):
                        newer = find_newer_completed_file(
                            cur,
                            cand.file_id,
                            key_mode=self.orch_cfg.ordering_key_mode,
                        )
                        if newer is not None:
                            newer_fid, newer_name = newer
                            stale_err = (
                                f"[STALE_RETRY_BLOCKED] Newer file_id={newer_fid} "
                                f"({newer_name}) is already COMPLETED; refusing automatic "
                                "retry to avoid overwriting newer data. Manual review required."
                            )
                            cur.execute(
                                f"UPDATE {TAB_FTP_FILES} "
                                "SET STATUS = 'HOLD', RETRY_AT = NULL, ERROR_MSG = %s "
                                "WHERE FILE_ID = %s AND STATUS = 'FAILED'",
                                (stale_err, cand.file_id),
                            )
                            record_event(
                                cur,
                                file_id=cand.file_id,
                                process_id=cand.process_id,
                                event_type="MOVED_TO_HOLD",
                                event_message=stale_err,
                            )
                            strict_hold_alerts.append(
                                (cand.file_id, cand.remote_file_name, stale_err)
                            )
                            continue
                    candidate = cand
                    break
                if candidate is None:
                    if lock_status == "LOCKED":
                        cur.execute(
                            f"UPDATE {TAB_APP_LOCKS} "
                            "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL "
                            "WHERE LOCK_NAME = %s",
                            (GLOBAL_LOCK_NAME,),
                        )
                    return None

                new_token = int(fencing_token) + 1
                cur.execute(
                    f"UPDATE {TAB_APP_LOCKS} "
                    "SET STATUS = 'LOCKED', FILE_ID = %s, WORKER_ID = %s, "
                    "FENCE_TOKEN = %s, LOCKED_AT = UTC_TIMESTAMP(), "
                    "HEARTBEAT_AT = UTC_TIMESTAMP() "
                    "WHERE LOCK_NAME = %s",
                    (candidate.file_id, self.worker_id, new_token, GLOBAL_LOCK_NAME),
                )
                cur.execute(
                    f"UPDATE {TAB_FTP_FILES} "
                    "SET STATUS = 'RUNNING', "
                    "STARTED_AT = COALESCE(STARTED_AT, UTC_TIMESTAMP()), "
                    "HEARTBEAT_AT = UTC_TIMESTAMP(), RETRY_AT = NULL "
                    "WHERE FILE_ID = %s",
                    (candidate.file_id,),
                )
                record_event(
                    cur,
                    file_id=candidate.file_id,
                    process_id=candidate.process_id,
                    run_id=run_id,
                    event_type="LOCKED",
                    event_message=f"Locked by {self.worker_id} (fencing_token={new_token})",
                )
                return LockAcquisition(
                    process_id=candidate.process_id,
                    file_id=candidate.file_id,
                    worker_id=self.worker_id,
                    fencing_token=new_token,
                    remote_file_name=candidate.remote_file_name,
                    remote_file_path=candidate.remote_file_path,
                    file_size=candidate.file_size,
                    checksum=candidate.checksum,
                    retry_count=candidate.retry_count,
                    max_retries=candidate.max_retries,
                )
            finally:
                cur.close()

        acq = self.db.run_with_retry(_op, operation_name="acquire_and_pick")
        for rec_fid, rec_name, rec_status in recovered_alerts:
            send_alert_webhook(
                self.alert_webhook_url,
                event_type="WORKER_LOST",
                file_id=rec_fid,
                file_name=rec_name,
                error_summary=f"worker lost during run_id={run_id}; status={rec_status}",
                dedupe_key=f"WORKER_LOST:{rec_fid}:{run_id}",
                db=self.db,
            )
            send_event_alert_email(
                self.email_cfg,
                event_type="WORKER_LOST",
                file_id=rec_fid,
                file_name=rec_name,
                error_summary=f"worker lost during run_id={run_id}; status={rec_status}",
                dedupe_key=f"WORKER_LOST:{rec_fid}:{run_id}",
                db=self.db,
            )
            if rec_status == "HOLD":
                send_alert_webhook(
                    self.alert_webhook_url,
                    event_type="MOVED_TO_HOLD",
                    file_id=rec_fid,
                    file_name=rec_name,
                    error_summary="worker lost and retries exhausted",
                    dedupe_key=f"MOVED_TO_HOLD:{rec_fid}",
                    db=self.db,
                )
                send_event_alert_email(
                    self.email_cfg,
                    event_type="MOVED_TO_HOLD",
                    file_id=rec_fid,
                    file_name=rec_name,
                    error_summary="worker lost and retries exhausted",
                    dedupe_key=f"MOVED_TO_HOLD:{rec_fid}",
                    db=self.db,
                )
        for blk_fid, blk_name, blk_err in strict_hold_alerts:
            send_alert_webhook(
                self.alert_webhook_url,
                event_type="MOVED_TO_HOLD",
                file_id=blk_fid,
                file_name=blk_name,
                error_summary=blk_err,
                dedupe_key=f"MOVED_TO_HOLD:{blk_fid}",
                db=self.db,
            )
            send_event_alert_email(
                self.email_cfg,
                event_type="MOVED_TO_HOLD",
                file_id=blk_fid,
                file_name=blk_name,
                error_summary=blk_err,
                dedupe_key=f"MOVED_TO_HOLD:{blk_fid}",
                db=self.db,
            )
        return acq

    # Verify lock ownership and fencing_token inside the active transaction.
    def assert_fenced(self, conn: Any, fencing_token: int) -> None:
        """Verify lock ownership and fencing_token inside the active transaction."""
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT 1 FROM {TAB_APP_LOCKS} "
                "WHERE LOCK_NAME = %s AND STATUS = 'LOCKED' "
                "AND WORKER_ID = %s AND FENCE_TOKEN = %s "
                "FOR SHARE",
                (GLOBAL_LOCK_NAME, self.worker_id, fencing_token),
            )
            if cur.fetchone() is None:
                raise LockLostError(
                    f"Worker {self.worker_id} lost lock ownership (fencing_token={fencing_token})"
                )
        finally:
            cur.close()

    # Release ONIX_GLOBAL_LOCK only if still owned by this worker and token.
    def release_lock(self, conn: Any, fencing_token: int) -> bool:
        """Release ONIX_GLOBAL_LOCK only if still owned by this worker and token."""
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_APP_LOCKS} "
                "SET STATUS = 'RELEASED', FILE_ID = NULL, WORKER_ID = NULL "
                "WHERE LOCK_NAME = %s AND STATUS = 'LOCKED' "
                "AND WORKER_ID = %s AND FENCE_TOKEN = %s",
                (GLOBAL_LOCK_NAME, self.worker_id, fencing_token),
            )
            return bool(cur.rowcount == 1)
        finally:
            cur.close()


class HeartbeatThread:
    """Dedicated-connection heartbeat updater with self-fencing on continuous DB failure."""

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        *,
        db_cfg: DbConfig,
        worker_id: str,
        fencing_token: int,
        process_id: int,
        heartbeat_seconds: float,
        heartbeat_fail_limit_seconds: float,
        on_self_fence: Callable[[], None] | None = None,
    ) -> None:
        self.db_cfg = db_cfg
        self.worker_id = worker_id
        self.fencing_token = fencing_token
        self.process_id = process_id
        self.heartbeat_seconds = heartbeat_seconds
        self.heartbeat_fail_limit_seconds = heartbeat_fail_limit_seconds
        self.on_self_fence = on_self_fence

        self.lock_lost = threading.Event()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    # Start the background thread.
    def start(self) -> None:
        """Start the background heartbeat thread."""
        self._thread = threading.Thread(
            target=self._run,
            name=f"onix-heartbeat-{self.process_id}",
            daemon=True,
        )
        self._thread.start()

    # Request the heartbeat loop to stop without waiting for thread join.
    def request_stop(self) -> None:
        """Signal the heartbeat thread to stop without blocking."""
        self._stop_event.set()

    # Signal the background thread to stop and wait for exit.
    def stop(self, timeout: float = 5.0) -> None:
        """Signal the heartbeat thread to stop and wait for exit."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    # Trigger self fence.
    def _trigger_self_fence(self, reason: str) -> None:
        logger.error("Self-fencing triggered: %s", reason)
        self.lock_lost.set()
        if self.on_self_fence is not None:
            try:
                self.on_self_fence()
            except Exception as exc:
                logger.warning("on_self_fence callback failed: %s", exc)

    # Run.
    def _run(self) -> None:
        conn = None
        first_fail_at: float | None = None

        try:
            while not self._stop_event.wait(self.heartbeat_seconds):
                try:
                    if conn is None or not conn.is_connected():
                        conn = create_direct_connection(self.db_cfg)

                    cur = conn.cursor()
                    try:
                        cur.execute(
                            f"UPDATE {TAB_APP_LOCKS} "
                            "SET HEARTBEAT_AT = UTC_TIMESTAMP(), LAST_LOOP_AT = UTC_TIMESTAMP() "
                            "WHERE LOCK_NAME = %s AND STATUS = 'LOCKED' "
                            "AND WORKER_ID = %s AND FENCE_TOKEN = %s",
                            (GLOBAL_LOCK_NAME, self.worker_id, self.fencing_token),
                        )
                        if cur.rowcount == 0:
                            conn.rollback()
                            if self._stop_event.is_set():
                                return
                            self._trigger_self_fence(
                                f"0 rows updated on {TAB_APP_LOCKS} (lock stolen or released)"
                            )
                            return

                        cur.execute(
                            f"UPDATE {TAB_FTP_FILES} "
                            "SET HEARTBEAT_AT = UTC_TIMESTAMP() "
                            "WHERE FILE_ID = %s AND STATUS = 'RUNNING'",
                            (self.process_id,),
                        )
                        conn.commit()
                        first_fail_at = None
                    finally:
                        cur.close()
                except Exception as exc:
                    now = time.monotonic()
                    if first_fail_at is None:
                        first_fail_at = now
                    elapsed = now - first_fail_at
                    logger.warning(
                        "Heartbeat DB write failed (elapsed=%.2fs / limit=%.2fs): %s",
                        elapsed,
                        self.heartbeat_fail_limit_seconds,
                        exc,
                    )
                    if conn is not None:
                        with contextlib.suppress(Exception):
                            conn.close()
                        conn = None
                    if elapsed >= self.heartbeat_fail_limit_seconds:
                        self._trigger_self_fence(
                            f"Heartbeat failed continuously for {elapsed:.2f}s"
                        )
                        return
        finally:
            if not self._stop_event.is_set() and not self.lock_lost.is_set():
                self._trigger_self_fence("Heartbeat loop exited unexpectedly")
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
