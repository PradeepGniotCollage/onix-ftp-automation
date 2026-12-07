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

from mysql.connector import Error as MySQLError

from onix_automation.config import DbConfig, OrchestratorConfig
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.errors import LockLostError
from onix_automation.events import record_event
from onix_automation.queue import compute_backoff_seconds, pick_next_candidate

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
) -> str:
    """Transition a failed/lost/interrupted process to FAILED (retry scheduled) or HOLD.

    When increment_retry=False (e.g. SIGTERM), leaves retry_count unchanged and sets
    next_retry_at = UTC_TIMESTAMP(). Never leaves FAILED with NULL next_retry_at.
    Returns the resulting process_status ('FAILED' or 'HOLD').
    """
    cur.execute(
        "SELECT retry_count, max_retries FROM process_manager WHERE process_id = %s FOR UPDATE",
        (process_id,),
    )
    row = cur.fetchone()
    if row is None:
        return "HOLD"

    retry_count, max_retries = int(row[0]), int(row[1])
    if not increment_retry:
        cur.execute(
            "UPDATE process_manager "
            "SET process_status = 'FAILED', next_retry_at = UTC_TIMESTAMP(), "
            "error_message = %s, last_heartbeat_at = NULL "
            "WHERE process_id = %s",
            (error_message, process_id),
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

    if retry_count < max_retries:
        new_retry = retry_count + 1
        delay = compute_backoff_seconds(new_retry, backoff_base, backoff_cap)
        cur.execute(
            "UPDATE process_manager "
            "SET process_status = 'FAILED', retry_count = %s, "
            "next_retry_at = DATE_ADD(UTC_TIMESTAMP(), INTERVAL %s SECOND), "
            "error_message = %s, last_heartbeat_at = NULL "
            "WHERE process_id = %s",
            (new_retry, delay, error_message, process_id),
        )
        record_event(
            cur,
            file_id=file_id,
            process_id=process_id,
            run_id=run_id,
            event_type=event_type,
            event_message=f"{error_message} (retry {new_retry}/{max_retries} in {delay}s)",
        )
        return "FAILED"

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
        "UPDATE process_manager "
        "SET process_status = 'HOLD', next_retry_at = NULL, "
        "error_message = %s, last_heartbeat_at = NULL "
        "WHERE process_id = %s",
        (error_message, process_id),
    )
    cur.execute(
        "UPDATE ftp_file_registry SET file_status = 'FAILED' WHERE file_id = %s",
        (file_id,),
    )
    record_event(
        cur,
        file_id=file_id,
        process_id=process_id,
        run_id=run_id,
        event_type=hold_event_type,
        event_message=f"{error_message} (retries exhausted: {retry_count}/{max_retries})",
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
) -> None:
    apply_process_failure_in_tx(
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
        "UPDATE process_step_attempts "
        "SET step_status = 'FAILED', completed_at = UTC_TIMESTAMP(), "
        "error_message = 'worker lost' "
        "WHERE process_id = %s AND step_status = 'RUNNING'",
        (process_id,),
    )
    cur.execute(
        "UPDATE extracted_file_items "
        "SET item_status = 'EXTRACTED' "
        "WHERE process_id = %s AND item_status = 'PROCESSING'",
        (process_id,),
    )


class LockManager:
    """Manages ONIX_GLOBAL_LOCK acquisition, stale takeover, fencing, and release."""

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        db: DatabaseManager,
        orch_cfg: OrchestratorConfig,
        worker_id: str | None = None,
    ) -> None:
        self.db = db
        self.orch_cfg = orch_cfg
        self.worker_id = worker_id or make_worker_id()

    # Acquire ONIX_GLOBAL_LOCK (or take over stale lock) and pick next file in one tx.
    def acquire_and_pick(self, *, run_id: int) -> LockAcquisition | None:
        """Acquire ONIX_GLOBAL_LOCK (or take over stale lock) and pick next file in one tx."""

        # Run this database operation inside a retryable transaction.
        def _op(conn: Any) -> LockAcquisition | None:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT process_id, worker_id, fencing_token, lock_status, "
                    "lease_timeout_seconds, "
                    "(COALESCE(heartbeat_at, locked_at) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)) AS is_stale "
                    "FROM automation_lock "
                    "WHERE lock_name = %s FOR UPDATE",
                    (self.orch_cfg.lease_timeout_seconds, GLOBAL_LOCK_NAME),
                )
                lock_row = cur.fetchone()
                if lock_row is None:
                    raise RuntimeError(f"Missing global lock row {GLOBAL_LOCK_NAME!r}")

                (
                    old_process_id,
                    _old_worker,
                    fencing_token,
                    lock_status,
                    lease_timeout,
                    is_stale,
                ) = lock_row

                if lock_status == "LOCKED" and not is_stale:
                    return None

                if lock_status == "LOCKED" and is_stale and old_process_id is not None:
                    cur.execute(
                        "SELECT file_id FROM process_manager WHERE process_id = %s",
                        (old_process_id,),
                    )
                    pm_row = cur.fetchone()
                    if pm_row is not None:
                        _recover_lost_process(
                            cur,
                            process_id=int(old_process_id),
                            file_id=int(pm_row[0]),
                            run_id=run_id,
                            backoff_base=self.orch_cfg.backoff_base,
                            backoff_cap=self.orch_cfg.backoff_cap,
                        )

                # Recover any orphan RUNNING processes not holding the lock
                effective_lease = self.orch_cfg.lease_timeout_seconds
                cur.execute(
                    "SELECT process_id, file_id FROM process_manager "
                    "WHERE process_status = 'RUNNING' "
                    "AND (%s IS NULL OR process_id <> %s) "
                    "AND COALESCE(last_heartbeat_at, started_at) < "
                    "DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) "
                    "FOR UPDATE",
                    (old_process_id, old_process_id, effective_lease),
                )
                for orphan_pid, orphan_fid in cur.fetchall():
                    _recover_lost_process(
                        cur,
                        process_id=int(orphan_pid),
                        file_id=int(orphan_fid),
                        run_id=run_id,
                        backoff_base=self.orch_cfg.backoff_base,
                        backoff_cap=self.orch_cfg.backoff_cap,
                    )

                candidate = pick_next_candidate(cur, self.orch_cfg.ordering_mode)
                if candidate is None:
                    if lock_status == "LOCKED":
                        cur.execute(
                            "UPDATE automation_lock "
                            "SET lock_status = 'RELEASED', process_id = NULL, "
                            "worker_id = NULL, released_at = UTC_TIMESTAMP() "
                            "WHERE lock_name = %s",
                            (GLOBAL_LOCK_NAME,),
                        )
                    return None

                new_token = int(fencing_token) + 1
                cur.execute(
                    "UPDATE automation_lock "
                    "SET lock_status = 'LOCKED', process_id = %s, worker_id = %s, "
                    "fencing_token = %s, locked_at = UTC_TIMESTAMP(), "
                    "heartbeat_at = UTC_TIMESTAMP(), released_at = NULL "
                    "WHERE lock_name = %s",
                    (candidate.process_id, self.worker_id, new_token, GLOBAL_LOCK_NAME),
                )
                cur.execute(
                    "UPDATE process_manager "
                    "SET process_status = 'RUNNING', "
                    "started_at = COALESCE(started_at, UTC_TIMESTAMP()), "
                    "last_heartbeat_at = UTC_TIMESTAMP(), next_retry_at = NULL "
                    "WHERE process_id = %s",
                    (candidate.process_id,),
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

        return self.db.run_with_retry(_op, operation_name="acquire_and_pick")

    # Verify lock ownership and fencing_token inside the active transaction.
    def assert_fenced(self, conn: Any, fencing_token: int) -> None:
        """Verify lock ownership and fencing_token inside the active transaction."""
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT 1 FROM automation_lock "
                "WHERE lock_name = %s AND lock_status = 'LOCKED' "
                "AND worker_id = %s AND fencing_token = %s "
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
                "UPDATE automation_lock "
                "SET lock_status = 'RELEASED', process_id = NULL, "
                "worker_id = NULL, released_at = UTC_TIMESTAMP() "
                "WHERE lock_name = %s AND lock_status = 'LOCKED' "
                "AND worker_id = %s AND fencing_token = %s",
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
                            "UPDATE automation_lock "
                            "SET heartbeat_at = UTC_TIMESTAMP() "
                            "WHERE lock_name = %s AND lock_status = 'LOCKED' "
                            "AND worker_id = %s AND fencing_token = %s",
                            (GLOBAL_LOCK_NAME, self.worker_id, self.fencing_token),
                        )
                        if cur.rowcount == 0:
                            conn.rollback()
                            self._trigger_self_fence(
                                "0 rows updated on automation_lock (lock stolen or released)"
                            )
                            return

                        cur.execute(
                            "UPDATE process_manager "
                            "SET last_heartbeat_at = UTC_TIMESTAMP() "
                            "WHERE process_id = %s AND process_status = 'RUNNING'",
                            (self.process_id,),
                        )
                        conn.commit()
                        first_fail_at = None
                    finally:
                        cur.close()
                except (MySQLError, OSError) as exc:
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
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()
