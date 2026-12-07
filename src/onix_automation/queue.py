"""Queue selection, ordering modes, and exponential backoff calculation."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class QueuedCandidate:
    """Eligible file/process record selected from the queue."""

    process_id: int
    file_id: int
    process_status: str
    retry_count: int
    max_retries: int
    remote_file_name: str
    remote_file_path: str
    file_size: int
    checksum: str | None


# Compute bounded exponential backoff in seconds for retry_count (>= 1).
def compute_backoff_seconds(retry_count: int, backoff_base: int, backoff_cap: int) -> int:
    """Compute bounded exponential backoff in seconds for retry_count (>= 1)."""
    exponent = max(0, retry_count - 1)
    return min(backoff_cap, backoff_base * (2**exponent))


# Build the SQL query for picking the next process under FOR UPDATE SKIP LOCKED.
def build_pick_query(ordering_mode: str) -> str:
    """Build the SQL query for picking the next process under FOR UPDATE SKIP LOCKED.

    Both modes order by COALESCE(fr.remote_modified_at, fr.discovered_at) ASC, fr.file_id ASC.
    The defensive retry check uses '<=' so the final allowed retry (retry_count == max_retries)
    is still eligible to run.
    """
    if ordering_mode == "skip_blocked":
        return """
            SELECT
                pm.process_id,
                pm.file_id,
                pm.process_status,
                pm.retry_count,
                pm.max_retries,
                fr.remote_file_name,
                fr.remote_file_path,
                fr.file_size,
                fr.checksum,
                1 AS is_eligible
            FROM process_manager pm
            JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
            WHERE pm.process_status = 'QUEUED'
               OR (
                   pm.process_status = 'FAILED'
                   AND pm.retry_count <= pm.max_retries
                   AND pm.next_retry_at <= UTC_TIMESTAMP()
               )
            ORDER BY COALESCE(fr.remote_modified_at, fr.discovered_at) ASC, fr.file_id ASC
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """

    if ordering_mode == "strict":
        return """
            SELECT
                pm.process_id,
                pm.file_id,
                pm.process_status,
                pm.retry_count,
                pm.max_retries,
                fr.remote_file_name,
                fr.remote_file_path,
                fr.file_size,
                fr.checksum,
                CASE
                    WHEN pm.process_status = 'QUEUED' THEN 1
                    WHEN pm.process_status = 'FAILED'
                         AND pm.retry_count <= pm.max_retries
                         AND pm.next_retry_at <= UTC_TIMESTAMP() THEN 1
                    ELSE 0
                END AS is_eligible
            FROM process_manager pm
            JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
            WHERE pm.process_status NOT IN ('COMPLETED', 'SKIPPED')
            ORDER BY COALESCE(fr.remote_modified_at, fr.discovered_at) ASC, fr.file_id ASC
            LIMIT 1
            FOR UPDATE
        """

    raise ValueError(f"Unsupported ORDERING_MODE: {ordering_mode!r}")


# Execute queue selection inside an active lock transaction.
def pick_next_candidate(cur: Any, ordering_mode: str) -> QueuedCandidate | None:
    """Execute queue selection inside an active lock transaction."""
    sql = build_pick_query(ordering_mode)
    cur.execute(sql)
    row = cur.fetchone()
    if row is None:
        return None

    (
        process_id,
        file_id,
        process_status,
        retry_count,
        max_retries,
        remote_file_name,
        remote_file_path,
        file_size,
        checksum,
        is_eligible,
    ) = row

    if not is_eligible:
        logger.info(
            "Strict ordering blocked by file_id=%s (process_id=%s, status=%s)",
            file_id,
            process_id,
            process_status,
        )
        return None

    return QueuedCandidate(
        process_id=int(process_id),
        file_id=int(file_id),
        process_status=str(process_status),
        retry_count=int(retry_count),
        max_retries=int(max_retries),
        remote_file_name=str(remote_file_name),
        remote_file_path=str(remote_file_path),
        file_size=int(file_size),
        checksum=checksum,
    )
