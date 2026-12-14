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
def build_pick_query(ordering_mode: str, key_mode: str = "date_seq") -> str:
    """Build the SQL query for picking the next process under FOR UPDATE SKIP LOCKED.

    Supports key_mode='date_seq' (default), 'seq', and 'mtime', always ordering
    ADD before UPD within the same group.
    """
    type_rank_sql = (
        "CASE "
        "WHEN LOWER(ff.file_name) LIKE '%.add.zip' THEN 0 "
        "WHEN LOWER(ff.file_name) LIKE '%.upd.zip' THEN 1 "
        "ELSE 2 "
        "END ASC"
    )
    if key_mode == "mtime":
        order_by = f"COALESCE(ff.remote_mtime, ff.found_at) ASC, {type_rank_sql}, ff.file_id ASC"
    elif key_mode == "seq":
        order_by = (
            f"(ff.file_seq IS NULL) ASC, ff.file_seq ASC, {type_rank_sql}, "
            "COALESCE(ff.remote_mtime, ff.found_at) ASC, ff.file_id ASC"
        )
    else:
        date_expr = "REGEXP_SUBSTR(ff.file_name, '(19|20)[0-9]{2}[-_]?[01][0-9][-_]?[0-3][0-9]')"
        date_present = f"({date_expr} IS NULL)"
        date_norm = f"REPLACE(REPLACE(COALESCE({date_expr}, ''), '-', ''), '_', '')"
        order_by = (
            f"{date_present} ASC, {date_norm} ASC, "
            f"(ff.file_seq IS NULL) ASC, ff.file_seq ASC, {type_rank_sql}, "
            "COALESCE(ff.remote_mtime, ff.found_at) ASC, ff.file_id ASC"
        )

    if ordering_mode == "skip_blocked":
        return f"""
            SELECT
                ff.file_id AS process_id,
                ff.file_id,
                ff.status,
                ff.retries,
                ff.max_retries,
                ff.file_name,
                ff.file_path,
                ff.file_size,
                ff.checksum,
                1 AS is_eligible
            FROM ftp_files ff
            WHERE ff.status = 'QUEUED'
               OR (
                   ff.status = 'FAILED'
                   AND ff.retries <= ff.max_retries
                   AND ff.retry_at <= UTC_TIMESTAMP()
               )
            ORDER BY {order_by}
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """

    if ordering_mode == "strict":
        return f"""
            SELECT
                ff.file_id AS process_id,
                ff.file_id,
                ff.status,
                ff.retries,
                ff.max_retries,
                ff.file_name,
                ff.file_path,
                ff.file_size,
                ff.checksum,
                CASE
                    WHEN ff.status = 'QUEUED' THEN 1
                    WHEN ff.status = 'FAILED'
                         AND ff.retries <= ff.max_retries
                         AND ff.retry_at <= UTC_TIMESTAMP() THEN 1
                    ELSE 0
                END AS is_eligible
            FROM ftp_files ff
            WHERE ff.status NOT IN ('COMPLETED', 'SKIPPED')
            ORDER BY {order_by}
            LIMIT 1
            FOR UPDATE
        """

    raise ValueError(f"Unsupported ORDERING_MODE: {ordering_mode!r}")


# Execute queue selection inside an active lock transaction.
def pick_next_candidate(
    cur: Any, ordering_mode: str, *, key_mode: str = "date_seq"
) -> QueuedCandidate | None:
    """Execute queue selection inside an active lock transaction."""
    sql = build_pick_query(ordering_mode, key_mode=key_mode)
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
