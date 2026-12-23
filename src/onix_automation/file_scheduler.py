"""Queue selection, ordering modes, and exponential backoff calculation."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from onix_automation.ordering import file_ordering_key
from onix_automation.tables import TAB_FTP_FILES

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
        "WHEN LOWER(ff.FILE_PATH) LIKE '%.add.zip' THEN 0 "
        "WHEN LOWER(ff.FILE_PATH) LIKE '%.upd.zip' THEN 1 "
        "ELSE 2 "
        "END ASC"
    )
    if key_mode == "mtime":
        order_by = f"COALESCE(ff.REMOTE_MTIME, ff.FOUND_AT) ASC, {type_rank_sql}, ff.FILE_ID ASC"
    elif key_mode == "seq":
        order_by = (
            f"(ff.FILE_SEQ IS NULL) ASC, ff.FILE_SEQ ASC, {type_rank_sql}, "
            "COALESCE(ff.REMOTE_MTIME, ff.FOUND_AT) ASC, ff.FILE_ID ASC"
        )
    else:
        date_expr = (
            "REGEXP_SUBSTR("
            "SUBSTRING_INDEX(ff.FILE_PATH, '/', -1), "
            "'(19|20)[0-9]{2}[-_]?[01][0-9][-_]?[0-3][0-9]'"
            ")"
        )
        date_present = f"({date_expr} IS NULL)"
        date_norm = f"REPLACE(REPLACE(COALESCE({date_expr}, ''), '-', ''), '_', '')"
        order_by = (
            f"{date_present} ASC, {date_norm} ASC, "
            f"(ff.FILE_SEQ IS NULL) ASC, ff.FILE_SEQ ASC, {type_rank_sql}, "
            "COALESCE(ff.REMOTE_MTIME, ff.FOUND_AT) ASC, ff.FILE_ID ASC"
        )

    if ordering_mode == "skip_blocked":
        return f"""
            SELECT
                ff.FILE_ID AS process_id,
                ff.FILE_ID,
                ff.STATUS,
                ff.RETRIES,
                ff.MAX_RETRIES,
                SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
                ff.FILE_PATH,
                ff.FILE_SIZE,
                ff.CHECKSUM,
                1 AS is_eligible
            FROM {TAB_FTP_FILES} ff
            WHERE ff.STATUS = 'SCHEDULED'
               OR (
                   ff.STATUS = 'FAILED'
                   AND (ff.RETRIES <= ff.MAX_RETRIES OR ff.NETWORK_RETRIES > 0)
                   AND (ff.RETRIES - ff.NETWORK_RETRIES) <= ff.MAX_RETRIES
                   AND ff.RETRY_AT <= UTC_TIMESTAMP()
               )
            ORDER BY {order_by}
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """

    if ordering_mode == "strict":
        return f"""
            SELECT
                ff.FILE_ID AS process_id,
                ff.FILE_ID,
                ff.STATUS,
                ff.RETRIES,
                ff.MAX_RETRIES,
                SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
                ff.FILE_PATH,
                ff.FILE_SIZE,
                ff.CHECKSUM,
                CASE
                    WHEN ff.STATUS = 'SCHEDULED' THEN 1
                    WHEN ff.STATUS = 'FAILED'
                         AND (ff.RETRIES <= ff.MAX_RETRIES OR ff.NETWORK_RETRIES > 0)
                         AND (ff.RETRIES - ff.NETWORK_RETRIES) <= ff.MAX_RETRIES
                         AND ff.RETRY_AT <= UTC_TIMESTAMP() THEN 1
                    ELSE 0
                END AS is_eligible
            FROM {TAB_FTP_FILES} ff
            WHERE ff.STATUS IN ('SCHEDULED', 'RUNNING', 'FAILED', 'HOLD')
              AND NOT (
                  ff.STATUS = 'HOLD'
                  AND COALESCE(ff.ERROR_MSG, '') LIKE '[STRICT_BLOCK_TIMEOUT]%'
              )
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


def find_newer_completed_file(
    cur: Any,
    file_id: int,
    *,
    key_mode: str = "date_seq",
) -> tuple[int, str] | None:
    """Return ``(newer_file_id, newer_file_name)`` if a newer file is already COMPLETED.

    Used under ORDERING_MODE=skip_blocked before retrying an older FAILED file so
    that stale older data cannot silently overwrite newer COMPLETED records.
    """
    cur.execute(
        f"SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME, "
        "REMOTE_MTIME, FOUND_AT "
        f"FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
        (file_id,),
    )
    cand_row = cur.fetchone()
    if cand_row is None:
        return None
    cand_fid, cand_name, cand_mtime, cand_found = cand_row
    cand_key = file_ordering_key(
        str(cand_name),
        cand_mtime,
        cand_found,
        file_id=int(cand_fid),
        key_mode=key_mode,
    )

    cur.execute(
        f"SELECT FILE_ID, SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME, "
        "REMOTE_MTIME, FOUND_AT "
        f"FROM {TAB_FTP_FILES} "
        "WHERE STATUS = 'COMPLETED' AND FILE_ID <> %s",
        (file_id,),
    )
    for row in cur.fetchall():
        other_fid, other_name, other_mtime, other_found = row
        other_key = file_ordering_key(
            str(other_name),
            other_mtime,
            other_found,
            file_id=int(other_fid),
            key_mode=key_mode,
        )
        if other_key > cand_key:
            return (int(other_fid), str(other_name))
    return None
