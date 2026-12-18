"""DOWNLOAD step: disk check, remote re-stat, atomic .part download, and dedupe check."""

from __future__ import annotations

import logging
import shutil
import uuid
from datetime import UTC
from pathlib import Path
from typing import Any

from onix_automation.errors import NetworkRetryableError, NonRetryableError, RetryableError
from onix_automation.steps import SkipProcessOutcome, StepContext, sha256_file
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FILE_ITEMS, TAB_FTP_FILES

logger = logging.getLogger(__name__)


# Check disk space.
def _check_disk_space(target_dir: Path, required_bytes: int) -> None:
    target_dir.mkdir(parents=True, exist_ok=True)
    free_bytes = shutil.disk_usage(target_dir).free
    if free_bytes < required_bytes:
        raise RetryableError(
            f"Insufficient disk space in {target_dir}: free={free_bytes}, required={required_bytes}"
        )


# Execute DOWNLOAD step. Returns records_processed (1) or raises.
def run_download(ctx: StepContext) -> int | None:
    """Execute DOWNLOAD step. Returns records_processed (1) or raises."""
    download_dir = ctx.app_cfg.storage.download_dir
    min_free = ctx.app_cfg.storage.min_free_disk_bytes
    _check_disk_space(download_dir, ctx.expected_file_size + min_free)

    if ctx.ftp_client is None:
        raise NetworkRetryableError("FTP client is not available for DOWNLOAD")

    ctx.ftp_client.ensure_connected()

    # Fetch authoritative registry metadata (size, remote_modified_at, checksum, retries)
    def _load_reg(conn: Any) -> tuple[int, Any, str | None, int, int, int]:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
            cur.execute(
                "SELECT FILE_SIZE, REMOTE_MTIME, CHECKSUM, RETRIES, NETWORK_RETRIES, MAX_RETRIES "
                f"FROM {TAB_FTP_FILES} WHERE FILE_ID = %s",
                (ctx.file_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise NonRetryableError(f"Registry row missing for file_id={ctx.file_id}")
            return (
                int(row[0]),
                row[1],
                row[2],
                int(row[3]) if len(row) > 3 and row[3] is not None else 0,
                int(row[4]) if len(row) > 4 and row[4] is not None else 0,
                int(row[5]) if len(row) > 5 and row[5] is not None else 3,
            )
        finally:
            cur.close()

    reg_size, reg_mtime, reg_checksum, reg_retries, reg_net_retries, reg_max_retries = (
        ctx.db.run_with_retry(_load_reg, operation_name="download_load_registry")
    )

    remote_stat = ctx.ftp_client.stat_file(ctx.remote_file_path)
    if remote_stat is None:

        def _load_missing_history(conn: Any) -> tuple[int, int | None]:
            cur = conn.cursor()
            try:
                cur.execute(
                    f"SELECT COALESCE(MAX(HISTORY_ID), 0) FROM {TAB_FILE_HISTORY} "
                    "WHERE FILE_ID = %s AND KIND = 'EVENT' AND NAME = 'REQUEUED'",
                    (ctx.file_id,),
                )
                req_row = cur.fetchone()
                min_hid = int(req_row[0]) if req_row and req_row[0] else 0
                cur.execute(
                    "SELECT COUNT(*), TIMESTAMPDIFF(SECOND, MIN(STARTED_AT), UTC_TIMESTAMP()) "
                    f"FROM {TAB_FILE_HISTORY} "
                    "WHERE FILE_ID = %s AND HISTORY_ID > %s "
                    "AND KIND = 'EVENT' AND NAME = 'STEP_FAILED' "
                    "AND MESSAGE LIKE 'Remote file missing%'",
                    (ctx.file_id, min_hid),
                )
                mrow = cur.fetchone()
                if not mrow:
                    return 0, None
                cnt = int(mrow[0])
                age = int(mrow[1]) if mrow[1] is not None else None
                return cnt, age
            finally:
                cur.close()

        missing_count, missing_age_sec = ctx.db.run_with_retry(
            _load_missing_history, operation_name="download_load_missing_history"
        )
        proc_retries = max(0, reg_retries - reg_net_retries)
        if (
            missing_count >= 3
            or (missing_age_sec is not None and missing_age_sec >= 900)
            or proc_retries >= reg_max_retries
        ):
            raise SkipProcessOutcome(
                reason=f"Remote file missing on FTP after retries: {ctx.remote_file_path}",
                event_type="REMOTE_GONE",
                registry_status="FAILED",
            )
        raise RetryableError(f"Remote file missing on FTP: {ctx.remote_file_path}")

    remote_mtime_naive = (
        remote_stat.modified_at.astimezone(UTC).replace(tzinfo=None, microsecond=0)
        if remote_stat.modified_at is not None
        else None
    )
    if remote_stat.size != reg_size or remote_mtime_naive != reg_mtime:
        raise SkipProcessOutcome(
            reason=(
                f"Remote file superseded after registration "
                f"(size {reg_size}->{remote_stat.size}, mtime {reg_mtime}->{remote_mtime_naive})"
            ),
            event_type="SUPERSEDED",
            registry_status="FAILED",
        )

    final_path = download_dir / f"{ctx.file_id}_{ctx.remote_file_name}"
    part_path = download_dir / f"{ctx.file_id}_{ctx.remote_file_name}.{uuid.uuid4().hex[:8]}.part"
    try:
        ctx.ftp_client.download_file(ctx.remote_file_path, part_path)
        actual_size = part_path.stat().st_size
        if actual_size != reg_size:
            raise NetworkRetryableError(
                f"Downloaded size mismatch for {ctx.remote_file_name}: "
                f"expected={reg_size}, actual={actual_size}"
            )
        post_stat = ctx.ftp_client.stat_file(ctx.remote_file_path)
        if post_stat is None:
            logger.warning(
                "Remote file %s disappeared during download (file_id=%s)",
                ctx.remote_file_path,
                ctx.file_id,
            )
            raise NetworkRetryableError(
                f"Remote file disappeared during download: {ctx.remote_file_path}"
            )
        post_mtime_naive = (
            post_stat.modified_at.astimezone(UTC).replace(tzinfo=None, microsecond=0)
            if post_stat.modified_at is not None
            else None
        )
        check_post_mtime = getattr(ctx.app_cfg.ftp, "post_download_mtime_check", True)
        if post_stat.size != reg_size or (check_post_mtime and post_mtime_naive != reg_mtime):
            raise SkipProcessOutcome(
                reason=(
                    f"Remote file changed during download "
                    f"(size {reg_size}->{post_stat.size}, "
                    f"mtime {reg_mtime}->{post_mtime_naive})"
                ),
                event_type="SUPERSEDED",
                registry_status="FAILED",
            )
        digest = sha256_file(part_path)
        if reg_checksum is not None and digest != reg_checksum:
            part_path.unlink(missing_ok=True)
            raise NonRetryableError(
                f"Source file changed on FTP (expected sha256={reg_checksum}, got={digest})"
            )
        part_path.replace(final_path)
    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    # Content-duplicate check against already COMPLETED files (excluding self)
    def _record_download_or_dup(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
            if ctx.app_cfg.orch.dedupe_by_content:
                cur.execute(
                    f"SELECT ff.CHECKSUM FROM {TAB_FTP_FILES} ff "
                    "WHERE ff.FILE_ID <> %s "
                    "AND ff.STATUS = 'COMPLETED' "
                    "ORDER BY ff.COMPLETED_AT DESC, ff.FILE_ID DESC "
                    "LIMIT 1",
                    (ctx.file_id,),
                )
                latest_row = cur.fetchone()
                if latest_row is not None and latest_row[0] == digest:
                    return True

            cur.execute(
                f"UPDATE {TAB_FTP_FILES} "
                "SET CHECKSUM = %s, FILE_STATUS = 'DOWNLOADED' "
                "WHERE FILE_ID = %s",
                (digest, ctx.file_id),
            )
            cur.execute(
                f"INSERT INTO {TAB_FILE_ITEMS} "
                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, CHECKSUM, STATUS, CREATED_AT) "
                "VALUES (%s, 'SOURCE_ZIP', %s, %s, NULL, %s, %s, NULL, UTC_TIMESTAMP())",
                (
                    ctx.file_id,
                    ctx.remote_file_name,
                    str(final_path),
                    actual_size,
                    digest,
                ),
            )
            return False
        finally:
            cur.close()

    is_dup = ctx.db.run_with_retry(_record_download_or_dup, operation_name="download_record")
    if is_dup:
        final_path.unlink(missing_ok=True)
        raise SkipProcessOutcome(
            reason=f"Content duplicate of an already COMPLETED file (sha256={digest})",
            event_type="DUPLICATE_SKIPPED",
            registry_status="DUPLICATE",
        )

    ctx.local_zip_path = final_path
    ctx.source_zip_checksum = digest
    return 1
