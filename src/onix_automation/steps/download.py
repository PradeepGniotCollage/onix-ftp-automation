"""DOWNLOAD step: disk check, remote re-stat, atomic .part download, and dedupe check."""

from __future__ import annotations

import logging
import shutil
import uuid
from datetime import UTC
from pathlib import Path
from typing import Any

from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.steps import SkipProcessOutcome, StepContext, sha256_file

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
        raise RetryableError("FTP client is not available for DOWNLOAD")

    ctx.ftp_client.ensure_connected()

    # Fetch authoritative registry metadata (size, remote_modified_at, checksum)
    def _load_reg(conn: Any) -> tuple[int, Any, str | None]:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
            cur.execute(
                "SELECT file_size, remote_modified_at, checksum "
                "FROM ftp_file_registry WHERE file_id = %s",
                (ctx.file_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise NonRetryableError(f"Registry row missing for file_id={ctx.file_id}")
            return int(row[0]), row[1], row[2]
        finally:
            cur.close()

    reg_size, reg_mtime, reg_checksum = ctx.db.run_with_retry(
        _load_reg, operation_name="download_load_registry"
    )

    remote_stat = ctx.ftp_client.stat_file(ctx.remote_file_path)
    if remote_stat is None:
        raise NonRetryableError(f"Remote file missing on FTP: {ctx.remote_file_path}")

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
            raise RetryableError(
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
            raise RetryableError(f"Remote file disappeared during download: {ctx.remote_file_path}")
        post_mtime_naive = (
            post_stat.modified_at.astimezone(UTC).replace(tzinfo=None, microsecond=0)
            if post_stat.modified_at is not None
            else None
        )
        if post_stat.size != reg_size or post_mtime_naive != reg_mtime:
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
            cur.execute(
                "SELECT fr.file_id FROM ftp_file_registry fr "
                "JOIN process_manager pm ON pm.file_id = fr.file_id "
                "WHERE fr.checksum = %s AND fr.file_id <> %s "
                "AND pm.process_status = 'COMPLETED' "
                "LIMIT 1",
                (digest, ctx.file_id),
            )
            dup_row = cur.fetchone()
            if dup_row is not None:
                return True

            cur.execute(
                "UPDATE ftp_file_registry "
                "SET checksum = %s, file_status = 'DOWNLOADED' "
                "WHERE file_id = %s",
                (digest, ctx.file_id),
            )
            cur.execute(
                "INSERT INTO file_artifacts "
                "(file_id, process_id, artifact_type, artifact_name, "
                "storage_path, file_size, checksum, created_at) "
                "VALUES (%s, %s, 'SOURCE_ZIP', %s, %s, %s, %s, UTC_TIMESTAMP())",
                (
                    ctx.file_id,
                    ctx.process_id,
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
