"""DOWNLOAD step: disk check, remote re-stat, atomic .part download, and dedupe check."""

from __future__ import annotations

import inspect
import logging
import shutil
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from onix_automation.errors import (
    NetworkRetryableError,
    NonRetryableError,
    RetryableError,
    TransferAbortedError,
)
from onix_automation.steps import SkipProcessOutcome, StepContext, sha256_file
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FILE_ITEMS, TAB_FTP_FILES

logger = logging.getLogger(__name__)


def _normalize_utc_naive_sec(dt: datetime | None) -> datetime | None:
    """Normalize a naive-UTC or tz-aware datetime to naive UTC whole seconds."""
    if dt is None:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt.replace(microsecond=0)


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

    reg_mtime_norm = _normalize_utc_naive_sec(reg_mtime)
    remote_mtime_naive = _normalize_utc_naive_sec(remote_stat.modified_at)
    check_download_mtime = getattr(ctx.app_cfg.ftp, "post_download_mtime_check", True)
    if remote_stat.size != reg_size or (
        check_download_mtime and remote_mtime_naive != reg_mtime_norm
    ):
        raise SkipProcessOutcome(
            reason=(
                f"Remote file superseded after registration "
                f"(size {reg_size}->{remote_stat.size}, "
                f"mtime {reg_mtime_norm}->{remote_mtime_naive})"
            ),
            event_type="SUPERSEDED",
            registry_status="FAILED",
        )

    final_path = download_dir / f"{ctx.file_id}_{ctx.remote_file_name}"

    def _call_download_file(target_path: Path) -> None:
        dl_fn = ctx.ftp_client.download_file
        try:
            sig = inspect.signature(dl_fn)
            has_shutdown = "shutdown_event" in sig.parameters
            has_exp = "expected_size" in sig.parameters
        except (TypeError, ValueError):
            has_shutdown = False
            has_exp = False
        kw: dict[str, Any] = {}
        if has_shutdown:
            kw["shutdown_event"] = ctx.shutdown_event
        if has_exp:
            kw["expected_size"] = reg_size
        if kw:
            try:
                dl_fn(ctx.remote_file_path, target_path, **kw)
                return
            except TypeError:
                pass
        dl_fn(ctx.remote_file_path, target_path)

    # Issue 9: If a previously downloaded file exists on disk with matching DB size & SHA-256,
    # verify checksum and reconcile without re-downloading over FTP/SFTP.
    if final_path.is_file() and reg_checksum:
        existing_size = final_path.stat().st_size
        if existing_size == reg_size:
            existing_sha = sha256_file(final_path)
            if existing_sha == reg_checksum:
                logger.info(
                    "Reusing verified local download for file_id=%s (%s): size=%d bytes, sha256=%s",
                    ctx.file_id,
                    ctx.remote_file_name,
                    existing_size,
                    existing_sha[:12],
                )

                def _reconcile_existing(conn: Any) -> None:
                    cur = conn.cursor()
                    try:
                        ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                        cur.execute(
                            f"UPDATE {TAB_FTP_FILES} "
                            "SET FILE_STATUS = 'DOWNLOADED', CHECKSUM = %s "
                            "WHERE FILE_ID = %s",
                            (existing_sha, ctx.file_id),
                        )
                        cur.execute(
                            f"SELECT ITEM_ID FROM {TAB_FILE_ITEMS} "
                            "WHERE FILE_ID = %s AND KIND = 'SOURCE_ZIP' LIMIT 1",
                            (ctx.file_id,),
                        )
                        if cur.fetchone() is None:
                            cur.execute(
                                f"INSERT INTO {TAB_FILE_ITEMS} "
                                "(FILE_ID, KIND, NAME, PATH, PATH_HASH, SIZE, "
                                "CHECKSUM, STATUS, CREATED_AT) "
                                "VALUES (%s, 'SOURCE_ZIP', %s, %s, NULL, %s, %s, "
                                "NULL, UTC_TIMESTAMP())",
                                (
                                    ctx.file_id,
                                    ctx.remote_file_name,
                                    str(final_path),
                                    existing_size,
                                    existing_sha,
                                ),
                            )
                    finally:
                        cur.close()

                ctx.db.run_with_retry(_reconcile_existing, operation_name="download_reconcile")
                ctx.local_zip_path = final_path
                ctx.source_zip_checksum = existing_sha
                return 1
            logger.warning(
                "Local download checksum mismatch for file_id=%s (%s): "
                "expected=%s actual=%s; re-downloading",
                ctx.file_id,
                ctx.remote_file_name,
                reg_checksum,
                existing_sha,
            )
        else:
            logger.warning(
                "Local download size mismatch for file_id=%s (%s): "
                "expected=%d actual=%d; discarding partial file",
                ctx.file_id,
                ctx.remote_file_name,
                reg_size,
                existing_size,
            )

    if ctx.shutdown_event is not None and ctx.shutdown_event.is_set():
        raise TransferAbortedError(
            f"Download cancelled before start due to shutdown: {ctx.remote_file_name}"
        )

    part_path = download_dir / f"{ctx.file_id}_{ctx.remote_file_name}.{uuid.uuid4().hex[:8]}.part"
    dl_started_mono = time.monotonic()
    logger.info(
        "Download started for file_id=%s (%s): expected_size=%d bytes, retries=%d",
        ctx.file_id,
        ctx.remote_file_name,
        reg_size,
        reg_retries,
    )
    try:
        _call_download_file(part_path)
        if ctx.shutdown_event is not None and ctx.shutdown_event.is_set():
            raise TransferAbortedError(
                f"Download aborted on shutdown before verification: {ctx.remote_file_name}"
            )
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
        post_mtime_naive = _normalize_utc_naive_sec(post_stat.modified_at)
        if post_stat.size != reg_size or (
            check_download_mtime and post_mtime_naive != reg_mtime_norm
        ):
            raise SkipProcessOutcome(
                reason=(
                    f"Remote file changed during download "
                    f"(size {reg_size}->{post_stat.size}, "
                    f"mtime {reg_mtime_norm}->{post_mtime_naive})"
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
        if ctx.shutdown_event is not None and ctx.shutdown_event.is_set():
            raise TransferAbortedError(
                f"Download aborted on shutdown before staging commit: {ctx.remote_file_name}"
            )
        dl_elapsed = max(0.001, time.monotonic() - dl_started_mono)
        avg_kbps = (actual_size / 1024.0) / dl_elapsed
        logger.info(
            "Download transfer finished for file_id=%s (%s): "
            "size=%d bytes, duration=%.2fs, avg_kbps=%.1f, retries=%d",
            ctx.file_id,
            ctx.remote_file_name,
            actual_size,
            dl_elapsed,
            avg_kbps,
            reg_retries,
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
