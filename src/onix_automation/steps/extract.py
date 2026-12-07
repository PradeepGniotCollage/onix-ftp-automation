"""EXTRACT step: staging extraction, item classification, DB upsert, and backup publish."""

from __future__ import annotations

import errno
import fnmatch
import logging
import shutil
import uuid
import zipfile
from pathlib import Path
from typing import Any

from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.steps import StepContext, sha256_file
from onix_automation.steps.zip_validate import validate_zip_archive

logger = logging.getLogger(__name__)


# Classify an extracted item deterministically into ADD, XML, DD, UPD, or OTHER.
def classify_item(
    rel_path: str,
    *,
    dd_patterns: tuple[str, ...],
    upd_patterns: tuple[str, ...],
) -> str:
    """Classify an extracted item deterministically into ADD, XML, DD, UPD, or OTHER."""
    name_lower = Path(rel_path).name.lower()
    for pat in dd_patterns:
        if fnmatch.fnmatch(name_lower, pat.lower()):
            return "DD"
    for pat in upd_patterns:
        if fnmatch.fnmatch(name_lower, pat.lower()):
            return "UPD"
    if name_lower.endswith(".add"):
        return "ADD"
    if name_lower.endswith(".xml"):
        return "XML"
    return "OTHER"


# Return True for POSIX ENOSPC or Windows ERROR_DISK_FULL (WinError 112).
def _is_disk_full_os_error(exc: OSError) -> bool:
    """Return True for POSIX ENOSPC or Windows ERROR_DISK_FULL (WinError 112)."""
    return exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) == 112


# Remove a directory tree and log any cleanup failures with path and file_id.
def _safe_rmtree(path: Path, *, file_id: int) -> None:
    """Remove a directory tree and log any cleanup failures with path and file_id."""
    if not path.exists():
        return

    # Log any file or folder deletion errors during cleanup.
    def _on_error(_func: Any, failed_path: str, exc_info: Any) -> None:
        err = exc_info[1] if isinstance(exc_info, tuple) and len(exc_info) > 1 else exc_info
        logger.warning(
            "Failed to clean extract directory %s (path=%s) for file_id=%s: %s",
            path,
            failed_path,
            file_id,
            err,
        )

    try:
        shutil.rmtree(path, onerror=_on_error)
    except Exception as exc:
        logger.warning(
            "Failed to clean extract directory %s for file_id=%s: %s",
            path,
            file_id,
            exc,
        )


# Recover from interrupted publish (.old-*) and clean orphan .staging-* dirs.
def recover_extract_dirs(extracted_root: Path, file_id: int) -> None:
    """Recover from interrupted publish (.old-*) and clean orphan .staging-* dirs."""
    extracted_root.mkdir(parents=True, exist_ok=True)
    target_dir = extracted_root / str(file_id)

    old_dirs = sorted(extracted_root.glob(f"{file_id}.old-*"))
    if not target_dir.exists() and old_dirs:
        old_dirs[0].replace(target_dir)
        old_dirs = old_dirs[1:]

    for stale_old in old_dirs:
        if stale_old.is_dir():
            _safe_rmtree(stale_old, file_id=file_id)

    for orphan_staging in extracted_root.glob(f"{file_id}.staging-*"):
        if orphan_staging.is_dir():
            _safe_rmtree(orphan_staging, file_id=file_id)


# Publish staging_dir to target_dir using a reversible .old backup protocol.
def publish_staging_with_rollback(
    *,
    staging_dir: Path,
    target_dir: Path,
    file_id: int,
) -> None:
    """Publish staging_dir to target_dir using a reversible .old backup protocol."""
    old_dir: Path | None = None
    if target_dir.exists():
        old_dir = target_dir.parent / f"{file_id}.old-{uuid.uuid4().hex[:8]}"
        target_dir.replace(old_dir)

    try:
        staging_dir.replace(target_dir)
    except Exception as exc:
        if old_dir is not None and old_dir.exists() and not target_dir.exists():
            try:
                old_dir.replace(target_dir)
            except Exception as rollback_exc:
                logger.error("Failed to roll back %s -> %s: %s", old_dir, target_dir, rollback_exc)
        raise RetryableError(f"Failed to publish extracted directory {target_dir}: {exc}") from exc

    if old_dir is not None and old_dir.exists():
        _safe_rmtree(old_dir, file_id=file_id)
        if old_dir.exists():
            logger.error(
                "Backup directory cleanup failed for file_id=%s: %s still exists",
                file_id,
                old_dir,
            )
            raise RetryableError(
                f"Failed to clean up backup directory {old_dir} for file_id={file_id}"
            )


# Copy stream in 64 KiB chunks, enforcing actual decompressed byte limits.
def _copy_bounded(
    src: Any,
    dst: Any,
    *,
    entry_name: str,
    max_file_bytes: int,
    max_remaining_total: int,
) -> int:
    """Copy stream in 64 KiB chunks, enforcing actual decompressed byte limits."""
    written = 0
    chunk_size = 65536
    while True:
        chunk = src.read(chunk_size)
        if not chunk:
            break
        written += len(chunk)
        if written > max_file_bytes:
            raise NonRetryableError(
                f"Decompressed entry {entry_name!r} exceeds MAX_FILE_BYTES ({max_file_bytes})"
            )
        if written > max_remaining_total:
            raise NonRetryableError("Actual total decompressed bytes exceed MAX_UNCOMPRESSED_BYTES")
        dst.write(chunk)
    return written


# Execute EXTRACT step and return count of extracted items.
def run_extract(ctx: StepContext) -> int | None:
    """Execute EXTRACT step and return count of extracted items."""
    if ctx.local_zip_path is None:
        raise RetryableError("No local ZIP path available for EXTRACT")

    extracted_root = ctx.app_cfg.storage.extracted_dir
    recover_extract_dirs(extracted_root, ctx.file_id)

    entries = validate_zip_archive(ctx.local_zip_path, ctx.app_cfg.zip_val)
    declared_total = sum(e.file_size for e in entries)
    required_free = int(declared_total * 1.1) + ctx.app_cfg.storage.min_free_disk_bytes
    free_bytes = shutil.disk_usage(extracted_root).free
    if free_bytes < required_free:
        raise RetryableError(
            f"Insufficient disk space for EXTRACT in {extracted_root}: "
            f"free={free_bytes}, required={required_free}"
        )

    staging_dir = extracted_root / f"{ctx.file_id}.staging-{uuid.uuid4().hex[:8]}"
    staging_dir.mkdir(parents=True, exist_ok=True)
    staging_resolved = staging_dir.resolve()

    extracted_records: list[tuple[str, str, str, str, int, str]] = []
    total_written = 0
    max_file_bytes = ctx.app_cfg.zip_val.max_file_bytes
    max_total_bytes = ctx.app_cfg.zip_val.max_uncompressed_bytes
    try:
        with zipfile.ZipFile(ctx.local_zip_path, "r") as zf:
            for entry in entries:
                dest = (staging_dir / entry.safe_rel_path).resolve()
                if not dest.is_relative_to(staging_resolved):
                    raise NonRetryableError(
                        f"Resolved path escapes staging directory: {entry.raw_name!r}"
                    )
                dest.parent.mkdir(parents=True, exist_ok=True)
                with zf.open(entry.raw_name, "r") as src, dest.open("wb") as dst:
                    item_size = _copy_bounded(
                        src,
                        dst,
                        entry_name=entry.raw_name,
                        max_file_bytes=max_file_bytes,
                        max_remaining_total=max_total_bytes - total_written,
                    )
                total_written += item_size
                item_checksum = sha256_file(dest)
                item_type = classify_item(
                    entry.safe_rel_path,
                    dd_patterns=ctx.app_cfg.components.dd_file_patterns,
                    upd_patterns=ctx.app_cfg.components.upd_file_patterns,
                )
                item_name = dest.name
                extracted_records.append(
                    (
                        item_name,
                        item_type,
                        entry.safe_rel_path,
                        entry.item_path_hash,
                        item_size,
                        item_checksum,
                    )
                )

        expected_set = set(ctx.app_cfg.components.expected_item_types)
        if not any(rec[1] in expected_set for rec in extracted_records):
            raise NonRetryableError(
                f"ZIP contains no items of EXPECTED_ITEM_TYPES={sorted(expected_set)}"
            )

        target_dir = extracted_root / str(ctx.file_id)

        # Upsert items.
        def _upsert_items(conn: Any) -> None:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                for (
                    item_name,
                    item_type,
                    rel_path,
                    path_hash,
                    item_size,
                    item_checksum,
                ) in extracted_records:
                    cur.execute(
                        "INSERT INTO extracted_file_items "
                        "(file_id, process_id, item_name, item_type, storage_path, "
                        "item_path_hash, file_size, checksum, item_status, created_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'EXTRACTED', UTC_TIMESTAMP()) "
                        "ON DUPLICATE KEY UPDATE "
                        "process_id = VALUES(process_id), "
                        "item_name = VALUES(item_name), "
                        "item_type = VALUES(item_type), "
                        "storage_path = VALUES(storage_path), "
                        "file_size = VALUES(file_size), "
                        "item_status = IF(checksum <> VALUES(checksum) OR checksum IS NULL "
                        "OR item_status <> 'COMPLETED', 'EXTRACTED', 'COMPLETED'), "
                        "error_message = IF(checksum <> VALUES(checksum) OR checksum IS NULL "
                        "OR item_status <> 'COMPLETED', NULL, error_message), "
                        "checksum = VALUES(checksum)",
                        (
                            ctx.file_id,
                            ctx.process_id,
                            item_name,
                            item_type,
                            rel_path,
                            path_hash,
                            item_size,
                            item_checksum,
                        ),
                    )
                    if item_type == "XML":
                        final_item_path = str(target_dir / rel_path)
                        cur.execute(
                            "SELECT artifact_id FROM file_artifacts "
                            "WHERE file_id = %s AND process_id = %s "
                            "AND artifact_type = 'EXTRACTED_XML' AND storage_path = %s "
                            "LIMIT 1",
                            (ctx.file_id, ctx.process_id, final_item_path),
                        )
                        existing_art = cur.fetchone()
                        if existing_art is not None:
                            cur.execute(
                                "UPDATE file_artifacts "
                                "SET file_size = %s, checksum = %s "
                                "WHERE artifact_id = %s",
                                (item_size, item_checksum, existing_art[0]),
                            )
                        else:
                            cur.execute(
                                "INSERT INTO file_artifacts "
                                "(file_id, process_id, artifact_type, artifact_name, "
                                "storage_path, file_size, checksum, created_at) "
                                "VALUES (%s, %s, 'EXTRACTED_XML', %s, %s, %s, %s, UTC_TIMESTAMP())",
                                (
                                    ctx.file_id,
                                    ctx.process_id,
                                    item_name,
                                    final_item_path,
                                    item_size,
                                    item_checksum,
                                ),
                            )
            finally:
                cur.close()

        ctx.db.run_with_retry(_upsert_items, operation_name="extract_upsert_items")
        publish_staging_with_rollback(
            staging_dir=staging_dir,
            target_dir=target_dir,
            file_id=ctx.file_id,
        )
        return len(extracted_records)
    except OSError as os_exc:
        _safe_rmtree(staging_dir, file_id=ctx.file_id)
        if _is_disk_full_os_error(os_exc):
            raise RetryableError(
                f"Disk full during EXTRACT for file_id={ctx.file_id} in {staging_dir}: {os_exc}"
            ) from os_exc
        raise
    except Exception:
        _safe_rmtree(staging_dir, file_id=ctx.file_id)
        raise
