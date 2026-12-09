"""Storage and event retention cleanup (never touches RUNNING, FAILED, or HOLD files)."""

from __future__ import annotations

import logging
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager

logger = logging.getLogger(__name__)


@dataclass
class CleanupReport:
    """Summary of files/dirs/events removed (or planned under --dry-run)."""

    dry_run: bool
    deleted_paths: list[str] = field(default_factory=list)
    events_pruned: int = 0


# Extract file id prefix.
def _extract_file_id_prefix(name: str) -> int | None:
    head = name.split("_", 1)[0].split(".", 1)[0]
    if head.isdigit():
        return int(head)
    return None


# Clean finished artifacts, expired archives, orphan temp dirs, and old events.
def run_cleanup(
    app_cfg: AppConfig,
    db: DatabaseManager,
    *,
    dry_run: bool = False,
) -> CleanupReport:
    """Clean finished artifacts, expired archives, orphan temp dirs, and old events."""
    report = CleanupReport(dry_run=dry_run)

    # Fetch file sets.
    def _fetch_file_sets(conn: Any) -> tuple[set[int], set[int]]:
        cur = conn.cursor()
        try:
            cur.execute("SELECT file_id, status FROM ftp_files")
            protected: set[int] = set()
            finished: set[int] = set()
            for fid, status in cur.fetchall():
                if status in {"QUEUED", "RUNNING", "FAILED", "HOLD"}:
                    protected.add(int(fid))
                elif status in {"COMPLETED", "SKIPPED"}:
                    finished.add(int(fid))
            return protected, finished
        finally:
            cur.close()

    protected_ids, finished_ids = db.run_with_retry(
        _fetch_file_sets, operation_name="cleanup_fetch_file_sets"
    )

    now = time.time()
    archive_cutoff = now - (app_cfg.ops.archive_retention_days * 86400)

    # Remove path.
    def _remove_path(p: Path) -> None:
        if dry_run:
            report.deleted_paths.append(str(p))
            return
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)
        if not p.exists():
            report.deleted_paths.append(str(p))

    # 1. Downloaded ZIPs of COMPLETED/SKIPPED processes
    dl_dir = app_cfg.storage.download_dir
    if dl_dir.is_dir():
        for entry in dl_dir.iterdir():
            fid = _extract_file_id_prefix(entry.name)
            if fid is not None and fid in protected_ids:
                continue
            if fid is not None and fid in finished_ids:
                _remove_path(entry)

    # 2. Extracted dirs of COMPLETED/SKIPPED processes + orphan .staging-*/.old-*
    ext_dir = app_cfg.storage.extracted_dir
    if ext_dir.is_dir():
        for entry in ext_dir.iterdir():
            if not entry.is_dir():
                continue
            if ".staging-" in entry.name or ".old-" in entry.name:
                fid = _extract_file_id_prefix(entry.name)
                if fid is not None and fid in protected_ids:
                    continue
                _remove_path(entry)
                continue
            if entry.name.isdigit():
                fid = int(entry.name)
                if fid in protected_ids:
                    continue
                if fid in finished_ids:
                    _remove_path(entry)

    # 3. Expired archive ZIPs
    arch_dir = app_cfg.storage.archive_dir
    if arch_dir.is_dir() and app_cfg.ops.archive_retention_days > 0:
        for entry in arch_dir.iterdir():
            fid = _extract_file_id_prefix(entry.name)
            if fid is not None and fid in protected_ids:
                continue
            if entry.is_file() and entry.stat().st_mtime < archive_cutoff:
                _remove_path(entry)

    # 4. Expired process log/report files
    log_dir = app_cfg.storage.log_dir
    if log_dir.is_dir() and app_cfg.ops.archive_retention_days > 0:
        for entry in log_dir.iterdir():
            if entry.name.startswith("automation.log"):
                continue
            fid = _extract_file_id_prefix(entry.name)
            if fid is not None and fid in protected_ids:
                continue
            if entry.is_file() and entry.stat().st_mtime < archive_cutoff:
                _remove_path(entry)

    # 5. Optional event pruning for COMPLETED files
    if app_cfg.ops.event_retention_days > 0:

        # Prune events.
        def _prune_events(conn: Any) -> int:
            cur = conn.cursor()
            try:
                if dry_run:
                    cur.execute(
                        "SELECT COUNT(*) FROM file_history fh "
                        "JOIN ftp_files ff ON ff.file_id = fh.file_id "
                        "WHERE fh.kind = 'EVENT' AND ff.status = 'COMPLETED' "
                        "AND fh.started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)",
                        (app_cfg.ops.event_retention_days,),
                    )
                    return int(cur.fetchone()[0])
                cur.execute(
                    "DELETE fh FROM file_history fh "
                    "JOIN ftp_files ff ON ff.file_id = fh.file_id "
                    "WHERE fh.kind = 'EVENT' AND ff.status = 'COMPLETED' "
                    "AND fh.started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)",
                    (app_cfg.ops.event_retention_days,),
                )
                return int(cur.rowcount)
            finally:
                cur.close()

        report.events_pruned = db.run_with_retry(_prune_events, operation_name="cleanup_events")

    return report
