"""Storage and event retention cleanup (never touches RUNNING, FAILED, or HOLD files)."""

from __future__ import annotations

import logging
import re
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from onix_automation.alerts import cleanup_alert_dedupe_records
from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager
from onix_automation.events import record_event
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FTP_FILES

logger = logging.getLogger(__name__)


@dataclass
class CleanupReport:
    """Summary of files/dirs/events removed (or planned under --dry-run)."""

    dry_run: bool
    deleted_paths: list[str] = field(default_factory=list)
    events_pruned: int = 0
    alert_dedupe_pruned: int = 0


_APP_ARCHIVE_NAME_RE = re.compile(r"^\d+_.+$")
_APP_LOG_NAME_RE = re.compile(r"^\d+_\d+(?:_report\.json|\.log)$")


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
            cur.execute(f"SELECT FILE_ID, STATUS FROM {TAB_FTP_FILES}")
            protected: set[int] = set()
            finished: set[int] = set()
            for fid, status in cur.fetchall():
                if status in {"SCHEDULED", "RUNNING", "FAILED", "HOLD"}:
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
        try:
            if p.is_dir():
                shutil.rmtree(p)
            else:
                p.unlink(missing_ok=True)
        except FileNotFoundError:
            return
        except OSError as exc:
            logger.warning("Cleanup failed to delete %s: %s", p, exc)
            return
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

    # 3. Expired archive ZIPs (strictly matching app-owned '<file_id>_...' naming)
    arch_dir = app_cfg.storage.archive_dir
    if arch_dir.is_dir() and app_cfg.ops.archive_retention_days > 0:
        for entry in arch_dir.iterdir():
            if not _APP_ARCHIVE_NAME_RE.match(entry.name):
                continue
            fid = _extract_file_id_prefix(entry.name)
            if fid is not None and fid in protected_ids:
                continue
            try:
                if entry.is_file() and entry.stat().st_mtime < archive_cutoff:
                    _remove_path(entry)
            except FileNotFoundError:
                continue

    # 4. Expired process log/report files (app-owned '<id>_<pid>.log' or '_report.json')
    log_dir = app_cfg.storage.log_dir
    if log_dir.is_dir() and app_cfg.ops.archive_retention_days > 0:
        for entry in log_dir.iterdir():
            if not _APP_LOG_NAME_RE.match(entry.name):
                continue
            fid = _extract_file_id_prefix(entry.name)
            if fid is not None and fid in protected_ids:
                continue
            try:
                if entry.is_file() and entry.stat().st_mtime < archive_cutoff:
                    _remove_path(entry)
            except FileNotFoundError:
                continue

    # 5. Optional event pruning for COMPLETED files
    if app_cfg.ops.event_retention_days > 0:
        # Prune events.
        def _prune_events(conn: Any) -> int:
            cur = conn.cursor()
            try:
                if dry_run:
                    cur.execute(
                        f"SELECT COUNT(*) FROM {TAB_FILE_HISTORY} fh "
                        f"JOIN {TAB_FTP_FILES} ff ON ff.FILE_ID = fh.FILE_ID "
                        "WHERE fh.KIND = 'EVENT' AND ff.STATUS = 'COMPLETED' "
                        "AND fh.STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)",
                        (app_cfg.ops.event_retention_days,),
                    )
                    return int(cur.fetchone()[0])
                cur.execute(
                    f"DELETE fh FROM {TAB_FILE_HISTORY} fh "
                    f"JOIN {TAB_FTP_FILES} ff ON ff.FILE_ID = fh.FILE_ID "
                    "WHERE fh.KIND = 'EVENT' AND ff.STATUS = 'COMPLETED' "
                    "AND fh.STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)",
                    (app_cfg.ops.event_retention_days,),
                )
                return int(cur.rowcount)
            finally:
                cur.close()

        report.events_pruned = db.run_with_retry(_prune_events, operation_name="cleanup_events")

    raw_dedupe_days = getattr(app_cfg.ops, "alert_dedupe_retention_days", 0)
    if (
        isinstance(raw_dedupe_days, int)
        and not isinstance(raw_dedupe_days, bool)
        and raw_dedupe_days > 0
    ):
        report.alert_dedupe_pruned = cleanup_alert_dedupe_records(
            db,
            retention_days=raw_dedupe_days,
            dry_run=dry_run,
        )

    if not dry_run:
        recover_failed_local_housekeeping(app_cfg, db)

    return report


def recover_failed_local_housekeeping(app_cfg: AppConfig, db: DatabaseManager) -> int:
    """Retry local-only housekeeping for HOUSEKEEPING_FAILED events."""

    def _load_failed(conn: Any) -> list[tuple[int, str]]:
        cur = conn.cursor()
        try:
            cur.execute(
                "SELECT ff.FILE_ID, SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME "
                f"FROM {TAB_FTP_FILES} ff "
                "WHERE ff.STATUS = 'COMPLETED' "
                "AND EXISTS ("
                f"  SELECT 1 FROM {TAB_FILE_HISTORY} fh "
                "  WHERE fh.FILE_ID = ff.FILE_ID AND fh.KIND = 'EVENT' "
                "  AND fh.NAME = 'HOUSEKEEPING_FAILED'"
                ") "
                "AND NOT EXISTS ("
                f"  SELECT 1 FROM {TAB_FILE_HISTORY} fh2 "
                "  WHERE fh2.FILE_ID = ff.FILE_ID AND fh2.KIND = 'EVENT' "
                "  AND fh2.NAME = 'HOUSEKEEPING_RECOVERED'"
                ") "
                "LIMIT 50"
            )
            return [(int(r[0]), str(r[1])) for r in cur.fetchall()]
        finally:
            cur.close()

    try:
        candidates = db.run_with_retry(_load_failed, operation_name="load_housekeeping_failed")
    except Exception as exc:
        logger.warning("Failed to query HOUSEKEEPING_FAILED candidates: %s", exc)
        return 0

    recovered = 0
    for candidate in candidates:
        # Keep cleanup defensive if a legacy/mock DB callback returns an unexpected
        # row shape; one malformed candidate must not abort the whole cleanup pass.
        if not isinstance(candidate, tuple | list) or len(candidate) < 2:
            logger.warning("Ignoring malformed HOUSEKEEPING_FAILED candidate: %r", candidate)
            continue
        file_id, _file_name = candidate[0], candidate[1]
        try:
            file_id = int(file_id)
        except (TypeError, ValueError):
            logger.warning(
                "Ignoring HOUSEKEEPING_FAILED candidate with invalid file_id: %r", candidate
            )
            continue
        ok = True
        if app_cfg.ops.clean_extracted_on_success:
            ext_dir = app_cfg.storage.extracted_dir / str(file_id)
            if ext_dir.exists():
                try:
                    shutil.rmtree(ext_dir)
                except OSError as exc:
                    logger.warning(
                        "Local housekeeping recovery failed removing %s: %s", ext_dir, exc
                    )
                    ok = False

        if app_cfg.storage.download_dir.exists():
            for p in app_cfg.storage.download_dir.glob(f"{file_id}_*"):
                if p.is_file():
                    try:
                        app_cfg.storage.archive_dir.mkdir(parents=True, exist_ok=True)
                        dest = app_cfg.storage.archive_dir / p.name
                        if not dest.exists():
                            shutil.move(str(p), str(dest))
                    except OSError as exc:
                        logger.warning(
                            "Local housekeeping recovery failed archiving %s: %s", p, exc
                        )
                        ok = False

        if ok:

            def _mark_recovered(conn: Any, _fid: int = file_id) -> None:
                cur = conn.cursor()
                try:
                    record_event(
                        cur,
                        file_id=_fid,
                        process_id=_fid,
                        event_type="HOUSEKEEPING_RECOVERED",
                        event_message="Local housekeeping recovered during cleanup",
                    )
                finally:
                    cur.close()

            try:
                db.run_with_retry(_mark_recovered, operation_name="mark_housekeeping_recovered")
                recovered += 1
            except Exception as exc:
                logger.warning(
                    "Could not record HOUSEKEEPING_RECOVERED for file_id=%s: %s", file_id, exc
                )
    return recovered
