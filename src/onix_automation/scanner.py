"""FTP scanner with half-upload stability checks and idempotent MySQL registration."""

from __future__ import annotations

import hashlib
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from mysql.connector import Error as MySQLError

from onix_automation.alerts import send_alert_webhook
from onix_automation.config import OrchestratorConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.events import record_event
from onix_automation.ftp_client import FtpClient, RemoteFileInfo
from onix_automation.ordering import extract_filename_sequence, file_ordering_key

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RegisteredFileSummary:
    """Metadata for a single newly registered file."""

    name: str
    remote_path: str
    size: int
    modified_at: datetime | None
    filename_sequence: int | None
    extension: str


@dataclass(frozen=True)
class RegistrationFailure:
    """Details of a single failed file registration."""

    name: str
    remote_path: str
    error: str


@dataclass(frozen=True)
class ScanResult:
    """Summary of a single FTP scan + registration pass."""

    total_zip_seen: int
    stable_count: int
    newly_registered: int
    skipped_unstable: int
    already_registered: int
    total_entries_seen: int = 0
    clock_skew_count: int = 0
    registered_files: tuple[RegisteredFileSummary, ...] = ()
    failed_registrations: tuple[RegistrationFailure, ...] = ()
    unstable_files: tuple[str, ...] = ()


# Compute SHA-256 dedupe_key using whole-second UTC mtime (or '' if None).
def compute_dedupe_key(
    remote_file_path: str,
    remote_file_name: str,
    file_size: int,
    remote_modified_at: datetime | None,
) -> str:
    """Compute SHA-256 dedupe_key using whole-second UTC mtime (or '' if None)."""
    if remote_modified_at is not None:
        utc_dt = remote_modified_at.astimezone(UTC).replace(microsecond=0)
        mtime_str = utc_dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        mtime_str = ""
    raw = f"{remote_file_path}|{remote_file_name}|{file_size}|{mtime_str}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


# Create a new RUNNING row in automation_runs using SQL UTC_TIMESTAMP().
def create_automation_run(
    db: DatabaseManager,
    *,
    run_ref_prefix: str = "RUN",
) -> tuple[int, str]:
    """Create a new RUNNING row in scan_runs using SQL UTC_TIMESTAMP()."""
    run_ref = f"{run_ref_prefix}-{datetime.now(UTC):%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:8]}"

    # Run this database operation inside a retryable transaction.
    def _op(conn: object) -> tuple[int, str]:
        cur = conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(
                "INSERT INTO scan_runs (run_ref, status, started_at) "
                "VALUES (%s, 'RUNNING', UTC_TIMESTAMP())",
                (run_ref,),
            )
            return int(cur.lastrowid), run_ref
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="create_automation_run")


# Filter zips.
def _filter_zips(entries: list[RemoteFileInfo]) -> dict[str, RemoteFileInfo]:
    return {e.remote_path: e for e in entries if e.name.lower().endswith(".zip")}


# Is stable.
def _is_stable(
    first: RemoteFileInfo,
    second: RemoteFileInfo,
    *,
    now_utc: datetime,
    stable_age_seconds: int,
    clock_offset_seconds: int = 0,
) -> bool:
    if first.size != second.size:
        return False
    if first.modified_at != second.modified_at:
        return False
    if second.modified_at is not None:
        effective_mtime = second.modified_at + timedelta(seconds=clock_offset_seconds)
        age = (now_utc - effective_mtime).total_seconds()
        if age < stable_age_seconds:
            return False
    return True


# Query existing dedupe_keys in bounded chunks of 500 to avoid per-file transactions.
def _lookup_known_dedupe_keys(
    db: DatabaseManager,
    dedupe_keys: list[str],
    *,
    chunk_size: int = 500,
) -> set[str]:
    """Query existing dedupe_keys in bounded chunks of 500 to avoid per-file transactions."""
    known: set[str] = set()
    for i in range(0, len(dedupe_keys), chunk_size):
        chunk = dedupe_keys[i : i + chunk_size]
        placeholders = ", ".join(["%s"] * len(chunk))

        # Run this read-only SQL query inside a retryable transaction.
        def _query(conn: object, _chunk: list[str] = chunk, _ph: str = placeholders) -> list[str]:
            cur = conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.execute(
                    f"SELECT dedupe_key FROM ftp_files WHERE dedupe_key IN ({_ph})",
                    tuple(_chunk),
                )
                return [str(r[0]) for r in cur.fetchall()]
            finally:
                cur.close()

        res = db.run_with_retry(_query, operation_name="lookup_known_dedupe_keys")
        if isinstance(res, list | set | tuple):
            known.update(res)
    return known


# Scan FTP twice for stable ZIP files and register new files idempotently.
def scan_and_register(
    db: DatabaseManager,
    ftp_client: FtpClient,
    *,
    run_id: int,
    orch_cfg: OrchestratorConfig,
    ftp_clock_offset_seconds: int = 0,
    ftp_scan_max_seconds: int = 120,
    ftp_warn_file_count: int = 5000,
    continue_on_registration_error: bool = False,
) -> ScanResult:
    """Scan FTP twice for stable ZIP files and register new files idempotently."""
    scan_deadline = time.monotonic() + ftp_scan_max_seconds
    first_entries = ftp_client.list_files()
    if len(first_entries) > ftp_warn_file_count:
        logger.warning(
            "FTP directory contains %d entries (exceeds FTP_WARN_FILE_COUNT=%d); "
            "consider enabling REMOTE_ACTION=move",
            len(first_entries),
            ftp_warn_file_count,
        )
    first_snapshot = _filter_zips(first_entries)
    if not first_snapshot:
        _record_scan_telemetry(db, run_id, len(first_entries), 0)
        return ScanResult(0, 0, 0, 0, 0, total_entries_seen=len(first_entries), clock_skew_count=0)

    has_missing_mtime = any(f.modified_at is None for f in first_snapshot.values())
    wait_seconds = (
        orch_cfg.stable_check_seconds * 2 if has_missing_mtime else orch_cfg.stable_check_seconds
    )
    if wait_seconds > 0:
        if time.monotonic() + wait_seconds > scan_deadline:
            raise RetryableError(
                f"FTP scan would exceed FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s"
            )
        time.sleep(wait_seconds)

    if time.monotonic() > scan_deadline:
        raise RetryableError(f"FTP scan exceeded FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s")

    ftp_client.ensure_connected()
    second_entries = ftp_client.list_files()
    if time.monotonic() > scan_deadline:
        raise RetryableError(f"FTP scan exceeded FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s")
    second_snapshot = _filter_zips(second_entries)
    now_utc = datetime.now(UTC)

    stable_files: list[RemoteFileInfo] = []
    unstable_files: list[str] = []
    skipped_unstable = 0
    clock_skew_count = 0
    for path, second_info in second_snapshot.items():
        first_info = first_snapshot.get(path)
        if first_info is None:
            skipped_unstable += 1
            unstable_files.append(second_info.name)
            logger.info("Skipping %s: appeared mid-scan (unstable)", second_info.name)
            continue
        if second_info.modified_at is not None:
            effective_mtime = second_info.modified_at + timedelta(seconds=ftp_clock_offset_seconds)
            skew = (effective_mtime - now_utc).total_seconds()
            if skew > 60:
                clock_skew_count += 1
                logger.warning(
                    "FTP clock skew suspected for %s: remote mtime is %ds ahead of UTC",
                    second_info.name,
                    int(skew),
                )
        if not _is_stable(
            first_info,
            second_info,
            now_utc=now_utc,
            stable_age_seconds=orch_cfg.stable_age_seconds,
            clock_offset_seconds=ftp_clock_offset_seconds,
        ):
            skipped_unstable += 1
            unstable_files.append(second_info.name)
            logger.info("Skipping %s: size/mtime unstable or too fresh", second_info.name)
            continue
        stable_files.append(second_info)

    candidates: list[tuple[RemoteFileInfo, str, str | None, int | None]] = []
    for info in stable_files:
        dedupe_key = compute_dedupe_key(
            info.remote_path,
            info.name,
            info.size,
            info.modified_at,
        )
        mtime_sql = (
            info.modified_at.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
            if info.modified_at is not None
            else None
        )
        seq = extract_filename_sequence(info.name)
        candidates.append((info, dedupe_key, mtime_sql, seq))

    # Sort candidates deterministically using configured ORDERING_KEY_MODE.
    candidates.sort(
        key=lambda item: file_ordering_key(
            item[0].name,
            item[0].modified_at,
            key_mode=orch_cfg.ordering_key_mode,
        )
    )

    known_keys = _lookup_known_dedupe_keys(db, [c[1] for c in candidates]) if candidates else set()

    newly_registered = 0
    already_registered = 0
    registered_files: list[RegisteredFileSummary] = []
    failed_registrations: list[RegistrationFailure] = []
    for info, dedupe_key, mtime_sql, seq in candidates:
        if dedupe_key in known_keys:
            already_registered += 1
            continue
        if time.monotonic() > scan_deadline:
            raise RetryableError(f"FTP scan exceeded FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s")

        # Register one.
        def _register_one(
            conn: object,
            _info: RemoteFileInfo = info,
            _dedupe: str = dedupe_key,
            _mtime: str | None = mtime_sql,
            _seq: int | None = seq,
        ) -> bool:
            cur = conn.cursor()  # type: ignore[attr-defined]
            try:
                try:
                    cur.execute(
                        "INSERT INTO ftp_files "
                        "(run_id, file_name, file_path, file_size, file_seq, "
                        "remote_mtime, found_at, file_status, status, retries, "
                        "max_retries, dedupe_key) "
                        "VALUES (%s, %s, %s, %s, %s, %s, UTC_TIMESTAMP(), "
                        "'QUEUED', 'QUEUED', 0, %s, %s)",
                        (
                            run_id,
                            _info.name,
                            _info.remote_path,
                            _info.size,
                            _seq,
                            _mtime,
                            orch_cfg.max_retries,
                            _dedupe,
                        ),
                    )
                except MySQLError as exc:
                    if getattr(exc, "errno", None) == 1062:
                        return False
                    raise
                if cur.rowcount != 1:
                    return False

                file_id = int(cur.lastrowid)

                record_event(
                    cur,
                    file_id=file_id,
                    run_id=run_id,
                    event_type="DISCOVERED",
                    event_message=f"Discovered {_info.remote_path} ({_info.size} bytes)",
                )
                record_event(
                    cur,
                    file_id=file_id,
                    process_id=file_id,
                    run_id=run_id,
                    event_type="QUEUED",
                    event_message="Queued for processing",
                )
                return True
            finally:
                cur.close()

        try:
            inserted = db.run_with_retry(_register_one, operation_name="register_ftp_file")
        except Exception as exc:
            if not continue_on_registration_error:
                raise
            logger.error("Failed to register %s: %s", info.remote_path, exc)
            failed_registrations.append(
                RegistrationFailure(name=info.name, remote_path=info.remote_path, error=str(exc))
            )
            continue

        if inserted:
            newly_registered += 1
            logger.info(
                "Registered new file %s (sequence=%s, modified_at=%s)",
                info.name,
                seq,
                mtime_sql,
            )
            registered_files.append(
                RegisteredFileSummary(
                    name=info.name,
                    remote_path=info.remote_path,
                    size=info.size,
                    modified_at=info.modified_at,
                    filename_sequence=seq,
                    extension=Path(info.name).suffix.lower(),
                )
            )
        else:
            already_registered += 1

    _record_scan_telemetry(db, run_id, len(second_entries), clock_skew_count)
    if clock_skew_count > 0:
        send_alert_webhook(
            ftp_client.alert_webhook_url,
            event_type="FTP_CLOCK_SKEW",
            file_id=0,
            file_name=ftp_client.cfg.remote_dir,
            error_summary=(
                f"FTP clock skew suspected on {clock_skew_count} file(s) in run_id={run_id}"
            ),
            dedupe_key=f"FTP_CLOCK_SKEW:{run_id}",
        )
    return ScanResult(
        total_zip_seen=len(second_snapshot),
        stable_count=len(stable_files),
        newly_registered=newly_registered,
        skipped_unstable=skipped_unstable,
        already_registered=already_registered,
        total_entries_seen=len(second_entries),
        clock_skew_count=clock_skew_count,
        registered_files=tuple(registered_files),
        failed_registrations=tuple(failed_registrations),
        unstable_files=tuple(unstable_files),
    )


# Record scan telemetry.
def _record_scan_telemetry(
    db: DatabaseManager,
    run_id: int,
    ftp_entries_seen: int,
    clock_skew_count: int,
) -> None:
    # Run this database operation inside a retryable transaction.
    def _op(conn: object) -> None:
        cur = conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(
                "UPDATE scan_runs " "SET ftp_entries = %s, clock_skew = %s " "WHERE run_id = %s",
                (ftp_entries_seen, clock_skew_count, run_id),
            )
        finally:
            cur.close()

    try:
        db.run_with_retry(_op, operation_name="record_scan_telemetry")
    except Exception as exc:
        logger.debug("Could not record scan telemetry for run_id=%s: %s", run_id, exc)
