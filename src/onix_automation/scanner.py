"""FTP scanner with half-upload stability checks and idempotent MySQL registration."""

from __future__ import annotations

import hashlib
import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from mysql.connector import Error as MySQLError

from onix_automation.alerts import send_alert_webhook, send_event_alert_email
from onix_automation.config import EmailConfig, OrchestratorConfig
from onix_automation.db import DatabaseManager
from onix_automation.errors import RetryableError
from onix_automation.events import record_event
from onix_automation.ftp_client import FtpClient, RemoteFileInfo
from onix_automation.ordering import extract_filename_sequence, file_ordering_key
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FTP_FILES, TAB_SCAN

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
    clock_skew_count: int = 0
    registered_files: tuple[RegisteredFileSummary, ...] = ()
    failed_registrations: tuple[RegistrationFailure, ...] = ()
    unstable_files: tuple[str, ...] = ()
    ignored_entries: tuple[str, ...] = ()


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
    """Create a new RUNNING row in tab_scan using SQL UTC_TIMESTAMP()."""

    # Run this database operation inside a retryable transaction.
    def _op(conn: object) -> tuple[int, str]:
        cur = conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(
                f"INSERT INTO {TAB_SCAN} (STATUS, STARTED_AT) "
                "VALUES ('RUNNING', UTC_TIMESTAMP())",
            )
            run_id = int(cur.lastrowid)
            return run_id, f"{run_ref_prefix}-{run_id}"
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="create_automation_run")


# Filter zips / allowed extensions (excluding 0-byte files).
def _filter_zips(
    entries: list[RemoteFileInfo],
    allowed_extensions: tuple[str, ...] = (".zip",),
) -> dict[str, RemoteFileInfo]:
    exts = tuple(e.lower() for e in allowed_extensions)
    return {e.remote_path: e for e in entries if e.name.lower().endswith(exts) and e.size > 0}


def _collect_ignored_entries(
    entries: list[RemoteFileInfo],
    *,
    ignored_dirs: list[str],
    allowed_extensions: tuple[str, ...] = (".zip",),
) -> list[str]:
    exts = tuple(e.lower() for e in allowed_extensions)
    ignored: list[str] = []
    for d in ignored_dirs:
        ignored.append(f"subfolder:{d}")
    for e in entries:
        if e.name.startswith(".onix_clock_probe_"):
            continue
        if not e.name.lower().endswith(exts):
            ignored.append(f"non_zip:{e.remote_path}")
        elif e.size == 0:
            ignored.append(f"zero_byte:{e.remote_path}")
    return sorted(dict.fromkeys(ignored))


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
                    f"SELECT DEDUPE_KEY FROM {TAB_FTP_FILES} WHERE DEDUPE_KEY IN ({_ph})",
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
    ftp_clock_offset_auto: bool = False,
    ftp_allowed_extensions: tuple[str, ...] | None = None,
    email_cfg: EmailConfig | None = None,
) -> ScanResult:
    """Scan FTP twice for stable ZIP files and register new files idempotently."""
    scan_deadline = time.monotonic() + ftp_scan_max_seconds
    ftp_cfg = getattr(ftp_client, "cfg", None)
    raw_cfg_exts = getattr(ftp_cfg, "allowed_extensions", None)
    if ftp_allowed_extensions is not None:
        allowed_exts = ftp_allowed_extensions
    elif isinstance(raw_cfg_exts, tuple | list):
        allowed_exts = tuple(raw_cfg_exts)
    else:
        allowed_exts = (".zip",)
    effective_offset = ftp_clock_offset_seconds
    if ftp_clock_offset_auto and effective_offset == 0:
        detect_fn = getattr(ftp_client, "detect_clock_offset_seconds", None)
        if callable(detect_fn):
            try:
                effective_offset = int(detect_fn())
            except Exception as exc:
                logger.warning("FTP auto clock offset detection failed: %s", exc)
    raw_remote_dir = getattr(ftp_cfg, "remote_dir", None)
    remote_dir_label = raw_remote_dir if isinstance(raw_remote_dir, str) else "/incoming"
    raw_ignored_dirs = getattr(ftp_client, "last_ignored_dirs", None)
    ignored_dirs_list = list(raw_ignored_dirs) if isinstance(raw_ignored_dirs, list | tuple) else []

    first_entries = ftp_client.list_files()
    if len(first_entries) > ftp_warn_file_count:
        logger.warning(
            "FTP directory contains %d entries (exceeds FTP_WARN_FILE_COUNT=%d); "
            "consider enabling REMOTE_ACTION=move",
            len(first_entries),
            ftp_warn_file_count,
        )
    first_snapshot = _filter_zips(first_entries, allowed_exts)
    if not first_snapshot:
        ignored_first = _collect_ignored_entries(
            first_entries,
            ignored_dirs=ignored_dirs_list,
            allowed_extensions=allowed_exts,
        )
        if ignored_first:
            _emit_unexpected_entries_alert(
                ftp_client=ftp_client,
                email_cfg=email_cfg,
                remote_dir=remote_dir_label,
                ignored_entries=ignored_first,
                db=db,
            )
        _record_scan_telemetry(db, run_id, 0)
        return ScanResult(
            0,
            0,
            0,
            0,
            0,
            clock_skew_count=0,
            ignored_entries=tuple(ignored_first),
        )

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
    second_snapshot = _filter_zips(second_entries, allowed_exts)
    raw_ignored_dirs_2 = getattr(ftp_client, "last_ignored_dirs", None)
    ignored_dirs_list_2 = (
        list(raw_ignored_dirs_2) if isinstance(raw_ignored_dirs_2, list | tuple) else []
    )
    ignored_entries = _collect_ignored_entries(
        second_entries,
        ignored_dirs=ignored_dirs_list_2,
        allowed_extensions=allowed_exts,
    )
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
            effective_mtime = second_info.modified_at + timedelta(seconds=effective_offset)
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
            clock_offset_seconds=effective_offset,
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
    unseen_candidates = []
    for info, dedupe_key, mtime_sql, seq in candidates:
        if dedupe_key in known_keys:
            already_registered += 1
        else:
            unseen_candidates.append((info, dedupe_key, mtime_sql, seq))

    def _record_inserted_summary(
        info: RemoteFileInfo,
        mtime_sql: str | None,
        seq: int | None,
    ) -> None:
        nonlocal newly_registered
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

    def _register_single_fallback(
        batch_items: list[tuple[RemoteFileInfo, str, str | None, int | None]],
    ) -> None:
        nonlocal already_registered
        for info, dedupe_key, mtime_sql, seq in batch_items:
            if time.monotonic() > scan_deadline:
                raise RetryableError(
                    f"FTP scan exceeded FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s"
                )

            def _register_one(
                conn: object,
                _info: RemoteFileInfo = info,
                _dedupe: str = dedupe_key,
                _mtime: str | None = mtime_sql,
                _seq: int | None = seq,
            ) -> bool:
                if not _info.name or len(_info.name) > 255:
                    raise ValueError(
                        f"Filename exceeds maximum 255 characters or is empty: {_info.name!r}"
                    )
                cur = conn.cursor()  # type: ignore[attr-defined]
                try:
                    try:
                        cur.execute(
                            f"INSERT INTO {TAB_FTP_FILES} "
                            "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, "
                            "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, "
                            "MAX_RETRIES, DEDUPE_KEY) "
                            "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(), "
                            "'SCHEDULED', 'SCHEDULED', 0, %s, %s)",
                            (
                                run_id,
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
                    RegistrationFailure(
                        name=info.name, remote_path=info.remote_path, error=str(exc)
                    )
                )
                continue

            if inserted:
                _record_inserted_summary(info, mtime_sql, seq)
            else:
                already_registered += 1

    batch_size = 100
    for idx in range(0, len(unseen_candidates), batch_size):
        chunk = unseen_candidates[idx : idx + batch_size]
        if time.monotonic() > scan_deadline:
            raise RetryableError(f"FTP scan exceeded FTP_SCAN_MAX_SECONDS={ftp_scan_max_seconds}s")

        # Validate chunk names up front before attempting fast batch registration
        if any((not c[0].name or len(c[0].name) > 255) for c in chunk):
            _register_single_fallback(chunk)
            continue

        def _register_batch(
            conn: object,
            _chunk: list[tuple[RemoteFileInfo, str, str | None, int | None]] = chunk,
        ) -> list[tuple[RemoteFileInfo, str | None, int | None]]:
            cur = conn.cursor()  # type: ignore[attr-defined]
            try:
                cur.executemany(
                    f"INSERT INTO {TAB_FTP_FILES} "
                    "(RUN_ID, FILE_PATH, FILE_SIZE, FILE_SEQ, "
                    "REMOTE_MTIME, FOUND_AT, FILE_STATUS, STATUS, RETRIES, "
                    "MAX_RETRIES, DEDUPE_KEY) "
                    "VALUES (%s, %s, %s, %s, %s, UTC_TIMESTAMP(), "
                    "'SCHEDULED', 'SCHEDULED', 0, %s, %s)",
                    [
                        (
                            run_id,
                            c_info.remote_path,
                            c_info.size,
                            c_seq,
                            c_mtime,
                            orch_cfg.max_retries,
                            c_dedupe,
                        )
                        for c_info, c_dedupe, c_mtime, c_seq in _chunk
                    ],
                )
                dedupe_list = [c[1] for c in _chunk]
                placeholders = ", ".join(["%s"] * len(dedupe_list))
                cur.execute(
                    f"SELECT FILE_ID, DEDUPE_KEY FROM {TAB_FTP_FILES} "
                    f"WHERE DEDUPE_KEY IN ({placeholders})",
                    tuple(dedupe_list),
                )
                id_by_key = {str(r[1]): int(r[0]) for r in cur.fetchall()}
                event_rows: list[tuple[int, int | None, str, str]] = []
                for c_info, c_dedupe, _c_mtime, _c_seq in _chunk:
                    fid = id_by_key[c_dedupe]
                    event_rows.append(
                        (
                            fid,
                            run_id,
                            "DISCOVERED",
                            f"Discovered {c_info.remote_path} ({c_info.size} bytes)",
                        )
                    )
                    event_rows.append((fid, run_id, "QUEUED", "Queued for processing"))
                cur.executemany(
                    f"INSERT INTO {TAB_FILE_HISTORY} "
                    "(FILE_ID, RUN_ID, KIND, NAME, STARTED_AT, MESSAGE) "
                    "VALUES (%s, %s, 'EVENT', %s, UTC_TIMESTAMP(), %s)",
                    event_rows,
                )
                return [(c[0], c[2], c[3]) for c in _chunk]
            finally:
                cur.close()

        try:
            inserted_items = db.run_with_retry(
                _register_batch, operation_name="register_ftp_files_batch"
            )
            for b_info, b_mtime, b_seq in inserted_items:
                _record_inserted_summary(b_info, b_mtime, b_seq)
        except Exception:
            # Fall back to single-row registration so 1062 races or per-file DB errors
            # retain exact duplicate counting and continue_on_registration_error behavior.
            _register_single_fallback(chunk)

    _record_scan_telemetry(db, run_id, clock_skew_count)
    if clock_skew_count > 0:
        skew_summary = f"FTP clock skew suspected on {clock_skew_count} file(s) in run_id={run_id}"
        send_alert_webhook(
            ftp_client.alert_webhook_url,
            event_type="FTP_CLOCK_SKEW",
            file_id=0,
            file_name=remote_dir_label,
            error_summary=skew_summary,
            dedupe_key=f"FTP_CLOCK_SKEW:{remote_dir_label}",
            dedupe_ttl_seconds=86400.0,
            db=db,
        )
        send_event_alert_email(
            email_cfg,
            event_type="FTP_CLOCK_SKEW",
            file_id=0,
            file_name=remote_dir_label,
            error_summary=skew_summary,
            dedupe_key=f"FTP_CLOCK_SKEW:{remote_dir_label}",
            dedupe_ttl_seconds=86400.0,
            db=db,
        )
    if ignored_entries:
        _emit_unexpected_entries_alert(
            ftp_client=ftp_client,
            email_cfg=email_cfg,
            remote_dir=remote_dir_label,
            ignored_entries=ignored_entries,
            db=db,
        )
    return ScanResult(
        total_zip_seen=len(second_snapshot),
        stable_count=len(stable_files),
        newly_registered=newly_registered,
        skipped_unstable=skipped_unstable,
        already_registered=already_registered,
        clock_skew_count=clock_skew_count,
        registered_files=tuple(registered_files),
        failed_registrations=tuple(failed_registrations),
        unstable_files=tuple(unstable_files),
        ignored_entries=tuple(ignored_entries),
    )


def _emit_unexpected_entries_alert(
    *,
    ftp_client: FtpClient,
    email_cfg: EmailConfig | None,
    remote_dir: str,
    ignored_entries: list[str],
    db: DatabaseManager | None = None,
) -> None:
    if not ignored_entries:
        return
    preview = ", ".join(ignored_entries[:10])
    msg = f"Ignored {len(ignored_entries)} unexpected FTP entry(s) in {remote_dir}: {preview}"
    logger.warning(msg)
    digest = hashlib.sha256("|".join(sorted(ignored_entries)).encode("utf-8")).hexdigest()
    dedupe_key = f"FTP_UNEXPECTED_ENTRY:{digest}"
    send_alert_webhook(
        ftp_client.alert_webhook_url,
        event_type="FTP_UNEXPECTED_ENTRY",
        file_id=0,
        file_name=remote_dir,
        error_summary=msg,
        dedupe_key=dedupe_key,
        dedupe_ttl_seconds=86400.0,
        db=db,
    )
    send_event_alert_email(
        email_cfg,
        event_type="FTP_UNEXPECTED_ENTRY",
        file_id=0,
        file_name=remote_dir,
        error_summary=msg,
        dedupe_key=dedupe_key,
        dedupe_ttl_seconds=86400.0,
        db=db,
    )


# Record scan telemetry.
def _record_scan_telemetry(
    db: DatabaseManager,
    run_id: int,
    clock_skew_count: int,
) -> None:
    # Run this database operation inside a retryable transaction.
    def _op(conn: object) -> None:
        cur = conn.cursor()  # type: ignore[attr-defined]
        try:
            cur.execute(
                f"UPDATE {TAB_SCAN} SET CLOCK_SKEW = %s WHERE RUN_ID = %s",
                (clock_skew_count, run_id),
            )
        finally:
            cur.close()

    try:
        db.run_with_retry(_op, operation_name="record_scan_telemetry")
    except Exception as exc:
        logger.debug("Could not record scan telemetry for run_id=%s: %s", run_id, exc)
