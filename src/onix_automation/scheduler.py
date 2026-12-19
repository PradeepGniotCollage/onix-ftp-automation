"""Three-times-daily scheduled FTP scanner with persistent slot tracking and email alerts."""

from __future__ import annotations

import contextlib
import ftplib
import logging
import posixpath
import threading
import time
import traceback
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager, create_direct_connection
from onix_automation.email_notifier import (
    EmailDeliveryResult,
    EmailMessagePayload,
    build_connection_failure_notification,
    build_critical_error_notification,
    build_scanner_condition_failure_notification,
    classify_scan_notification,
    send_alert_email,
)
from onix_automation.errors import RetryableError
from onix_automation.ftp_client import FtpClient
from onix_automation.scanner import ScanResult, scan_and_register
from onix_automation.tables import TAB_FTP_FILES, TAB_SCAN

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ScheduledScanOutcome:
    """Result of executing a single scheduled FTP scan slot."""

    slot_date: date
    slot_time: str
    run_id: int
    run_reference: str
    scan_status: str  # COMPLETED | PARTIAL | FAILED | SKIPPED_OVERLAP | SKIPPED_ALREADY_DONE
    scan_result: ScanResult | None = None
    notification_payload: EmailMessagePayload | None = None
    email_result: EmailDeliveryResult | None = None
    error: str | None = None


def create_scheduled_scan_run(
    db: DatabaseManager,
    *,
    slot_date: date,
    slot_time: str,
    timezone_name: str = "",
) -> tuple[int, str]:
    """Create a tab_scan row tagged with its scheduled slot."""
    del timezone_name

    def _op(conn: Any) -> tuple[int, str]:
        cur = conn.cursor()
        try:
            cur.execute(
                f"INSERT INTO {TAB_SCAN} "
                "(STATUS, STARTED_AT, SLOT_DATE, SLOT_TIME) "
                "VALUES ('RUNNING', UTC_TIMESTAMP(), %s, %s)",
                (slot_date.isoformat(), slot_time),
            )
            run_id = int(cur.lastrowid)
            return run_id, f"SCAN-{run_id}"
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="create_scheduled_scan_run")


def is_slot_already_handled(
    db: DatabaseManager,
    *,
    slot_date: date,
    slot_time: str,
    active_window_seconds: int = 300,
) -> bool:
    """Return True if slot already completed/partial or is actively running in DB."""

    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT STATUS, STARTED_AT FROM {TAB_SCAN} "
                "WHERE SLOT_DATE = %s AND SLOT_TIME = %s "
                "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                "ORDER BY RUN_ID DESC LIMIT 1",
                (slot_date.isoformat(), slot_time),
            )
            row = cur.fetchone()
            if row is None:
                return False
            status = str(row[0])
            if status in {"COMPLETED", "PARTIAL"}:
                return True
            if status == "RUNNING":
                cur.execute(
                    f"SELECT COUNT(*) FROM {TAB_SCAN} "
                    "WHERE SLOT_DATE = %s AND SLOT_TIME = %s AND STATUS = 'RUNNING' "
                    "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                    "AND STARTED_AT >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND)",
                    (slot_date.isoformat(), slot_time, active_window_seconds),
                )
                return int(cur.fetchone()[0]) > 0
            return False
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="is_slot_already_handled")


def is_notification_suppressed(
    db: DatabaseManager,
    *,
    slot_date: date,
    slot_time: str,
    fingerprint: str,
) -> bool:
    """Return True if an identical notification was already sent/captured for this slot."""

    def _op(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_SCAN} "
                "WHERE SLOT_DATE = %s AND SLOT_TIME = %s "
                "AND NOTIF_HASH = %s "
                "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                "AND NOTIF_STATUS IN ('SENT', 'TEST_CAPTURED')",
                (slot_date.isoformat(), slot_time, fingerprint),
            )
            return int(cur.fetchone()[0]) > 0
        finally:
            cur.close()

    return db.run_with_retry(_op, operation_name="is_notification_suppressed")


def finalize_scheduled_scan_run(
    db: DatabaseManager,
    *,
    run_id: int,
    run_status: str,
    files_discovered: int,
    files_queued: int,
    error_message: str | None,
    notification_status: str,
    notification_type: str,
    notification_fingerprint: str,
) -> None:
    """Persist scan completion and email notification state on automation_runs."""
    truncated_err = error_message[:4000] if error_message else None

    def _op(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                f"UPDATE {TAB_SCAN} "
                "SET STATUS = %s, COMPLETED_AT = UTC_TIMESTAMP(), "
                "DISCOVERED = %s, SCHEDULED_COUNT = %s, ERROR_MSG = %s, "
                "NOTIF_STATUS = %s, NOTIF_TYPE = %s, "
                "NOTIF_HASH = %s "
                "WHERE RUN_ID = %s",
                (
                    run_status,
                    files_discovered,
                    files_queued,
                    truncated_err,
                    notification_status,
                    notification_type,
                    notification_fingerprint,
                    run_id,
                ),
            )
        finally:
            cur.close()

    db.run_with_retry(_op, operation_name="finalize_scheduled_scan_run")


class ScheduledFtpScanner:
    """Executes FTP discovery, registration, and email notification on 3 daily slots."""

    def __init__(
        self,
        app_cfg: AppConfig,
        db: DatabaseManager,
        *,
        now_fn: Callable[[], datetime] | None = None,
        ftp_client_factory: Callable[[AppConfig], FtpClient] | None = None,
        captured_email_sink: list[dict[str, Any]] | None = None,
    ) -> None:
        self.app_cfg = app_cfg
        self.db = db
        self._tz = ZoneInfo(app_cfg.scan_schedule.timezone)
        self._now_fn = now_fn or (lambda: datetime.now(self._tz))
        self._ftp_client_factory = ftp_client_factory or (
            lambda cfg: FtpClient(
                cfg.ftp,
                alert_webhook_url=cfg.ops.alert_webhook_url,
                email_cfg=cfg.email,
                db=self.db,
            )
        )
        self._captured_email_sink = captured_email_sink
        self._scan_lock = threading.Lock()
        self._executed_slots: set[tuple[date, str]] = set()
        self._failed_slot_cooldowns: dict[tuple[date, str], float] = {}
        self._failed_slot_attempts: dict[tuple[date, str], int] = {}
        self._notif_retry_counts: dict[int, int] = {}
        self._notif_next_retry_at: dict[int, float] = {}
        self._pending_notif_payloads: dict[int, EmailMessagePayload] = {}

    def current_local_time(self) -> datetime:
        """Return current timezone-aware datetime in configured FTP_SCAN_TIMEZONE."""
        now = self._now_fn()
        if now.tzinfo is None:
            return now.replace(tzinfo=self._tz)
        return now.astimezone(self._tz)

    def find_due_slot(self, now_local: datetime | None = None) -> tuple[date, str] | None:
        """Return (slot_date, slot_time) if a scheduled or missed-recovery slot is due now."""
        now = now_local or self.current_local_time()
        today = now.date()
        yesterday = today - timedelta(days=1)
        valid_dates = {yesterday, today}
        self._executed_slots = {s for s in self._executed_slots if s[0] in valid_dates}
        now_mono = time.monotonic()
        self._failed_slot_cooldowns = {
            k: v
            for k, v in self._failed_slot_cooldowns.items()
            if k[0] in valid_dates and v > now_mono
        }
        self._failed_slot_attempts = {
            k: v for k, v in self._failed_slot_attempts.items() if k[0] in valid_dates
        }

        grace_minutes = self.app_cfg.scan_schedule.missed_scan_grace_minutes
        candidate_dates = [yesterday, today] if grace_minutes > 0 else [today]
        for slot_date in candidate_dates:
            for slot_time in self.app_cfg.scan_schedule.scan_times:
                if (slot_date, slot_time) in self._executed_slots:
                    continue
                if self._failed_slot_attempts.get((slot_date, slot_time), 0) >= 6:
                    continue
                if self._failed_slot_cooldowns.get((slot_date, slot_time), 0.0) > now_mono:
                    continue

                hour, minute = (int(p) for p in slot_time.split(":", 1))
                slot_dt = datetime(
                    slot_date.year, slot_date.month, slot_date.day, hour, minute, tzinfo=self._tz
                )
                elapsed_seconds = (now - slot_dt).total_seconds()
                if elapsed_seconds < 0:
                    continue

                # Exact minute match or within missed-scan recovery grace window.
                is_exact_minute = slot_date == today and now.strftime("%H:%M") == slot_time
                within_grace = grace_minutes > 0 and elapsed_seconds <= grace_minutes * 60
                if not (is_exact_minute or within_grace):
                    continue

                if is_slot_already_handled(
                    self.db,
                    slot_date=slot_date,
                    slot_time=slot_time,
                    active_window_seconds=max(self.app_cfg.ftp.scan_max_seconds * 2, 300),
                ):
                    self._executed_slots.add((slot_date, slot_time))
                    continue

                return slot_date, slot_time

        return self._find_catchup_or_overdue_slot(now)

    def _get_latest_real_scan_age_seconds(self) -> int | None:
        """Return seconds since latest real COMPLETED/PARTIAL scan (excluding ALERT_DEDUPE)."""

        def _op(conn: Any) -> int | None:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT TIMESTAMPDIFF(SECOND, MAX(COALESCE(COMPLETED_AT, STARTED_AT)), "
                    f"UTC_TIMESTAMP()) FROM {TAB_SCAN} "
                    "WHERE STATUS IN ('COMPLETED', 'PARTIAL') "
                    "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE'"
                )
                row = cur.fetchone()
                if row is None or row[0] is None:
                    return None
                return int(row[0])
            finally:
                cur.close()

        return self.db.run_with_retry(_op, operation_name="latest_real_scan_age")

    def _find_catchup_or_overdue_slot(self, now: datetime) -> tuple[date, str] | None:
        """Recover missed earlier-today slots or run overdue/startup scan without duplicates."""
        scan_on_startup = bool(getattr(self.app_cfg.scan_schedule, "scan_on_startup", False))
        max_interval = int(getattr(self.app_cfg.scan_schedule, "max_scan_interval_seconds", 0))
        if not scan_on_startup and max_interval <= 0:
            return None

        today = now.date()
        now_mono = time.monotonic()

        passed_slots_today: list[str] = []
        for slot_time in self.app_cfg.scan_schedule.scan_times:
            hour, minute = (int(p) for p in slot_time.split(":", 1))
            slot_dt = datetime(today.year, today.month, today.day, hour, minute, tzinfo=self._tz)
            if now >= slot_dt:
                passed_slots_today.append(slot_time)

        if scan_on_startup and passed_slots_today:
            latest_slot = passed_slots_today[-1]
            slot_key = (today, latest_slot)
            if (
                slot_key not in self._executed_slots
                and self._failed_slot_attempts.get(slot_key, 0) < 6
                and self._failed_slot_cooldowns.get(slot_key, 0.0) <= now_mono
                and not is_slot_already_handled(
                    self.db,
                    slot_date=today,
                    slot_time=latest_slot,
                    active_window_seconds=max(self.app_cfg.ftp.scan_max_seconds * 2, 300),
                )
            ):
                return slot_key

        last_age = self._get_latest_real_scan_age_seconds()
        need_startup = scan_on_startup and last_age is None
        need_overdue = max_interval > 0 and (last_age is None or last_age >= max_interval)
        if not (need_startup or need_overdue):
            return None

        start_key = (today, "START")
        if (
            start_key not in self._executed_slots
            and self._failed_slot_attempts.get(start_key, 0) < 6
            and self._failed_slot_cooldowns.get(start_key, 0.0) <= now_mono
            and not is_slot_already_handled(
                self.db,
                slot_date=today,
                slot_time="START",
                active_window_seconds=max(self.app_cfg.ftp.scan_max_seconds * 2, 300),
            )
        ):
            return start_key
        return None

    def tick(self) -> ScheduledScanOutcome | None:
        """Retry any pending failed notifications, then run due scheduled scan slot."""
        self.retry_pending_notifications()
        now_local = self.current_local_time()
        due = self.find_due_slot(now_local)
        if due is None:
            return None
        slot_date, slot_time = due
        return self.run_slot(slot_date=slot_date, slot_time=slot_time, scan_time=now_local)

    def retry_pending_notifications(self, max_retries: int = 3) -> int:
        """Bounded recovery for completed/partial scans whose email notification failed."""
        today_date = self.current_local_time().date()
        today_str = today_date.isoformat()
        yesterday_str = (today_date - timedelta(days=1)).isoformat()

        def _fetch_pending(conn: Any) -> list[tuple[int, str, str, str, str]]:
            cur = conn.cursor()
            try:
                cur.execute(
                    "SELECT RUN_ID, SLOT_DATE, SLOT_TIME, "
                    "NOTIF_TYPE, NOTIF_HASH, ERROR_MSG "
                    f"FROM {TAB_SCAN} "
                    "WHERE SLOT_DATE IN (%s, %s) "
                    "AND COALESCE(NOTIF_TYPE, '') <> 'ALERT_DEDUPE' "
                    "AND STATUS IN ('COMPLETED', 'PARTIAL', 'FAILED') "
                    "AND NOTIF_STATUS = 'FAILED' "
                    "ORDER BY RUN_ID ASC",
                    (today_str, yesterday_str),
                )
                return [
                    (
                        int(r[0]),
                        str(r[1]),
                        str(r[2]),
                        str(r[3] or ""),
                        str(r[4] or ""),
                        str(r[5] or "") if len(r) > 5 else "",
                    )
                    for r in cur.fetchall()
                ]
            finally:
                cur.close()

        try:
            pending = self.db.run_with_retry(_fetch_pending, operation_name="fetch_pending_notifs")
        except Exception as exc:
            logger.warning("Could not query pending failed notifications: %s", exc)
            return 0

        retried = 0
        now_mono = time.monotonic()
        for run_id, slot_date_str, slot_time, notif_type, fingerprint, err_msg in pending:
            persisted_attempts = 0
            for line in err_msg.splitlines():
                if line.startswith("notif_retries="):
                    try:
                        persisted_attempts = int(line.split("=", 1)[1].split(";", 1)[0])
                    except ValueError:
                        persisted_attempts = 0
            attempts = max(self._notif_retry_counts.get(run_id, 0), persisted_attempts)
            self._notif_retry_counts[run_id] = attempts
            if attempts >= max_retries:
                self._pending_notif_payloads.pop(run_id, None)
                self._notif_next_retry_at.pop(run_id, None)
                continue
            next_due = self._notif_next_retry_at.get(run_id)
            if next_due is not None and now_mono < next_due:
                continue

            slot_date_obj = date.fromisoformat(slot_date_str)
            if fingerprint and is_notification_suppressed(
                self.db,
                slot_date=slot_date_obj,
                slot_time=slot_time,
                fingerprint=fingerprint,
            ):
                self._mark_notification_status(
                    run_id=run_id,
                    notification_status="SKIPPED",
                    notification_type=notif_type,
                    notification_fingerprint=fingerprint,
                )
                continue

            payload = self._pending_notif_payloads.get(run_id) or self._rebuild_payload_for_run(
                run_id=run_id,
                notif_type=notif_type,
            )
            if payload is None:
                continue

            new_attempts = attempts + 1
            self._notif_retry_counts[run_id] = new_attempts
            email_res = send_alert_email(
                payload.subject,
                payload.body,
                self.app_cfg.email,
                captured_sink=self._captured_email_sink,
            )
            self._mark_notification_status(
                run_id=run_id,
                notification_status=email_res.status,
                notification_type=payload.notification_type,
                notification_fingerprint=payload.fingerprint,
                notif_retries=new_attempts,
                existing_error_msg=err_msg,
            )
            if (
                email_res.status in {"SENT", "TEST_CAPTURED", "SKIPPED"}
                or new_attempts >= max_retries
            ):
                self._pending_notif_payloads.pop(run_id, None)
                self._notif_next_retry_at.pop(run_id, None)
            else:
                backoff_sec = min(300, 30 * (2 ** (new_attempts - 1)))
                self._notif_next_retry_at[run_id] = time.monotonic() + backoff_sec
            retried += 1
        return retried

    def _rebuild_payload_for_run(
        self,
        *,
        run_id: int,
        notif_type: str,
    ) -> EmailMessagePayload | None:
        """Reconstruct a notification payload from DB state after scheduler restart."""
        if notif_type == "NO_NEW_FILES":
            from onix_automation.email_notifier import build_no_new_files_notification

            return build_no_new_files_notification()

        if notif_type == "NEW_FILES":
            from onix_automation.email_notifier import build_new_files_notification
            from onix_automation.scanner import RegisteredFileSummary

            def _load_files(conn: Any) -> list[RegisteredFileSummary]:
                cur = conn.cursor()
                try:
                    cur.execute(
                        "SELECT FILE_PATH, FILE_SIZE, REMOTE_MTIME, FILE_SEQ "
                        f"FROM {TAB_FTP_FILES} WHERE RUN_ID = %s ORDER BY FILE_ID ASC",
                        (run_id,),
                    )
                    items: list[RegisteredFileSummary] = []
                    for path, size, mtime, seq in cur.fetchall():
                        name = posixpath.basename(str(path))
                        ext = f".{name.rsplit('.', 1)[-1].lower()}" if "." in name else ""
                        items.append(
                            RegisteredFileSummary(
                                name=name,
                                remote_path=str(path),
                                size=int(size),
                                modified_at=mtime,
                                filename_sequence=int(seq) if seq is not None else None,
                                extension=ext,
                            )
                        )
                    return items
                finally:
                    cur.close()

            try:
                files = self.db.run_with_retry(_load_files, operation_name="rebuild_notif_files")
            except Exception as exc:
                logger.warning(
                    "Could not load files for run_id=%s notification retry: %s",
                    run_id,
                    exc,
                )
                return None
            if not files:
                return None
            synth = ScanResult(
                total_zip_seen=len(files),
                stable_count=len(files),
                newly_registered=len(files),
                skipped_unstable=0,
                already_registered=0,
                registered_files=tuple(files),
            )
            return build_new_files_notification(
                synth,
                scan_time_str=self.current_local_time().strftime("%Y-%m-%d %H:%M:%S %Z").strip(),
                ftp_directory=self.app_cfg.ftp.remote_dir,
            )

        if notif_type in {
            "PARTIAL_FAILURE",
            "SCANNER_FAILURE",
            "CONNECTION_FAILED",
            "CRITICAL_ERROR",
        }:

            def _load_run_meta(conn: Any) -> tuple[str | None, str | None, str | None] | None:
                cur = conn.cursor()
                try:
                    cur.execute(
                        "SELECT ERROR_MSG, SLOT_DATE, SLOT_TIME "
                        f"FROM {TAB_SCAN} WHERE RUN_ID = %s",
                        (run_id,),
                    )
                    row = cur.fetchone()
                    if row is None:
                        return None
                    return (
                        str(row[0]) if row[0] is not None else None,
                        str(row[1]) if row[1] is not None else None,
                        str(row[2]) if row[2] is not None else None,
                    )
                finally:
                    cur.close()

            try:
                meta = self.db.run_with_retry(_load_run_meta, operation_name="rebuild_notif_meta")
            except Exception:
                meta = None
            err_detail = (meta[0] if meta and meta[0] else None) or (
                f"{notif_type} occurred during scheduled FTP scan"
            )
            scan_time_str = (
                f"{meta[1]} {meta[2]} {self.app_cfg.scan_schedule.timezone}"
                if meta and meta[1] and meta[2]
                else self.current_local_time().strftime("%Y-%m-%d %H:%M:%S %Z").strip()
            )
            if notif_type == "CONNECTION_FAILED":
                return build_connection_failure_notification(
                    scan_time_str=scan_time_str,
                    ftp_host=self.app_cfg.ftp.host,
                    ftp_port=self.app_cfg.ftp.port,
                    failed_operation="FTP connect/login",
                    error_details=err_detail,
                )
            if notif_type == "CRITICAL_ERROR":
                return build_critical_error_notification(
                    scan_time_str=scan_time_str,
                    failed_component="ScheduledFtpScanner",
                    error_description=err_detail,
                )
            return build_scanner_condition_failure_notification(
                scan_time_str=scan_time_str,
                failed_condition=notif_type,
                affected_target=self.app_cfg.ftp.remote_dir,
                error_details=err_detail,
                continued=True,
                recovery_status="Retrying pending scan notification after restart",
            )

        return None

    def _mark_notification_status(
        self,
        *,
        run_id: int,
        notification_status: str,
        notification_type: str,
        notification_fingerprint: str,
        notif_retries: int | None = None,
        existing_error_msg: str | None = None,
    ) -> None:
        def _op(conn: Any) -> None:
            cur = conn.cursor()
            try:
                if notif_retries is not None and notification_status == "FAILED":
                    base_lines = [
                        ln
                        for ln in (existing_error_msg or "").splitlines()
                        if ln and not ln.startswith("notif_retries=")
                    ]
                    base_lines.append(f"notif_retries={notif_retries}")
                    merged_err = "\n".join(base_lines)[:4000]
                    cur.execute(
                        f"UPDATE {TAB_SCAN} "
                        "SET NOTIF_STATUS = %s, NOTIF_TYPE = %s, "
                        "NOTIF_HASH = %s, ERROR_MSG = %s "
                        "WHERE RUN_ID = %s",
                        (
                            notification_status,
                            notification_type,
                            notification_fingerprint,
                            merged_err,
                            run_id,
                        ),
                    )
                else:
                    cur.execute(
                        f"UPDATE {TAB_SCAN} "
                        "SET NOTIF_STATUS = %s, NOTIF_TYPE = %s, "
                        "NOTIF_HASH = %s "
                        "WHERE RUN_ID = %s",
                        (
                            notification_status,
                            notification_type,
                            notification_fingerprint,
                            run_id,
                        ),
                    )
            finally:
                cur.close()

        try:
            self.db.run_with_retry(_op, operation_name="mark_notification_status")
        except Exception as exc:
            logger.warning("Failed to update notification status for run_id=%s: %s", run_id, exc)

    def run_slot(
        self,
        *,
        slot_date: date,
        slot_time: str,
        scan_time: datetime | None = None,
    ) -> ScheduledScanOutcome:
        """Execute a single scheduled FTP scan slot safely without overlapping."""
        if not self._scan_lock.acquire(blocking=False):
            logger.warning(
                "Skipping overlapping scheduled scan for %s %s (%s)",
                slot_date,
                slot_time,
                self.app_cfg.scan_schedule.timezone,
            )
            return ScheduledScanOutcome(
                slot_date=slot_date,
                slot_time=slot_time,
                run_id=0,
                run_reference="",
                scan_status="SKIPPED_OVERLAP",
            )

        try:
            db_lock_name = f"onix_scan_{slot_date.isoformat()}_{slot_time}"
            with contextlib.ExitStack() as stack:
                db_lock_conn = None
                if isinstance(self.db, DatabaseManager) or hasattr(self.db, "connection"):
                    try:
                        if isinstance(self.db, DatabaseManager):
                            direct_conn = create_direct_connection(self.app_cfg.db)

                            def _close_direct_conn(c: Any = direct_conn) -> None:
                                with contextlib.suppress(Exception):
                                    c.close()

                            stack.callback(_close_direct_conn)
                            db_lock_conn = direct_conn
                        else:
                            db_lock_conn = stack.enter_context(self.db.connection())
                        cur = db_lock_conn.cursor()
                        cur.execute("SELECT GET_LOCK(%s, 0)", (db_lock_name,))
                        got = cur.fetchone()
                        cur.close()
                        if got is None or got[0] is None:
                            logger.error(
                                "Fail-closed: GET_LOCK(%s) returned NULL",
                                db_lock_name,
                            )
                            return ScheduledScanOutcome(
                                slot_date=slot_date,
                                slot_time=slot_time,
                                run_id=0,
                                run_reference="",
                                scan_status="FAILED",
                                error="Scheduler DB lock GET_LOCK returned NULL",
                            )
                        if int(got[0]) != 1:
                            logger.warning(
                                "Skipping concurrent scheduled scan for %s %s (%s): DB lock held",
                                slot_date,
                                slot_time,
                                self.app_cfg.scan_schedule.timezone,
                            )
                            return ScheduledScanOutcome(
                                slot_date=slot_date,
                                slot_time=slot_time,
                                run_id=0,
                                run_reference="",
                                scan_status="SKIPPED_OVERLAP",
                            )
                    except Exception as lock_exc:
                        logger.error(
                            "Fail-closed: could not acquire scheduler DB lock %s: %s",
                            db_lock_name,
                            lock_exc,
                        )
                        return ScheduledScanOutcome(
                            slot_date=slot_date,
                            slot_time=slot_time,
                            run_id=0,
                            run_reference="",
                            scan_status="FAILED",
                            error=f"Scheduler DB lock acquisition failed: {lock_exc}",
                        )

                try:
                    now_local = scan_time or self.current_local_time()
                    if is_slot_already_handled(
                        self.db,
                        slot_date=slot_date,
                        slot_time=slot_time,
                        active_window_seconds=max(self.app_cfg.ftp.scan_max_seconds * 2, 300),
                    ):
                        self._executed_slots.add((slot_date, slot_time))
                        logger.info(
                            "Scheduled slot %s %s (%s) already handled; skipping",
                            slot_date,
                            slot_time,
                            self.app_cfg.scan_schedule.timezone,
                        )
                        return ScheduledScanOutcome(
                            slot_date=slot_date,
                            slot_time=slot_time,
                            run_id=0,
                            run_reference="",
                            scan_status="SKIPPED_ALREADY_DONE",
                        )

                    logger.info(
                        "Starting scheduled FTP scan for slot %s %s (%s)",
                        slot_date,
                        slot_time,
                        self.app_cfg.scan_schedule.timezone,
                    )
                    run_id, run_ref = create_scheduled_scan_run(
                        self.db,
                        slot_date=slot_date,
                        slot_time=slot_time,
                        timezone_name=self.app_cfg.scan_schedule.timezone,
                    )
                    return self._execute_scan(
                        run_id=run_id,
                        run_ref=run_ref,
                        slot_date=slot_date,
                        slot_time=slot_time,
                        scan_time=now_local,
                    )
                finally:
                    if db_lock_conn is not None:
                        with contextlib.suppress(Exception):
                            cur = db_lock_conn.cursor()
                            cur.execute("SELECT RELEASE_LOCK(%s)", (db_lock_name,))
                            cur.fetchone()
                            cur.close()
        finally:
            self._scan_lock.release()

    def _execute_scan(
        self,
        *,
        run_id: int,
        run_ref: str,
        slot_date: date,
        slot_time: str,
        scan_time: datetime,
    ) -> ScheduledScanOutcome:
        scan_time_str = scan_time.strftime("%Y-%m-%d %H:%M:%S %Z").strip()
        scan_result: ScanResult | None = None
        run_status = "COMPLETED"
        error_message: str | None = None
        payload: EmailMessagePayload

        try:
            ftp_client = self._ftp_client_factory(self.app_cfg)
            try:
                ftp_client.connect()
            except Exception as conn_exc:
                error_message = str(conn_exc)
                run_status = "FAILED"
                logger.error("Scheduled FTP connection failed: %s", error_message)
                payload = build_connection_failure_notification(
                    scan_time_str=scan_time_str,
                    ftp_host=self.app_cfg.ftp.host,
                    ftp_port=self.app_cfg.ftp.port,
                    failed_operation="FTP connect/login",
                    error_details=error_message,
                )
            else:
                try:
                    scan_result = scan_and_register(
                        self.db,
                        ftp_client,
                        run_id=run_id,
                        orch_cfg=self.app_cfg.orch,
                        ftp_clock_offset_seconds=self.app_cfg.ftp.clock_offset_seconds,
                        ftp_scan_max_seconds=self.app_cfg.ftp.scan_max_seconds,
                        ftp_warn_file_count=self.app_cfg.ftp.warn_file_count,
                        continue_on_registration_error=True,
                        ftp_clock_offset_auto=self.app_cfg.ftp.clock_offset_auto,
                        ftp_allowed_extensions=self.app_cfg.ftp.allowed_extensions,
                        email_cfg=self.app_cfg.email,
                    )
                    if scan_result.failed_registrations:
                        run_status = "PARTIAL" if scan_result.newly_registered > 0 else "FAILED"
                        error_message = "; ".join(
                            f"{f.name}: {f.error}" for f in scan_result.failed_registrations
                        )
                    payload = classify_scan_notification(
                        scan_result,
                        scan_time=scan_time,
                        ftp_directory=self.app_cfg.ftp.remote_dir,
                    )
                except (RetryableError, *ftplib.all_errors, OSError) as scan_exc:
                    error_message = str(scan_exc)
                    run_status = "FAILED"
                    logger.error("Scheduled FTP scanner condition failed: %s", error_message)
                    payload = build_scanner_condition_failure_notification(
                        scan_time_str=scan_time_str,
                        failed_condition=type(scan_exc).__name__,
                        affected_target=self.app_cfg.ftp.remote_dir,
                        error_details=error_message,
                        continued=False,
                        recovery_status="Will retry on next scheduled scan or recovery window",
                    )
                finally:
                    ftp_client.close()

        except Exception as crit_exc:
            error_message = str(crit_exc)
            run_status = "FAILED"
            logger.exception("Critical unexpected error during scheduled FTP scan")
            payload = build_critical_error_notification(
                scan_time_str=scan_time_str,
                failed_component="ScheduledFtpScanner",
                error_description=error_message,
                traceback_details=traceback.format_exc(),
            )

        suppressed = False
        try:
            suppressed = is_notification_suppressed(
                self.db,
                slot_date=slot_date,
                slot_time=slot_time,
                fingerprint=payload.fingerprint,
            )
        except Exception as exc:
            logger.warning("Could not check notification suppression: %s", exc)

        no_new_suppressed = False
        if payload.notification_type == "NO_NEW_FILES":
            mode = getattr(self.app_cfg.email, "email_no_new_files", "daily_summary")
            if mode == "never":
                no_new_suppressed = True
            elif mode == "daily_summary":
                last_slot = sorted(self.app_cfg.scan_schedule.scan_times)[-1]
                if slot_time != last_slot:
                    no_new_suppressed = True

        if suppressed:
            logger.info(
                "Suppressing duplicate email notification %s for slot %s %s",
                payload.notification_type,
                slot_date,
                slot_time,
            )
            email_result = EmailDeliveryResult(
                sent=False,
                status="SUPPRESSED",
                error="Duplicate notification suppressed for slot",
            )
            persisted_notif_status = "SKIPPED"
        elif no_new_suppressed:
            logger.info(
                "Suppressing NO_NEW_FILES email for slot %s %s (EMAIL_NO_NEW_FILES=%s)",
                slot_date,
                slot_time,
                getattr(self.app_cfg.email, "email_no_new_files", "daily_summary"),
            )
            email_result = EmailDeliveryResult(
                sent=False,
                status="SUPPRESSED",
                error="NO_NEW_FILES suppressed by EMAIL_NO_NEW_FILES policy",
            )
            persisted_notif_status = "SKIPPED"
        else:
            email_result = send_alert_email(
                payload.subject,
                payload.body,
                self.app_cfg.email,
                captured_sink=self._captured_email_sink,
            )
            persisted_notif_status = email_result.status
            if persisted_notif_status == "FAILED":
                self._pending_notif_payloads[run_id] = payload

        files_discovered = (
            scan_result.newly_registered + scan_result.already_registered
            if scan_result is not None
            else 0
        )
        files_queued = scan_result.newly_registered if scan_result is not None else 0

        try:
            finalize_scheduled_scan_run(
                self.db,
                run_id=run_id,
                run_status=run_status,
                files_discovered=files_discovered,
                files_queued=files_queued,
                error_message=error_message,
                notification_status=persisted_notif_status,
                notification_type=payload.notification_type,
                notification_fingerprint=payload.fingerprint,
            )
        except Exception as fin_exc:
            logger.warning("Failed to finalize scheduled scan run_id=%s: %s", run_id, fin_exc)

        if run_status in {"COMPLETED", "PARTIAL"}:
            self._executed_slots.add((slot_date, slot_time))
            self._failed_slot_cooldowns.pop((slot_date, slot_time), None)
            self._failed_slot_attempts.pop((slot_date, slot_time), None)
        else:
            slot_key = (slot_date, slot_time)
            attempts = self._failed_slot_attempts.get(slot_key, 0) + 1
            self._failed_slot_attempts[slot_key] = attempts
            backoff_sec = min(1800.0, 60.0 * (2 ** (attempts - 1)))
            self._failed_slot_cooldowns[slot_key] = time.monotonic() + backoff_sec

        return ScheduledScanOutcome(
            slot_date=slot_date,
            slot_time=slot_time,
            run_id=run_id,
            run_reference=run_ref,
            scan_status=run_status,
            scan_result=scan_result,
            notification_payload=payload,
            email_result=email_result,
            error=error_message,
        )
