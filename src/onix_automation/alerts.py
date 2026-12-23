"""Optional webhook alert dispatcher for MOVED_TO_HOLD and WORKER_LOST."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import threading
import time
import urllib.request
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from onix_automation.config import validate_webhook_url
from onix_automation.errors import ConfigError
from onix_automation.tables import TAB_SCAN

if TYPE_CHECKING:
    from onix_automation.config import EmailConfig

logger = logging.getLogger(__name__)

_ALERT_DEDUPE_LOCK = threading.Lock()
_ALERT_DEDUPE_CACHE: dict[tuple[str, str, str], float] = {}


def _db_dedupe_hash(channel: str, event_type: str, dedupe_key: str) -> str:
    return hashlib.sha256(f"{channel}|{event_type}|{dedupe_key}".encode()).hexdigest()


def _is_db_alert_suppressed(
    db: Any,
    *,
    dedupe_hash: str,
    ttl_seconds: float,
) -> bool:
    if db is None or ttl_seconds <= 0:
        return False

    def _query(conn: Any) -> bool:
        cur = conn.cursor()
        try:
            cur.execute(
                f"SELECT 1 FROM {TAB_SCAN} "
                "WHERE NOTIF_TYPE = 'ALERT_DEDUPE' "
                "AND NOTIF_HASH = %s "
                "AND NOTIF_STATUS = 'SENT' "
                "AND STARTED_AT >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s SECOND) "
                "LIMIT 1",
                (dedupe_hash, max(1, int(ttl_seconds))),
            )
            return cur.fetchone() is not None
        finally:
            cur.close()

    try:
        return bool(db.run_with_retry(_query, operation_name="check_alert_dedupe"))
    except Exception as exc:
        logger.warning("Failed to check persistent alert dedupe state: %s", exc)
        return False


def _record_db_alert_sent(db: Any, *, dedupe_hash: str) -> None:
    if db is None:
        return

    def _insert(conn: Any) -> None:
        cur = conn.cursor()
        try:
            cur.execute(
                f"INSERT INTO {TAB_SCAN} "
                "(STATUS, STARTED_AT, COMPLETED_AT, NOTIF_STATUS, NOTIF_TYPE, NOTIF_HASH) "
                "VALUES "
                "('COMPLETED', UTC_TIMESTAMP(), UTC_TIMESTAMP(), 'SENT', 'ALERT_DEDUPE', %s)",
                (dedupe_hash,),
            )
        finally:
            cur.close()

    try:
        db.run_with_retry(_insert, operation_name="record_alert_dedupe")
    except Exception as exc:
        logger.warning("Failed to record persistent alert dedupe state: %s", exc)


def cleanup_alert_dedupe_records(
    db: Any,
    *,
    retention_days: int,
    batch_size: int = 1000,
    dry_run: bool = False,
) -> int:
    """Safely prune expired ALERT_DEDUPE rows from TAB_SCAN in bounded UTC batches."""
    if db is None or retention_days <= 0:
        return 0
    safe_batch = max(1, min(int(batch_size), 5000))

    def _op(conn: Any) -> int:
        cur = conn.cursor()
        try:
            if dry_run:
                cur.execute(
                    f"SELECT COUNT(*) FROM {TAB_SCAN} "
                    "WHERE NOTIF_TYPE = 'ALERT_DEDUPE' "
                    "AND STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY)",
                    (int(retention_days),),
                )
                return int(cur.fetchone()[0] or 0)
            cur.execute(
                f"DELETE FROM {TAB_SCAN} "
                "WHERE NOTIF_TYPE = 'ALERT_DEDUPE' "
                "AND STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL %s DAY) "
                "LIMIT %s",
                (int(retention_days), safe_batch),
            )
            return int(cur.rowcount or 0)
        finally:
            cur.close()

    res = db.run_with_retry(_op, operation_name="cleanup_alert_dedupe_records")
    return res if isinstance(res, int) and not isinstance(res, bool) else 0


# POST a small JSON alert if webhook_url is set. Never raises or logs secrets.
def send_alert_webhook(
    webhook_url: str | None,
    *,
    event_type: str,
    file_id: int,
    file_name: str,
    error_summary: str,
    timeout_seconds: float = 3.0,
    dedupe_key: str | None = None,
    dedupe_ttl_seconds: float = 300.0,
    db: Any | None = None,
    allow_private: bool | None = None,
) -> bool:
    """POST a small JSON alert if webhook_url is set. Never raises or logs secrets."""
    if not webhook_url or not isinstance(webhook_url, str):
        return False
    if event_type not in {
        "MOVED_TO_HOLD",
        "WORKER_LOST",
        "UNEXPECTED_SKIPPED",
        "REMOTE_ACTION_SKIPPED_CHANGED",
        "SCAN_EMPTY_SUSPECT",
        "FTP_CLOCK_SKEW",
        "FTP_UNEXPECTED_ENTRY",
        "FTP_LISTING_ENTRY_INVALID",
        "REMOTE_GONE",
    }:
        return False

    eff_allow_private = (
        allow_private
        if allow_private is not None
        else os.getenv("ALERT_WEBHOOK_ALLOW_PRIVATE", "").strip().lower()
        in {"1", "true", "yes", "on"}
    )
    eff_require_https = os.getenv("APP_ENV", "development").strip().lower() == "production"
    try:
        safe_url = validate_webhook_url(
            webhook_url,
            allow_private=eff_allow_private,
            require_https=eff_require_https,
        )
    except ConfigError as exc:
        logger.warning(
            "Alert webhook skipped for %s file_id=%s: %s",
            event_type,
            file_id,
            exc,
        )
        return False

    db_hash = _db_dedupe_hash("WEBHOOK", event_type, dedupe_key) if dedupe_key is not None else None
    if dedupe_key is not None and dedupe_ttl_seconds > 0:
        now_mono = time.monotonic()
        cache_key = (safe_url, event_type, dedupe_key)
        with _ALERT_DEDUPE_LOCK:
            last_sent = _ALERT_DEDUPE_CACHE.get(cache_key)
            if last_sent is not None and (now_mono - last_sent) < dedupe_ttl_seconds:
                return False
        if db_hash is not None and _is_db_alert_suppressed(
            db, dedupe_hash=db_hash, ttl_seconds=dedupe_ttl_seconds
        ):
            return False

    payload = {
        "event_type": event_type,
        "file_id": file_id,
        "file_name": file_name,
        "error_summary": (error_summary or "")[:500],
        "timestamp_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        safe_url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            ok = 200 <= getattr(resp, "status", 200) < 300
        if ok and dedupe_key is not None and dedupe_ttl_seconds > 0:
            now_mono = time.monotonic()
            cache_key = (safe_url, event_type, dedupe_key)
            with _ALERT_DEDUPE_LOCK:
                if len(_ALERT_DEDUPE_CACHE) >= 1024:
                    cutoff = now_mono - dedupe_ttl_seconds
                    for k in [k for k, ts in _ALERT_DEDUPE_CACHE.items() if ts < cutoff]:
                        _ALERT_DEDUPE_CACHE.pop(k, None)
                _ALERT_DEDUPE_CACHE[cache_key] = now_mono
            if db_hash is not None:
                _record_db_alert_sent(db, dedupe_hash=db_hash)
        return ok
    except Exception as exc:
        logger.warning(
            "Alert webhook delivery failed for %s file_id=%s (%s)",
            event_type,
            file_id,
            type(exc).__name__,
        )
        return False


def send_event_alert_email(
    email_cfg: EmailConfig | None,
    *,
    event_type: str,
    file_id: int,
    file_name: str,
    error_summary: str,
    dedupe_key: str | None = None,
    dedupe_ttl_seconds: float = 300.0,
    captured_sink: list[dict[str, Any]] | None = None,
    db: Any | None = None,
) -> bool:
    """Send an email alert with in-memory and optional DB-backed dedupe suppression."""
    if event_type not in {
        "MOVED_TO_HOLD",
        "WORKER_LOST",
        "UNEXPECTED_SKIPPED",
        "REMOTE_ACTION_SKIPPED_CHANGED",
        "SCAN_EMPTY_SUSPECT",
        "FTP_CLOCK_SKEW",
        "FTP_UNEXPECTED_ENTRY",
        "FTP_LISTING_ENTRY_INVALID",
        "REMOTE_GONE",
    }:
        return False
    if email_cfg is None or not email_cfg.enabled:
        logger.warning(
            "Email alert skipped for %s file_id=%s: email notifications disabled or unconfigured",
            event_type,
            file_id,
        )
        return False

    key_id = dedupe_key or f"{event_type}:{file_id}"
    db_hash = _db_dedupe_hash("EMAIL", event_type, key_id)
    if dedupe_ttl_seconds > 0:
        now_mono = time.monotonic()
        cache_key = ("EMAIL", event_type, key_id)
        with _ALERT_DEDUPE_LOCK:
            last_sent = _ALERT_DEDUPE_CACHE.get(cache_key)
            if last_sent is not None and (now_mono - last_sent) < dedupe_ttl_seconds:
                return False
        if _is_db_alert_suppressed(db, dedupe_hash=db_hash, ttl_seconds=dedupe_ttl_seconds):
            return False

    safe_file_name = re.sub(r"[\r\n\x00-\x1f\x7f]+", " ", file_name).strip()
    subject = f"[ONIX Automation] {event_type}: {safe_file_name} (file_id={file_id})"
    body = (
        f"Event: {event_type}\n"
        f"File ID: {file_id}\n"
        f"File Name: {file_name!r}\n"
        f"Timestamp (UTC): {datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}\n"
        f"Details: {(error_summary or '')[:1000]}\n"
    )
    try:
        from onix_automation.email_notifier import send_alert_email

        res = send_alert_email(subject, body, email_cfg, captured_sink=captured_sink)
        if res.status in {"SENT", "TEST_CAPTURED"}:
            if dedupe_ttl_seconds > 0:
                now_mono = time.monotonic()
                cache_key = ("EMAIL", event_type, key_id)
                with _ALERT_DEDUPE_LOCK:
                    if len(_ALERT_DEDUPE_CACHE) >= 1024:
                        cutoff = now_mono - dedupe_ttl_seconds
                        for k in [k for k, ts in _ALERT_DEDUPE_CACHE.items() if ts < cutoff]:
                            _ALERT_DEDUPE_CACHE.pop(k, None)
                    _ALERT_DEDUPE_CACHE[cache_key] = now_mono
                _record_db_alert_sent(db, dedupe_hash=db_hash)
            return True
        logger.warning(
            "Email alert for %s file_id=%s did not send (status=%s, error=%s)",
            event_type,
            file_id,
            res.status,
            res.error,
        )
        return False
    except Exception as exc:
        logger.warning(
            "Email alert delivery failed for %s file_id=%s (%s)",
            event_type,
            file_id,
            type(exc).__name__,
        )
        return False
