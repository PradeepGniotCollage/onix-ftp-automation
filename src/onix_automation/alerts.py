"""Optional webhook alert dispatcher for MOVED_TO_HOLD and WORKER_LOST."""

from __future__ import annotations

import json
import logging
import urllib.parse
import urllib.request
from datetime import UTC, datetime

logger = logging.getLogger(__name__)


# POST a small JSON alert if webhook_url is set. Never raises or logs secrets.
def send_alert_webhook(
    webhook_url: str | None,
    *,
    event_type: str,
    file_id: int,
    file_name: str,
    error_summary: str,
    timeout_seconds: float = 3.0,
) -> bool:
    """POST a small JSON alert if webhook_url is set. Never raises or logs secrets."""
    if not webhook_url or event_type not in {
        "MOVED_TO_HOLD",
        "WORKER_LOST",
        "SCAN_EMPTY_SUSPECT",
        "FTP_CLOCK_SKEW",
    }:
        return False

    parsed = urllib.parse.urlsplit(webhook_url)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.netloc:
        logger.warning(
            "Alert webhook skipped for %s file_id=%s: invalid URL scheme",
            event_type,
            file_id,
        )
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
        webhook_url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
            return 200 <= getattr(resp, "status", 200) < 300
    except Exception as exc:
        logger.warning(
            "Alert webhook delivery failed for %s file_id=%s (%s)",
            event_type,
            file_id,
            type(exc).__name__,
        )
        return False
