"""Optional webhook alert dispatcher for MOVED_TO_HOLD and WORKER_LOST."""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime

logger = logging.getLogger(__name__)

_ALERT_DEDUPE_LOCK = threading.Lock()
_ALERT_DEDUPE_CACHE: dict[tuple[str, str, str], float] = {}


def clear_alert_dedupe_cache() -> None:
    """Clear in-memory webhook duplicate suppression cache (for tests)."""
    with _ALERT_DEDUPE_LOCK:
        _ALERT_DEDUPE_CACHE.clear()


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
) -> bool:
    """POST a small JSON alert if webhook_url is set. Never raises or logs secrets."""
    if not webhook_url or not isinstance(webhook_url, str):
        return False
    if event_type not in {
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

    if dedupe_key is not None and dedupe_ttl_seconds > 0:
        now_mono = time.monotonic()
        cache_key = (webhook_url, event_type, dedupe_key)
        with _ALERT_DEDUPE_LOCK:
            last_sent = _ALERT_DEDUPE_CACHE.get(cache_key)
            if last_sent is not None and (now_mono - last_sent) < dedupe_ttl_seconds:
                return False
            if len(_ALERT_DEDUPE_CACHE) >= 1024:
                cutoff = now_mono - dedupe_ttl_seconds
                for k in [k for k, ts in _ALERT_DEDUPE_CACHE.items() if ts < cutoff]:
                    _ALERT_DEDUPE_CACHE.pop(k, None)
            _ALERT_DEDUPE_CACHE[cache_key] = now_mono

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
