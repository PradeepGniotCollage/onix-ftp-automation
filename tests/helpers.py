"""Shared helper functions used across unit, integration, and E2E tests."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path

from onix_automation import alerts as _alerts_mod
from onix_automation.errors import NonRetryableError
from onix_automation.steps.onix_validate import OnixFileInfo, _validate_onix_xml_stream


def clear_alert_dedupe_cache() -> None:
    """Clear in-memory alert duplicate suppression cache between test cases."""
    with _alerts_mod._ALERT_DEDUPE_LOCK:
        _alerts_mod._ALERT_DEDUPE_CACHE.clear()


def validate_onix_xml_bytes(raw_bytes: bytes, *, entry_name: str) -> OnixFileInfo:
    """Validate raw ONIX XML bytes using the streaming ONIX validator."""
    if not raw_bytes or not raw_bytes.strip():
        raise NonRetryableError(f"ONIX file {entry_name!r} is empty")
    info, _ = _validate_onix_xml_stream(io.BytesIO(raw_bytes), entry_name=entry_name)
    return info


def write_zip_entries(zip_path: Path, entries: dict[str, bytes | str]) -> None:
    """Create a ZIP archive at *zip_path* with the specified member payloads."""
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, payload in entries.items():
            zf.writestr(name, payload.encode("utf-8") if isinstance(payload, str) else payload)
