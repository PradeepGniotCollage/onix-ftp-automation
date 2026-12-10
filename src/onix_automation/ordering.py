"""Filename sequence extraction and deterministic file ordering helpers."""

from __future__ import annotations

import logging
import posixpath
import re
from datetime import UTC, datetime

logger = logging.getLogger(__name__)

# Matches a trailing numeric sequence separated by '_' or '-' (or the whole stem).
_TRAILING_SEQ_RE = re.compile(r"(?:^|[_-])(\d+)$")

# Matches optional duplicate copy suffix like ' (1)' and compound ONIX/type suffixes.
_COPY_SUFFIX_RE = re.compile(r"\s*\(\d+\)$")
_TYPE_SUFFIX_RE = re.compile(r"(?i)\.(?:add|upd|del|xml|dd|txt|csv|tsv)$")

# Matches common trailing date formats like YYYY-MM-DD, YYYY_MM_DD, DD-MM-YYYY, DD_MM_YYYY.
_TRAILING_DATE_RE = re.compile(r"(?:^|[_-])(?:\d{4}[-_]\d{2}[-_]\d{2}|\d{2}[-_]\d{2}[-_]\d{4})$")


def _looks_like_yyyymmdd(digits: str) -> bool:
    """Return True if an 8-digit string is a plausible YYYYMMDD calendar date."""
    if len(digits) != 8:
        return False
    year = int(digits[0:4])
    month = int(digits[4:6])
    day = int(digits[6:8])
    return 1900 <= year <= 2199 and 1 <= month <= 12 and 1 <= day <= 31


def extract_filename_sequence(filename: str) -> int | None:
    """Extract numeric sequence from a filename without guessing on dates or ISBNs.

    Examples:
        ONIX_Daily_001.zip -> 1
        ONIX_Daily_010.zip -> 10
        BOOK_001.zip -> 1
        ONIX_20261208_002.zip -> 2
        ONIX_20261208.zip -> None (date, not sequence)
        corrupt_bad.zip -> None (no sequence)
    """
    base = posixpath.basename(filename.strip())
    if not base:
        logger.warning("Cannot extract filename sequence from empty filename %r", filename)
        return None

    stem = base.rsplit(".", 1)[0] if "." in base else base
    stem = _COPY_SUFFIX_RE.sub("", stem).strip()
    stem = _TYPE_SUFFIX_RE.sub("", stem)
    if not stem:
        logger.warning("Cannot extract filename sequence from %r (empty stem)", filename)
        return None

    if _TRAILING_DATE_RE.search(stem):
        logger.warning(
            "Skipping trailing date pattern in %r; no valid filename sequence found",
            filename,
        )
        return None

    match = _TRAILING_SEQ_RE.search(stem)
    if not match:
        logger.warning("No numeric sequence found in filename %r", filename)
        return None

    digits = match.group(1)

    if _looks_like_yyyymmdd(digits):
        logger.warning(
            "Ignoring 8-digit date-like token %r in filename %r; not a sequence",
            digits,
            filename,
        )
        return None

    # Reject ISBN-10, ISBN-13, or excessively long numeric IDs (> 9 digits).
    if len(digits) >= 10:
        logger.warning(
            "Ignoring %d-digit ID/ISBN-like token %r in filename %r; not a sequence",
            len(digits),
            digits,
            filename,
        )
        return None

    return int(digits)


def file_ordering_key(
    name: str,
    remote_modified_at: datetime | None,
    discovered_at: datetime | None = None,
    file_id: int = 0,
) -> tuple[int, int, datetime, int, str]:
    """Return sort key: valid sequence first, then sequence ASC, mtime ASC, file_id ASC."""
    seq = extract_filename_sequence(name)
    missing_flag = 1 if seq is None else 0
    seq_val = seq if seq is not None else 0
    effective_dt = remote_modified_at or discovered_at
    if effective_dt is None:
        effective_utc = datetime.max.replace(tzinfo=UTC)
    elif effective_dt.tzinfo is None:
        effective_utc = effective_dt.replace(tzinfo=UTC)
    else:
        effective_utc = effective_dt.astimezone(UTC)
    return (missing_flag, seq_val, effective_utc, file_id, name)
