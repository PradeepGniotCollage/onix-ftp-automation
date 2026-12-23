"""Filename sequence extraction and deterministic file ordering helpers."""

from __future__ import annotations

import logging
import posixpath
import re
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)

# Matches a trailing numeric sequence separated by '_' or '-' (or the whole stem).
_TRAILING_SEQ_RE = re.compile(r"(?:^|[_-])(\d+)$")

# Matches optional duplicate copy suffix like ' (1)' and compound ONIX/type suffixes.
_COPY_SUFFIX_RE = re.compile(r"\s*\(\d+\)$")
_TYPE_SUFFIX_RE = re.compile(r"(?i)\.(?:add|upd|del|xml|dd|txt|csv|tsv)$")

# Matches common trailing date formats like YYYY-MM-DD, YYYY_MM_DD, DD-MM-YYYY, DD_MM_YYYY.
_TRAILING_DATE_RE = re.compile(r"(?:^|[_-])(?:\d{4}[-_]\d{2}[-_]\d{2}|\d{2}[-_]\d{2}[-_]\d{4})$")
_DATE_SEP_RE = re.compile(r"(?:^|[_-])(\d{4})[-_](\d{2})[-_](\d{2})(?:[_.-]|$)")
_DATE_COMPACT_RE = re.compile(r"(?:^|[_-])(\d{8})(?:[_.-]|$)")


def _looks_like_yyyymmdd(digits: str) -> bool:
    """Return True if an 8-digit string is a plausible YYYYMMDD calendar date."""
    if len(digits) != 8:
        return False
    year = int(digits[0:4])
    month = int(digits[4:6])
    day = int(digits[6:8])
    return 1900 <= year <= 2199 and 1 <= month <= 12 and 1 <= day <= 31


def _looks_like_year(digits: str) -> bool:
    """Return True if a 4-digit token looks like a calendar year (1990..2100)."""
    return len(digits) == 4 and 1990 <= int(digits) <= 2100


def extract_filename_date(filename: str) -> int | None:
    """Extract YYYYMMDD integer date from filename if present (YYYYMMDD or YYYY-MM-DD)."""
    base = posixpath.basename(filename.strip())
    if not base:
        return None
    m_sep = _DATE_SEP_RE.search(base)
    if m_sep:
        cand = f"{m_sep.group(1)}{m_sep.group(2)}{m_sep.group(3)}"
        if _looks_like_yyyymmdd(cand):
            return int(cand)
    for m_compact in _DATE_COMPACT_RE.finditer(base):
        cand = m_compact.group(1)
        if _looks_like_yyyymmdd(cand):
            return int(cand)
    return None


def extract_type_order_rank(filename: str) -> int:
    """Order ADD (0) before UPD (1) before other extensions (2) within the same group."""
    low = posixpath.basename(filename.strip()).lower()
    if low.endswith((".add.zip", ".add")):
        return 0
    if low.endswith((".upd.zip", ".upd")):
        return 1
    return 2


def extract_filename_sequence(filename: str) -> int | None:
    """Extract numeric sequence from a filename without guessing on dates or ISBNs.

    Examples:
        ONIX_Daily_001.zip -> 1
        ONIX_Daily_010.zip -> 10
        BOOK_001.zip -> 1
        ONIX_20261208_002.zip -> 2
        ONIX_20261208_2000.zip -> 2000 (allowed because filename already has a date)
        ONIX_20261208.zip -> None (date, not sequence)
        update_2026.zip -> None (standalone 1990..2100 year-like token ignored)
        file_2000.zip -> None (same rule as update_2026.zip; no separate date present)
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

    if _looks_like_year(digits) and extract_filename_date(base) is None:
        logger.warning(
            "Ignoring 4-digit year-like token %r in filename %r; not a sequence",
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
    *,
    key_mode: str = "date_seq",
) -> tuple[Any, ...]:
    """Return deterministic sort key supporting seq, date_seq (default), and mtime modes."""
    effective_dt = remote_modified_at or discovered_at
    if effective_dt is None:
        effective_utc = datetime.max.replace(tzinfo=UTC)
    elif effective_dt.tzinfo is None:
        effective_utc = effective_dt.replace(tzinfo=UTC)
    else:
        effective_utc = effective_dt.astimezone(UTC)
    type_rank = extract_type_order_rank(name)

    if key_mode == "mtime":
        return (effective_utc, type_rank, file_id, name)

    seq = extract_filename_sequence(name)
    missing_seq = 1 if seq is None else 0
    seq_val = seq if seq is not None else 0

    if key_mode == "seq":
        return (missing_seq, seq_val, type_rank, effective_utc, file_id, name)

    fdate = extract_filename_date(name)
    missing_date = 1 if fdate is None else 0
    date_val = fdate if fdate is not None else 0
    return (missing_date, date_val, missing_seq, seq_val, type_rank, effective_utc, file_id, name)
