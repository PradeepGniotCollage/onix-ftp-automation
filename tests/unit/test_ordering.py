"""Feature tests: unit/test_ordering.py."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

import pytest

from onix_automation.adapters.base import (
    compute_idempotency_key,
)
from onix_automation.email_notifier import (
    build_connection_failure_notification,
    build_critical_error_notification,
    build_scanner_condition_failure_notification,
)
from onix_automation.file_scheduler import build_pick_query, compute_backoff_seconds
from onix_automation.ordering import extract_filename_sequence, file_ordering_key


def test_extract_filename_sequence_valid_and_invalid(caplog: pytest.LogCaptureFixture) -> None:
    assert extract_filename_sequence("ONIX_Daily_001.zip") == 1
    assert extract_filename_sequence("ONIX_Daily_002.zip") == 2
    assert extract_filename_sequence("ONIX_Daily_010.zip") == 10
    assert extract_filename_sequence("BOOK_001.zip") == 1
    assert extract_filename_sequence("ONIX_20261208_003.zip") == 3
    assert extract_filename_sequence("/incoming/sub/ONIX_042.zip") == 42

    with caplog.at_level(logging.WARNING):
        assert extract_filename_sequence("ONIX_20261208.zip") is None
        assert extract_filename_sequence("ONIX_2026-12-08.zip") is None
        assert extract_filename_sequence("BOOK_9780123456789.zip") is None
        assert extract_filename_sequence("BOOK_0123456789.zip") is None
        assert extract_filename_sequence("corrupt_bad.zip") is None
    assert "not a sequence" in caplog.text or "No numeric sequence" in caplog.text


def test_ordering_priority_sequence_then_mtime_then_missing() -> None:
    def t(hh: int) -> datetime:
        return datetime(2026, 12, 8, hh, 0, tzinfo=UTC)

    items = [
        ("ONIX_003.zip", t(9), 1),
        ("ONIX_001.zip", t(11), 2),
        ("corrupt_bad.zip", t(7), 3),
        ("BOOK_001.zip", t(10), 4),
        ("ONIX_002.zip", t(12), 5),
        ("ONIX_010.zip", t(8), 6),
    ]
    ordered = sorted(items, key=lambda x: file_ordering_key(x[0], x[1], file_id=x[2]))
    assert [x[0] for x in ordered] == [
        "BOOK_001.zip",
        "ONIX_001.zip",
        "ONIX_002.zip",
        "ONIX_003.zip",
        "ONIX_010.zip",
        "corrupt_bad.zip",
    ]


def test_build_pick_query_includes_sequence_and_preserves_modes() -> None:
    for mode in ("skip_blocked", "strict"):
        q = build_pick_query(mode)
        assert "(ff.FILE_SEQ IS NULL) ASC, ff.FILE_SEQ ASC" in q
        assert "COALESCE(ff.REMOTE_MTIME, ff.FOUND_AT) ASC, ff.FILE_ID ASC" in q
    assert "FOR UPDATE SKIP LOCKED" in build_pick_query("skip_blocked")
    assert "FOR UPDATE SKIP LOCKED" not in build_pick_query("strict")


def test_failure_fingerprints_ignore_timestamps_but_distinguish_errors() -> None:
    p1 = build_connection_failure_notification(
        scan_time_str="2026-12-10 10:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="CONNECT",
        error_details="timed out",
    )
    p2 = build_connection_failure_notification(
        scan_time_str="2026-12-10 14:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="CONNECT",
        error_details="timed out",
    )
    p3 = build_connection_failure_notification(
        scan_time_str="2026-12-10 14:00:00 IST",
        ftp_host="ftp.example.com",
        ftp_port=21,
        failed_operation="LOGIN",
        error_details="530 auth failed",
    )
    assert p1.fingerprint == p2.fingerprint
    assert p1.fingerprint != p3.fingerprint

    s1 = build_scanner_condition_failure_notification(
        scan_time_str="2026-12-10 10:00:00",
        failed_condition="LIST",
        affected_target="/incoming",
        error_details="reset",
        continued=False,
        recovery_status="retry",
    )
    s2 = build_scanner_condition_failure_notification(
        scan_time_str="2026-12-10 18:00:00",
        failed_condition="LIST",
        affected_target="/incoming",
        error_details="reset",
        continued=False,
        recovery_status="retry",
    )
    assert s1.fingerprint == s2.fingerprint

    c1 = build_critical_error_notification(
        scan_time_str="2026-12-10 10:00:00",
        failed_component="scheduler",
        error_description="boom",
    )
    c2 = build_critical_error_notification(
        scan_time_str="2026-12-10 18:00:00",
        failed_component="scheduler",
        error_description="boom",
    )
    assert c1.fingerprint == c2.fingerprint


def test_sequence_extraction_add_upd_del_and_fallback() -> None:
    assert extract_filename_sequence("760725_14192_20260513_00097.upd.zip") == 97
    assert extract_filename_sequence("760725_14204_20260514_00000.add.zip") == 0
    assert extract_filename_sequence("760725_14204_20260514_00000.del.zip") == 0
    assert extract_filename_sequence("760725_15689_20261120_00005.add (1).zip") == 5
    assert extract_filename_sequence("corrupt_bad.zip") is None

    t0 = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    t1 = datetime(2026, 12, 10, 10, 5, tzinfo=UTC)
    ordered = sorted(
        [
            ("no_seq.upd.zip", t0, 1),
            ("feed_20260513_00097.upd.zip", t1, 2),
            ("feed_20260513_00084.upd.zip", t1, 3),
        ],
        key=lambda x: file_ordering_key(x[0], x[1], file_id=x[2]),
    )
    assert [x[0] for x in ordered] == [
        "feed_20260513_00084.upd.zip",
        "feed_20260513_00097.upd.zip",
        "no_seq.upd.zip",
    ]


def test_ordering_year_ignore_add_before_upd_and_daily_reset() -> None:
    """B6: Years (1990-2100) ignored as seq; ADD before UPD; daily reset ordered by date_seq."""
    from onix_automation.ordering import extract_filename_sequence, file_ordering_key

    assert extract_filename_sequence("update_2026.zip") is None
    assert extract_filename_sequence("760725_20260514_00005.add.zip") == 5

    files = [
        ("760725_20260515_00001.upd.zip", datetime(2026, 5, 15, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00005.upd.zip", datetime(2026, 5, 14, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00005.add.zip", datetime(2026, 5, 14, 10, 0, tzinfo=UTC)),
        ("760725_20260514_00003.upd.zip", datetime(2026, 5, 14, 9, 0, tzinfo=UTC)),
        ("760725_20260515_00001.add.zip", datetime(2026, 5, 15, 10, 0, tzinfo=UTC)),
    ]
    ordered = [
        name for name, _ in sorted(files, key=lambda item: file_ordering_key(item[0], item[1]))
    ]
    assert ordered == [
        "760725_20260514_00003.upd.zip",
        "760725_20260514_00005.add.zip",
        "760725_20260514_00005.upd.zip",
        "760725_20260515_00001.add.zip",
        "760725_20260515_00001.upd.zip",
    ]


def test_backoff_and_ordering_query_structures() -> None:
    assert compute_backoff_seconds(1, 60, 3600) == 60
    assert compute_backoff_seconds(2, 60, 3600) == 120
    assert compute_backoff_seconds(3, 60, 3600) == 240
    assert compute_backoff_seconds(10, 60, 3600) == 3600

    q_skip = build_pick_query("skip_blocked")
    q_strict = build_pick_query("strict")
    for q in (q_skip, q_strict):
        assert "COALESCE(ff.REMOTE_MTIME, ff.FOUND_AT) ASC, ff.FILE_ID ASC" in q
        assert "ff.RETRIES <= ff.MAX_RETRIES" in q
    assert "FOR UPDATE SKIP LOCKED" in q_skip
    assert "FOR UPDATE SKIP LOCKED" not in q_strict
    assert "FOR UPDATE" in q_strict


def test_idempotency_key_stability() -> None:
    k1 = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="ONIX_ENGINE",
    )
    k2 = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="ONIX_ENGINE",
    )
    k_other = compute_idempotency_key(
        source_zip_checksum="ziphash",
        item_path_hash="pathhash",
        item_content_checksum="itemhash",
        component_name="CODE_UPDATER",
    )
    assert k1 == k2 and len(k1) == 64 and k1 != k_other


def test_sequence_1990_to_2100_allowed_when_filename_already_has_date() -> None:
    """L3: trailing 1990..2100 is a valid sequence when filename already carries a date."""
    assert extract_filename_sequence("ONIX_20261208_1999.zip") == 1999
    assert extract_filename_sequence("ONIX_20261208_2000.zip") == 2000
    assert extract_filename_sequence("ONIX_20261208_2026.zip") == 2026
    assert extract_filename_sequence("ONIX_20261208_2100.zip") == 2100
    # Standalone year without another date stays ignored as a year token
    assert extract_filename_sequence("update_2026.zip") is None
    assert extract_filename_sequence("ONIX_2000.zip") is None
