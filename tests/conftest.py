"""Pytest fixtures for test isolation."""

from __future__ import annotations

import contextlib
import os

import pytest


@pytest.fixture(autouse=True)
def _isolate_from_local_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent tests from loading .env or touching the protected 'onix_tracking' DB."""
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    monkeypatch.setenv("APP_ENV", "test")
    # Force all MySQL integration tests onto the isolated test database and test credentials
    test_db_name = os.getenv("ONIX_TEST_DB_NAME", "onix_tracking_stage2_test").strip()
    if not test_db_name or test_db_name == "onix_tracking":
        test_db_name = "onix_tracking_stage2_test"
    monkeypatch.setenv("DB_NAME", test_db_name)
    for var in (
        "DB_HOST",
        "DB_PORT",
        "DB_USER",
        "DB_PASSWORD",
        "DB_MIGRATOR_USER",
        "DB_MIGRATOR_PASSWORD",
        "DB_REPORT_USER",
        "DB_REPORT_PASSWORD",
    ):
        monkeypatch.delenv(var, raising=False)
    # Preserve legacy dummy-text .add/.upd and housekeeping test fixtures unless overridden
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "false")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "false")


@pytest.fixture(scope="session", autouse=True)
def _ensure_test_db_migrated() -> None:
    """Ensure the isolated test DB has all migrations applied (even on an empty DB)."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    from pathlib import Path

    from onix_automation.config import DbConfig
    from onix_automation.migrations import MigrationRunner

    test_db_name = os.getenv("ONIX_TEST_DB_NAME", "onix_tracking_stage2_test").strip()
    if not test_db_name or test_db_name == "onix_tracking":
        test_db_name = "onix_tracking_stage2_test"

    migrator_user = os.getenv("DB_MIGRATOR_USER") or os.getenv("DB_USER") or ""
    migrator_pass = os.getenv("DB_MIGRATOR_PASSWORD") or os.getenv("DB_PASSWORD") or ""
    if not migrator_user or not migrator_pass:
        return
    db_cfg = DbConfig(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "3306")),
        database=test_db_name,
        user=migrator_user,
        password=migrator_pass,
        pool_size=2,
        connect_timeout=5,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.1,
        migration_lock_timeout=10,
    )
    migrations_dir = Path(__file__).resolve().parent.parent / "db" / "migrations"
    with contextlib.suppress(Exception):
        MigrationRunner(db_cfg=db_cfg, migrations_dir=migrations_dir).run()
