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
def _ensure_test_db_initialized() -> None:
    """Ensure an empty isolated test DB is initialized via init-db (six-table schema)."""
    if os.getenv("RUN_MYSQL_INTEGRATION") != "1":
        return

    import mysql.connector

    from onix_automation.config import DbConfig
    from onix_automation.init_db import init_database
    from onix_automation.tables import ALL_TABLES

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
    with contextlib.suppress(Exception):
        conn = mysql.connector.connect(
            host=db_cfg.host,
            port=db_cfg.port,
            database=db_cfg.database,
            user=db_cfg.user,
            password=db_cfg.password,
        )
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = %s",
                (test_db_name,),
            )
            existing = {str(r[0]) for r in cur.fetchall()}
            cur.close()
        finally:
            conn.close()
        if not existing:
            init_database(db_cfg=db_cfg)
        elif existing != set(ALL_TABLES):
            # Leave non-empty DB untouched; init-db refuses non-empty databases.
            return
