"""Pytest fixtures for test isolation."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _isolate_from_local_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent tests from loading the developer/production .env file into os.environ."""
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    monkeypatch.setenv("APP_ENV", "test")
    # Preserve legacy dummy-text .add/.upd and housekeeping test fixtures unless overridden
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "false")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "false")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "false")
