"""Pytest fixtures for test isolation."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _isolate_from_local_dotenv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent tests from loading the developer/production .env file into os.environ."""
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    monkeypatch.setenv("APP_ENV", "test")
