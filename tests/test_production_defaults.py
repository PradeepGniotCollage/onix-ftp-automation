"""Regression coverage for production-default feature flags."""

from __future__ import annotations

import pytest

from onix_automation.config import ComponentConfig, OperationalConfig


def test_production_defaults_keep_validation_and_filtering_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Production defaults remain enabled without changing test isolation globally."""
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "true")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "true")

    components = ComponentConfig.from_env()
    operations = OperationalConfig.from_env()

    assert components.validate_add_upd_xml is True
    assert operations.content_detect_onix_xml is True
    assert operations.require_archive_before_complete is True
    assert operations.filter_eligible_zip_extensions is True
