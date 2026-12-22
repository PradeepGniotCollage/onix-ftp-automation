"""Fail-safe disabled component adapter for intentionally skipped components."""

from __future__ import annotations

import logging

from onix_automation.adapters.base import ComponentAdapter, ItemContext, ItemResult

logger = logging.getLogger(__name__)


class DisabledCodeUpdaterAdapter(ComponentAdapter):
    """Production adapter when TSV code tables are permanently skipped before CODE_UPDATER.

    Raises non-retryable FAILED (never fake SUCCESS) if an unexpected item is ever routed
    to CODE_UPDATER, e.g. when CONTENT_DETECT_ONIX_XML is disabled.
    """

    def process_item(self, ctx: ItemContext) -> ItemResult:
        msg = (
            f"{self.name} is intentionally disabled because TSV code tables are skipped "
            f"(received {ctx.item_path.name!r} as {ctx.item_type}; "
            "ensure CONTENT_DETECT_ONIX_XML=true)"
        )
        logger.error(msg)
        return ItemResult(
            status="FAILED",
            retryable=False,
            error_message=msg,
        )
