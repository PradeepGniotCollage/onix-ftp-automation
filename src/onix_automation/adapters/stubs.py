"""Stub component adapters for dev/testing (clearly marked as fake counts)."""

from __future__ import annotations

import logging

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
)

logger = logging.getLogger(__name__)


class StubAdapter(ComponentAdapter):
    """Logs the item received and returns deterministic fake counts."""

    # Process item.
    def process_item(self, ctx: ItemContext) -> ItemResult:
        logger.info(
            "[STUB/FAKE] %s processing item_id=%s (%s, type=%s, key=%s)",
            self.name,
            ctx.item_id,
            ctx.item_path.name,
            ctx.item_type,
            ctx.idempotency_key[:12],
        )
        target_table = "stub_onix_codes" if self.name == "CODE_UPDATER" else "stub_onix_products"
        return ItemResult(
            status="SUCCESS",
            counts=[
                TargetTableCount(
                    target_table=target_table,
                    inserted=1,
                    updated=0,
                    skipped=0,
                )
            ],
            records_processed=1,
            error_message=None,
        )


class StubCodeUpdaterAdapter(StubAdapter):
    """Default stub adapter for CODE_UPDATER."""


class StubOnixEngineAdapter(StubAdapter):
    """Default stub adapter for ONIX_ENGINE."""
