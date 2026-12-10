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

    # Process item with explicit simulated log output.
    def process_item(self, ctx: ItemContext) -> ItemResult:
        res = super().process_item(ctx)
        print(
            f"SIMULATED CODE_UPDATER SUCCESS: {ctx.item_path.name} "
            f"(type={ctx.item_type}, no real DB insert)",
            flush=True,
        )
        return res


class StubOnixEngineAdapter(StubAdapter):
    """Default stub adapter for ONIX_ENGINE."""


class SimulatedOnixEngineAdapter(ComponentAdapter):
    """Safe local E2E adapter for ONIX_ENGINE (no external extractor or business DB)."""

    # Process item without invoking external extractor or business DB.
    def process_item(self, ctx: ItemContext) -> ItemResult:
        logger.info(
            "SIMULATED INSERT SUCCESS (ONIX_ENGINE): %s (item_id=%s, type=%s, key=%s)",
            ctx.item_path.name,
            ctx.item_id,
            ctx.item_type,
            ctx.idempotency_key[:12],
        )
        print(
            f"SIMULATED INSERT SUCCESS (ONIX_ENGINE): {ctx.item_path.name} "
            f"(type={ctx.item_type}, no real DB insert)",
            flush=True,
        )
        return ItemResult(
            status="SUCCESS",
            counts=[
                TargetTableCount(
                    target_table="simulated_onix_products",
                    inserted=1,
                    updated=0,
                    skipped=0,
                )
            ],
            records_processed=1,
            error_message=None,
        )
