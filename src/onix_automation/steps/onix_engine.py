"""ONIX_ENGINE pipeline step."""

from __future__ import annotations

from onix_automation.steps import StepContext
from onix_automation.steps._component_runner import run_component_step


# Run ONIX_ENGINE across configured ONIX_ENGINE_ITEM_TYPES.
def run_onix_engine(ctx: StepContext) -> int | None:
    """Run ONIX_ENGINE across configured ONIX_ENGINE_ITEM_TYPES."""
    return run_component_step(
        ctx,
        component_name="ONIX_ENGINE",
        adapter_path=ctx.app_cfg.components.onix_engine_adapter,
        accepted_types_order=ctx.app_cfg.components.onix_engine_item_types,
    )
