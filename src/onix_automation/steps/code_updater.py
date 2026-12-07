"""CODE_UPDATER pipeline step."""

from __future__ import annotations

from onix_automation.steps import StepContext
from onix_automation.steps._component_runner import run_component_step


# Run CODE_UPDATER across configured CODE_UPDATER_ITEM_TYPES.
def run_code_updater(ctx: StepContext) -> int | None:
    """Run CODE_UPDATER across configured CODE_UPDATER_ITEM_TYPES."""
    return run_component_step(
        ctx,
        component_name="CODE_UPDATER",
        adapter_path=ctx.app_cfg.components.code_updater_adapter,
        accepted_types_order=ctx.app_cfg.components.code_updater_item_types,
    )
