"""VERIFY pipeline step: item-wise verification of steps, items, and update logs."""

from __future__ import annotations

from typing import Any

from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.steps import StepContext

_CORE_PRIOR_STEPS = ("DOWNLOAD", "ZIP_VALIDATE", "EXTRACT")
_COMPONENT_STEPS = ("CODE_UPDATER", "ONIX_ENGINE")


# Verify all required steps, accepted items, and latest update logs succeeded.
def run_verify(ctx: StepContext) -> int | None:
    """Verify all required steps, accepted items, and latest update logs succeeded."""

    # Verify.
    def _verify(conn: Any) -> int:
        cur = conn.cursor()
        try:
            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)

            # 1. Core prior steps' latest non-SKIPPED attempt must be SUCCESS
            for step_name in _CORE_PRIOR_STEPS:
                cur.execute(
                    "SELECT step_status FROM process_step_attempts "
                    "WHERE process_id = %s AND step_name = %s AND step_status <> 'SKIPPED' "
                    "ORDER BY attempt_number DESC LIMIT 1",
                    (ctx.process_id, step_name),
                )
                row = cur.fetchone()
                if row is None or row[0] != "SUCCESS":
                    raise RetryableError(
                        f"VERIFY failed: step {step_name} latest non-SKIPPED status is "
                        f"{row[0] if row else None}"
                    )

            # Component steps: must be SUCCESS unless optional & SKIPPED (0 items)
            for step_name in _COMPONENT_STEPS:
                cur.execute(
                    "SELECT step_status FROM process_step_attempts "
                    "WHERE process_id = %s AND step_name = %s AND step_status <> 'SKIPPED' "
                    "ORDER BY attempt_number DESC LIMIT 1",
                    (ctx.process_id, step_name),
                )
                row = cur.fetchone()
                if row is not None:
                    if row[0] != "SUCCESS":
                        raise RetryableError(
                            f"VERIFY failed: step {step_name} latest non-SKIPPED status is {row[0]}"
                        )
                elif ctx.app_cfg.components.require_items_per_component:
                    raise RetryableError(
                        f"VERIFY failed: step {step_name} latest non-SKIPPED status is None"
                    )
                else:
                    cur.execute(
                        "SELECT step_status FROM process_step_attempts "
                        "WHERE process_id = %s AND step_name = %s "
                        "ORDER BY attempt_number DESC LIMIT 1",
                        (ctx.process_id, step_name),
                    )
                    skip_row = cur.fetchone()
                    if skip_row is None or skip_row[0] != "SKIPPED":
                        raise RetryableError(
                            f"VERIFY failed: step {step_name} status is "
                            f"{skip_row[0] if skip_row else None}"
                        )

            # 2. No FAILED or PROCESSING items anywhere for this file
            cur.execute(
                "SELECT COUNT(*) FROM extracted_file_items "
                "WHERE file_id = %s AND item_status IN ('FAILED', 'PROCESSING')",
                (ctx.file_id,),
            )
            if int(cur.fetchone()[0]) > 0:
                raise RetryableError("VERIFY failed: file has FAILED or PROCESSING items")

            allowed_log_statuses = (
                ("SUCCESS", "PARTIAL") if ctx.app_cfg.components.allow_partial else ("SUCCESS",)
            )
            total_verified_items = 0

            component_types = [
                ("CODE_UPDATER", ctx.app_cfg.components.code_updater_item_types),
                ("ONIX_ENGINE", ctx.app_cfg.components.onix_engine_item_types),
            ]
            for comp_name, types_tuple in component_types:
                placeholders = ", ".join(["%s"] * len(types_tuple))
                cur.execute(
                    f"SELECT item_id, item_status FROM extracted_file_items "
                    f"WHERE file_id = %s AND item_type IN ({placeholders})",
                    (ctx.file_id, *types_tuple),
                )
                items = cur.fetchall()
                if ctx.app_cfg.components.require_items_per_component and not items:
                    raise NonRetryableError(
                        f"VERIFY failed: {comp_name} has 0 items for {types_tuple}"
                    )

                for item_id, item_status in items:
                    total_verified_items += 1
                    if item_status != "COMPLETED":
                        raise RetryableError(
                            f"VERIFY failed: item_id={item_id} has status={item_status}"
                        )

                    # Item-wise update log check (latest attempt for this item + component)
                    cur.execute(
                        "SELECT update_status FROM file_update_log "
                        "WHERE item_id = %s AND component_name = %s "
                        "AND step_attempt_id = ("
                        "  SELECT MAX(step_attempt_id) FROM file_update_log "
                        "  WHERE item_id = %s AND component_name = %s"
                        ")",
                        (item_id, comp_name, item_id, comp_name),
                    )
                    log_rows = cur.fetchall()
                    if not log_rows or not any(r[0] in allowed_log_statuses for r in log_rows):
                        raise RetryableError(
                            f"VERIFY failed: item_id={item_id} missing or invalid {comp_name} "
                            f"update_log status (expected {allowed_log_statuses})"
                        )

            if total_verified_items < 1:
                raise NonRetryableError(
                    "VERIFY failed: at least one component must process >= 1 item"
                )
            return total_verified_items
        finally:
            cur.close()

    return ctx.db.run_with_retry(_verify, operation_name="verify_process")
