"""VERIFY pipeline step: item-wise verification of steps, items, and update logs."""

from __future__ import annotations

from fnmatch import fnmatch
from pathlib import Path
from typing import Any

from onix_automation.errors import NonRetryableError, RetryableError
from onix_automation.steps import StepContext
from onix_automation.tables import TAB_FILE_HISTORY, TAB_FILE_ITEMS, TAB_UPDATE_LOGS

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
                    f"SELECT STATUS FROM {TAB_FILE_HISTORY} "
                    "WHERE FILE_ID = %s AND KIND = 'STEP' AND NAME = %s AND STATUS <> 'SKIPPED' "
                    "ORDER BY ATTEMPT_NO DESC LIMIT 1",
                    (ctx.file_id, step_name),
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
                    f"SELECT STATUS FROM {TAB_FILE_HISTORY} "
                    "WHERE FILE_ID = %s AND KIND = 'STEP' AND NAME = %s AND STATUS <> 'SKIPPED' "
                    "ORDER BY ATTEMPT_NO DESC LIMIT 1",
                    (ctx.file_id, step_name),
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
                        f"SELECT STATUS FROM {TAB_FILE_HISTORY} "
                        "WHERE FILE_ID = %s AND KIND = 'STEP' AND NAME = %s "
                        "ORDER BY ATTEMPT_NO DESC LIMIT 1",
                        (ctx.file_id, step_name),
                    )
                    skip_row = cur.fetchone()
                    if skip_row is None or skip_row[0] != "SKIPPED":
                        raise RetryableError(
                            f"VERIFY failed: step {step_name} status is "
                            f"{skip_row[0] if skip_row else None}"
                        )

            # 2. No FAILED or PROCESSING items anywhere for this file
            cur.execute(
                f"SELECT COUNT(*) FROM {TAB_FILE_ITEMS} "
                "WHERE FILE_ID = %s AND STATUS IN ('FAILED', 'PROCESSING')",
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
                    f"SELECT ITEM_ID, STATUS FROM {TAB_FILE_ITEMS} "
                    f"WHERE FILE_ID = %s AND KIND IN ({placeholders})",
                    (ctx.file_id, *types_tuple),
                )
                items = cur.fetchall()
                if ctx.app_cfg.components.require_items_per_component and not items:
                    raise NonRetryableError(
                        f"VERIFY failed: {comp_name} has 0 items for {types_tuple}"
                    )

                for _item_id, item_status in items:
                    total_verified_items += 1
                    if item_status != "COMPLETED":
                        raise RetryableError(
                            f"VERIFY failed: item_id={_item_id} has status={item_status}"
                        )

                if len(items) == 1:
                    item_id = int(items[0][0])
                    cur.execute(
                        f"SELECT STATUS FROM {TAB_UPDATE_LOGS} "
                        "WHERE ITEM_ID = %s AND COMPONENT = %s "
                        "AND HISTORY_ID = ("
                        f"  SELECT MAX(HISTORY_ID) FROM {TAB_UPDATE_LOGS} "
                        "  WHERE ITEM_ID = %s AND COMPONENT = %s"
                        ")",
                        (item_id, comp_name, item_id, comp_name),
                    )
                    log_rows = cur.fetchall()
                    if not log_rows or not all(r[0] in allowed_log_statuses for r in log_rows):
                        raise RetryableError(
                            f"VERIFY failed: item_id={item_id} missing or invalid {comp_name} "
                            f"update_log status (expected {allowed_log_statuses})"
                        )
                elif len(items) > 1:
                    item_ids = [int(r[0]) for r in items]
                    id_placeholders = ", ".join(["%s"] * len(item_ids))
                    cur.execute(
                        f"SELECT ITEM_ID, HISTORY_ID, STATUS FROM {TAB_UPDATE_LOGS} "
                        f"WHERE COMPONENT = %s AND ITEM_ID IN ({id_placeholders})",
                        (comp_name, *item_ids),
                    )
                    max_hid_by_item: dict[int, int] = {}
                    statuses_by_item_hid: dict[tuple[int, int], list[str]] = {}
                    for raw_iid, raw_hid, raw_st in cur.fetchall():
                        iid = int(raw_iid)
                        hid = int(raw_hid)
                        prev = max_hid_by_item.get(iid)
                        if prev is None or hid > prev:
                            max_hid_by_item[iid] = hid
                        statuses_by_item_hid.setdefault((iid, hid), []).append(str(raw_st))
                    for item_id in item_ids:
                        top_hid = max_hid_by_item.get(item_id)
                        statuses = (
                            statuses_by_item_hid.get((item_id, top_hid), ())
                            if top_hid is not None
                            else ()
                        )
                        if not statuses or not all(st in allowed_log_statuses for st in statuses):
                            raise RetryableError(
                                f"VERIFY failed: item_id={item_id} missing or invalid {comp_name} "
                                f"update_log status (expected {allowed_log_statuses})"
                            )

            if total_verified_items < 1:
                raise NonRetryableError(
                    "VERIFY failed: at least one component must process >= 1 item"
                )

            # 3. No ONIX-extension or DD-pattern item may remain ignored in KIND='OTHER'
            cur.execute(
                f"SELECT ITEM_ID, NAME FROM {TAB_FILE_ITEMS} "
                "WHERE FILE_ID = %s AND KIND = 'OTHER' "
                "AND (ERROR_MSG IS NULL OR ERROR_MSG NOT LIKE 'SKIPPED_NON_XML_FORMAT%')",
                (ctx.file_id,),
            )
            dd_patterns = ctx.app_cfg.components.dd_file_patterns
            for oth_id, oth_name in cur.fetchall():
                low = str(oth_name).lower()
                base = Path(str(oth_name)).name.lower()
                if low.endswith((".add", ".upd", ".xml", ".onix")) or any(
                    fnmatch(base, pat.lower()) for pat in dd_patterns
                ):
                    raise NonRetryableError(
                        f"VERIFY failed: ONIX/DD item_id={oth_id} ({oth_name}) was left in OTHER"
                    )

            return total_verified_items
        finally:
            cur.close()

    return ctx.db.run_with_retry(_verify, operation_name="verify_process")
