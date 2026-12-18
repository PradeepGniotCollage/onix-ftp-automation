"""Shared item-processing loop for CODE_UPDATER and ONIX_ENGINE steps."""

from __future__ import annotations

import logging
import threading
from typing import Any

from onix_automation.adapters.base import (
    ItemContext,
    ItemResult,
    compute_idempotency_key,
    load_adapter,
)
from onix_automation.adapters.python_service import _make_business_db_conn_factory
from onix_automation.errors import LockLostError, NonRetryableError, RetryableError
from onix_automation.steps import SkipComponentStepOutcome, StepContext
from onix_automation.tables import TAB_FILE_ITEMS, TAB_UPDATE_LOGS

logger = logging.getLogger(__name__)


# Execute CODE_UPDATER or ONIX_ENGINE across matching extracted_file_items.
def run_component_step(
    ctx: StepContext,
    *,
    component_name: str,
    adapter_path: str,
    accepted_types_order: tuple[str, ...],
) -> int | None:
    """Execute CODE_UPDATER or ONIX_ENGINE across matching extracted_file_items."""
    adapter = load_adapter(
        adapter_path,
        name=component_name,
        accepted_item_types=set(accepted_types_order),
        item_timeout_seconds=ctx.app_cfg.components.item_timeout_seconds,
        business_db_cfg=ctx.app_cfg.business_db,
    )
    ctx.active_adapters.append(adapter)
    try:
        type_placeholders = ", ".join(["%s"] * len(accepted_types_order))
        type_rank = {t: idx for idx, t in enumerate(accepted_types_order)}

        # Prepare items (skip duplicate post-update SELECT and clear attempt logs once up front).
        def _prepare_items(conn: Any) -> list[tuple[int, str, str, str, str, str]]:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                cur.execute(
                    f"SELECT ITEM_ID, NAME, KIND, PATH, "
                    "PATH_HASH, CHECKSUM, STATUS "
                    f"FROM {TAB_FILE_ITEMS} "
                    f"WHERE FILE_ID = %s AND KIND IN ({type_placeholders})",
                    (ctx.file_id, *accepted_types_order),
                )
                rows = cur.fetchall()
                if not rows:
                    return []

                resume = ctx.app_cfg.components.item_level_resume
                if resume:
                    if any(r[6] in ("FAILED", "PROCESSING") for r in rows):
                        cur.execute(
                            f"UPDATE {TAB_FILE_ITEMS} "
                            "SET STATUS = 'EXTRACTED', ERROR_MSG = NULL "
                            f"WHERE FILE_ID = %s AND KIND IN ({type_placeholders}) "
                            "AND STATUS IN ('FAILED', 'PROCESSING')",
                            (ctx.file_id, *accepted_types_order),
                        )
                elif any(r[6] != "EXTRACTED" for r in rows):
                    cur.execute(
                        f"UPDATE {TAB_FILE_ITEMS} "
                        "SET STATUS = 'EXTRACTED', ERROR_MSG = NULL "
                        f"WHERE FILE_ID = %s AND KIND IN ({type_placeholders})",
                        (ctx.file_id, *accepted_types_order),
                    )

                # Clear any pre-existing logs for this step_attempt_id+component once up front
                cur.execute(
                    f"DELETE FROM {TAB_UPDATE_LOGS} " "WHERE HISTORY_ID = %s AND COMPONENT = %s",
                    (ctx.step_attempt_id, component_name),
                )

                rows.sort(key=lambda r: (type_rank.get(str(r[2]), 999), str(r[1]), int(r[0])))
                return [
                    (
                        int(r[0]),
                        str(r[1]),
                        str(r[2]),
                        str(r[3]),
                        str(r[4]),
                        str(r[5] or ""),
                    )
                    for r in rows
                    if not (resume and r[6] == "COMPLETED")
                ]
            finally:
                cur.close()

        # Check total item count first for REQUIRE_ITEMS_PER_COMPONENT
        def _count_matching(conn: Any) -> int:
            cur = conn.cursor()
            try:
                ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                cur.execute(
                    f"SELECT COUNT(*) FROM {TAB_FILE_ITEMS} "
                    f"WHERE FILE_ID = %s AND KIND IN ({type_placeholders})",
                    (ctx.file_id, *accepted_types_order),
                )
                return int(cur.fetchone()[0])
            finally:
                cur.close()

        total_matching = ctx.db.run_with_retry(
            _count_matching, operation_name=f"{component_name}_count_items"
        )
        if total_matching == 0:
            if ctx.app_cfg.components.require_items_per_component:
                raise NonRetryableError(
                    f"{component_name} found 0 matching items for types {accepted_types_order}"
                )
            raise SkipComponentStepOutcome("no matching items")

        items_to_run = ctx.db.run_with_retry(
            _prepare_items, operation_name=f"{component_name}_prepare_items"
        )

        extracted_base = ctx.app_cfg.storage.extracted_dir / str(ctx.file_id)
        source_zip_checksum = ctx.source_zip_checksum or ""
        b_factory = (
            _make_business_db_conn_factory(ctx.app_cfg.business_db)
            if ctx.app_cfg.business_db is not None
            else None
        )

        any_failed = False
        any_non_retryable = False
        first_error: str | None = None
        total_records: int | None = None

        step_done = threading.Event()
        watch_thread: threading.Thread | None = None
        if ctx.shutdown_event is not None:

            def _watch_shutdown() -> None:
                while not step_done.is_set():
                    if ctx.shutdown_event is not None and ctx.shutdown_event.wait(0.1):
                        adapter.abort_active()
                        return

            watch_thread = threading.Thread(
                target=_watch_shutdown,
                name=f"onix-abort-watch-{ctx.file_id}-{component_name}",
                daemon=True,
            )
            watch_thread.start()

        try:
            for item_id, item_name, item_type, rel_path, path_hash, item_checksum in items_to_run:
                if ctx.lock_lost_event.is_set():
                    raise LockLostError(f"Lock lost before {component_name} item_id={item_id}")

                # Mark processing.
                def _mark_processing(conn: Any, _iid: int = item_id) -> None:
                    cur = conn.cursor()
                    try:
                        ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                        cur.execute(
                            f"UPDATE {TAB_FILE_ITEMS} SET STATUS = 'PROCESSING' WHERE ITEM_ID = %s",
                            (_iid,),
                        )
                    finally:
                        cur.close()

                ctx.db.run_with_retry(_mark_processing, operation_name="mark_item_processing")

                idem_key = compute_idempotency_key(
                    source_zip_checksum=source_zip_checksum,
                    item_path_hash=path_hash,
                    item_content_checksum=item_checksum,
                    component_name=component_name,
                )
                item_ctx = ItemContext(
                    file_id=ctx.file_id,
                    process_id=ctx.process_id,
                    item_id=item_id,
                    item_path=extracted_base / rel_path,
                    item_type=item_type,
                    idempotency_key=idem_key,
                    fencing_token=ctx.fencing_token,
                    business_db_conn_factory=b_factory,
                )
                try:
                    result: ItemResult = adapter.process_item(item_ctx)
                except Exception:
                    if not ctx.lock_lost_event.is_set():
                        try:

                            def _reset_item(conn: Any, _iid: int = item_id) -> None:
                                cur = conn.cursor()
                                try:
                                    ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                                    cur.execute(
                                        f"UPDATE {TAB_FILE_ITEMS} SET STATUS = 'EXTRACTED' "
                                        "WHERE ITEM_ID = %s AND STATUS = 'PROCESSING'",
                                        (_iid,),
                                    )
                                finally:
                                    cur.close()

                            ctx.db.run_with_retry(
                                _reset_item, operation_name="reset_item_processing"
                            )
                        except Exception as reset_exc:
                            logger.warning(
                                "Failed to reset item_id=%s (file_id=%s, component=%s) "
                                "from PROCESSING to EXTRACTED: %s",
                                item_id,
                                ctx.file_id,
                                component_name,
                                reset_exc,
                                exc_info=True,
                            )
                    raise

                if ctx.lock_lost_event.is_set():
                    raise LockLostError(f"Lock lost during {component_name} item_id={item_id}")
                if ctx.shutdown_event is not None and ctx.shutdown_event.is_set():

                    def _reset_interrupted_item(conn: Any, _iid: int = item_id) -> None:
                        cur = conn.cursor()
                        try:
                            ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                            cur.execute(
                                f"UPDATE {TAB_FILE_ITEMS} SET STATUS = 'EXTRACTED' "
                                "WHERE ITEM_ID = %s AND STATUS = 'PROCESSING'",
                                (_iid,),
                            )
                        finally:
                            cur.close()

                    ctx.db.run_with_retry(
                        _reset_interrupted_item, operation_name="reset_interrupted_item"
                    )
                    raise RetryableError(f"Interrupted during {component_name} item_id={item_id}")

                item_ok = result.status == "SUCCESS" or (
                    result.status == "PARTIAL" and ctx.app_cfg.components.allow_partial
                )
                new_item_status = "COMPLETED" if item_ok else "FAILED"
                item_err = (
                    None
                    if item_ok
                    else (
                        result.error_message or f"{component_name} returned status={result.status}"
                    )
                )

                if result.records_processed is not None:
                    total_records = (total_records or 0) + result.records_processed

                # Record item result.
                def _record_item_result(
                    conn: Any,
                    _iid: int = item_id,
                    _iname: str = item_name,
                    _status: str = new_item_status,
                    _err: str | None = item_err,
                    _res: ItemResult = result,
                ) -> None:
                    cur = conn.cursor()
                    try:
                        ctx.lock_manager.assert_fenced(conn, ctx.fencing_token)
                        cur.execute(
                            f"UPDATE {TAB_FILE_ITEMS} "
                            "SET STATUS = %s, ERROR_MSG = %s "
                            "WHERE ITEM_ID = %s",
                            (_status, _err, _iid),
                        )
                        if _res.counts is None:
                            logger.warning(
                                "%s did not report counts for item_id=%s (%s); "
                                "writing NULL log row",
                                component_name,
                                _iid,
                                _iname,
                            )
                            cur.execute(
                                f"INSERT INTO {TAB_UPDATE_LOGS} "
                                "(HISTORY_ID, ITEM_ID, COMPONENT, "
                                "TARGET_TABLE, INSERTED, UPDATED, SKIPPED, STATUS) "
                                "VALUES (%s, %s, %s, NULL, NULL, NULL, NULL, %s)",
                                (
                                    ctx.step_attempt_id,
                                    _iid,
                                    component_name,
                                    _res.status,
                                ),
                            )
                        elif len(_res.counts) == 0:
                            logger.info(
                                "%s reported 0 count entries for item_id=%s (%s); "
                                "writing summary row",
                                component_name,
                                _iid,
                                _iname,
                            )
                            cur.execute(
                                f"INSERT INTO {TAB_UPDATE_LOGS} "
                                "(HISTORY_ID, ITEM_ID, COMPONENT, "
                                "TARGET_TABLE, INSERTED, UPDATED, SKIPPED, STATUS) "
                                "VALUES (%s, %s, %s, NULL, 0, 0, 0, %s)",
                                (
                                    ctx.step_attempt_id,
                                    _iid,
                                    component_name,
                                    _res.status,
                                ),
                            )
                        else:
                            cur.executemany(
                                f"INSERT INTO {TAB_UPDATE_LOGS} "
                                "(HISTORY_ID, ITEM_ID, COMPONENT, "
                                "TARGET_TABLE, INSERTED, UPDATED, SKIPPED, STATUS) "
                                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                                [
                                    (
                                        ctx.step_attempt_id,
                                        _iid,
                                        component_name,
                                        cnt.target_table,
                                        cnt.inserted,
                                        cnt.updated,
                                        cnt.skipped,
                                        _res.status,
                                    )
                                    for cnt in _res.counts
                                ],
                            )
                    finally:
                        cur.close()

                ctx.db.run_with_retry(_record_item_result, operation_name="record_item_result")

                if not item_ok:
                    any_failed = True
                    if not result.retryable:
                        any_non_retryable = True
                    if first_error is None:
                        first_error = item_err
                    if ctx.app_cfg.components.stop_on_item_failure:
                        break
        finally:
            step_done.set()
            if watch_thread is not None:
                watch_thread.join(timeout=1.0)

        if any_failed:
            if any_non_retryable:
                raise NonRetryableError(first_error or f"{component_name} permanent item failure")
            raise RetryableError(first_error or f"{component_name} item failure")

        return total_records
    finally:
        if adapter in ctx.active_adapters:
            ctx.active_adapters.remove(adapter)
