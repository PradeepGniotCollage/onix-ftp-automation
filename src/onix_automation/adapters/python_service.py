"""PythonServiceAdapter running an external Python parser in an isolated spawn process."""

from __future__ import annotations

import importlib
import multiprocessing
import os
import threading
from typing import Any

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
)
from onix_automation.config import BusinessDbConfig
from onix_automation.errors import ConfigError


def _make_business_db_conn_factory(bcfg: BusinessDbConfig) -> Any:
    import mysql.connector

    def _factory() -> mysql.connector.MySQLConnection:
        return mysql.connector.connect(
            host=bcfg.host,
            port=bcfg.port,
            database=bcfg.database,
            user=bcfg.user,
            password=bcfg.password,
            charset="utf8mb4",
            use_unicode=True,
            autocommit=False,
            time_zone="+00:00",
        )

    return _factory


def _coerce_item_result(raw: Any) -> ItemResult:
    if isinstance(raw, ItemResult):
        return raw
    if isinstance(raw, dict):
        status = str(raw.get("status", "FAILED")).upper()
        if status not in {"SUCCESS", "FAILED", "PARTIAL"}:
            return ItemResult(status="FAILED", error_message=f"Invalid status: {status!r}")
        raw_counts = raw.get("counts")
        counts: list[TargetTableCount] | None
        if raw_counts is None:
            counts = None
        elif isinstance(raw_counts, list):
            counts = [
                TargetTableCount(
                    target_table=str(c["target_table"]),
                    inserted=c.get("inserted"),
                    updated=c.get("updated"),
                    skipped=c.get("skipped"),
                )
                for c in raw_counts
            ]
        else:
            return ItemResult(status="FAILED", error_message="counts must be list or None")
        return ItemResult(
            status=status,
            counts=counts,
            records_processed=raw.get("records_processed"),
            error_message=raw.get("error_message"),
        )
    return ItemResult(
        status="FAILED",
        error_message=f"Unsupported return type from Python parser: {type(raw).__name__}",
    )


def _child_worker(
    target_path: str,
    item_path_str: str,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    business_db_cfg: BusinessDbConfig | None,
    result_queue: Any,
) -> None:
    try:
        mod_name, func_name = target_path.rsplit(".", 1)
        mod = importlib.import_module(mod_name)
        fn = getattr(mod, func_name)
        conn_factory = (
            _make_business_db_conn_factory(business_db_cfg) if business_db_cfg is not None else None
        )
        raw = fn(
            item_path_str,
            item_type=item_type,
            idempotency_key=idempotency_key,
            fencing_token=fencing_token,
            db_conn_factory=conn_factory,
        )
        result_queue.put(("ok", _coerce_item_result(raw)))
    except Exception as exc:
        result_queue.put(("err", f"{type(exc).__name__}: {exc}"))


class PythonServiceAdapter(ComponentAdapter):
    """Invokes a configured Python callable in an isolated multiprocessing 'spawn' child."""

    def __init__(
        self,
        *,
        name: str,
        accepted_item_types: set[str],
        item_timeout_seconds: int = 300,
        business_db_cfg: Any = None,
    ) -> None:
        super().__init__(
            name=name,
            accepted_item_types=accepted_item_types,
            item_timeout_seconds=item_timeout_seconds,
            business_db_cfg=business_db_cfg,
        )
        env_key = f"{name}_PYTHON_TARGET"
        target = os.getenv(env_key, os.getenv("PYTHON_SERVICE_TARGET", "")).strip()
        if not target or "." not in target:
            raise ConfigError(
                f"{env_key} (or PYTHON_SERVICE_TARGET) dotted callable path is required"
            )
        self.target_path = target
        self.requires_business_db = os.getenv(
            "PYTHON_SERVICE_REQUIRES_BUSINESS_DB", "false"
        ).strip().lower() in {"1", "true", "yes"}
        if self.requires_business_db and self.business_db_cfg is None:
            raise ConfigError(
                "PYTHON_SERVICE_REQUIRES_BUSINESS_DB=true but BUSINESS_DB_* is not configured"
            )
        self._lock = threading.Lock()
        self._active_proc: Any = None

    def abort_active(self) -> None:
        with self._lock:
            proc = self._active_proc
        if proc is not None and proc.is_alive():
            proc.terminate()
            proc.join(timeout=2)
            if proc.is_alive():
                proc.kill()

    def process_item(self, ctx: ItemContext) -> ItemResult:
        mp_ctx = multiprocessing.get_context("spawn")
        q = mp_ctx.Queue(maxsize=1)
        proc = mp_ctx.Process(
            target=_child_worker,
            args=(
                self.target_path,
                str(ctx.item_path),
                ctx.item_type,
                ctx.idempotency_key,
                ctx.fencing_token,
                self.business_db_cfg,
                q,
            ),
            daemon=True,
        )
        with self._lock:
            self._active_proc = proc
        try:
            proc.start()
            proc.join(timeout=self.item_timeout_seconds)
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=2)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=2)
                return ItemResult(
                    status="FAILED",
                    error_message=(
                        f"{self.name} timed out after {self.item_timeout_seconds}s "
                        f"on {ctx.item_path.name}"
                    ),
                )
            if not q.empty():
                kind, payload = q.get_nowait()
                if kind == "ok":
                    return payload  # type: ignore[no-any-return]
                return ItemResult(status="FAILED", error_message=str(payload))
            return ItemResult(
                status="FAILED",
                error_message=f"{self.name} child exited with code {proc.exitcode} without result",
            )
        finally:
            with self._lock:
                self._active_proc = None
