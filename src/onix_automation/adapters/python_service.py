"""PythonServiceAdapter running an external Python parser in an isolated spawn process."""

from __future__ import annotations

import contextlib
import importlib
import multiprocessing
import os
import queue
import signal
import subprocess
import threading
import time
from typing import Any

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
    build_sanitized_child_env,
)
from onix_automation.config import BusinessDbConfig
from onix_automation.errors import ConfigError


# Make business db conn factory.
def _make_business_db_conn_factory(bcfg: BusinessDbConfig) -> Any:
    import mysql.connector

    # Create a new MySQL connection to the business database.
    def _factory() -> mysql.connector.MySQLConnection:
        kwargs: dict[str, Any] = {
            "host": bcfg.host,
            "port": bcfg.port,
            "database": bcfg.database,
            "user": bcfg.user,
            "password": bcfg.password,
            "charset": "utf8mb4",
            "use_unicode": True,
            "autocommit": False,
            "time_zone": "+00:00",
        }
        if bcfg.ssl_ca:
            kwargs["ssl_ca"] = bcfg.ssl_ca
            kwargs["ssl_verify_cert"] = True
            kwargs["ssl_verify_identity"] = bcfg.ssl_verify_identity
        return mysql.connector.connect(**kwargs)

    return _factory


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def _kill_process_tree(pid: int | None) -> None:
    """Kill a process and all its descendants on Windows and POSIX."""
    if pid is None or pid <= 0:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(pid)],
            capture_output=True,
            check=False,
        )
    else:
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pid, signal.SIGTERM)
        time.sleep(0.2)
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pid, signal.SIGKILL)
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.kill(pid, signal.SIGKILL)


# Coerce and validate item result.
def _coerce_item_result(raw: Any) -> ItemResult:
    if isinstance(raw, ItemResult):
        if raw.status not in {"SUCCESS", "FAILED", "PARTIAL"}:
            return ItemResult(status="FAILED", error_message=f"Invalid status: {raw.status!r}")
        if raw.records_processed is not None and not _is_strict_int(raw.records_processed):
            return ItemResult(
                status="FAILED",
                error_message="ItemResult 'records_processed' must be integer or null",
            )
        if not isinstance(raw.retryable, bool):
            return ItemResult(status="FAILED", error_message="ItemResult 'retryable' must be bool")
        if raw.counts is not None:
            if not isinstance(raw.counts, list):
                return ItemResult(status="FAILED", error_message="counts must be list or None")
            for c in raw.counts:
                if not isinstance(c, TargetTableCount) or not isinstance(c.target_table, str):
                    return ItemResult(
                        status="FAILED",
                        error_message="ItemResult 'counts' entries must be TargetTableCount",
                    )
                for fn in ("inserted", "updated", "skipped"):
                    v = getattr(c, fn)
                    if v is not None and not _is_strict_int(v):
                        return ItemResult(
                            status="FAILED",
                            error_message=f"ItemResult 'counts' field {fn!r} must be int or null",
                        )
        err_msg = raw.error_message
        if err_msg is not None and not isinstance(err_msg, str):
            err_msg = str(err_msg)
        if err_msg is not None and len(err_msg) > 4000:
            err_msg = err_msg[:4000]
        return ItemResult(
            status=raw.status,
            counts=raw.counts,
            records_processed=raw.records_processed,
            error_message=err_msg,
            retryable=raw.retryable,
        )
    if isinstance(raw, dict):
        raw_status = raw.get("status")
        if not isinstance(raw_status, str):
            return ItemResult(status="FAILED", error_message=f"Invalid status: {raw_status!r}")
        status = raw_status.upper()
        if status not in {"SUCCESS", "FAILED", "PARTIAL"}:
            return ItemResult(status="FAILED", error_message=f"Invalid status: {status!r}")
        raw_counts = raw.get("counts")
        counts: list[TargetTableCount] | None
        if raw_counts is None:
            counts = None
        elif isinstance(raw_counts, list):
            counts = []
            for c in raw_counts:
                if not isinstance(c, dict) or not isinstance(c.get("target_table"), str):
                    return ItemResult(
                        status="FAILED",
                        error_message="counts entries must be dicts with string 'target_table'",
                    )
                for fn in ("inserted", "updated", "skipped"):
                    v = c.get(fn)
                    if v is not None and not _is_strict_int(v):
                        return ItemResult(
                            status="FAILED",
                            error_message=f"counts field {fn!r} must be integer or null",
                        )
                counts.append(
                    TargetTableCount(
                        target_table=c["target_table"],
                        inserted=c.get("inserted"),
                        updated=c.get("updated"),
                        skipped=c.get("skipped"),
                    )
                )
        else:
            return ItemResult(status="FAILED", error_message="counts must be list or None")

        records_processed = raw.get("records_processed")
        if records_processed is not None and not _is_strict_int(records_processed):
            return ItemResult(
                status="FAILED",
                error_message="records_processed must be integer or null",
            )
        retryable = raw.get("retryable", True)
        if not isinstance(retryable, bool):
            return ItemResult(status="FAILED", error_message="retryable must be boolean")
        err_msg = raw.get("error_message")
        if err_msg is not None and not isinstance(err_msg, str):
            err_msg = str(err_msg)
        if err_msg is not None and len(err_msg) > 4000:
            err_msg = err_msg[:4000]
        return ItemResult(
            status=status,
            counts=counts,
            records_processed=records_processed,
            error_message=err_msg,
            retryable=retryable,
        )
    return ItemResult(
        status="FAILED",
        error_message=f"Unsupported return type from Python parser: {type(raw).__name__}",
    )


# Child worker.
def _child_worker(
    target_path: str,
    item_path_str: str,
    item_type: str,
    idempotency_key: str,
    fencing_token: int,
    business_db_cfg: BusinessDbConfig | None,
    result_queue: Any,
) -> None:
    sanitized_env = build_sanitized_child_env()
    os.environ.clear()
    os.environ.update(sanitized_env)
    if os.name != "nt":
        with contextlib.suppress(OSError):
            os.setpgrp()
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

    # Initialize the object with its configuration and state.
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
        self._aborted = threading.Event()

    # Abort active.
    def abort_active(self) -> None:
        self._aborted.set()
        with self._lock:
            proc = self._active_proc
        if proc is not None and proc.is_alive():
            _kill_process_tree(proc.pid)
            proc.join(timeout=2)

    # Process item.
    def process_item(self, ctx: ItemContext) -> ItemResult:
        self._aborted.clear()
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
            daemon=False,
        )
        with self._lock:
            self._active_proc = proc
        try:
            proc.start()
            deadline = time.monotonic() + self.item_timeout_seconds
            result_item: tuple[str, Any] | None = None

            while True:
                if self._aborted.is_set():
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                slice_timeout = min(0.25, remaining)
                try:
                    result_item = q.get(timeout=slice_timeout)
                    break
                except queue.Empty:
                    if self._aborted.is_set():
                        break
                    if not proc.is_alive():
                        # Drain once more in case feeder thread just flushed before exit
                        try:
                            result_item = q.get(timeout=0.5)
                        except queue.Empty:
                            result_item = None
                        break

            if self._aborted.is_set():
                if proc.is_alive():
                    _kill_process_tree(proc.pid)
                proc.join(timeout=2)
                return ItemResult(
                    status="FAILED",
                    error_message=f"{self.name} aborted on shutdown signal",
                )

            if result_item is None and proc.is_alive():
                _kill_process_tree(proc.pid)
                proc.join(timeout=2)
                return ItemResult(
                    status="FAILED",
                    error_message=(
                        f"{self.name} timed out after {self.item_timeout_seconds}s "
                        f"on {ctx.item_path.name}"
                    )[:4000],
                )

            proc.join(timeout=2)
            if result_item is not None:
                kind, payload = result_item
                if kind == "ok":
                    return _coerce_item_result(payload)
                return ItemResult(status="FAILED", error_message=str(payload)[:4000])

            return ItemResult(
                status="FAILED",
                error_message=f"{self.name} child exited with code {proc.exitcode} without result",
            )
        finally:
            if proc.is_alive():
                _kill_process_tree(proc.pid)
                proc.join(timeout=2)
            with self._lock:
                self._active_proc = None
            try:
                q.close()
                q.join_thread()
            except Exception:
                pass
