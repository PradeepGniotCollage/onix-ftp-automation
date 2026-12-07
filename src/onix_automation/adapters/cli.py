"""CliAdapter invoking an external parser CLI and killing its process group on timeout."""

from __future__ import annotations

import contextlib
import json
import os
import shlex
import signal
import subprocess
import threading
from typing import Any

from onix_automation.adapters.base import (
    ComponentAdapter,
    ItemContext,
    ItemResult,
    TargetTableCount,
)
from onix_automation.errors import ConfigError


def _kill_process_group(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            capture_output=True,
            check=False,
        )
    else:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)


def parse_cli_json_output(stdout: str) -> ItemResult:
    """Validate CLI JSON stdout against the documented response schema."""
    try:
        data = json.loads(stdout)
    except json.JSONDecodeError as exc:
        return ItemResult(status="FAILED", error_message=f"Invalid JSON from CLI: {exc}")

    if not isinstance(data, dict):
        return ItemResult(status="FAILED", error_message="CLI JSON output must be an object")

    status = data.get("status")
    if not isinstance(status, str) or status not in {"SUCCESS", "FAILED", "PARTIAL"}:
        return ItemResult(
            status="FAILED",
            error_message=f"CLI JSON missing/invalid 'status': {status!r}",
        )

    raw_counts = data.get("counts")
    counts: list[TargetTableCount] | None
    if raw_counts is None:
        counts = None
    elif isinstance(raw_counts, list):
        counts = []
        for entry in raw_counts:
            if not isinstance(entry, dict) or not isinstance(entry.get("target_table"), str):
                return ItemResult(
                    status="FAILED",
                    error_message="CLI JSON 'counts' entries must have string 'target_table'",
                )
            counts.append(
                TargetTableCount(
                    target_table=entry["target_table"],
                    inserted=entry.get("inserted"),
                    updated=entry.get("updated"),
                    skipped=entry.get("skipped"),
                )
            )
    else:
        return ItemResult(
            status="FAILED",
            error_message="CLI JSON 'counts' must be a list or null",
        )

    records_processed = data.get("records_processed")
    if records_processed is not None and not isinstance(records_processed, int):
        return ItemResult(
            status="FAILED",
            error_message="CLI JSON 'records_processed' must be integer or null",
        )

    error_message = data.get("error_message")
    if error_message is not None and not isinstance(error_message, str):
        error_message = str(error_message)

    return ItemResult(
        status=status,
        counts=counts,
        records_processed=records_processed,
        error_message=error_message,
    )


class CliAdapter(ComponentAdapter):
    """Runs an external CLI parser as a subprocess in its own process group."""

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
        env_key = f"{name}_CLI_CMD"
        raw_cmd = os.getenv(env_key, os.getenv("CLI_ADAPTER_CMD", "")).strip()
        if not raw_cmd:
            raise ConfigError(f"{env_key} (or CLI_ADAPTER_CMD) is required for CliAdapter")
        self.base_cmd = shlex.split(raw_cmd)
        self._lock = threading.Lock()
        self._active_proc: subprocess.Popen[str] | None = None

    def abort_active(self) -> None:
        with self._lock:
            proc = self._active_proc
        if proc is not None:
            _kill_process_group(proc)

    def process_item(self, ctx: ItemContext) -> ItemResult:
        cmd = [*self.base_cmd, str(ctx.item_path)]
        env = dict(os.environ)
        env.update(
            {
                "ONIX_COMPONENT_NAME": self.name,
                "ONIX_ITEM_TYPE": ctx.item_type,
                "ONIX_IDEMPOTENCY_KEY": ctx.idempotency_key,
                "ONIX_FENCING_TOKEN": str(ctx.fencing_token),
            }
        )
        popen_kwargs: dict[str, Any] = {
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "env": env,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kwargs["start_new_session"] = True

        proc = subprocess.Popen(cmd, **popen_kwargs)
        with self._lock:
            self._active_proc = proc
        try:
            try:
                stdout, stderr = proc.communicate(timeout=self.item_timeout_seconds)
            except subprocess.TimeoutExpired:
                _kill_process_group(proc)
                proc.communicate()
                return ItemResult(
                    status="FAILED",
                    error_message=(f"{self.name} CLI timed out after {self.item_timeout_seconds}s"),
                )
            if proc.returncode != 0:
                return ItemResult(
                    status="FAILED",
                    error_message=(
                        f"CLI exited with code {proc.returncode}: "
                        f"{(stderr or stdout).strip()[:500]}"
                    ),
                )
            return parse_cli_json_output(stdout)
        finally:
            with self._lock:
                self._active_proc = None
