"""CliAdapter invoking an external parser CLI and killing its process group on timeout."""

from __future__ import annotations

import contextlib
import io
import json
import logging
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
    build_sanitized_child_env,
)
from onix_automation.errors import ConfigError

logger = logging.getLogger(__name__)


# Kill process group.
def _kill_process_group(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
            capture_output=True,
            check=False,
        )
        # taskkill can fail transiently (or be unavailable in restricted runners).
        # Ensure the adapter does not leave its caller blocked on communicate().
        if proc.poll() is None:
            with contextlib.suppress(OSError):
                proc.kill()
    else:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)


# Validate CLI JSON stdout against the documented response schema.
def parse_cli_json_output(stdout: str, *, json_mode: str = "last_line") -> ItemResult:
    """Validate CLI JSON stdout against the documented response schema."""
    text = (stdout or "").strip()
    if not text:
        return ItemResult(status="FAILED", error_message="CLI produced empty stdout")

    data: Any
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        if json_mode == "strict":
            return ItemResult(status="FAILED", error_message=f"Invalid JSON from CLI: {exc}")
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        if not lines:
            return ItemResult(status="FAILED", error_message=f"Invalid JSON from CLI: {exc}")
        try:
            data = json.loads(lines[-1])
        except json.JSONDecodeError as exc2:
            logger.warning("CLI JSON parse failed (mode=%s): %s", json_mode, exc2)
            return ItemResult(
                status="FAILED",
                error_message=f"Invalid JSON from CLI: {exc2} | tail={lines[-1][:200]}",
            )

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
            for field_name in ("inserted", "updated", "skipped"):
                val = entry.get(field_name)
                if val is not None and (isinstance(val, bool) or not isinstance(val, int)):
                    return ItemResult(
                        status="FAILED",
                        error_message=(
                            f"CLI JSON 'counts' field {field_name!r} must be integer or null"
                        ),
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
    if records_processed is not None and (
        isinstance(records_processed, bool) or not isinstance(records_processed, int)
    ):
        return ItemResult(
            status="FAILED",
            error_message="CLI JSON 'records_processed' must be integer or null",
        )

    error_message = data.get("error_message")
    if error_message is not None and not isinstance(error_message, str):
        error_message = str(error_message)
    if error_message is not None and len(error_message) > 4000:
        error_message = error_message[:4000]

    retryable = data.get("retryable", True)
    if not isinstance(retryable, bool):
        return ItemResult(
            status="FAILED",
            error_message="CLI JSON 'retryable' must be boolean",
        )

    return ItemResult(
        status=status,
        counts=counts,
        records_processed=records_processed,
        error_message=error_message,
        retryable=retryable,
    )


class CliAdapter(ComponentAdapter):
    """Runs an external CLI parser as a subprocess in its own process group."""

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
        env_key = f"{name}_CLI_CMD"
        raw_cmd = os.getenv(env_key, os.getenv("CLI_ADAPTER_CMD", "")).strip()
        if not raw_cmd:
            raise ConfigError(f"{env_key} (or CLI_ADAPTER_CMD) is required for CliAdapter")
        if os.name == "nt":
            self.base_cmd = [
                tok[1:-1] if len(tok) >= 2 and tok[0] == tok[-1] and tok[0] in {'"', "'"} else tok
                for tok in shlex.split(raw_cmd, posix=False)
            ]
        else:
            self.base_cmd = shlex.split(raw_cmd)
        raw_mode = os.getenv("CLI_JSON_MODE", "last_line").strip().lower()
        if raw_mode not in {"strict", "last_line"}:
            raise ConfigError(f"CLI_JSON_MODE must be strict|last_line, got {raw_mode!r}")
        self.json_mode = raw_mode
        raw_max_out = os.getenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", "1048576").strip()
        try:
            max_output_bytes = int(raw_max_out)
        except ValueError as exc:
            raise ConfigError(
                f"CLI_ADAPTER_MAX_OUTPUT_BYTES must be an integer, got {raw_max_out!r}"
            ) from exc
        if max_output_bytes < 1024:
            raise ConfigError(
                f"CLI_ADAPTER_MAX_OUTPUT_BYTES must be >= 1024, got {max_output_bytes}"
            )
        self.max_output_bytes = max_output_bytes
        self._lock = threading.Lock()
        self._active_proc: subprocess.Popen[str] | None = None

    # Abort active.
    def abort_active(self) -> None:
        with self._lock:
            proc = self._active_proc
        if proc is not None:
            _kill_process_group(proc)

    # Process item.
    def process_item(self, ctx: ItemContext) -> ItemResult:
        cmd = [*self.base_cmd, str(ctx.item_path)]
        env = build_sanitized_child_env()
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
            "encoding": "utf-8",
            "errors": "replace",
            "env": env,
        }
        if os.name == "nt":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            popen_kwargs["start_new_session"] = True

        try:
            proc = subprocess.Popen(cmd, **popen_kwargs)
        except (FileNotFoundError, PermissionError, OSError) as exc:
            return ItemResult(
                status="FAILED",
                error_message=f"Failed to launch {self.name} CLI: {exc}"[:4000],
            )
        with self._lock:
            self._active_proc = proc
        try:
            real_streams = isinstance(proc.stdout, io.IOBase) or isinstance(proc.stderr, io.IOBase)
            if not real_streams:
                try:
                    stdout, stderr = proc.communicate(timeout=self.item_timeout_seconds)
                except subprocess.TimeoutExpired:
                    _kill_process_group(proc)
                    with contextlib.suppress(Exception):
                        proc.wait(timeout=5)
                    return ItemResult(
                        status="FAILED",
                        error_message=(
                            f"{self.name} CLI timed out after {self.item_timeout_seconds}s"
                        ),
                    )
                stdout = (stdout or "")[-self.max_output_bytes :]
                stderr = (stderr or "")[-self.max_output_bytes :]
            else:
                stdout_chunks: list[str] = []
                stderr_chunks: list[str] = []
                byte_state = {"total": 0}
                overflow_event = threading.Event()
                stream_lock = threading.Lock()

                def _drain_stream(stream: Any, target: list[str]) -> None:
                    if stream is None:
                        return
                    try:
                        while True:
                            chunk = stream.read(8192)
                            if not chunk or not isinstance(chunk, str):
                                break
                            chunk_bytes = len(chunk.encode("utf-8", errors="replace"))
                            with stream_lock:
                                byte_state["total"] += chunk_bytes
                                if byte_state["total"] > self.max_output_bytes:
                                    overflow_event.set()
                                    _kill_process_group(proc)
                                    break
                                target.append(chunk)
                    except Exception:
                        pass

                t_out = threading.Thread(
                    target=_drain_stream, args=(proc.stdout, stdout_chunks), daemon=True
                )
                t_err = threading.Thread(
                    target=_drain_stream, args=(proc.stderr, stderr_chunks), daemon=True
                )
                t_out.start()
                t_err.start()

                try:
                    proc.wait(timeout=self.item_timeout_seconds)
                except subprocess.TimeoutExpired:
                    _kill_process_group(proc)
                    with contextlib.suppress(Exception):
                        proc.wait(timeout=5)
                    for stream in (proc.stdout, proc.stderr):
                        if stream is not None:
                            with contextlib.suppress(Exception):
                                stream.close()
                    t_out.join(timeout=1.0)
                    t_err.join(timeout=1.0)
                    return ItemResult(
                        status="FAILED",
                        error_message=(
                            f"{self.name} CLI timed out after {self.item_timeout_seconds}s"
                        ),
                    )

                t_out.join(timeout=2.0)
                t_err.join(timeout=2.0)
                if overflow_event.is_set():
                    return ItemResult(
                        status="FAILED",
                        error_message=(
                            f"{self.name} CLI output exceeded limit ({self.max_output_bytes} bytes)"
                        ),
                    )

                stdout = "".join(stdout_chunks)
                stderr = "".join(stderr_chunks)
            if proc.returncode != 0:
                err_tail = (stderr or stdout or "").strip()[-500:]
                logger.warning(
                    "%s CLI exited with code %s: %s", self.name, proc.returncode, err_tail
                )
                return ItemResult(
                    status="FAILED",
                    error_message=f"CLI exited with code {proc.returncode}: {err_tail}"[:4000],
                )
            return parse_cli_json_output(stdout, json_mode=self.json_mode)
        except Exception:
            _kill_process_group(proc)
            raise
        finally:
            _kill_process_group(proc)
            with self._lock:
                self._active_proc = None
