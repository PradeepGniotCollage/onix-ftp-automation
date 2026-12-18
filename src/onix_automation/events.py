"""Event recording and structured log context helpers."""

from __future__ import annotations

import contextvars
import logging
from typing import Any

from onix_automation.tables import TAB_FILE_HISTORY

_log_run_ref: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "onix_run_reference", default=None
)
_log_file_id: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "onix_file_id", default=None
)
_log_process_id: contextvars.ContextVar[int | None] = contextvars.ContextVar(
    "onix_process_id", default=None
)


# Bind run_reference, file_id, and process_id to the current execution context.
def set_log_context(
    *,
    run_reference: str | None = None,
    file_id: int | None = None,
    process_id: int | None = None,
) -> None:
    """Bind run_reference, file_id, and process_id to the current execution context."""
    _log_run_ref.set(run_reference)
    _log_file_id.set(file_id)
    _log_process_id.set(process_id)


# Return current file_id without dict allocation (hot path in LogFilters).
def get_log_file_id() -> int | None:
    """Return current bound file_id context value without dict allocation."""
    return _log_file_id.get()


# Return current run_reference, file_id, and process_id context values.
def get_log_context() -> dict[str, Any]:
    """Return current run_reference, file_id, and process_id context values."""
    return {
        "run_reference": _log_run_ref.get(),
        "file_id": _log_file_id.get(),
        "process_id": _log_process_id.get(),
    }


class LogContextFilter(logging.Filter):
    """Injects run_reference, file_id, and process_id onto every LogRecord."""

    # Attach run, file, and process IDs to each log record.
    def filter(self, record: logging.LogRecord) -> bool:
        record.run_reference = _log_run_ref.get()
        record.file_id = _log_file_id.get()
        record.process_id = _log_process_id.get()
        return True


# Insert an immutable event row using the database UTC_TIMESTAMP().
def record_event(
    cur: Any,
    *,
    file_id: int,
    event_type: str,
    event_message: str | None = None,
    process_id: int | None = None,
    run_id: int | None = None,
) -> None:
    """Insert an immutable event row into tab_file_history using UTC_TIMESTAMP()."""
    _ = process_id
    cur.execute(
        f"INSERT INTO {TAB_FILE_HISTORY} "
        "(FILE_ID, RUN_ID, KIND, NAME, STARTED_AT, MESSAGE) "
        "VALUES (%s, %s, 'EVENT', %s, UTC_TIMESTAMP(), %s)",
        (file_id, run_id, event_type, event_message),
    )
