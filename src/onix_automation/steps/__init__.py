"""Shared step context and outcome types for the 6-stage pipeline."""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass, field
from pathlib import Path

from onix_automation.config import AppConfig
from onix_automation.db import DatabaseManager
from onix_automation.ftp_client import FtpClient
from onix_automation.lock import LockManager

PIPELINE_STEPS: tuple[str, ...] = (
    "DOWNLOAD",
    "ZIP_VALIDATE",
    "EXTRACT",
    "CODE_UPDATER",
    "ONIX_ENGINE",
    "VERIFY",
)


class SkipProcessOutcome(Exception):
    """Raised when DOWNLOAD determines the file should be SKIPPED (SUPERSEDED / DUPLICATE)."""

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        *,
        reason: str,
        event_type: str,
        registry_status: str,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.event_type = event_type
        self.registry_status = registry_status


class SkipComponentStepOutcome(Exception):
    """Raised when a component step has 0 matching items and is optional."""

    # Initialize the object with its configuration and state.
    def __init__(self, reason: str = "no matching items") -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class StepContext:
    """Mutable per-file execution context passed across pipeline steps."""

    app_cfg: AppConfig
    db: DatabaseManager
    lock_manager: LockManager
    ftp_client: FtpClient | None
    run_id: int | None
    process_id: int
    file_id: int
    fencing_token: int
    remote_file_name: str
    remote_file_path: str
    expected_file_size: int
    existing_checksum: str | None
    lock_lost_event: threading.Event
    step_attempt_id: int = 0
    local_zip_path: Path | None = None
    source_zip_checksum: str | None = None
    active_adapters: list[object] = field(default_factory=list)
    shutdown_event: threading.Event | None = None


# Compute hex SHA-256 digest of a file in 1 MiB chunks.
def sha256_file(path: Path) -> str:
    """Compute hex SHA-256 digest of a file in 1 MiB chunks."""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()
