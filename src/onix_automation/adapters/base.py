"""ComponentAdapter ABC, ItemContext, ItemResult, and idempotency key helpers."""

from __future__ import annotations

import hashlib
import importlib
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import os

_ALLOWED_CHILD_ENV_EXACT = frozenset(
    {
        "PATH",
        "PATHEXT",
        "SYSTEMROOT",
        "COMSPEC",
        "WINDIR",
        "TEMP",
        "TMP",
        "TMPDIR",
        "HOME",
        "USERPROFILE",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "TZ",
        "PYTHONPATH",
        "PYTHONHOME",
        "PYTHONUTF8",
        "PYTHONIOENCODING",
        "PYTHONHASHSEED",
        "VIRTUAL_ENV",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "REQUESTS_CA_BUNDLE",
    }
)


def build_sanitized_child_env(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return an explicit allow-listed environment for child parser processes."""
    source = os.environ if environ is None else environ
    return {
        k: v
        for k, v in source.items()
        if k.upper() in _ALLOWED_CHILD_ENV_EXACT or k.startswith("BUSINESS_DB_")
    }

from onix_automation.errors import ConfigError


@dataclass(frozen=True)
class TargetTableCount:
    """Per-target-table record counts reported by a component adapter."""

    target_table: str
    inserted: int | None
    updated: int | None
    skipped: int | None


@dataclass(frozen=True)
class ItemResult:
    """Structured result returned by ComponentAdapter.process_item."""

    status: str  # SUCCESS | FAILED | PARTIAL
    counts: list[TargetTableCount] | None = None
    records_processed: int | None = None
    error_message: str | None = None
    retryable: bool = True

    # Validate field values right after dataclass creation.
    def __post_init__(self) -> None:
        if self.status not in {"SUCCESS", "FAILED", "PARTIAL"}:
            raise ValueError(f"Invalid ItemResult status: {self.status!r}")
        if not isinstance(self.retryable, bool):
            raise ValueError(f"Invalid ItemResult retryable: {self.retryable!r}")


@dataclass(frozen=True)
class ItemContext:
    """Context passed to a component adapter for processing a single extracted item."""

    file_id: int
    process_id: int
    item_id: int
    item_path: Path
    item_type: str
    idempotency_key: str
    fencing_token: int
    business_db_conn_factory: Callable[[], Any] | None


# Compute a deterministic SHA-256 idempotency key independent of mutable DB IDs.
def compute_idempotency_key(
    *,
    source_zip_checksum: str,
    item_path_hash: str,
    item_content_checksum: str,
    component_name: str,
) -> str:
    """Compute a deterministic SHA-256 idempotency key independent of mutable DB IDs."""
    raw = f"{source_zip_checksum}|{item_path_hash}|{item_content_checksum}|{component_name}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class ComponentAdapter(ABC):
    """Abstract base class for CODE_UPDATER and ONIX_ENGINE parser adapters."""

    name: str
    accepted_item_types: set[str]

    # Initialize the object with its configuration and state.
    def __init__(
        self,
        *,
        name: str,
        accepted_item_types: set[str],
        item_timeout_seconds: int = 300,
        business_db_cfg: Any = None,
    ) -> None:
        self.name = name
        self.accepted_item_types = set(accepted_item_types)
        self.item_timeout_seconds = item_timeout_seconds
        self.business_db_cfg = business_db_cfg

    # Process one item and return ItemResult.
    @abstractmethod
    def process_item(self, ctx: ItemContext) -> ItemResult:
        """Process one item and return ItemResult."""

    # Best-effort hook to terminate any active child process on self-fence or SIGTERM.
    def abort_active(self) -> None:
        """Best-effort hook to terminate any active child process on self-fence or SIGTERM."""
        return None


# Import and instantiate a ComponentAdapter from its dotted class path.
def load_adapter(
    dotted_path: str,
    *,
    name: str,
    accepted_item_types: set[str],
    item_timeout_seconds: int = 300,
    business_db_cfg: Any = None,
) -> ComponentAdapter:
    """Import and instantiate a ComponentAdapter from its dotted class path."""
    if "." not in dotted_path:
        raise ConfigError(f"Adapter path must be dotted 'module.Class': {dotted_path!r}")
    module_name, cls_name = dotted_path.rsplit(".", 1)
    try:
        mod = importlib.import_module(module_name)
        cls = getattr(mod, cls_name)
    except (ImportError, AttributeError) as exc:
        raise ConfigError(f"Could not import adapter {dotted_path!r}: {exc}") from exc

    if not isinstance(cls, type) or not issubclass(cls, ComponentAdapter):
        raise ConfigError(f"{dotted_path!r} is not a ComponentAdapter subclass")

    return cls(
        name=name,
        accepted_item_types=accepted_item_types,
        item_timeout_seconds=item_timeout_seconds,
        business_db_cfg=business_db_cfg,
    )
