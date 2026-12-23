"""Configuration loading for ONIX FTP Automation.

Loads and validates database, FTP/FTPS, storage, orchestrator, component, and alerting settings
from environment variables.
"""

from __future__ import annotations

import ipaddress
import logging
import math
import os
import re
import socket
import tempfile
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

from onix_automation.errors import ConfigError

logger = logging.getLogger(__name__)


# Parse bool.
def _parse_bool(value: str, name: str) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"Invalid boolean for {name}: {value!r}")


# Parse int.
def _parse_int(
    value: str,
    name: str,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    try:
        parsed = int(value.strip())
    except ValueError as exc:
        raise ConfigError(f"Invalid integer for {name}: {value!r}") from exc
    if minimum is not None and parsed < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {parsed}")
    if maximum is not None and parsed > maximum:
        raise ConfigError(f"{name} must be <= {maximum}, got {parsed}")
    return parsed


# Parse float.
def _parse_float(value: str, name: str, minimum: float | None = None) -> float:
    try:
        parsed = float(value.strip())
    except ValueError as exc:
        raise ConfigError(f"Invalid float for {name}: {value!r}") from exc
    if not math.isfinite(parsed):
        raise ConfigError(f"Invalid non-finite float for {name}: {value!r}")
    if minimum is not None and parsed < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {parsed}")
    return parsed


@dataclass(frozen=True)
class DbConfig:
    """MySQL tracking database settings loaded from environment."""

    host: str
    port: int
    database: str
    user: str
    password: str
    pool_size: int
    connect_timeout: int
    lock_retry_attempts: int
    lock_retry_base_seconds: float
    ssl_ca: str | None = None
    ssl_verify_identity: bool = True
    ssl_allow_insecure: bool = False

    # Load and validate tracking database configuration from environment.
    @classmethod
    def from_env(cls, *, prefer_migrator: bool = False) -> DbConfig:
        """Load and validate tracking database configuration from environment."""
        host = os.getenv("DB_HOST", "").strip()
        if not host:
            raise ConfigError("DB_HOST is required")
        database = os.getenv("DB_NAME", "").strip()
        if not database:
            raise ConfigError("DB_NAME is required")
        if prefer_migrator and os.getenv("DB_MIGRATOR_USER", "").strip():
            user = os.getenv("DB_MIGRATOR_USER", "").strip()
            password = os.getenv("DB_MIGRATOR_PASSWORD", "")
            if not password:
                raise ConfigError("DB_MIGRATOR_PASSWORD is required when DB_MIGRATOR_USER is set")
        else:
            user = os.getenv("DB_USER", "").strip()
            password = os.getenv("DB_PASSWORD", "")
        if not user:
            raise ConfigError("DB_USER is required")
        if not password:
            raise ConfigError("DB_PASSWORD is required")

        ssl_ca = os.getenv("DB_SSL_CA", "").strip() or None
        if ssl_ca is not None and not Path(ssl_ca).is_file():
            raise ConfigError(f"DB_SSL_CA does not exist or is not a file: {ssl_ca!r}")
        ssl_verify_identity = _parse_bool(
            os.getenv("DB_SSL_VERIFY_IDENTITY", "true"),
            "DB_SSL_VERIFY_IDENTITY",
        )
        ssl_allow_insecure = _parse_bool(
            os.getenv("DB_SSL_ALLOW_INSECURE", "false"),
            "DB_SSL_ALLOW_INSECURE",
        )

        return cls(
            host=host,
            port=_parse_int(os.getenv("DB_PORT", "3306"), "DB_PORT", minimum=1, maximum=65535),
            database=database,
            user=user,
            password=password,
            pool_size=_parse_int(os.getenv("DB_POOL_SIZE", "5"), "DB_POOL_SIZE", minimum=1),
            connect_timeout=_parse_int(
                os.getenv("DB_CONNECT_TIMEOUT", "10"), "DB_CONNECT_TIMEOUT", minimum=1
            ),
            lock_retry_attempts=_parse_int(
                os.getenv("DB_LOCK_RETRY_ATTEMPTS", "5"), "DB_LOCK_RETRY_ATTEMPTS", minimum=1
            ),
            lock_retry_base_seconds=_parse_float(
                os.getenv("DB_LOCK_RETRY_BASE_SECONDS", "0.2"),
                "DB_LOCK_RETRY_BASE_SECONDS",
                minimum=0.01,
            ),
            ssl_ca=ssl_ca,
            ssl_verify_identity=ssl_verify_identity,
            ssl_allow_insecure=ssl_allow_insecure,
        )


@dataclass(frozen=True)
class FtpConfig:
    """FTP/FTPS/SFTP client settings loaded from environment."""

    host: str
    port: int
    user: str
    password: str
    remote_dir: str
    passive: bool
    use_ftps: bool
    tls_verify: bool
    tls_ca_file: str | None
    timeout: int
    time_source: str
    list_timezone: str | None
    clock_offset_seconds: int = 0
    warn_file_count: int = 5000
    scan_max_seconds: int = 120
    clock_offset_auto: bool = False
    clock_probe_allow_upload: bool = False
    allowed_extensions: tuple[str, ...] = (".zip",)
    recursive_dirs: tuple[str, ...] = ()
    protocol: str = "ftp"
    sftp_host_key_fingerprint: str | None = None
    sftp_known_hosts_file: str | None = None
    sftp_allow_unknown_host_key: bool = False
    post_download_mtime_check: bool = True

    # Load and validate FTP configuration from environment variables.
    @classmethod
    def from_env(cls) -> FtpConfig:
        """Load and validate FTP configuration from environment variables."""
        host = os.getenv("FTP_HOST", "").strip()
        if not host:
            raise ConfigError("FTP_HOST is required")
        user = os.getenv("FTP_USER", "").strip()
        if not user:
            raise ConfigError("FTP_USER is required")
        password = os.getenv("FTP_PASSWORD", "")
        if not password:
            raise ConfigError("FTP_PASSWORD is required")

        time_source = os.getenv("FTP_TIME_SOURCE", "auto").strip().lower()
        if time_source not in {"auto", "mlsd", "mdtm", "list"}:
            raise ConfigError(
                f"FTP_TIME_SOURCE must be one of auto|mlsd|mdtm|list, got {time_source!r}"
            )

        ca_file = os.getenv("FTP_TLS_CA_FILE", "").strip() or None
        if ca_file is not None and not Path(ca_file).is_file():
            raise ConfigError(f"FTP_TLS_CA_FILE does not exist or is not a file: {ca_file!r}")
        raw_list_tz = os.getenv("FTP_LIST_TIMEZONE", "").strip()
        list_tz: str | None = raw_list_tz or None
        if list_tz is not None:
            try:
                ZoneInfo(list_tz)
            except ZoneInfoNotFoundError as exc:
                raise ConfigError(
                    f"Invalid IANA timezone for FTP_LIST_TIMEZONE: {list_tz!r}"
                ) from exc
        elif time_source == "list":
            raise ConfigError("FTP_LIST_TIMEZONE is required when FTP_TIME_SOURCE=list")

        remote_dir = os.getenv("FTP_REMOTE_DIR", "/").strip() or "/"
        if not remote_dir.startswith("/"):
            raise ConfigError(
                f"FTP_REMOTE_DIR must be an absolute path starting with '/', got {remote_dir!r}"
            )

        raw_exts = _parse_csv(os.getenv("FTP_ALLOWED_EXTENSIONS", "zip"))
        if not raw_exts:
            raise ConfigError("FTP_ALLOWED_EXTENSIONS cannot be empty")
        allowed_extensions = tuple(
            dict.fromkeys(e.lower() if e.startswith(".") else f".{e.lower()}" for e in raw_exts)
        )
        recursive_dirs = _parse_csv(os.getenv("FTP_RECURSIVE_DIRS", ""))

        raw_protocol = os.getenv("FTP_PROTOCOL", "").strip().lower()
        use_ftps = _parse_bool(os.getenv("FTP_USE_FTPS", "false"), "FTP_USE_FTPS")
        if raw_protocol:
            if raw_protocol not in {"ftp", "ftps", "sftp"}:
                raise ConfigError(
                    f"FTP_PROTOCOL must be one of ftp|ftps|sftp, got {raw_protocol!r}"
                )
            if raw_protocol == "ftp" and use_ftps:
                raise ConfigError("FTP_PROTOCOL=ftp conflicts with FTP_USE_FTPS=true")
            protocol = raw_protocol
            if protocol == "ftps":
                use_ftps = True
            elif protocol == "sftp":
                use_ftps = False
        else:
            protocol = "ftps" if use_ftps else "ftp"

        default_port = "22" if protocol == "sftp" else "21"
        sftp_fp = os.getenv("SFTP_HOST_KEY_FINGERPRINT", "").strip() or None
        sftp_kh = os.getenv("SFTP_KNOWN_HOSTS_FILE", "").strip() or None
        if sftp_kh is not None and not Path(sftp_kh).is_file():
            raise ConfigError(f"SFTP_KNOWN_HOSTS_FILE does not exist or is not a file: {sftp_kh!r}")
        sftp_allow_unknown = _parse_bool(
            os.getenv("SFTP_ALLOW_UNKNOWN_HOST_KEY", "false"),
            "SFTP_ALLOW_UNKNOWN_HOST_KEY",
        )
        raw_post_mtime = os.getenv("FTP_POST_DOWNLOAD_MTIME_CHECK", "auto").strip().lower()
        if raw_post_mtime == "auto":
            post_mtime_check = protocol != "sftp"
        else:
            post_mtime_check = _parse_bool(raw_post_mtime, "FTP_POST_DOWNLOAD_MTIME_CHECK")

        return cls(
            host=host,
            port=_parse_int(
                os.getenv("FTP_PORT", default_port), "FTP_PORT", minimum=1, maximum=65535
            ),
            user=user,
            password=password,
            remote_dir=remote_dir,
            passive=_parse_bool(os.getenv("FTP_PASSIVE", "true"), "FTP_PASSIVE"),
            use_ftps=use_ftps,
            tls_verify=_parse_bool(os.getenv("FTP_TLS_VERIFY", "true"), "FTP_TLS_VERIFY"),
            tls_ca_file=ca_file,
            timeout=_parse_int(os.getenv("FTP_TIMEOUT", "30"), "FTP_TIMEOUT", minimum=1),
            time_source=time_source,
            list_timezone=list_tz,
            clock_offset_seconds=_parse_int(
                os.getenv("FTP_CLOCK_OFFSET_SECONDS", "0"),
                "FTP_CLOCK_OFFSET_SECONDS",
            ),
            warn_file_count=_parse_int(
                os.getenv("FTP_WARN_FILE_COUNT", "5000"),
                "FTP_WARN_FILE_COUNT",
                minimum=1,
            ),
            scan_max_seconds=_parse_int(
                os.getenv("FTP_SCAN_MAX_SECONDS", "120"),
                "FTP_SCAN_MAX_SECONDS",
                minimum=1,
            ),
            clock_offset_auto=_parse_bool(
                os.getenv("FTP_CLOCK_OFFSET_AUTO", "false"),
                "FTP_CLOCK_OFFSET_AUTO",
            ),
            clock_probe_allow_upload=_parse_bool(
                os.getenv("FTP_CLOCK_PROBE_ALLOW_UPLOAD", "false"),
                "FTP_CLOCK_PROBE_ALLOW_UPLOAD",
            ),
            allowed_extensions=allowed_extensions,
            recursive_dirs=recursive_dirs,
            protocol=protocol,
            sftp_host_key_fingerprint=sftp_fp,
            sftp_known_hosts_file=sftp_kh,
            sftp_allow_unknown_host_key=sftp_allow_unknown,
            post_download_mtime_check=post_mtime_check,
        )


@dataclass(frozen=True)
class OrchestratorConfig:
    """Locking, heartbeat, retry, scanning, and ordering settings."""

    max_retries: int
    backoff_base: int
    backoff_cap: int
    lease_timeout_seconds: int
    heartbeat_seconds: int
    heartbeat_fail_limit_seconds: int
    stable_check_seconds: int
    stable_age_seconds: int
    ordering_mode: str
    ordering_key_mode: str = "date_seq"
    dedupe_by_content: bool = True
    network_max_retries: int = 12
    network_backoff_base: int = 120
    network_backoff_cap: int = 3600
    strict_mode_max_block_minutes: int = 60
    network_circuit_failure_threshold: int = 3
    network_circuit_cooldown_seconds: int = 60

    # Load and validate orchestrator settings from environment.
    @classmethod
    def from_env(cls) -> OrchestratorConfig:
        """Load and validate orchestrator settings from environment."""
        max_retries = _parse_int(os.getenv("MAX_RETRIES", "3"), "MAX_RETRIES", minimum=0)
        backoff_base = _parse_int(os.getenv("BACKOFF_BASE", "60"), "BACKOFF_BASE", minimum=1)
        backoff_cap = _parse_int(os.getenv("BACKOFF_CAP", "3600"), "BACKOFF_CAP", minimum=1)
        if backoff_cap < backoff_base:
            raise ConfigError(
                f"BACKOFF_CAP ({backoff_cap}) must be >= BACKOFF_BASE ({backoff_base})"
            )

        lease_timeout = _parse_int(
            os.getenv("LEASE_TIMEOUT_SECONDS", "300"),
            "LEASE_TIMEOUT_SECONDS",
            minimum=3,
        )
        heartbeat_seconds = _parse_int(
            os.getenv("HEARTBEAT_SECONDS", "30"),
            "HEARTBEAT_SECONDS",
            minimum=1,
        )
        heartbeat_fail_limit = _parse_int(
            os.getenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "90"),
            "HEARTBEAT_FAIL_LIMIT_SECONDS",
            minimum=1,
        )

        if lease_timeout < 3 * heartbeat_seconds:
            raise ConfigError(
                f"LEASE_TIMEOUT_SECONDS ({lease_timeout}) must be >= "
                f"3 * HEARTBEAT_SECONDS ({3 * heartbeat_seconds})"
            )
        if not (heartbeat_fail_limit < lease_timeout / 2):
            raise ConfigError(
                f"HEARTBEAT_FAIL_LIMIT_SECONDS ({heartbeat_fail_limit}) must be < "
                f"LEASE_TIMEOUT_SECONDS / 2 ({lease_timeout / 2})"
            )

        stable_check = _parse_int(
            os.getenv("STABLE_CHECK_SECONDS", "5"),
            "STABLE_CHECK_SECONDS",
            minimum=0,
        )
        stable_age = _parse_int(
            os.getenv("STABLE_AGE_SECONDS", "120"),
            "STABLE_AGE_SECONDS",
            minimum=0,
        )

        ordering_mode = os.getenv("ORDERING_MODE", "skip_blocked").strip().lower()
        if ordering_mode not in {"skip_blocked", "strict"}:
            raise ConfigError(
                f"ORDERING_MODE must be 'skip_blocked' or 'strict', got {ordering_mode!r}"
            )

        ordering_key_mode = os.getenv("ORDERING_KEY_MODE", "date_seq").strip().lower()
        if ordering_key_mode not in {"seq", "date_seq", "mtime"}:
            raise ConfigError(
                f"ORDERING_KEY_MODE must be seq|date_seq|mtime, got {ordering_key_mode!r}"
            )

        network_max_retries = _parse_int(
            os.getenv("NETWORK_MAX_RETRIES", "12"), "NETWORK_MAX_RETRIES", minimum=0
        )
        network_backoff_base = _parse_int(
            os.getenv("NETWORK_BACKOFF_BASE", "120"), "NETWORK_BACKOFF_BASE", minimum=1
        )
        network_backoff_cap = _parse_int(
            os.getenv("NETWORK_BACKOFF_CAP", "3600"), "NETWORK_BACKOFF_CAP", minimum=1
        )
        if network_backoff_cap < network_backoff_base:
            raise ConfigError(
                f"NETWORK_BACKOFF_CAP ({network_backoff_cap}) must be >= "
                f"NETWORK_BACKOFF_BASE ({network_backoff_base})"
            )

        network_circuit_failure_threshold = _parse_int(
            os.getenv("NETWORK_CIRCUIT_FAILURE_THRESHOLD", "3"),
            "NETWORK_CIRCUIT_FAILURE_THRESHOLD",
            minimum=1,
        )
        network_circuit_cooldown_seconds = _parse_int(
            os.getenv("NETWORK_CIRCUIT_COOLDOWN_SECONDS", "60"),
            "NETWORK_CIRCUIT_COOLDOWN_SECONDS",
            minimum=0,
        )

        return cls(
            max_retries=max_retries,
            backoff_base=backoff_base,
            backoff_cap=backoff_cap,
            lease_timeout_seconds=lease_timeout,
            heartbeat_seconds=heartbeat_seconds,
            heartbeat_fail_limit_seconds=heartbeat_fail_limit,
            stable_check_seconds=stable_check,
            stable_age_seconds=stable_age,
            ordering_mode=ordering_mode,
            ordering_key_mode=ordering_key_mode,
            dedupe_by_content=_parse_bool(
                os.getenv("DEDUPE_BY_CONTENT", "true"), "DEDUPE_BY_CONTENT"
            ),
            network_max_retries=network_max_retries,
            network_backoff_base=network_backoff_base,
            network_backoff_cap=network_backoff_cap,
            strict_mode_max_block_minutes=_parse_int(
                os.getenv("STRICT_MODE_MAX_BLOCK_MINUTES", "60"),
                "STRICT_MODE_MAX_BLOCK_MINUTES",
                minimum=0,
            ),
            network_circuit_failure_threshold=network_circuit_failure_threshold,
            network_circuit_cooldown_seconds=network_circuit_cooldown_seconds,
        )


ALLOWED_ITEM_TYPES = {"ADD", "XML", "DD", "UPD", "OTHER"}


# Parse csv.
def _parse_csv(value: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in value.split(",") if p.strip())


def _parse_email_list(value: str) -> tuple[str, ...]:
    """Parse comma- or semicolon-separated email addresses cleanly."""
    parts = [p.strip().strip('"').strip("'") for p in re.split(r"[,;]", value) if p.strip()]
    return tuple(p for p in parts if p)


# Parse item types.
def _parse_item_types(value: str, name: str) -> tuple[str, ...]:
    items = tuple(p.strip().upper() for p in value.split(",") if p.strip())
    if not items:
        raise ConfigError(f"{name} cannot be empty")
    invalid = set(items) - ALLOWED_ITEM_TYPES
    if invalid:
        raise ConfigError(f"{name} contains invalid item types: {sorted(invalid)}")
    # Deduplicate preserving order
    return tuple(dict.fromkeys(items))


def _forbidden_system_dirs() -> set[Path]:
    dirs: set[Path] = {
        Path.home().resolve(),
        Path(tempfile.gettempdir()).resolve(),
    }
    for candidate in (
        "/",
        "/bin",
        "/boot",
        "/dev",
        "/etc",
        "/home",
        "/lib",
        "/lib64",
        "/opt",
        "/proc",
        "/root",
        "/run",
        "/sbin",
        "/srv",
        "/sys",
        "/tmp",
        "/usr",
        "/var",
        "C:\\Windows",
        "C:\\Program Files",
        "C:\\Program Files (x86)",
        "C:\\Users",
    ):
        dirs.add(Path(candidate).resolve())
    return dirs


def validate_storage_paths(paths: dict[str, Path]) -> None:
    """Ensure storage directories are distinct, non-nested, and not root/home/system dirs."""
    forbidden = _forbidden_system_dirs()
    resolved_items: list[tuple[str, Path]] = []
    for label, p in paths.items():
        rp = p.resolve()
        if rp == rp.parent or rp in forbidden:
            raise ConfigError(
                f"{label} cannot point to filesystem root, home, or system directory: {rp}"
            )
        resolved_items.append((label, rp))

    for i, (label_a, path_a) in enumerate(resolved_items):
        for label_b, path_b in resolved_items[i + 1 :]:
            if path_a == path_b:
                raise ConfigError(
                    f"{label_a} and {label_b} must not be the same directory: {path_a}"
                )
            if path_a.is_relative_to(path_b) or path_b.is_relative_to(path_a):
                raise ConfigError(
                    f"{label_a} ({path_a}) and {label_b} ({path_b}) must not overlap or nest"
                )


def validate_storage_writable(storage_cfg: StorageConfig) -> None:
    """Verify all configured storage directories can be created and written to at startup."""
    targets = (
        ("STORAGE_DOWNLOAD_DIR", storage_cfg.download_dir),
        ("STORAGE_EXTRACTED_DIR", storage_cfg.extracted_dir),
        ("ARCHIVE_DIR", storage_cfg.archive_dir),
        ("LOG_DIR", storage_cfg.log_dir),
    )
    for label, dir_path in targets:
        try:
            dir_path.mkdir(parents=True, exist_ok=True)
            probe = dir_path / f".write_probe.{os.getpid()}.{uuid.uuid4().hex[:8]}"
            probe.write_bytes(b"ok")
            probe.unlink(missing_ok=True)
        except OSError as exc:
            raise ConfigError(
                f"{label} ({dir_path}) is not writable: {exc}. "
                "Fix directory ownership/permissions (e.g. chown -R 10001:10001 ./storage "
                "for Docker bind mounts) or use a writable named volume."
            ) from exc


@dataclass(frozen=True)
class StorageConfig:
    """Local storage directories and disk headroom."""

    download_dir: Path
    extracted_dir: Path
    archive_dir: Path
    log_dir: Path
    min_free_disk_bytes: int

    # From env.
    @classmethod
    def from_env(cls) -> StorageConfig:
        download_dir = Path(os.getenv("STORAGE_DOWNLOAD_DIR", "./storage/downloads")).resolve()
        extracted_dir = Path(os.getenv("STORAGE_EXTRACTED_DIR", "./storage/extracted")).resolve()
        archive_dir = Path(os.getenv("ARCHIVE_DIR", "./storage/archive")).resolve()
        log_dir = Path(os.getenv("LOG_DIR", "./storage/logs")).resolve()
        validate_storage_paths(
            {
                "STORAGE_DOWNLOAD_DIR": download_dir,
                "STORAGE_EXTRACTED_DIR": extracted_dir,
                "ARCHIVE_DIR": archive_dir,
                "LOG_DIR": log_dir,
            }
        )
        return cls(
            download_dir=download_dir,
            extracted_dir=extracted_dir,
            archive_dir=archive_dir,
            log_dir=log_dir,
            min_free_disk_bytes=_parse_int(
                os.getenv("MIN_FREE_DISK_BYTES", "104857600"),
                "MIN_FREE_DISK_BYTES",
                minimum=0,
            ),
        )


@dataclass(frozen=True)
class ZipValidationConfig:
    """Limits for ZIP_VALIDATE security and size checks."""

    max_file_bytes: int
    max_path_length: int
    max_name_length: int
    max_zip_entries: int
    max_uncompressed_bytes: int
    max_compression_ratio: float
    min_ratio_check_bytes: int

    # From env.
    @classmethod
    def from_env(cls) -> ZipValidationConfig:
        return cls(
            max_file_bytes=_parse_int(
                os.getenv("MAX_FILE_BYTES", "2147483648"), "MAX_FILE_BYTES", minimum=1
            ),
            max_path_length=_parse_int(
                os.getenv("MAX_PATH_LENGTH", "512"), "MAX_PATH_LENGTH", minimum=1
            ),
            max_name_length=_parse_int(
                os.getenv("MAX_NAME_LENGTH", "255"), "MAX_NAME_LENGTH", minimum=1
            ),
            max_zip_entries=_parse_int(
                os.getenv("MAX_ZIP_ENTRIES", "5000"), "MAX_ZIP_ENTRIES", minimum=1
            ),
            max_uncompressed_bytes=_parse_int(
                os.getenv("MAX_UNCOMPRESSED_BYTES", "4294967296"),
                "MAX_UNCOMPRESSED_BYTES",
                minimum=1,
            ),
            max_compression_ratio=_parse_float(
                os.getenv("MAX_COMPRESSION_RATIO", "100.0"),
                "MAX_COMPRESSION_RATIO",
                minimum=1.0,
            ),
            min_ratio_check_bytes=_parse_int(
                os.getenv("MIN_RATIO_CHECK_BYTES", "1048576"),
                "MIN_RATIO_CHECK_BYTES",
                minimum=0,
            ),
        )


@dataclass(frozen=True)
class ComponentConfig:
    """Classifier patterns, component adapters, and item processing rules."""

    dd_file_patterns: tuple[str, ...]
    upd_file_patterns: tuple[str, ...]
    expected_item_types: tuple[str, ...]
    code_updater_adapter: str
    onix_engine_adapter: str
    code_updater_item_types: tuple[str, ...]
    onix_engine_item_types: tuple[str, ...]
    require_items_per_component: bool
    item_timeout_seconds: int
    item_level_resume: bool
    stop_on_item_failure: bool
    allow_partial: bool
    validate_add_upd_xml: bool = False
    dd_file_format: str = "auto"
    cli_adapter_max_output_bytes: int = 1_048_576

    # From env.
    @classmethod
    def from_env(cls) -> ComponentConfig:
        cu_types = _parse_item_types(
            os.getenv("CODE_UPDATER_ITEM_TYPES", "ADD"), "CODE_UPDATER_ITEM_TYPES"
        )
        oe_types = _parse_item_types(
            os.getenv("ONIX_ENGINE_ITEM_TYPES", "XML,DD,UPD"), "ONIX_ENGINE_ITEM_TYPES"
        )
        overlap = set(cu_types) & set(oe_types)
        if overlap:
            raise ConfigError(
                f"CODE_UPDATER_ITEM_TYPES and ONIX_ENGINE_ITEM_TYPES must NOT overlap; "
                f"overlapping types: {sorted(overlap)}"
            )

        expected = _parse_item_types(
            os.getenv("EXPECTED_ITEM_TYPES", "ADD,XML,DD,UPD"), "EXPECTED_ITEM_TYPES"
        )
        cu_adapter = os.getenv(
            "CODE_UPDATER_ADAPTER",
            "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
        ).strip()
        oe_adapter = os.getenv(
            "ONIX_ENGINE_ADAPTER",
            "onix_automation.adapters.stubs.StubOnixEngineAdapter",
        ).strip()
        if not cu_adapter or not oe_adapter:
            raise ConfigError("CODE_UPDATER_ADAPTER and ONIX_ENGINE_ADAPTER are required")

        dd_file_format = os.getenv("DD_FILE_FORMAT", "auto").strip().lower()
        if dd_file_format not in {"auto", "xml", "text"}:
            raise ConfigError(
                f"DD_FILE_FORMAT must be one of auto|xml|text, got {dd_file_format!r}"
            )

        return cls(
            dd_file_patterns=_parse_csv(os.getenv("DD_FILE_PATTERNS", "*.dd,*_dd.xml,*_dd.txt")),
            upd_file_patterns=_parse_csv(
                os.getenv("UPD_FILE_PATTERNS", "*.upd,*_upd.xml,*_upd.txt")
            ),
            expected_item_types=expected,
            code_updater_adapter=cu_adapter,
            onix_engine_adapter=oe_adapter,
            code_updater_item_types=cu_types,
            onix_engine_item_types=oe_types,
            require_items_per_component=_parse_bool(
                os.getenv("REQUIRE_ITEMS_PER_COMPONENT", "false"),
                "REQUIRE_ITEMS_PER_COMPONENT",
            ),
            item_timeout_seconds=_parse_int(
                os.getenv("ITEM_TIMEOUT_SECONDS", "1800"),
                "ITEM_TIMEOUT_SECONDS",
                minimum=1,
            ),
            item_level_resume=_parse_bool(
                os.getenv("ITEM_LEVEL_RESUME", "true"), "ITEM_LEVEL_RESUME"
            ),
            stop_on_item_failure=_parse_bool(
                os.getenv("STOP_ON_ITEM_FAILURE", "true"), "STOP_ON_ITEM_FAILURE"
            ),
            allow_partial=_parse_bool(os.getenv("ALLOW_PARTIAL", "false"), "ALLOW_PARTIAL"),
            validate_add_upd_xml=_parse_bool(
                os.getenv("ONIX_VALIDATE_ADD_UPD_XML", "true"),
                "ONIX_VALIDATE_ADD_UPD_XML",
            ),
            dd_file_format=dd_file_format,
            cli_adapter_max_output_bytes=_parse_int(
                os.getenv("CLI_ADAPTER_MAX_OUTPUT_BYTES", "1048576"),
                "CLI_ADAPTER_MAX_OUTPUT_BYTES",
                minimum=1024,
            ),
        )


def _is_disallowed_webhook_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    return (
        ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_private
        or ip_obj.is_unspecified
        or ip_obj.is_multicast
        or ip_obj.is_reserved
    )


def validate_webhook_url(
    url: str,
    *,
    allow_private: bool = False,
    require_https: bool = False,
) -> str:
    """Validate ALERT_WEBHOOK_URL scheme and reject local/private/metadata targets."""
    parsed = urlsplit(url.strip())
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not parsed.netloc:
        raise ConfigError(f"ALERT_WEBHOOK_URL must be an http:// or https:// URL, got {url!r}")
    if require_https and scheme != "https":
        raise ConfigError(f"ALERT_WEBHOOK_URL must use https:// in production, got {url!r}")

    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise ConfigError(f"ALERT_WEBHOOK_URL is missing a valid hostname: {url!r}")

    if allow_private:
        return url.strip()

    if host in {"localhost", "localhost.localdomain"} or host.endswith((".localhost", ".local")):
        raise ConfigError(
            f"ALERT_WEBHOOK_URL cannot target loopback/local host {host!r} "
            "(set ALERT_WEBHOOK_ALLOW_PRIVATE=true to override)"
        )

    try:
        ip_obj = ipaddress.ip_address(host)
    except ValueError:
        ip_obj = None

    if ip_obj is not None:
        if _is_disallowed_webhook_ip(ip_obj):
            raise ConfigError(
                f"ALERT_WEBHOOK_URL cannot target loopback/link-local/private IP {host!r} "
                "(set ALERT_WEBHOOK_ALLOW_PRIVATE=true to override)"
            )
    else:
        try:
            addr_infos = socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
        except OSError:
            addr_infos = []
        for _fam, _typ, _proto, _canon, sockaddr in addr_infos:
            resolved_ip_raw = str(sockaddr[0]).split("%", 1)[0]
            try:
                resolved_ip = ipaddress.ip_address(resolved_ip_raw)
            except ValueError:
                continue
            if _is_disallowed_webhook_ip(resolved_ip):
                raise ConfigError(
                    f"ALERT_WEBHOOK_URL host {host!r} resolved to disallowed IP {resolved_ip_raw!r}"
                )

    return url.strip()


@dataclass(frozen=True)
class OperationalConfig:
    """Loop, remote post-action, retention, healthcheck, alerting, and logging."""

    max_files_per_run: int
    remote_action: str
    remote_archive_dir: str
    archive_retention_days: int
    event_retention_days: int
    clean_extracted_on_success: bool
    health_max_idle_hours: int
    alert_webhook_url: str | None
    log_level: str
    log_format: str
    cleanup_interval_seconds: int = 86400
    health_max_failed_scans: int = 5
    download_poll_interval_seconds: int = 1800
    require_archive_before_complete: bool = False
    filter_eligible_zip_extensions: bool = False
    eligible_zip_extensions: tuple[str, ...] = (".add.zip", ".upd.zip", ".del.zip")
    content_detect_onix_xml: bool = False
    remote_action_on_skipped: bool = False
    alert_webhook_allow_private: bool = False
    alert_dedupe_retention_days: int = 7

    # From env.
    @classmethod
    def from_env(cls) -> OperationalConfig:
        remote_action = os.getenv("REMOTE_ACTION", "none").strip().lower()
        if remote_action not in {"none", "delete", "move"}:
            raise ConfigError(f"REMOTE_ACTION must be none|delete|move, got {remote_action!r}")
        log_format = os.getenv("LOG_FORMAT", "text").strip().lower()
        if log_format not in {"text", "json"}:
            raise ConfigError(f"LOG_FORMAT must be text|json, got {log_format!r}")

        allow_private_hook = _parse_bool(
            os.getenv("ALERT_WEBHOOK_ALLOW_PRIVATE", "false"),
            "ALERT_WEBHOOK_ALLOW_PRIVATE",
        )
        app_env = os.getenv("APP_ENV", "development").strip().lower()
        webhook = os.getenv("ALERT_WEBHOOK_URL", "").strip() or None
        if webhook is not None:
            webhook = validate_webhook_url(
                webhook,
                allow_private=allow_private_hook,
                require_https=(app_env == "production"),
            )
        log_level = os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO"
        if log_level not in {"DEBUG", "INFO", "WARNING", "WARN", "ERROR", "CRITICAL"}:
            raise ConfigError(
                f"LOG_LEVEL must be DEBUG|INFO|WARNING|ERROR|CRITICAL, got {log_level!r}"
            )
        raw_eligible_exts = _parse_csv(
            os.getenv("ELIGIBLE_ZIP_EXTENSIONS", ".add.zip,.upd.zip,.del.zip")
        )
        eligible_zip_extensions = tuple(
            ext.lower() if ext.startswith(".") else f".{ext.lower()}"
            for ext in raw_eligible_exts
            if ext.strip()
        )
        if not eligible_zip_extensions:
            raise ConfigError("ELIGIBLE_ZIP_EXTENSIONS must contain at least one suffix")
        return cls(
            max_files_per_run=_parse_int(
                os.getenv("MAX_FILES_PER_RUN", "100"), "MAX_FILES_PER_RUN", minimum=1
            ),
            remote_action=remote_action,
            remote_archive_dir=os.getenv("REMOTE_ARCHIVE_DIR", "/archive").strip() or "/archive",
            archive_retention_days=_parse_int(
                os.getenv("ARCHIVE_RETENTION_DAYS", "30"),
                "ARCHIVE_RETENTION_DAYS",
                minimum=0,
            ),
            event_retention_days=_parse_int(
                os.getenv("EVENT_RETENTION_DAYS", "0"),
                "EVENT_RETENTION_DAYS",
                minimum=0,
            ),
            alert_dedupe_retention_days=_parse_int(
                os.getenv("ALERT_DEDUPE_RETENTION_DAYS", "7"),
                "ALERT_DEDUPE_RETENTION_DAYS",
                minimum=0,
            ),
            cleanup_interval_seconds=_parse_int(
                os.getenv("CLEANUP_INTERVAL_SECONDS", "86400"),
                "CLEANUP_INTERVAL_SECONDS",
                minimum=0,
            ),
            health_max_failed_scans=_parse_int(
                os.getenv("HEALTH_MAX_FAILED_SCANS", "5"),
                "HEALTH_MAX_FAILED_SCANS",
                minimum=1,
            ),
            download_poll_interval_seconds=_parse_int(
                os.getenv("DOWNLOAD_POLL_INTERVAL_SECONDS", "1800"),
                "DOWNLOAD_POLL_INTERVAL_SECONDS",
                minimum=1,
            ),
            require_archive_before_complete=_parse_bool(
                os.getenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true"),
                "REQUIRE_ARCHIVE_BEFORE_COMPLETE",
            ),
            clean_extracted_on_success=_parse_bool(
                os.getenv("CLEAN_EXTRACTED_ON_SUCCESS", "true"),
                "CLEAN_EXTRACTED_ON_SUCCESS",
            ),
            health_max_idle_hours=_parse_int(
                os.getenv("HEALTH_MAX_IDLE_HOURS", "24"),
                "HEALTH_MAX_IDLE_HOURS",
                minimum=1,
            ),
            alert_webhook_url=webhook,
            log_level=log_level,
            log_format=log_format,
            filter_eligible_zip_extensions=_parse_bool(
                os.getenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "false"),
                "FILTER_ELIGIBLE_ZIP_EXTENSIONS",
            ),
            eligible_zip_extensions=eligible_zip_extensions,
            content_detect_onix_xml=_parse_bool(
                os.getenv("CONTENT_DETECT_ONIX_XML", "true"),
                "CONTENT_DETECT_ONIX_XML",
            ),
            remote_action_on_skipped=_parse_bool(
                os.getenv("REMOTE_ACTION_ON_SKIPPED", "false"),
                "REMOTE_ACTION_ON_SKIPPED",
            ),
            alert_webhook_allow_private=allow_private_hook,
        )


@dataclass(frozen=True)
class BusinessDbConfig:
    """Optional separate business DB connection config for PythonServiceAdapter."""

    host: str
    port: int
    database: str
    user: str
    password: str
    ssl_ca: str | None = None
    ssl_verify_identity: bool = True
    ssl_allow_insecure: bool = False

    # From env optional.
    @classmethod
    def from_env_optional(cls) -> BusinessDbConfig | None:
        host = os.getenv("BUSINESS_DB_HOST", "").strip()
        if not host:
            return None
        database = os.getenv("BUSINESS_DB_NAME", "").strip()
        user = os.getenv("BUSINESS_DB_USER", "").strip()
        password = os.getenv("BUSINESS_DB_PASSWORD", "")
        if not database or not user or not password:
            raise ConfigError(
                "BUSINESS_DB_NAME, BUSINESS_DB_USER, and BUSINESS_DB_PASSWORD are required "
                "when BUSINESS_DB_HOST is set"
            )
        ssl_ca = os.getenv("BUSINESS_DB_SSL_CA", "").strip() or None
        if ssl_ca is not None and not Path(ssl_ca).is_file():
            raise ConfigError(f"BUSINESS_DB_SSL_CA does not exist or is not a file: {ssl_ca!r}")
        ssl_verify_identity = _parse_bool(
            os.getenv("BUSINESS_DB_SSL_VERIFY_IDENTITY", "true"),
            "BUSINESS_DB_SSL_VERIFY_IDENTITY",
        )
        ssl_allow_insecure = _parse_bool(
            os.getenv("BUSINESS_DB_SSL_ALLOW_INSECURE", "false"),
            "BUSINESS_DB_SSL_ALLOW_INSECURE",
        )
        return cls(
            host=host,
            port=_parse_int(
                os.getenv("BUSINESS_DB_PORT", "3306"),
                "BUSINESS_DB_PORT",
                minimum=1,
                maximum=65535,
            ),
            database=database,
            user=user,
            password=password,
            ssl_ca=ssl_ca,
            ssl_verify_identity=ssl_verify_identity,
            ssl_allow_insecure=ssl_allow_insecure,
        )


_KNOWN_DB_FTP_LEASE_ENV_KEYS = {
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "DB_MIGRATOR_USER",
    "DB_MIGRATOR_PASSWORD",
    "DB_POOL_SIZE",
    "DB_CONNECT_TIMEOUT",
    "DB_LOCK_RETRY_ATTEMPTS",
    "DB_LOCK_RETRY_BASE_SECONDS",
    "DB_ALLOWED_HOST",
    "DB_SSL_CA",
    "DB_SSL_VERIFY_IDENTITY",
    "FTP_PROTOCOL",
    "FTP_HOST",
    "FTP_PORT",
    "FTP_USER",
    "FTP_PASSWORD",
    "FTP_REMOTE_DIR",
    "FTP_PASSIVE",
    "FTP_USE_FTPS",
    "FTP_TLS_VERIFY",
    "FTP_TLS_CA_FILE",
    "SFTP_HOST_KEY_FINGERPRINT",
    "SFTP_KNOWN_HOSTS_FILE",
    "SFTP_ALLOW_UNKNOWN_HOST_KEY",
    "FTP_POST_DOWNLOAD_MTIME_CHECK",
    "FTP_TIMEOUT",
    "FTP_TIME_SOURCE",
    "FTP_LIST_TIMEZONE",
    "FTP_CLOCK_OFFSET_SECONDS",
    "FTP_CLOCK_OFFSET_AUTO",
    "FTP_CLOCK_PROBE_ALLOW_UPLOAD",
    "FTP_ALLOWED_EXTENSIONS",
    "FTP_RECURSIVE_DIRS",
    "FTP_WARN_FILE_COUNT",
    "FTP_SCAN_MAX_SECONDS",
    "FTP_SCAN_TIMES",
    "FTP_SCAN_TIMEZONE",
    "FTP_SCAN_POLL_INTERVAL_SECONDS",
    "FTP_SCAN_MISSED_GRACE_MINUTES",
    "FTP_SCAN_ON_STARTUP",
    "FTP_SCAN_MAX_INTERVAL_SECONDS",
    "LEASE_TIMEOUT_SECONDS",
    "BUSINESS_DB_SSL_CA",
    "BUSINESS_DB_SSL_VERIFY_IDENTITY",
    "BUSINESS_DB_SSL_ALLOW_INSECURE",
    "DB_SSL_ALLOW_INSECURE",
    "ALERT_DEDUPE_RETENTION_DAYS",
}


_SCAN_TIME_RE = re.compile(r"^([01]\d|2[0-3]):([0-5]\d)$")


def parse_scan_times(raw_value: str) -> tuple[str, ...]:
    """Parse and validate exactly 3 unique HH:MM 24-hour scan times."""
    parts = [p.strip() for p in raw_value.split(",") if p.strip()]
    normalized: list[str] = []
    seen: set[str] = set()
    for part in parts:
        if not _SCAN_TIME_RE.match(part):
            raise ConfigError(
                f"Invalid scan time {part!r} in FTP_SCAN_TIMES; expected 24-hour HH:MM"
            )
        parsed = datetime.strptime(part, "%H:%M").strftime("%H:%M")
        if parsed in seen:
            raise ConfigError(
                f"Duplicate scan time {parsed!r} in FTP_SCAN_TIMES; "
                "exactly 3 unique daily scan times are required"
            )
        seen.add(parsed)
        normalized.append(parsed)
    if len(normalized) != 3:
        raise ConfigError(
            f"FTP_SCAN_TIMES must contain exactly 3 unique daily scan times, got {len(normalized)}"
        )
    return tuple(sorted(normalized))


@dataclass(frozen=True)
class ScanScheduleConfig:
    """Three-times-daily scheduled FTP scan configuration."""

    scan_times: tuple[str, ...] = ("10:00", "14:00", "18:00")
    timezone: str = "Asia/Kolkata"
    poll_interval_seconds: int = 10
    missed_scan_grace_minutes: int = 60
    scan_on_startup: bool = False
    max_scan_interval_seconds: int = 0

    @classmethod
    def from_env(cls) -> ScanScheduleConfig:
        """Load and validate scheduled FTP scan settings from environment."""
        raw_times = os.getenv("FTP_SCAN_TIMES", "10:00,14:00,18:00")
        scan_times = parse_scan_times(raw_times)

        tz_name = os.getenv("FTP_SCAN_TIMEZONE", "Asia/Kolkata").strip()
        if not tz_name:
            raise ConfigError("FTP_SCAN_TIMEZONE cannot be empty")
        try:
            ZoneInfo(tz_name)
        except ZoneInfoNotFoundError as exc:
            raise ConfigError(f"Invalid IANA timezone for FTP_SCAN_TIMEZONE: {tz_name!r}") from exc

        poll_interval = _parse_int(
            os.getenv("FTP_SCAN_POLL_INTERVAL_SECONDS", "10"),
            "FTP_SCAN_POLL_INTERVAL_SECONDS",
            minimum=1,
        )
        missed_grace = _parse_int(
            os.getenv("FTP_SCAN_MISSED_GRACE_MINUTES", "60"),
            "FTP_SCAN_MISSED_GRACE_MINUTES",
            minimum=0,
        )
        scan_on_startup = _parse_bool(
            os.getenv("FTP_SCAN_ON_STARTUP", "true"),
            "FTP_SCAN_ON_STARTUP",
        )
        max_scan_interval = _parse_int(
            os.getenv("FTP_SCAN_MAX_INTERVAL_SECONDS", "14400"),
            "FTP_SCAN_MAX_INTERVAL_SECONDS",
            minimum=0,
        )
        return cls(
            scan_times=scan_times,
            timezone=tz_name,
            poll_interval_seconds=poll_interval,
            missed_scan_grace_minutes=missed_grace,
            scan_on_startup=scan_on_startup,
            max_scan_interval_seconds=max_scan_interval,
        )


@dataclass(frozen=True)
class EmailConfig:
    """SMTP and email notification configuration."""

    enabled: bool = False
    test_mode: bool = True
    internal_smtp_server: str = ""
    internal_smtp_port: int = 587
    internal_email_user: str = ""
    internal_email_pass: str = ""
    email_from: str = ""
    email_to: tuple[str, ...] = ()
    email_cc: tuple[str, ...] = ()
    email_bcc: tuple[str, ...] = ()
    smtp_timeout: int = 30
    smtp_use_tls: bool = True
    allowed_sender: str = ""
    allowed_smtp_host: str = ""
    email_no_new_files: str = "daily_summary"

    @classmethod
    def from_env(cls) -> EmailConfig:
        """Load and validate SMTP and email recipient settings from environment."""
        no_new_files_mode = os.getenv("EMAIL_NO_NEW_FILES", "daily_summary").strip().lower()
        if no_new_files_mode not in {"never", "daily_summary", "every_scan"}:
            raise ConfigError(
                "EMAIL_NO_NEW_FILES must be one of never|daily_summary|every_scan, "
                f"got {no_new_files_mode!r}"
            )
        return cls(
            enabled=_parse_bool(os.getenv("EMAIL_ENABLED", "false"), "EMAIL_ENABLED"),
            test_mode=_parse_bool(os.getenv("EMAIL_TEST_MODE", "true"), "EMAIL_TEST_MODE"),
            internal_smtp_server=os.getenv("INTERNAL_SMTP_SERVER", "").strip(),
            internal_smtp_port=_parse_int(
                os.getenv("INTERNAL_SMTP_PORT", "587"),
                "INTERNAL_SMTP_PORT",
                minimum=1,
                maximum=65535,
            ),
            internal_email_user=os.getenv("INTERNAL_EMAIL_USER", "").strip(),
            internal_email_pass=os.getenv("INTERNAL_EMAIL_PASS", ""),
            email_from=os.getenv("EMAIL_FROM", "").strip(),
            email_to=_parse_email_list(os.getenv("EMAIL_TO", "")),
            email_cc=_parse_email_list(os.getenv("EMAIL_CC", "")),
            email_bcc=_parse_email_list(os.getenv("EMAIL_BCC", "")),
            smtp_timeout=_parse_int(os.getenv("SMTP_TIMEOUT", "30"), "SMTP_TIMEOUT", minimum=1),
            smtp_use_tls=_parse_bool(os.getenv("SMTP_USE_TLS", "true"), "SMTP_USE_TLS"),
            allowed_sender=os.getenv("EMAIL_ALLOWED_SENDER", "").strip(),
            allowed_smtp_host=os.getenv("SMTP_ALLOWED_HOST", "").strip(),
            email_no_new_files=no_new_files_mode,
        )


# Warn if any DB_*, FTP_*, or LEASE_* env var is set but unrecognized.
def warn_unknown_env_vars() -> list[str]:
    """Warn if any DB_*, FTP_*, or LEASE_* env var is set but unrecognized."""
    unknown: list[str] = []
    for key in sorted(os.environ):
        if key.startswith(("DB_", "FTP_", "LEASE_")) and key not in _KNOWN_DB_FTP_LEASE_ENV_KEYS:
            unknown.append(key)
            logger.warning("Unknown/possibly misspelled environment variable set: %s", key)
    return unknown


@dataclass(frozen=True)
class AppConfig:
    """Full validated application configuration."""

    db: DbConfig
    ftp: FtpConfig
    orch: OrchestratorConfig
    storage: StorageConfig
    zip_val: ZipValidationConfig
    components: ComponentConfig
    ops: OperationalConfig
    business_db: BusinessDbConfig | None
    scan_schedule: ScanScheduleConfig = field(default_factory=ScanScheduleConfig)
    email: EmailConfig = field(default_factory=EmailConfig)

    # From env.
    @classmethod
    def from_env(cls) -> AppConfig:
        cfg = cls(
            db=DbConfig.from_env(),
            ftp=FtpConfig.from_env(),
            orch=OrchestratorConfig.from_env(),
            storage=StorageConfig.from_env(),
            zip_val=ZipValidationConfig.from_env(),
            components=ComponentConfig.from_env(),
            ops=OperationalConfig.from_env(),
            business_db=BusinessDbConfig.from_env_optional(),
            scan_schedule=ScanScheduleConfig.from_env(),
            email=EmailConfig.from_env(),
        )
        app_env = os.getenv("APP_ENV", "development").strip().lower()
        if app_env not in {"development", "staging", "production", "test"}:
            raise ConfigError(
                f"APP_ENV must be development|staging|production|test, got {app_env!r}"
            )
        warn_unknown_env_vars()
        if app_env == "production":
            validate_production_config(cfg)
        return cfg


_WEAK_PASSWORDS = {
    "root_secret",
    "onix_app_password",
    "onix_secret",
    "password",
    "secret",
}


# Is weak password.
def _is_weak_password(pw: str) -> bool:
    low = pw.strip().lower()
    return len(pw) < 12 or low in _WEAK_PASSWORDS or low.startswith("change_me")


# Enforce production safety invariants.
def validate_production_config(cfg: AppConfig) -> None:
    """Enforce production safety invariants."""
    if os.getenv("ONIX_SKIP_DOTENV", "").strip().lower() in {"1", "true", "yes", "on"}:
        raise ConfigError("ONIX_SKIP_DOTENV cannot be enabled when APP_ENV=production")
    if cfg.db.host.strip().lower() not in {"127.0.0.1", "localhost", "::1", "mysql"}:
        if not cfg.db.ssl_ca:
            if not cfg.db.ssl_allow_insecure:
                raise ConfigError(
                    "DB_SSL_CA is required when APP_ENV=production and DB_HOST is remote "
                    "(or set DB_SSL_ALLOW_INSECURE=true to explicitly opt out)"
                )
        elif not cfg.db.ssl_verify_identity:
            raise ConfigError(
                "DB_SSL_VERIFY_IDENTITY must be true when APP_ENV=production and DB_HOST is remote"
            )
    elif cfg.db.ssl_ca and not cfg.db.ssl_verify_identity:
        raise ConfigError("DB_SSL_VERIFY_IDENTITY must be true when DB_SSL_CA is set in production")
    if cfg.business_db is not None:
        if cfg.business_db.host.strip().lower() not in {"127.0.0.1", "localhost", "::1", "mysql"}:
            if not cfg.business_db.ssl_ca:
                if not cfg.business_db.ssl_allow_insecure:
                    raise ConfigError(
                        "BUSINESS_DB_SSL_CA is required when APP_ENV=production and "
                        "BUSINESS_DB_HOST is remote (or set BUSINESS_DB_SSL_ALLOW_INSECURE=true "
                        "to explicitly opt out)"
                    )
            elif not cfg.business_db.ssl_verify_identity:
                raise ConfigError(
                    "BUSINESS_DB_SSL_VERIFY_IDENTITY must be true when APP_ENV=production and "
                    "BUSINESS_DB_HOST is remote"
                )
        elif cfg.business_db.ssl_ca and not cfg.business_db.ssl_verify_identity:
            raise ConfigError(
                "BUSINESS_DB_SSL_VERIFY_IDENTITY must be true when BUSINESS_DB_SSL_CA is set "
                "in production"
            )
    if cfg.db.user.strip().lower() == "root":
        raise ConfigError(
            "DB_USER='root' is not allowed when APP_ENV=production; "
            "use a least-privilege account such as 'onix_app'"
        )
    if _is_weak_password(cfg.db.password):
        raise ConfigError(
            "DB_PASSWORD is weak or uses a default placeholder; "
            "production requires a strong password (>= 12 chars)"
        )
    if _is_weak_password(cfg.ftp.password):
        raise ConfigError(
            "FTP_PASSWORD is weak or uses a default placeholder; "
            "production requires a strong password (>= 12 chars)"
        )
    if cfg.business_db is not None and _is_weak_password(cfg.business_db.password):
        raise ConfigError(
            "BUSINESS_DB_PASSWORD is weak or uses a default placeholder; "
            "production requires a strong password (>= 12 chars)"
        )
    for label, adapter_path in (
        ("CODE_UPDATER_ADAPTER", cfg.components.code_updater_adapter),
        ("ONIX_ENGINE_ADAPTER", cfg.components.onix_engine_adapter),
    ):
        if (
            "stubs." in adapter_path
            or adapter_path.endswith("StubCodeUpdaterAdapter")
            or (adapter_path.endswith("StubOnixEngineAdapter"))
        ):
            raise ConfigError(
                f"{label}={adapter_path!r} is a stub adapter and cannot be used in production"
            )
        if adapter_path.endswith("DisabledCodeUpdaterAdapter"):
            if label != "CODE_UPDATER_ADAPTER":
                raise ConfigError(
                    f"{label}={adapter_path!r} cannot be used for {label} in production"
                )
            if not cfg.ops.content_detect_onix_xml:
                raise ConfigError(
                    "CODE_UPDATER_ADAPTER=DisabledCodeUpdaterAdapter requires "
                    "CONTENT_DETECT_ONIX_XML=true in production"
                )
    if cfg.ftp.protocol == "sftp":
        if cfg.ftp.sftp_allow_unknown_host_key:
            raise ConfigError("SFTP_ALLOW_UNKNOWN_HOST_KEY must be false in production")
        if not cfg.ftp.sftp_host_key_fingerprint and not cfg.ftp.sftp_known_hosts_file:
            raise ConfigError(
                "SFTP_HOST_KEY_FINGERPRINT or SFTP_KNOWN_HOSTS_FILE is required when "
                "FTP_PROTOCOL=sftp and APP_ENV=production"
            )
    else:
        if not cfg.ftp.use_ftps:
            raise ConfigError("FTP_USE_FTPS must be true when APP_ENV=production")
        if not cfg.ftp.tls_verify:
            raise ConfigError("FTP_TLS_VERIFY must be true when APP_ENV=production")
    if cfg.ops.remote_action == "move" and not cfg.ops.remote_archive_dir:
        raise ConfigError("REMOTE_ARCHIVE_DIR is required when REMOTE_ACTION=move")
    if cfg.ops.remote_action == "delete":
        logger.warning(
            "REMOTE_ACTION=delete is enabled in production; remote FTP files will be deleted "
            "after successful processing"
        )
    if cfg.email.enabled:
        if cfg.email.test_mode:
            raise ConfigError(
                "EMAIL_TEST_MODE must be false when EMAIL_ENABLED=true and APP_ENV=production"
            )
        if not cfg.email.smtp_use_tls:
            raise ConfigError("SMTP_USE_TLS must be true when APP_ENV=production")
        if not cfg.email.internal_smtp_server.strip():
            raise ConfigError("INTERNAL_SMTP_SERVER is required when EMAIL_ENABLED=true")
        if (
            cfg.email.allowed_smtp_host
            and cfg.email.internal_smtp_server.strip().lower()
            != cfg.email.allowed_smtp_host.strip().lower()
        ):
            raise ConfigError(
                "INTERNAL_SMTP_SERVER must match SMTP_ALLOWED_HOST "
                f"({cfg.email.allowed_smtp_host!r})"
            )
        if not cfg.email.internal_email_user.strip():
            raise ConfigError("INTERNAL_EMAIL_USER is required when EMAIL_ENABLED=true")
        if not cfg.email.email_from.strip():
            raise ConfigError("EMAIL_FROM is required when EMAIL_ENABLED=true")
        if cfg.email.allowed_sender:
            allowed_lower = cfg.email.allowed_sender.strip().lower()
            if cfg.email.internal_email_user.strip().lower() != allowed_lower:
                raise ConfigError(
                    "INTERNAL_EMAIL_USER must match EMAIL_ALLOWED_SENDER "
                    f"({cfg.email.allowed_sender!r})"
                )
            if cfg.email.email_from.strip().lower() != allowed_lower:
                raise ConfigError(
                    f"EMAIL_FROM must match EMAIL_ALLOWED_SENDER ({cfg.email.allowed_sender!r})"
                )
        if not cfg.email.internal_email_pass or _is_weak_password(cfg.email.internal_email_pass):
            raise ConfigError(
                "INTERNAL_EMAIL_PASS is missing or weak; production requires a strong password"
            )
        if not (cfg.email.email_to or cfg.email.email_cc or cfg.email.email_bcc):
            raise ConfigError("At least one EMAIL_TO/EMAIL_CC/EMAIL_BCC recipient is required")
    if cfg.ops.alert_webhook_url is None:
        logger.error("ALERT_WEBHOOK_URL is unset in production; HOLD/WORKER_LOST alerts disabled")
    else:
        validate_webhook_url(
            cfg.ops.alert_webhook_url,
            allow_private=cfg.ops.alert_webhook_allow_private,
            require_https=True,
        )


# Load environment variables from a .env file if present.
def load_env(env_file: str | Path | None = None) -> None:
    """Load environment variables from a .env file if present."""
    if os.getenv("ONIX_SKIP_DOTENV", "").strip().lower() in {"1", "true", "yes"}:
        return
    if env_file is not None:
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        load_dotenv(override=False)
