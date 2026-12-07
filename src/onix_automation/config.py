"""Configuration loading for ONIX FTP Automation.

Stage 1 implements FTP, dummy FTP, and storage path settings from environment/.env.
Database, locking, validation, and component settings will be expanded in later stages.
"""

from __future__ import annotations

import logging
import math
import os
from dataclasses import dataclass
from pathlib import Path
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
def _parse_int(value: str, name: str, minimum: int | None = None) -> int:
    try:
        parsed = int(value.strip())
    except ValueError as exc:
        raise ConfigError(f"Invalid integer for {name}: {value!r}") from exc
    if minimum is not None and parsed < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {parsed}")
    return parsed


# Parse port range.
def _parse_port_range(value: str, name: str) -> tuple[int, int]:
    parts = value.strip().split("-")
    if len(parts) != 2:
        raise ConfigError(f"{name} must be '<start>-<end>', got {value!r}")
    start = _parse_int(parts[0], f"{name}.start", minimum=1024)
    end = _parse_int(parts[1], f"{name}.end", minimum=1024)
    if start > end or end > 65535:
        raise ConfigError(f"Invalid port range for {name}: {start}-{end}")
    return start, end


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
    migration_lock_timeout: int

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
        else:
            user = os.getenv("DB_USER", "").strip()
            password = os.getenv("DB_PASSWORD", "")
        if not user:
            raise ConfigError("DB_USER is required")
        if not password:
            raise ConfigError("DB_PASSWORD is required")

        return cls(
            host=host,
            port=_parse_int(os.getenv("DB_PORT", "3306"), "DB_PORT", minimum=1),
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
            migration_lock_timeout=_parse_int(
                os.getenv("MIGRATION_LOCK_TIMEOUT", "30"), "MIGRATION_LOCK_TIMEOUT", minimum=1
            ),
        )


@dataclass(frozen=True)
class FtpConfig:
    """FTP/FTPS client settings loaded from environment."""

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

        return cls(
            host=host,
            port=_parse_int(os.getenv("FTP_PORT", "21"), "FTP_PORT", minimum=1),
            user=user,
            password=password,
            remote_dir=os.getenv("FTP_REMOTE_DIR", "/").strip() or "/",
            passive=_parse_bool(os.getenv("FTP_PASSIVE", "true"), "FTP_PASSIVE"),
            use_ftps=_parse_bool(os.getenv("FTP_USE_FTPS", "false"), "FTP_USE_FTPS"),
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

    # Load and validate Stage 3 orchestrator settings from environment.
    @classmethod
    def from_env(cls) -> OrchestratorConfig:
        """Load and validate Stage 3 orchestrator settings from environment."""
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
            os.getenv("STABLE_AGE_SECONDS", "10"),
            "STABLE_AGE_SECONDS",
            minimum=0,
        )

        ordering_mode = os.getenv("ORDERING_MODE", "skip_blocked").strip().lower()
        if ordering_mode not in {"skip_blocked", "strict"}:
            raise ConfigError(
                f"ORDERING_MODE must be 'skip_blocked' or 'strict', got {ordering_mode!r}"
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
        )


ALLOWED_ITEM_TYPES = {"ADD", "XML", "DD", "UPD", "OTHER"}


# Parse csv.
def _parse_csv(value: str) -> tuple[str, ...]:
    return tuple(p.strip() for p in value.split(",") if p.strip())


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
        return cls(
            download_dir=Path(os.getenv("STORAGE_DOWNLOAD_DIR", "./storage/downloads")).resolve(),
            extracted_dir=Path(os.getenv("STORAGE_EXTRACTED_DIR", "./storage/extracted")).resolve(),
            archive_dir=Path(os.getenv("ARCHIVE_DIR", "./storage/archive")).resolve(),
            log_dir=Path(os.getenv("LOG_DIR", "./storage/logs")).resolve(),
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
        )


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

    # From env.
    @classmethod
    def from_env(cls) -> OperationalConfig:
        remote_action = os.getenv("REMOTE_ACTION", "none").strip().lower()
        if remote_action not in {"none", "delete", "move"}:
            raise ConfigError(f"REMOTE_ACTION must be none|delete|move, got {remote_action!r}")
        log_format = os.getenv("LOG_FORMAT", "text").strip().lower()
        if log_format not in {"text", "json"}:
            raise ConfigError(f"LOG_FORMAT must be text|json, got {log_format!r}")

        webhook = os.getenv("ALERT_WEBHOOK_URL", "").strip() or None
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
            log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper() or "INFO",
            log_format=log_format,
        )


@dataclass(frozen=True)
class BusinessDbConfig:
    """Optional separate business DB connection config for PythonServiceAdapter."""

    host: str
    port: int
    database: str
    user: str
    password: str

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
        return cls(
            host=host,
            port=_parse_int(os.getenv("BUSINESS_DB_PORT", "3306"), "BUSINESS_DB_PORT", minimum=1),
            database=database,
            user=user,
            password=password,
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
    "DB_MIGRATION_LOCK_TIMEOUT",
    "DB_ALLOWED_HOST",
    "FTP_HOST",
    "FTP_PORT",
    "FTP_USER",
    "FTP_PASSWORD",
    "FTP_REMOTE_DIR",
    "FTP_PASSIVE",
    "FTP_USE_FTPS",
    "FTP_TLS_VERIFY",
    "FTP_TLS_CA_FILE",
    "FTP_TIMEOUT",
    "FTP_TIME_SOURCE",
    "FTP_LIST_TIMEZONE",
    "FTP_CLOCK_OFFSET_SECONDS",
    "FTP_WARN_FILE_COUNT",
    "FTP_SCAN_MAX_SECONDS",
    "LEASE_TIMEOUT_SECONDS",
}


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
    if not cfg.ftp.use_ftps:
        raise ConfigError("FTP_USE_FTPS must be true when APP_ENV=production")
    if not cfg.ftp.tls_verify:
        raise ConfigError("FTP_TLS_VERIFY must be true when APP_ENV=production")
    if cfg.ops.alert_webhook_url is None:
        logger.error("ALERT_WEBHOOK_URL is unset in production; HOLD/WORKER_LOST alerts disabled")


@dataclass(frozen=True)
class DummyFtpConfig:
    """Dummy pyftpdlib server settings loaded from environment."""

    host: str
    port: int
    user: str
    password: str
    root_dir: Path
    remote_dir: str
    passive_ports: tuple[int, int]
    use_ftps: bool
    cert_file: Path
    key_file: Path

    # Load dummy FTP server settings from environment variables.
    @classmethod
    def from_env(cls) -> DummyFtpConfig:
        """Load dummy FTP server settings from environment variables."""
        user = os.getenv("FTP_USER", "onix").strip()
        password = os.getenv("FTP_PASSWORD", "onix_secret")
        if not user or not password:
            raise ConfigError("FTP_USER and FTP_PASSWORD are required for dummy FTP server")

        return cls(
            host=os.getenv("DUMMY_FTP_HOST", "0.0.0.0").strip() or "0.0.0.0",
            port=_parse_int(os.getenv("DUMMY_FTP_PORT", "2121"), "DUMMY_FTP_PORT", minimum=1),
            user=user,
            password=password,
            root_dir=Path(os.getenv("DUMMY_FTP_ROOT", "./storage/ftp_root")).resolve(),
            remote_dir=os.getenv("FTP_REMOTE_DIR", "/incoming").strip() or "/incoming",
            passive_ports=_parse_port_range(
                os.getenv("DUMMY_FTP_PASSIVE_PORTS", "30000-30009"),
                "DUMMY_FTP_PASSIVE_PORTS",
            ),
            use_ftps=_parse_bool(os.getenv("FTP_USE_FTPS", "false"), "FTP_USE_FTPS"),
            cert_file=Path(
                os.getenv("DUMMY_FTP_CERT_FILE", "./storage/certs/ftp_cert.pem")
            ).resolve(),
            key_file=Path(os.getenv("DUMMY_FTP_KEY_FILE", "./storage/certs/ftp_key.pem")).resolve(),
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
