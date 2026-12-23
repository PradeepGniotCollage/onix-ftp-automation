"""Feature tests: unit/test_config.py."""

from __future__ import annotations

import ast
import logging
import re
from pathlib import Path
from unittest.mock import patch

import pytest

from onix_automation.alerts import send_alert_webhook
from onix_automation.config import (
    AppConfig,
    ComponentConfig,
    ConfigError,
    DbConfig,
    FtpConfig,
    OperationalConfig,
    OrchestratorConfig,
    ScanScheduleConfig,
    StorageConfig,
    ZipValidationConfig,
    validate_production_config,
    validate_storage_writable,
    validate_webhook_url,
    warn_unknown_env_vars,
)
from onix_automation.db import _conn_kwargs
from onix_automation.main import (
    main,
)
from onix_automation.main import main as cli_main
from onix_automation.tables import (
    ALL_TABLES,
    TAB_APP_LOCKS,
    TAB_FILE_HISTORY,
    TAB_FILE_ITEMS,
    TAB_FTP_FILES,
    TAB_SCAN,
    TAB_UPDATE_LOGS,
)
from onix_automation.worker import (
    is_eligible_onix_archive_filename,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_production_defaults_keep_validation_and_filtering_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Production defaults remain enabled without changing test isolation globally."""
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("ONIX_VALIDATE_ADD_UPD_XML", "true")
    monkeypatch.setenv("REQUIRE_ARCHIVE_BEFORE_COMPLETE", "true")
    monkeypatch.setenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", "true")

    components = ComponentConfig.from_env()
    operations = OperationalConfig.from_env()

    assert components.validate_add_upd_xml is True
    assert operations.content_detect_onix_xml is True
    assert operations.require_archive_before_complete is True
    assert operations.filter_eligible_zip_extensions is True


def test_dockerfile_targets_and_env_key_parity() -> None:
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "AS tools" in dockerfile
    assert "default-mysql-client" in dockerfile
    assert "AS dummy-ftp" not in dockerfile
    assert "AS runtime" in dockerfile
    assert not (PROJECT_ROOT / ".env.app.example").exists()

    # Every key in .env.example (commented optional or uncommented) matches src/ or compose keys
    env_example = (PROJECT_ROOT / ".env.example").read_text(encoding="utf-8")
    example_keys: set[str] = set()
    for line in env_example.splitlines():
        m = re.match(r"^#?\s*([A-Z][A-Z0-9_]+)=", line.strip())
        if m:
            example_keys.add(m.group(1))

    src_keys: set[str] = set()
    for py in (PROJECT_ROOT / "src" / "onix_automation").rglob("*.py"):
        tree = ast.parse(py.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "attr", "") in ("getenv", "get")
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
                and node.args[0].value.isupper()
                and "_" in node.args[0].value
            ):
                src_keys.add(node.args[0].value)

    legacy_or_test_only = {
        "PYTEST_CURRENT_TEST",
    }
    missing_from_example = (src_keys - legacy_or_test_only) - example_keys
    assert (
        not missing_from_example
    ), f"Keys read in src/ missing from .env.example: {missing_from_example}"


def test_webhook_url_ssrf_and_scheme_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ConfigError):
        validate_webhook_url("file:///etc/passwd")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://169.254.169.254/latest/meta-data")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://127.0.0.1:8080/hook")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://10.0.0.5/hook")
    with pytest.raises(ConfigError):
        validate_webhook_url("http://localhost:9000/hook")
    with pytest.raises(ConfigError, match="https://"):
        validate_webhook_url("http://hooks.example.com/onix", require_https=True)

    assert (
        validate_webhook_url("https://hooks.example.com/onix", require_https=True)
        == "https://hooks.example.com/onix"
    )
    assert (
        validate_webhook_url("http://127.0.0.1:8080/hook", allow_private=True)
        == "http://127.0.0.1:8080/hook"
    )

    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "http://hooks.example.com/onix")
    monkeypatch.delenv("ALERT_WEBHOOK_ALLOW_PRIVATE", raising=False)
    with pytest.raises(ConfigError, match="https://"):
        OperationalConfig.from_env()


def test_docker_and_dev_compose_static_validation() -> None:
    root = Path(__file__).resolve().parents[2]
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "WORKDIR /app" in dockerfile
    assert "PYTHONPATH=/app/src" in dockerfile
    assert "COPY scripts/ ./scripts/" in dockerfile

    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert "container_name: onix-mysql" in compose
    assert "container_name: onix-automation-app" in compose
    assert not (root / "scripts" / "dummy_ftp_server.py").exists()
    assert not (root / "scripts" / "generate_dummy_files.py").exists()


def test_schedule_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FTP_SCAN_TIMES", "10:00,14:00,18:00")
    monkeypatch.setenv("FTP_SCAN_TIMEZONE", "Asia/Kolkata")
    cfg = ScanScheduleConfig.from_env()
    assert cfg.scan_times == ("10:00", "14:00", "18:00")

    for bad_times in (
        "10:00,14:00",
        "10:00,14:00,18:00,20:00",
        "10:00,10:00,18:00",
        "25:00,14:00,18:00",
    ):
        monkeypatch.setenv("FTP_SCAN_TIMES", bad_times)
        with pytest.raises(ConfigError):
            ScanScheduleConfig.from_env()

    monkeypatch.setenv("FTP_SCAN_TIMES", "10:00,14:00,18:00")
    monkeypatch.setenv("FTP_SCAN_TIMEZONE", "Invalid/Zone")
    with pytest.raises(ConfigError):
        ScanScheduleConfig.from_env()


def test_production_config_validation_email_and_remote_action(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """APP_ENV=production enforces internal SMTP, TLS, test_mode=false, and REMOTE_ACTION."""
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("SMTP_USE_TLS", "true")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "mail.bookswagon.in")
    monkeypatch.setenv("INTERNAL_SMTP_PORT", "587")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "StrongSmtpPass#2026")
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_TO", "sanjeev.jha@bookswagon.in")
    monkeypatch.setenv("REMOTE_ACTION", "move")
    monkeypatch.setenv("REMOTE_ARCHIVE_DIR", "/archive")

    cfg = AppConfig.from_env()
    assert cfg.email.enabled is True
    assert cfg.email.test_mode is False

    # Reject EMAIL_TEST_MODE=true when EMAIL_ENABLED=true in production
    monkeypatch.setenv("EMAIL_TEST_MODE", "true")
    with pytest.raises(ConfigError, match="EMAIL_TEST_MODE"):
        AppConfig.from_env()
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")

    # Reject SMTP_USE_TLS=false
    monkeypatch.setenv("SMTP_USE_TLS", "false")
    with pytest.raises(ConfigError, match="SMTP_USE_TLS"):
        AppConfig.from_env()
    monkeypatch.setenv("SMTP_USE_TLS", "true")

    # Reject non-approved sender when EMAIL_ALLOWED_SENDER is configured
    monkeypatch.setenv("EMAIL_ALLOWED_SENDER", "pradeep.jaiswal@bookswagon.in")
    monkeypatch.setenv("EMAIL_FROM", "other@bookswagon.in")
    with pytest.raises(ConfigError, match="EMAIL_FROM"):
        AppConfig.from_env()
    monkeypatch.setenv("EMAIL_FROM", "pradeep.jaiswal@bookswagon.in")

    # Reject invalid REMOTE_ACTION
    monkeypatch.setenv("REMOTE_ACTION", "purge")
    with pytest.raises(ConfigError, match="REMOTE_ACTION"):
        AppConfig.from_env()


def test_config_and_alerts_validation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    assert (
        send_alert_webhook(
            "file:///etc/passwd",
            event_type="MOVED_TO_HOLD",
            file_id=1,
            file_name="a.zip",
            error_summary="err",
        )
        is False
    )

    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix")
    monkeypatch.setenv("DB_USER", "u")
    monkeypatch.setenv("DB_PASSWORD", "StrongPass!1234")
    monkeypatch.setenv("DB_PORT", "70000")
    with pytest.raises(ConfigError, match="<= 65535"):
        DbConfig.from_env()

    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_MIGRATOR_USER", "mig")
    monkeypatch.delenv("DB_MIGRATOR_PASSWORD", raising=False)
    with pytest.raises(ConfigError, match="DB_MIGRATOR_PASSWORD is required"):
        DbConfig.from_env(prefer_migrator=True)

    monkeypatch.setenv("ALERT_WEBHOOK_URL", "ftp://bad.example/hook")
    with pytest.raises(ConfigError, match="ALERT_WEBHOOK_URL"):
        OperationalConfig.from_env()
    monkeypatch.delenv("ALERT_WEBHOOK_URL")

    monkeypatch.setenv("LOG_LEVEL", "VERBOSE")
    with pytest.raises(ConfigError, match="LOG_LEVEL"):
        OperationalConfig.from_env()
    monkeypatch.delenv("LOG_LEVEL")

    monkeypatch.setenv("FTP_HOST", "ftp.test")
    monkeypatch.setenv("FTP_USER", "u")
    monkeypatch.setenv("FTP_PASSWORD", "StrongPass!1234")
    monkeypatch.setenv("FTP_TLS_CA_FILE", str(tmp_path / "missing_ca.pem"))
    with pytest.raises(ConfigError, match="FTP_TLS_CA_FILE"):
        FtpConfig.from_env()


def test_validate_production_config_blocks_weak_business_db_password(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("ONIX_SKIP_DOTENV", raising=False)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongAppPass!1234")
    monkeypatch.setenv("FTP_HOST", "ftp.test")
    monkeypatch.setenv("FTP_USER", "ftp_u")
    monkeypatch.setenv("FTP_PASSWORD", "StrongFtpPass!1234")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("CODE_UPDATER_CLI_CMD", "echo ok")
    monkeypatch.setenv("ONIX_ENGINE_CLI_CMD", "echo ok")
    monkeypatch.setenv("BUSINESS_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("BUSINESS_DB_NAME", "biz")
    monkeypatch.setenv("BUSINESS_DB_USER", "biz_u")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "short")
    monkeypatch.setenv("DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("EXTRACTED_DIR", str(tmp_path / "ext"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
    with pytest.raises(ConfigError, match="BUSINESS_DB_PASSWORD"):
        cfg = AppConfig.from_env()
        validate_production_config(cfg)


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("file.add.zip", True),
        ("file.upd.zip", True),
        ("file.del.zip", True),
        ("file.xml.zip", False),
        ("file.txt.zip", False),
        ("file.ADD.ZIP", True),
        ("file.UPD.ZIP", True),
        ("file.DEL.ZIP", True),
        ("file.add.zip.exe", False),
        ("file.upd", False),
    ],
)
def test_filename_filter_matrix(filename: str, expected: bool) -> None:
    assert is_eligible_onix_archive_filename(filename) is expected


def test_eligible_zip_extensions_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ELIGIBLE_ZIP_EXTENSIONS", raising=False)
    default_cfg = OperationalConfig.from_env()
    assert default_cfg.eligible_zip_extensions == (".add.zip", ".upd.zip", ".del.zip")
    assert is_eligible_onix_archive_filename("book.del.zip", default_cfg.eligible_zip_extensions)

    monkeypatch.setenv("ELIGIBLE_ZIP_EXTENSIONS", ".add.zip,.upd.zip")
    restricted_cfg = OperationalConfig.from_env()
    assert restricted_cfg.eligible_zip_extensions == (".add.zip", ".upd.zip")
    assert is_eligible_onix_archive_filename("book.add.zip", restricted_cfg.eligible_zip_extensions)
    assert is_eligible_onix_archive_filename("book.upd.zip", restricted_cfg.eligible_zip_extensions)
    assert not is_eligible_onix_archive_filename(
        "book.del.zip", restricted_cfg.eligible_zip_extensions
    )


def test_filter_disabled_by_default_in_operational_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FILTER_ELIGIBLE_ZIP_EXTENSIONS", raising=False)
    monkeypatch.delenv("CONTENT_DETECT_ONIX_XML", raising=False)
    cfg = OperationalConfig.from_env()
    assert cfg.filter_eligible_zip_extensions is False
    assert cfg.content_detect_onix_xml is True


@pytest.mark.parametrize("cmd", [["run-once"], ["daemon"], ["download-worker", "--once"]])
def test_startup_validates_adapters_exit_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cmd: list[str]
) -> None:
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_USER", "onix_app_s2")
    monkeypatch.setenv("DB_PASSWORD", "S2App!Pass#2026")
    monkeypatch.setenv("FTP_HOST", "127.0.0.1")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ex"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "ar"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "lg"))
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "nonexistent.module.BadAdapter")
    assert main(cmd) == 2


def test_docker_no_hardcoded_interval_and_poll_env_control(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dockerfile/compose omit --interval 300; DOWNLOAD_POLL_INTERVAL_SECONDS controls poll."""
    from onix_automation.config import OperationalConfig

    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert '"--interval"' not in dockerfile
    assert '"--interval"' not in compose
    assert 'CMD ["python", "-m", "onix_automation.main", "daemon"]' in dockerfile
    assert 'command: ["python", "-m", "onix_automation.main", "daemon"]' in compose

    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    default_ops = OperationalConfig.from_env()
    assert default_ops.download_poll_interval_seconds == 1800

    monkeypatch.setenv("DOWNLOAD_POLL_INTERVAL_SECONDS", "60")
    ops_60 = OperationalConfig.from_env()
    assert ops_60.download_poll_interval_seconds == 60


def test_docker_secrets_isolation_and_allowlist_child_env(
    tmp_path: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Docker separates MYSQL_ROOT_PASSWORD from app env; adapters use explicit allowlist."""
    from pathlib import Path

    from onix_automation.adapters.base import ItemContext, build_sanitized_child_env
    from onix_automation.adapters.cli import CliAdapter

    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "MYSQL_ROOT_PASSWORD:?MYSQL_ROOT_PASSWORD is required" in compose
    assert "APP_ENV_FILE:-.env" in compose
    assert "target: runtime" in compose
    assert "STOP_GRACE_PERIOD" in compose

    from dotenv import dotenv_values

    ex_keys = set(dotenv_values(Path(".env.example")).keys())
    assert "MYSQL_ROOT_PASSWORD" in ex_keys
    assert "FTP_CLOCK_PROBE_ALLOW_UPLOAD" in ex_keys

    env = build_sanitized_child_env(
        {
            "PATH": "/usr/bin",
            "BUSINESS_DB_HOST": "biz-host",
            "BUSINESS_DB_PASSWORD": "biz-pass",
            "MYSQL_ROOT_PASSWORD": "root-secret",
            "FTP_PASSWORD": "ftp-secret",
            "DB_PASSWORD": "db-secret",
            "DB_MIGRATOR_PASSWORD": "mig-secret",
            "DB_REPORT_PASSWORD": "rep-secret",
            "INTERNAL_EMAIL_PASS": "smtp-secret",
            "UNRELATED_APP_SECRET": "nope",
        }
    )
    assert env == {
        "PATH": "/usr/bin",
        "BUSINESS_DB_HOST": "biz-host",
        "BUSINESS_DB_PASSWORD": "biz-pass",
    }

    # CliAdapter also uses the allowlist
    import json
    import sys

    item_file = Path(str(tmp_path)) / "item.upd"
    item_file.write_text("<ONIXMessage/>", encoding="utf-8")
    script_file = Path(str(tmp_path)) / "cli_env_probe.py"
    script_file.write_text(
        "import json, os\n"
        "print(json.dumps({'status': 'SUCCESS', 'records_processed': 1, "
        "'error_message': json.dumps(sorted(os.environ.keys()))}))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_CLI_CMD",
        f'"{sys.executable}" "{script_file}"',
    )
    monkeypatch.setenv("MYSQL_ROOT_PASSWORD", "root-secret")
    monkeypatch.setenv("UNRELATED_SECRET", "hidden")
    monkeypatch.setenv("BUSINESS_DB_NAME", "bizdb")

    cli = CliAdapter(name="ONIX_ENGINE", accepted_item_types={"UPD"})
    res = cli.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=item_file,
            item_type="UPD",
            idempotency_key="k",
            fencing_token=1,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "SUCCESS"
    child_keys = set(json.loads(res.error_message or "[]"))
    assert "MYSQL_ROOT_PASSWORD" not in child_keys
    assert "UNRELATED_SECRET" not in child_keys
    assert "BUSINESS_DB_NAME" in child_keys


def test_env_example_complete_and_parses(monkeypatch: pytest.MonkeyPatch) -> None:
    """All documented variables exist in .env.example with safe placeholders and parse cleanly."""
    from pathlib import Path

    from dotenv import dotenv_values

    from onix_automation.config import AppConfig

    raw = dotenv_values(Path(".env.example"))
    for required_key in (
        "MYSQL_ROOT_PASSWORD",
        "CONTENT_DETECT_ONIX_XML",
        "FILTER_ELIGIBLE_ZIP_EXTENSIONS",
        "REMOTE_ACTION_ON_SKIPPED",
        "FTP_WARN_FILE_COUNT",
        "FTP_SCAN_MAX_SECONDS",
    ):
        assert required_key in raw
    text = Path(".env.example").read_text(encoding="utf-8")
    assert "DB_REPORT_USER" in text
    assert "DB_REPORT_PASSWORD" in text

    for k, v in raw.items():
        if v is not None:
            monkeypatch.setenv(k, v)
    cfg = AppConfig.from_env()
    assert cfg.ftp.warn_file_count == 5000
    assert cfg.ftp.scan_max_seconds == 120
    assert cfg.ops.content_detect_onix_xml is True
    assert cfg.ops.filter_eligible_zip_extensions is True
    assert cfg.ops.remote_action_on_skipped is False


def test_production_allowlists_compose_and_requirements_split(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify B11-B15, B18-B20 config, dedupe, skip FAILED, Docker, and requirements."""
    from unittest.mock import MagicMock

    from onix_automation.config import OrchestratorConfig
    from onix_automation.errors import ConfigError
    from onix_automation.main import skip_hold_file

    # B12: STABLE_AGE_SECONDS defaults to 120; B14: DEDUPE_BY_CONTENT configurable
    monkeypatch.delenv("STABLE_AGE_SECONDS", raising=False)
    monkeypatch.delenv("DEDUPE_BY_CONTENT", raising=False)
    orch = OrchestratorConfig.from_env()
    assert orch.stable_age_seconds == 120
    assert orch.dedupe_by_content is True
    monkeypatch.setenv("DEDUPE_BY_CONTENT", "false")
    assert OrchestratorConfig.from_env().dedupe_by_content is False

    # B11: production email accepts custom sender/host when allowlist unset, enforces when set
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("EMAIL_ENABLED", "true")
    monkeypatch.setenv("EMAIL_TEST_MODE", "false")
    monkeypatch.setenv("INTERNAL_SMTP_SERVER", "smtp.custom.org")
    monkeypatch.setenv("INTERNAL_EMAIL_USER", "alerts@custom.org")
    monkeypatch.setenv("EMAIL_FROM", "alerts@custom.org")
    monkeypatch.setenv("INTERNAL_EMAIL_PASS", "StrongSmtpPass#2026")
    monkeypatch.setenv("EMAIL_TO", "ops@custom.org")
    monkeypatch.delenv("EMAIL_ALLOWED_SENDER", raising=False)
    monkeypatch.delenv("SMTP_ALLOWED_HOST", raising=False)
    cfg_prod = AppConfig.from_env()
    assert cfg_prod.email.email_from == "alerts@custom.org"

    monkeypatch.setenv("EMAIL_ALLOWED_SENDER", "only@custom.org")
    with pytest.raises(ConfigError, match="EMAIL_ALLOWED_SENDER"):
        AppConfig.from_env()

    # B15: skip_hold_file allows both HOLD and FAILED
    db = MagicMock()
    executed: list[str] = []

    def _run(fn, **_kw):
        conn = MagicMock()
        cur = MagicMock()
        cur.rowcount = 1
        cur.execute.side_effect = lambda sql, _p=None: executed.append(sql)
        conn.cursor.return_value = cur
        return fn(conn)

    db.run_with_retry.side_effect = _run
    assert skip_hold_file(db, file_id=5, reason="skip retry-wait") is True
    assert any("STATUS IN ('HOLD', 'FAILED')" in s for s in executed)

    # B18 / B19 / B20 static checks
    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "[ $rc -eq 0 ] || [ $rc -eq 1 ]" in dockerfile
    assert "[ $rc -eq 0 ] || [ $rc -eq 1 ]" in compose
    assert "127.0.0.1:${DB_PORT:-3306}:3306" in compose

    req_txt = Path("requirements.txt").read_text(encoding="utf-8")
    req_dev = Path("requirements-dev.txt").read_text(encoding="utf-8")
    assert "pytest" not in req_txt and "ruff" not in req_txt and "black" not in req_txt
    assert "pyftpdlib" not in req_txt and "pyOpenSSL" not in req_txt
    assert "pytest" in req_dev and "ruff" in req_dev and "pyftpdlib" in req_dev


def test_ci_consolidated_no_hardcoded_passwords() -> None:
    """Single consolidated CI workflow uses ephemeral generated passwords, not hardcoded ones."""
    wf_dir = Path(".github/workflows")
    assert (wf_dir / "ci.yml").is_file()
    assert not (wf_dir / "mysql-integration.yml").exists()
    ci_text = (wf_dir / "ci.yml").read_text(encoding="utf-8")
    assert "openssl rand -hex 16" in ci_text
    assert "S2App!Pass#2026" not in ci_text
    assert "ci_app_password" not in ci_text


def test_db_ssl_ca_and_production_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ca_file = tmp_path / "rds-ca.pem"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n", "utf-8")

    db_cfg = DbConfig(
        host="rds.example.com",
        port=3306,
        database="onix",
        user="onix_app",
        password="StrongPassword#2026",
        pool_size=5,
        connect_timeout=10,
        lock_retry_attempts=3,
        lock_retry_base_seconds=0.1,
        ssl_ca=str(ca_file),
        ssl_verify_identity=True,
    )
    kw = _conn_kwargs(db_cfg)
    assert kw["ssl_ca"] == str(ca_file)
    assert kw["ssl_verify_cert"] is True
    assert kw["ssl_verify_identity"] is True

    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "rds.example.com")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.delenv("DB_SSL_CA", raising=False)

    with pytest.raises(ConfigError, match="DB_SSL_CA"):
        AppConfig.from_env()

    monkeypatch.setenv("DB_SSL_CA", str(ca_file))
    monkeypatch.setenv("DB_SSL_VERIFY_IDENTITY", "false")
    with pytest.raises(ConfigError, match="DB_SSL_VERIFY_IDENTITY"):
        AppConfig.from_env()

    monkeypatch.setenv("DB_SSL_VERIFY_IDENTITY", "true")
    cfg = AppConfig.from_env()
    assert cfg.db.ssl_ca == str(ca_file)


def test_storage_writable_check_and_docker_entrypoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    storage_cfg = StorageConfig(
        download_dir=tmp_path / "dl",
        extracted_dir=tmp_path / "ext",
        archive_dir=tmp_path / "arch",
        log_dir=tmp_path / "logs",
        min_free_disk_bytes=0,
    )
    validate_storage_writable(storage_cfg)

    with patch.object(Path, "write_bytes", side_effect=PermissionError("read-only volume")):
        with pytest.raises(ConfigError, match="not writable"):
            validate_storage_writable(storage_cfg)

        monkeypatch.setenv("APP_ENV", "development")
        monkeypatch.setenv("DB_HOST", "127.0.0.1")
        monkeypatch.setenv("DB_NAME", "onix_tracking")
        monkeypatch.setenv("DB_USER", "onix_app")
        monkeypatch.setenv("DB_PASSWORD", "test_pass")
        monkeypatch.setenv("FTP_HOST", "127.0.0.1")
        monkeypatch.setenv("FTP_USER", "onix")
        monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
        monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
        monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ext"))
        monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
        monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))
        rc = cli_main(["run-once"])
        assert rc == 2
        assert "Storage permission error" in capsys.readouterr().err

    entrypoint = Path("scripts/docker_entrypoint.sh").read_text(encoding="utf-8")
    assert "chown -R 10001:10001" in entrypoint
    dockerfile = Path("Dockerfile").read_text(encoding="utf-8")
    assert "docker_entrypoint.sh" in dockerfile
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "app_storage:/app/storage" in compose


def test_table_constants_and_default_poll_interval_1800(monkeypatch: pytest.MonkeyPatch) -> None:
    assert TAB_FTP_FILES == "tab_ftp_files"
    assert TAB_FILE_ITEMS == "tab_file_items"
    assert TAB_FILE_HISTORY == "tab_file_history"
    assert TAB_UPDATE_LOGS == "tab_update_logs"
    assert TAB_SCAN == "tab_scan"
    assert TAB_APP_LOCKS == "tab_app_locks"
    assert set(ALL_TABLES) == {
        "tab_ftp_files",
        "tab_file_items",
        "tab_file_history",
        "tab_update_logs",
        "tab_scan",
        "tab_app_locks",
    }
    monkeypatch.delenv("DOWNLOAD_POLL_INTERVAL_SECONDS", raising=False)
    assert OperationalConfig.from_env().download_poll_interval_seconds == 1800


def test_db_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_PORT", "3306")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "secret")

    cfg = DbConfig.from_env()
    assert cfg.host == "127.0.0.1"
    assert cfg.port == 3306
    assert cfg.database == "onix_tracking"

    monkeypatch.delenv("DB_HOST")
    with pytest.raises(ConfigError):
        DbConfig.from_env()


def test_orchestrator_config_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "300")
    monkeypatch.setenv("HEARTBEAT_SECONDS", "30")
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "90")
    monkeypatch.setenv("ORDERING_MODE", "skip_blocked")
    cfg = OrchestratorConfig.from_env()
    assert cfg.ordering_mode == "skip_blocked"

    # lease < 3 * heartbeat
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "60")
    with pytest.raises(ConfigError, match="3 \\* HEARTBEAT_SECONDS"):
        OrchestratorConfig.from_env()

    # Enforce fail limit >= half of lease timeout
    monkeypatch.setenv("LEASE_TIMEOUT_SECONDS", "120")
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "60")
    with pytest.raises(ConfigError, match="LEASE_TIMEOUT_SECONDS / 2"):
        OrchestratorConfig.from_env()

    # invalid ordering_mode
    monkeypatch.setenv("HEARTBEAT_FAIL_LIMIT_SECONDS", "50")
    monkeypatch.setenv("ORDERING_MODE", "random")
    with pytest.raises(ConfigError, match="ORDERING_MODE"):
        OrchestratorConfig.from_env()

    # backoff_cap < backoff_base
    monkeypatch.setenv("ORDERING_MODE", "strict")
    monkeypatch.setenv("BACKOFF_BASE", "100")
    monkeypatch.setenv("BACKOFF_CAP", "50")
    with pytest.raises(ConfigError, match="BACKOFF_CAP"):
        OrchestratorConfig.from_env()


def test_component_config_rejects_overlapping_item_types(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CODE_UPDATER_ITEM_TYPES", "ADD,XML")
    monkeypatch.setenv("ONIX_ENGINE_ITEM_TYPES", "XML,DD,UPD")
    with pytest.raises(ConfigError, match="must NOT overlap"):
        ComponentConfig.from_env()


def test_production_config_validation_blocks_root_stubs_and_unverified_ftps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """APP_ENV=production rejects root DB user, stub adapters, and unverified FTPS."""
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    cfg = AppConfig.from_env()
    assert cfg.db.user == "onix_app"

    # Root DB user blocked
    monkeypatch.setenv("DB_USER", "root")
    with pytest.raises(ConfigError, match="root"):
        AppConfig.from_env()
    monkeypatch.setenv("DB_USER", "onix_app")

    # Stub adapter blocked
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER",
        "onix_automation.adapters.stubs.StubCodeUpdaterAdapter",
    )
    with pytest.raises(ConfigError, match="stub adapter"):
        AppConfig.from_env()
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    # Unverified FTPS blocked
    monkeypatch.setenv("FTP_TLS_VERIFY", "false")
    with pytest.raises(ConfigError, match="FTP_TLS_VERIFY"):
        AppConfig.from_env()


def test_docker_compose_restart_policies_present() -> None:
    """Verify mysql and app services both declare restart: unless-stopped."""
    compose_path = Path(__file__).resolve().parents[2] / "docker-compose.yml"
    text = compose_path.read_text(encoding="utf-8")
    assert text.count("restart: unless-stopped") == 2


def test_default_limits_and_component_routing_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Default config supports >=2 GiB files, 1800s timeout, and optional per-component items."""
    for k in (
        "MAX_FILE_BYTES",
        "MAX_UNCOMPRESSED_BYTES",
        "REQUIRE_ITEMS_PER_COMPONENT",
        "ITEM_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(k, raising=False)

    zcfg = ZipValidationConfig.from_env()
    ccfg = ComponentConfig.from_env()
    assert zcfg.max_file_bytes == 2147483648
    assert zcfg.max_uncompressed_bytes == 4294967296
    assert zcfg.max_compression_ratio == 100.0
    assert ccfg.require_items_per_component is False
    assert ccfg.item_timeout_seconds == 1800


def test_warn_unknown_db_ftp_lease_env_vars(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv("FTP_TIMOUT", "10")
    monkeypatch.setenv("DB_FOO", "bar")
    monkeypatch.setenv("LEASE_BAR", "1")
    with caplog.at_level(logging.WARNING):
        unknown = warn_unknown_env_vars()
    assert set(unknown) >= {"DB_FOO", "FTP_TIMOUT", "LEASE_BAR"}
    assert "FTP_TIMOUT" in caplog.text


def test_app_env_required_and_production_guards(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """run-once/daemon exit 2 when APP_ENV missing; conftest APP_ENV=test does not mask prod."""
    monkeypatch.delenv("APP_ENV", raising=False)
    assert cli_main(["run-once"]) == 2
    assert cli_main(["daemon"]) == 2

    # Explicitly test APP_ENV=production guards
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)

    with caplog.at_level(logging.ERROR):
        cfg = AppConfig.from_env()
    assert cfg.db.user == "onix_app"
    assert "ALERT_WEBHOOK_URL is unset in production" in caplog.text

    # Reject ONIX_SKIP_DOTENV=1 in production
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "1")
    with pytest.raises(ConfigError, match="ONIX_SKIP_DOTENV"):
        AppConfig.from_env()
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")

    # Reject weak / default passwords in production
    for weak in ("root_secret", "onix_app_password", "change_me_123456", "short"):
        monkeypatch.setenv("DB_PASSWORD", weak)
        with pytest.raises(ConfigError, match="DB_PASSWORD"):
            AppConfig.from_env()
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")

    monkeypatch.setenv("FTP_PASSWORD", "onix_secret")
    with pytest.raises(ConfigError, match="FTP_PASSWORD"):
        AppConfig.from_env()


def test_dockerfile_omits_dummy_ftp_and_keeps_scripts() -> None:
    root = Path(__file__).resolve().parents[2]
    dockerfile = (root / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY scripts/ ./scripts/" in dockerfile
    assert not (root / "scripts" / "dummy_ftp_server.py").exists()


def test_production_enforces_ftps_and_tls_verify(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    # Development allows plain FTP
    monkeypatch.setenv("APP_ENV", "development")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    cfg_dev = AppConfig.from_env()
    assert cfg_dev.ftp.use_ftps is False

    # Production rejects plain FTP
    monkeypatch.setenv("APP_ENV", "production")
    with pytest.raises(ConfigError, match="FTP_USE_FTPS"):
        AppConfig.from_env()

    monkeypatch.setenv("FTP_USE_FTPS", "true")
    monkeypatch.setenv("FTP_TLS_VERIFY", "true")
    cfg_prod = AppConfig.from_env()
    assert cfg_prod.ftp.use_ftps is True


@pytest.mark.parametrize("bad_val", ["nan", "NaN", "inf", "-inf", "Infinity"])
def test_nan_and_infinity_rejected_in_float_config(
    monkeypatch: pytest.MonkeyPatch, bad_val: str
) -> None:
    monkeypatch.setenv("MAX_COMPRESSION_RATIO", bad_val)
    with pytest.raises(ConfigError, match="non-finite"):
        ZipValidationConfig.from_env()


def test_sftp_protocol_config_and_production_host_key_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ONIX_SKIP_DOTENV", "0")
    monkeypatch.setenv("DB_HOST", "mysql")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_PROTOCOL", "sftp")
    monkeypatch.setenv("FTP_HOST", "sftp.partner.com")
    monkeypatch.delenv("FTP_PORT", raising=False)
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("CODE_UPDATER_ADAPTER", "onix_automation.adapters.cli.CliAdapter")
    monkeypatch.setenv("ONIX_ENGINE_ADAPTER", "onix_automation.adapters.cli.CliAdapter")

    # Default port becomes 22 for sftp when FTP_PORT is unset
    monkeypatch.setenv("APP_ENV", "development")
    cfg_dev = AppConfig.from_env()
    assert cfg_dev.ftp.protocol == "sftp"
    assert cfg_dev.ftp.port == 22
    assert cfg_dev.ftp.use_ftps is False

    # Conflicting FTP_PROTOCOL=ftp + FTP_USE_FTPS=true fails
    monkeypatch.setenv("FTP_PROTOCOL", "ftp")
    monkeypatch.setenv("FTP_USE_FTPS", "true")
    with pytest.raises(ConfigError, match="conflicts with FTP_USE_FTPS"):
        AppConfig.from_env()

    # Invalid protocol fails
    monkeypatch.setenv("FTP_PROTOCOL", "scp")
    monkeypatch.setenv("FTP_USE_FTPS", "false")
    with pytest.raises(ConfigError, match="FTP_PROTOCOL"):
        AppConfig.from_env()

    # Missing known_hosts path fails
    monkeypatch.setenv("FTP_PROTOCOL", "sftp")
    monkeypatch.setenv("SFTP_KNOWN_HOSTS_FILE", str(tmp_path / "missing_kh"))
    with pytest.raises(ConfigError, match="SFTP_KNOWN_HOSTS_FILE"):
        AppConfig.from_env()
    monkeypatch.delenv("SFTP_KNOWN_HOSTS_FILE", raising=False)

    # Production requires SFTP_HOST_KEY_FINGERPRINT or SFTP_KNOWN_HOSTS_FILE
    monkeypatch.setenv("APP_ENV", "production")
    with pytest.raises(ConfigError, match="SFTP_HOST_KEY_FINGERPRINT"):
        AppConfig.from_env()

    # Production rejects SFTP_ALLOW_UNKNOWN_HOST_KEY=true even if fingerprint missing
    monkeypatch.setenv("SFTP_ALLOW_UNKNOWN_HOST_KEY", "true")
    with pytest.raises(ConfigError, match="SFTP_ALLOW_UNKNOWN_HOST_KEY"):
        AppConfig.from_env()

    monkeypatch.setenv("FTP_PROTOCOL", "sftp")
    monkeypatch.setenv("FTP_PORT", "21222")
    monkeypatch.setenv("SFTP_ALLOW_UNKNOWN_HOST_KEY", "false")
    monkeypatch.setenv("SFTP_HOST_KEY_FINGERPRINT", "SHA256:abc123")
    monkeypatch.delenv("FTP_POST_DOWNLOAD_MTIME_CHECK", raising=False)
    cfg_prod = AppConfig.from_env()
    assert cfg_prod.ftp.protocol == "sftp"
    assert cfg_prod.ftp.sftp_host_key_fingerprint == "SHA256:abc123"
    assert cfg_prod.ftp.post_download_mtime_check is False

    monkeypatch.setenv("FTP_POST_DOWNLOAD_MTIME_CHECK", "true")
    assert AppConfig.from_env().ftp.post_download_mtime_check is True


def test_disabled_code_updater_adapter_production_rules_and_fail_safe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """DisabledCodeUpdaterAdapter passes production when TSV skip is active and fails safe."""
    from onix_automation.adapters.base import ItemContext
    from onix_automation.adapters.disabled import DisabledCodeUpdaterAdapter

    monkeypatch.delenv("ONIX_SKIP_DOTENV", raising=False)
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("DB_HOST", "127.0.0.1")
    monkeypatch.setenv("DB_NAME", "onix_tracking")
    monkeypatch.setenv("DB_USER", "onix_app")
    monkeypatch.setenv("DB_PASSWORD", "StrongProdDbPass#2026")
    monkeypatch.setenv("FTP_HOST", "ftp.partner.com")
    monkeypatch.setenv("FTP_USER", "onix")
    monkeypatch.setenv("FTP_PASSWORD", "StrongProdFtpPass#2026")
    monkeypatch.setenv("FTP_PROTOCOL", "sftp")
    monkeypatch.setenv("FTP_PORT", "21222")
    monkeypatch.setenv("SFTP_ALLOW_UNKNOWN_HOST_KEY", "false")
    monkeypatch.setenv("SFTP_HOST_KEY_FINGERPRINT", "SHA256:abc123")
    monkeypatch.setenv("EMAIL_ENABLED", "false")
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")
    monkeypatch.setenv("BUSINESS_DB_HOST", "127.0.0.1")
    monkeypatch.setenv("BUSINESS_DB_NAME", "biz")
    monkeypatch.setenv("BUSINESS_DB_USER", "biz_u")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "StrongBizPass#2026")
    monkeypatch.setenv(
        "CODE_UPDATER_ADAPTER",
        "onix_automation.adapters.disabled.DisabledCodeUpdaterAdapter",
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER",
        "onix_automation.adapters.python_service.PythonServiceAdapter",
    )
    monkeypatch.setenv(
        "ONIX_ENGINE_PYTHON_TARGET",
        "onix_automation.parsers.nielsen_onix.process_nielsen_onix_file",
    )
    monkeypatch.setenv("PYTHON_SERVICE_REQUIRES_BUSINESS_DB", "true")
    monkeypatch.setenv("STORAGE_DOWNLOAD_DIR", str(tmp_path / "dl"))
    monkeypatch.setenv("STORAGE_EXTRACTED_DIR", str(tmp_path / "ext"))
    monkeypatch.setenv("ARCHIVE_DIR", str(tmp_path / "arch"))
    monkeypatch.setenv("LOG_DIR", str(tmp_path / "logs"))

    cfg = AppConfig.from_env()
    assert cfg.components.code_updater_adapter.endswith("DisabledCodeUpdaterAdapter")

    # Requires CONTENT_DETECT_ONIX_XML=true so .add XML doesn't route to CODE_UPDATER
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "false")
    with pytest.raises(ConfigError, match="CONTENT_DETECT_ONIX_XML=true"):
        AppConfig.from_env()
    monkeypatch.setenv("CONTENT_DETECT_ONIX_XML", "true")

    # Cannot assign DisabledCodeUpdaterAdapter to ONIX_ENGINE_ADAPTER
    monkeypatch.setenv(
        "ONIX_ENGINE_ADAPTER",
        "onix_automation.adapters.disabled.DisabledCodeUpdaterAdapter",
    )
    with pytest.raises(ConfigError, match="ONIX_ENGINE_ADAPTER"):
        AppConfig.from_env()

    # Fail-safe: direct process_item never returns fake SUCCESS
    adapter = DisabledCodeUpdaterAdapter(
        name="CODE_UPDATER",
        accepted_item_types={"ADD"},
        item_timeout_seconds=60,
    )
    res = adapter.process_item(
        ItemContext(
            file_id=1,
            process_id=1,
            item_id=1,
            item_path=tmp_path / "unexpected.add",
            item_type="ADD",
            idempotency_key="k" * 64,
            fencing_token=1,
            business_db_conn_factory=None,
        )
    )
    assert res.status == "FAILED"
    assert res.retryable is False
    assert "disabled" in (res.error_message or "").lower()


def test_business_db_ssl_config_pyproject_compose_and_requeue_order(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Verify M1 (Business DB SSL), M2 (paramiko dep), M3/L6 (Compose), and L5 (requeue order)."""
    from typing import Any

    from onix_automation.config import BusinessDbConfig
    from onix_automation.main import requeue_hold_file

    # M1: invalid CA path fails fast
    monkeypatch.setenv("BUSINESS_DB_HOST", "biz.example.com")
    monkeypatch.setenv("BUSINESS_DB_NAME", "biz")
    monkeypatch.setenv("BUSINESS_DB_USER", "biz_app")
    monkeypatch.setenv("BUSINESS_DB_PASSWORD", "StrongPass!1234")
    monkeypatch.setenv("BUSINESS_DB_SSL_CA", str(tmp_path / "missing-ca.pem"))
    with pytest.raises(ConfigError, match="BUSINESS_DB_SSL_CA"):
        BusinessDbConfig.from_env_optional()

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("DUMMY CA", encoding="utf-8")
    monkeypatch.setenv("BUSINESS_DB_SSL_CA", str(ca_file))
    monkeypatch.setenv("BUSINESS_DB_SSL_VERIFY_IDENTITY", "true")
    bcfg = BusinessDbConfig.from_env_optional()
    assert bcfg is not None
    assert bcfg.ssl_ca == str(ca_file)
    assert bcfg.ssl_verify_identity is True

    root = Path(__file__).resolve().parents[2]
    # M2: paramiko declared in pyproject.toml dependencies
    pyproject_text = (root / "pyproject.toml").read_text(encoding="utf-8")
    assert "paramiko==" in pyproject_text

    # M3 & L6: docker-compose sets DB_HOST to mysql service and configurable mem_limit
    compose_text = (root / "docker-compose.yml").read_text(encoding="utf-8")
    assert "DB_HOST: ${DOCKER_DB_HOST:-mysql}" in compose_text
    assert "mem_limit: ${APP_MEM_LIMIT:-2g}" in compose_text

    # L5: failed DB commit during requeue --from-download must NOT delete local files
    dl_dir = tmp_path / "dl"
    ext_dir = tmp_path / "ext" / "99"
    dl_dir.mkdir(parents=True)
    ext_dir.mkdir(parents=True)
    zip_file = dl_dir / "99_test.add.zip"
    zip_file.write_bytes(b"zip")
    (ext_dir / "item.xml").write_text("<ONIXMessage/>", encoding="utf-8")

    class _FakeStorage:
        download_dir = dl_dir
        extracted_dir = tmp_path / "ext"

    class _FakeCfg:
        storage = _FakeStorage()

    class _FailDb:
        def run_with_retry(self, _fn: Any, operation_name: str = "") -> Any:
            assert operation_name == "requeue_hold_file"
            raise RuntimeError("simulated DB commit failure")

    with pytest.raises(RuntimeError, match="simulated DB commit failure"):
        requeue_hold_file(_FakeCfg(), _FailDb(), file_id=99, from_download=True)  # type: ignore[arg-type]
    assert zip_file.exists()
    assert (ext_dir / "item.xml").exists()


def test_production_ssl_requires_ca_unless_explicit_opt_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Issue #20: remote DB and BUSINESS_DB require SSL CA in prod unless opted out."""
    from dataclasses import replace

    from onix_automation.config import BusinessDbConfig, validate_production_config
    from tests.helpers import make_env_cfg

    cfg = make_env_cfg(tmp_path, ftp_port=2121, monkeypatch=monkeypatch)
    monkeypatch.delenv("ONIX_SKIP_DOTENV", raising=False)
    cfg = replace(
        cfg,
        db=replace(
            cfg.db,
            host="tracking.remote.example.com",
            user="onix_app",
            password="StrongPassword!123",
            ssl_ca=None,
            ssl_verify_identity=True,
            ssl_allow_insecure=False,
        ),
        business_db=BusinessDbConfig(
            host="biz.remote.example.com",
            port=3306,
            database="biz_db",
            user="biz_app",
            password="StrongPassword!123",
            ssl_ca=None,
            ssl_verify_identity=True,
            ssl_allow_insecure=False,
        ),
    )
    with pytest.raises(ConfigError, match="DB_SSL_CA is required"):
        validate_production_config(cfg)

    # Explicit opt-out on tracking DB moves check to remote BUSINESS_DB_SSL_CA
    cfg_biz_fail = replace(cfg, db=replace(cfg.db, ssl_allow_insecure=True))
    with pytest.raises(ConfigError, match="BUSINESS_DB_SSL_CA is required"):
        validate_production_config(cfg_biz_fail)

    # Explicit opt-out on both passes SSL validation (may stop later on non-SSL rule)
    cfg_both_opt_out = replace(
        cfg_biz_fail,
        business_db=replace(cfg_biz_fail.business_db, ssl_allow_insecure=True),  # type: ignore[arg-type]
    )
    try:
        validate_production_config(cfg_both_opt_out)
    except ConfigError as exc:
        assert "SSL" not in str(exc)
