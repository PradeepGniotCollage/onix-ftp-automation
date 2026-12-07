"""Validate environment variables and render db/grants.sql safely for provisioning."""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from onix_automation.config import load_env  # noqa: E402
from onix_automation.errors import ConfigError  # noqa: E402

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_]+$")
_FORBIDDEN_PASSWORD_TOKENS = ("CHANGE_ME", "PLACEHOLDER", "EXAMPLE")


# Sql escape literal.
def _sql_escape_literal(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "''")


# Render db/grants.sql after validating required provisioning variables.
def render_grants_sql(template_path: Path, env: dict[str, str] | None = None) -> str:
    """Render db/grants.sql after validating required provisioning variables."""
    source = env if env is not None else dict(os.environ)

    db_name = source.get("DB_NAME", "").strip()
    if not db_name or not _IDENTIFIER_RE.match(db_name):
        raise ConfigError(
            f"DB_NAME must be a valid alphanumeric/underscore identifier, got {db_name!r}"
        )

    allowed_host = source.get("DB_ALLOWED_HOST", "").strip()
    if not allowed_host:
        raise ConfigError(
            "DB_ALLOWED_HOST is required (use a restricted host/subnet such as '10.0.%' in prod)"
        )

    users = {
        "MIGRATOR_USER": source.get("DB_MIGRATOR_USER", "onix_migrator").strip(),
        "APP_USER": source.get("DB_USER", "onix_app").strip(),
        "REPORT_USER": source.get("DB_REPORT_USER", "onix_report").strip(),
    }
    for key, username in users.items():
        if not username or not _IDENTIFIER_RE.match(username):
            raise ConfigError(f"{key} must be a valid identifier, got {username!r}")

    passwords = {
        "MIGRATOR_PASSWORD": source.get("DB_MIGRATOR_PASSWORD", ""),
        "APP_PASSWORD": source.get("DB_PASSWORD", ""),
        "REPORT_PASSWORD": source.get("DB_REPORT_PASSWORD", ""),
    }
    for key, pw in passwords.items():
        if not pw or len(pw) < 8:
            raise ConfigError(f"{key} must be set and at least 8 characters long")
        upper = pw.upper()
        if any(tok in upper for tok in _FORBIDDEN_PASSWORD_TOKENS):
            raise ConfigError(f"{key} contains a forbidden placeholder token")

    replacements = {
        "${DB_NAME}": db_name,
        "${DB_ALLOWED_HOST}": _sql_escape_literal(allowed_host),
        "${MIGRATOR_USER}": users["MIGRATOR_USER"],
        "${MIGRATOR_PASSWORD}": _sql_escape_literal(passwords["MIGRATOR_PASSWORD"]),
        "${APP_USER}": users["APP_USER"],
        "${APP_PASSWORD}": _sql_escape_literal(passwords["APP_PASSWORD"]),
        "${REPORT_USER}": users["REPORT_USER"],
        "${REPORT_PASSWORD}": _sql_escape_literal(passwords["REPORT_PASSWORD"]),
    }

    rendered = template_path.read_text(encoding="utf-8")
    for placeholder, val in replacements.items():
        rendered = rendered.replace(placeholder, val)

    if "${" in rendered:
        raise ConfigError("Unresolved template placeholders remain in rendered grants SQL")
    return rendered


# Main command-line entry point for running this tool.
def main() -> int:
    parser = argparse.ArgumentParser(description="Render db/grants.sql from environment variables.")
    parser.add_argument(
        "--template",
        type=Path,
        default=_PROJECT_ROOT / "db" / "grants.sql",
    )
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()

    load_env()
    sql = render_grants_sql(args.template)
    if args.output is not None:
        args.output.write_text(sql, encoding="utf-8")
    else:
        print(sql)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
