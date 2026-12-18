# Changelog

All notable changes to `onix-ftp-automation` are documented in this file.

## Unreleased (Schema & Hardening Release)

### Fixed
- **Schema Rollback Roundtrip (F1)**: `scripts/upgrade_schema.py --rollback` recreates legacy `schema_migrations` with real V001..V003 LF SHA-256 checksums, and added `--legacy-no-migrations-table` structural precheck fallback for re-upgrades.
- **Docker Multi-Stage Tooling (F2 / F8)**: Added `tools` stage (`default-mysql-client` for `mysqldump`), `dummy-ftp` stage (`requirements-dev.txt`), slim default `runtime` stage, and configurable `STOP_GRACE_PERIOD`.
- **Naming Unification & Scan Counters (F3 / F13 / V005)**: Fixed `tab_fto_files` -> `tab_ftp_files` (`TAB_FTP_FILES`), unified `FILE_STATUS='SCHEDULED'`, renamed `tab_scan.QUEUED` -> `SCHEDULED_COUNT`, removed redundant `tab_scan.COMPLETED` (derived from `tab_ftp_files`), leaving 6 tables and 74 `UPPER_SNAKE_CASE` columns.
- **FTP Clock Probe Safety (F4)**: Gated temporary probe upload fallback behind `FTP_CLOCK_PROBE_ALLOW_UPLOAD=false` (default `false`).
- **Persistent Alert Deduplication (F5)**: Added DB-backed daily dedupe in `tab_scan` (`NOTIF_TYPE='ALERT_DEDUPE'`) for persistent stray/skew/listing alerts across restarts.
- **Webhook SSRF Guard (F6)**: `validate_webhook_url` enforces `http/https` (`https` required in `APP_ENV=production`) and rejects loopback, link-local (`169.254.0.0/16`), and private IPs unless `ALERT_WEBHOOK_ALLOW_PRIVATE=true`.
- **CLI Adapter Bounded Output & Abort (F7 / F8)**: Capped `CliAdapter` stdout/stderr at `CLI_ADAPTER_MAX_OUTPUT_BYTES` (default `1 MiB`), killing overflowing process groups; `PythonServiceAdapter.abort_active()` terminates child processes cleanly on `SIGTERM` without incrementing `RETRIES`.
- **Healthcheck Startup Grace (F9)**: Warns on `daemon_loop_never_started` when `LAST_LOOP_AT IS NULL` past the 120s grace period alongside existing file/scan rows.
- **Strict Ordering Block Timeout (F10)**: Auto-promotes stalled `FAILED` head files past `STRICT_MODE_MAX_BLOCK_MINUTES` (default `60`) to `HOLD` with `[STRICT_BLOCK_TIMEOUT]` so strict queues advance.
- **Single Env Template (F12)**: Consolidated `.env.app.example` into `.env.example` with env-key parity test coverage.

### Changed
- **Schema Refactor & File Scheduler**: Renamed application tables to `tab_*` with `UPPER_SNAKE_CASE` columns (`tables.py`), replaced runtime migrations with explicit `init-db` on empty DBs, renamed `queue.py` -> `file_scheduler.py` (`QUEUED` -> `SCHEDULED`), and moved historical migrations (`V001..V003`) & baselines to `db/legacy/`.
- **Packages & Tooling**: Isolated runtime dependencies (`requirements.txt`, bumped `python-dotenv==1.2.2`, zero `pip-audit` advisories), moved test/FTP tools (`pytest`, `pytest-cov`, `ruff`, `vulture`, `pyftpdlib`, `pyOpenSSL`) to `requirements-dev.txt`, standardized on Python 3.12+ and `ruff format` (removed `black`).
- **Code & Test Suite Cleanup**: Removed dead code (`MigrationError`, `migration_lock_timeout`, `DatabaseManager.ping`, unused XML stream helpers, write-only `total_entries_seen`), moved test-only helpers to `tests/helpers.py`, removed 1 exact AST duplicate test (`test_content_detect_defaults`), and reorganized tests into `tests/unit/`, `tests/integration/`, and `tests/e2e/`.
