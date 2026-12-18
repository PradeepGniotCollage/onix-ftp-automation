# ONIX FTP Automation

Production-grade ONIX FTP Automation service in **Python 3.12+** and **MySQL 8.0.16+** (`InnoDB`, `utf8mb4`, plain SQL with `mysql-connector-python`, zero ORM).

See also: [Operations & Runbook](docs/OPERATIONS.md) | [Changelog](CHANGELOG.md)

---

## 1. Architecture & Process State Diagrams

```mermaid
flowchart LR
    FTP["FTP / FTPS Server"] -->|"MLSD / MDTM / LIST (UTC)"| SCAN["Scanner (2-pass stability)"]
    SCAN -->|"INSERT IGNORE DEDUPE_KEY"| REG[("MySQL 8 Tracking DB")]
    LOCK["LockManager + HeartbeatThread (dedicated conn)"] <-->|"ONIX_GLOBAL_LOCK + FENCE_TOKEN"| REG
    LOCK -->|"1 file at a time"| PIPE["6-Step Pipeline"]
    subgraph PIPE["Pipeline Steps (Fenced)"]
        S1["1. DOWNLOAD"] --> S2["2. ZIP_VALIDATE"]
        S2 --> S3["3. EXTRACT (.staging -> .old swap)"]
        S3 --> S4["4. CODE_UPDATER"]
        S4 --> S5["5. ONIX_ENGINE"]
        S5 --> S6["6. VERIFY"]
    end
    S4 -->|"ItemContext + idempotency_key"| PARSER["Existing External Parser (Python / CLI)"]
    S5 -->|"ItemContext + idempotency_key"| PARSER
    PARSER -->|"Idempotent writes"| BIZ[("Business DB (isolated)")]
```

```mermaid
stateDiagram-v2
    [*] --> SCHEDULED: Scanner registers stable ZIP
    SCHEDULED --> RUNNING: LockManager acquires ONIX_GLOBAL_LOCK
    RUNNING --> COMPLETED: All 6 steps & VERIFY succeed
    RUNNING --> SKIPPED: SUPERSEDED or DUPLICATE_SKIPPED
    RUNNING --> FAILED: Retryable error / SIGTERM / WORKER_LOST
    FAILED --> RUNNING: RETRY_AT <= UTC_TIMESTAMP() & proc retries <= MAX_RETRIES
    RUNNING --> HOLD: NonRetryableError or retries exhausted
    HOLD --> SCHEDULED: Operator CLI requeue
    HOLD --> SKIPPED: Operator CLI skip
```

---

## 2. Quickstart (Local & Docker Compose)

### Docker Compose (Multi-Stage Targets)
`Dockerfile` builds three targets (`tools`, `dummy-ftp`, and default `runtime` slim image without dev packages or `mysqldump`):

```bash
cp .env.example .env
docker compose up -d --build
docker compose exec app python -m onix_automation.main init-db
docker compose exec app python scripts/generate_dummy_files.py --clean
docker compose exec app python -m onix_automation.main run-once
```

To build the DBA tools image (includes `default-mysql-client` / `mysqldump` for backups and schema upgrades):

```bash
docker build --target tools -t onix-automation-tools .
```

### Local Python 3.12+
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt      # runtime-only dependencies
# For dev/tests/dummy-ftp: pip install -r requirements-dev.txt
cp .env.example .env
python scripts/generate_dummy_files.py --clean
python scripts/dummy_ftp_server.py
```

In a second terminal (with MySQL 8 running):
```bash
python -m onix_automation.main init-db
python -m onix_automation.main run-once
python -m onix_automation.main status
```

---

## 3. Swapping Dummy FTP to Real FTP / FTPS

Update `.env` (never hardcode credentials):
- `FTP_HOST`, `FTP_PORT`, `FTP_USER`, `FTP_PASSWORD`, `FTP_REMOTE_DIR`
- `FTP_PASSIVE=true`
- **FTPS**: set `FTP_USE_FTPS=true`. Keep `FTP_TLS_VERIFY=true` in production (optionally set `FTP_TLS_CA_FILE=/path/to/ca.pem`). Only set `FTP_TLS_VERIFY=false` for self-signed dev servers.
- **Remote Timestamp & Clock Skew Handling (`FTP_TIME_SOURCE`)**:
  - `auto` (default): prefers `MLSD` (`modify` fact, UTC), falls back to `NLST` + `MDTM` (UTC), and falls back to `LIST` only if `MDTM` is unavailable.
  - `FTP_LIST_TIMEZONE`: IANA timezone (e.g. `America/New_York`) **required** if `LIST` parsing is used (logs a warning; fails fast if unset).
  - `FTP_CLOCK_OFFSET_AUTO=false` and `FTP_CLOCK_PROBE_ALLOW_UPLOAD=false` (safe defaults). Keep probe upload disabled unless the vendor explicitly grants temporary write permission for a `.clock_probe` file when `TIME` / `MDTM` cannot determine clock offset; without `FTP_CLOCK_PROBE_ALLOW_UPLOAD=true`, only `TIME`/`MDTM` are probed and a skew warning alert is sent if clock offset cannot be verified.
  - All remote mtimes are normalized to UTC and truncated to whole seconds before storage and `DEDUPE_KEY` hashing. Re-uploading a file with a new size or mtime generates a new `DEDUPE_KEY` and is registered as a new file.

---

## 4. Plugging In the Existing Parser & Item-Type Mapping

Configure `CODE_UPDATER_ADAPTER` and `ONIX_ENGINE_ADAPTER` in `.env`:

1. **Stubs (dev/test only)**:
   - `onix_automation.adapters.stubs.StubCodeUpdaterAdapter`
   - `onix_automation.adapters.stubs.StubOnixEngineAdapter`
2. **Python Service (`onix_automation.adapters.python_service.PythonServiceAdapter`)**:
   - Set `CODE_UPDATER_PYTHON_TARGET=pkg.mod.func` / `ONIX_ENGINE_PYTHON_TARGET=pkg.mod.func`.
   - Runs in an isolated `multiprocessing` (`spawn`) child process so `ITEM_TIMEOUT_SECONDS` and `SIGTERM` cooperative abort can terminate it.
   - If the parser needs business DB access, configure `BUSINESS_DB_HOST`, `BUSINESS_DB_PORT`, `BUSINESS_DB_NAME`, `BUSINESS_DB_USER`, `BUSINESS_DB_PASSWORD` (connections are created inside the child process, never shared across processes) and set `PYTHON_SERVICE_REQUIRES_BUSINESS_DB=true`.
   - **Timeout limitation**: If your existing Python library cannot run inside a `spawn` subprocess, hard timeouts are not guaranteed because Python threads cannot be forcibly killed.
3. **CLI Subprocess (`onix_automation.adapters.cli.CliAdapter`)**:
   - Set `CODE_UPDATER_CLI_CMD=/path/to/parser --flag` / `ONIX_ENGINE_CLI_CMD=...`.
   - Kills the entire process group on `ITEM_TIMEOUT_SECONDS`, self-fence, or stdout/stderr overflow beyond `CLI_ADAPTER_MAX_OUTPUT_BYTES` (default `1048576` bytes).
   - Expects exit code `0` and JSON on stdout: `{"status": "SUCCESS|FAILED|PARTIAL", "counts": [...], "records_processed": 10, "error_message": null}`.

**Item-Type Mapping (`classify_item`)**:
- `.add` -> `ADD`, `.xml` / `.onix` -> `XML`, `DD_FILE_PATTERNS` -> `DD`, `UPD_FILE_PATTERNS` -> `UPD`, else `OTHER`.
- `CODE_UPDATER_ITEM_TYPES` (default `ADD`) and `ONIX_ENGINE_ITEM_TYPES` (default `XML,DD,UPD`) **must not overlap** (validated at startup).

---

## 5. File Scheduling (`file_scheduler.py`) & `ORDERING_MODE`

`src/onix_automation/file_scheduler.py` selects pending `SCHEDULED` or retry-due `FAILED` rows from `tab_ftp_files` using `FOR UPDATE SKIP LOCKED`:

- `skip_blocked` (default): `HOLD` or retry-waiting `FAILED` files do not block newer `SCHEDULED` files. Best when daily ONIX batches are independent.
- `strict`: Processes files strictly in `ORDERING_KEY_MODE` order (`date_seq` default, `seq`, or `mtime`, with `ADD` before `UPD` inside matching groups). While a head file is `FAILED` or `HOLD`, newer files wait; after `STRICT_MODE_MAX_BLOCK_MINUTES` (default `60`), a permanently stalled head `FAILED` file is automatically promoted to `HOLD` with `[STRICT_BLOCK_TIMEOUT]` so the queue can advance (alert sent).

### 5.1 Scheduled 3x Daily FTP Scanning & Internal SMTP Notifications
- **Scheduled Scanner (`daemon`)**: Executes FTP discovery, two-pass stability checks, sequence sorting, and registration on daily slots configured via `FTP_SCAN_TIMES` (default `10:00,14:00,18:00`) in `FTP_SCAN_TIMEZONE` (default `Asia/Kolkata`). Slot state and deduped alert tracking are stored in `tab_scan`; `GET_LOCK` fails closed if DB locking fails. Failed scan slots retry with exponential backoff up to 6 attempts.
- **Email & Webhook Alerts**: Uses **Internal SMTP only** (`SMTP_ALLOWED_HOST` / `EMAIL_ALLOWED_SENDER` env allowlists) with `STARTTLS` + `ssl.create_default_context()`. In `APP_ENV=production`, `EMAIL_ENABLED=true` requires `EMAIL_TEST_MODE=false`, `SMTP_USE_TLS=true`, and `ALERT_WEBHOOK_URL` (if set) must use `https://` and non-private IPs (override only with `ALERT_WEBHOOK_ALLOW_PRIVATE=true`). Alert deduplication state persists across restarts in `tab_scan` (`NOTIF_TYPE='ALERT_DEDUPE'`).

---

## 6. Idempotency & Fencing Limitations

- **Parser Idempotency Requirement**: Every `ItemContext` includes a deterministic `idempotency_key` (`SHA-256(source_zip_checksum | item_path_hash | item_content_checksum | component_name)`) and `fencing_token`. The existing parser **must** be idempotent because retries or item-level resume may re-deliver an item.
- **Tracking-DB Fencing Limitation**: `LockManager` and `HeartbeatThread` fence all writes to the tracking DB (`onix_tracking`), and self-fencing terminates the local child process group after `HEARTBEAT_FAIL_LIMIT_SECONDS`. Tracking-DB fencing cannot abort an already in-flight write in an external business DB, so business-DB idempotency is mandatory.

---

## 7. Tracking Schema, Least-Privilege Users & Initialization

[`db/schema/schema.sql`](db/schema/schema.sql) defines the canonical **6-table, 74-column** `UPPER_SNAKE_CASE` InnoDB schema (`utf8mb4`):

| Table | Columns | Purpose |
|---|---:|---|
| `tab_scan` | 13 | Scheduled scan slots, outage retries, notification & alert-dedupe state |
| `tab_ftp_files` | 20 | Registered remote ZIPs (`SCHEDULED` / `RUNNING` / `FAILED` / `HOLD` / `COMPLETED` / `SKIPPED`), sequencing, retries |
| `tab_file_history` | 12 | Immutable step attempts and lifecycle events (`RUN_ID`, timing, messages) |
| `tab_file_items` | 11 | Extracted items and artifact byte sizes (`SOURCE_ZIP`, `EXTRACTED_XML`, `LOG`, `REPORT`) |
| `tab_update_logs` | 9 | Component target-table counts (`INSERTED`, `UPDATED`, `SKIPPED`) linked via `HISTORY_ID` / `ITEM_ID` |
| `tab_app_locks` | 9 | `ONIX_GLOBAL_LOCK` row (`PK = LOCK_NAME`), `FENCE_TOKEN`, `HEARTBEAT_AT`, `LAST_LOOP_AT` |

On an empty database, initialize explicitly via:

```bash
python -m onix_automation.main init-db
```

`init-db` refuses to modify any non-empty database, and normal application startup (`daemon` / `run-once`) never runs DDL. Legacy V001..V003 snapshots and upgrade scripts live in `db/legacy/` and `db/upgrade/` (see [Operations & Runbook](docs/OPERATIONS.md)).

```mermaid
erDiagram
    tab_scan ||--o{ tab_ftp_files : "discovers"
    tab_scan ||--o{ tab_file_history : "logs"
    tab_ftp_files ||--o{ tab_file_history : "tracks"
    tab_ftp_files ||--o{ tab_file_items : "contains"
    tab_ftp_files ||--o{ tab_app_locks : "locked_by"
    tab_file_history ||--o{ tab_update_logs : "records"
    tab_file_items ||--o{ tab_update_logs : "updates"
```

Provision least-privilege users with [`db/grants.sql`](db/grants.sql) and [`scripts/render_grants.py`](scripts/render_grants.py):
- `onix_migrator`: schema management (`init-db` and controlled upgrades) on `${DB_NAME}.*`.
- `onix_app`: runtime DML (`SELECT, INSERT, UPDATE, DELETE`) on `${DB_NAME}.*` only.
- `onix_report`: `SELECT` only on `${DB_NAME}.*`.
- Restrict `DB_ALLOWED_HOST` (e.g. `10.0.%`) in production.

---

## 8. Key Environment Settings & Operational Scripts

- **Polling & Stability Defaults**: `DOWNLOAD_POLL_INTERVAL_SECONDS=1800` (30 min worker poll when idle; immediately wakes on new scan registrations or due `RETRY_AT` window), `MAX_RETRIES=3` (1 initial + 3 retries), `REMOTE_ACTION=none` (strictly read-only FTP unless explicitly configured), `STABLE_AGE_SECONDS=120` (recommend vendors upload `.part` files and atomically rename to `.zip`), `ITEM_TIMEOUT_SECONDS=1800`, `STOP_GRACE_PERIOD=120s` (ensure `STOP_GRACE_PERIOD` >= expected abort/cleanup window).
- **Retention**: `ARCHIVE_RETENTION_DAYS=30` (increase to `90`–`365` if longer compliance replay is needed; verify disk capacity first).
- **Repository Utility Scripts**:
  - [`scripts/dummy_ftp_server.py`](scripts/dummy_ftp_server.py): Local FTP/FTPS test server (`pyftpdlib`) for dev and E2E tests (`--target dummy-ftp`).
  - [`scripts/generate_dummy_files.py`](scripts/generate_dummy_files.py): Generates valid, corrupt, security-malformed, and uploading ONIX test ZIP fixtures.
  - [`scripts/render_grants.py`](scripts/render_grants.py): Validates host/user env vars and renders least-privilege MySQL statements from `db/grants.sql`.
  - [`scripts/diagnose_smtp_tls.py`](scripts/diagnose_smtp_tls.py): Tests internal SMTP TCP/STARTTLS/auth connectivity and prints safe redacted stage diagnostics.
  - [`scripts/upgrade_schema.py`](scripts/upgrade_schema.py): Controlled maintenance-mode schema upgrade and rollback orchestrator (use `tools` container or DBA host with `mysqldump`).
  - [`scripts/soak_test.py`](scripts/soak_test.py): Manual fault-injection soak harness against disposable local test DB + dummy FTP (`python scripts/soak_test.py --duration-seconds 300 --fault-every 5`). Not executed in CI.
  - [`scripts/check_release_clean.py`](scripts/check_release_clean.py): Verifies git tracking, `.dockerignore`, and builds clean release ZIPs (`--build-archive` or `--git-archive`).

---

## 9. Deployment, Exit Codes & Clean Release Packaging

- **Commands**: `init-db`, `daemon`, `run-once`, `download-worker [--once]`, `status [--json]`, `healthcheck`, `requeue --file-id N [--from-download]`, `skip --file-id N --reason "..."`, `cleanup [--dry-run]`.
- **Docker Supervision**: Default target `runtime` sets `HEALTHCHECK` failing (`unhealthy`) only on exit code `2` (critical: DB unreachable, stale lock, `LAST_LOOP_AT` missing past startup grace, stuck `RUNNING`), treating exit `1` (warnings: `HOLD` file, strict block, stale scan) as healthy.
- **Exit Codes**:
  - `run-once`: `0` = clean (or clean `SIGTERM`), `3` = finished with failed/`HOLD` files, `2` = configuration error, `1` = unexpected crash.
  - `healthcheck`: `0` = ok, `1` = warning, `2` = critical.
- **Monitoring**: Run [`db/queries/manager_report.sql`](db/queries/manager_report.sql) (A1–A6, B1–B3) and [`db/queries/alerts.sql`](db/queries/alerts.sql).
- **Clean Release Packaging**:
  ```bash
  python scripts/check_release_clean.py --git-archive dist/onix-release.zip
  # Or from working-tree tracked files:
  python scripts/check_release_clean.py --build-archive dist/onix-release.zip
  ```
- **Testing**:
  ```bash
  # Unit + non-MySQL E2E tests (no database required):
  pytest -m "not mysql_integration" -q
  # Full suite against disposable local test MySQL 8:
  RUN_MYSQL_INTEGRATION=1 pytest -q -rs
  ruff check src tests scripts && ruff format --check .
  ```
- **Adapter Production Note**: Stub adapters are blocked when `APP_ENV=production`. Real business-DB writes require `CliAdapter` or `PythonServiceAdapter` backed by an idempotent external parser.
