# ONIX FTP Automation

Production-grade ONIX FTP Automation service in **Python 3.11+** and **MySQL 8.0.16+** (`InnoDB`, `utf8mb4`, plain SQL with `mysql-connector-python`, zero ORM).

---

## 1. Architecture & Process State Diagrams

```mermaid
flowchart LR
    FTP["FTP / FTPS Server"] -->|"MLSD / MDTM / LIST (UTC)"| SCAN["Scanner (2-pass stability)"]
    SCAN -->|"INSERT IGNORE dedupe_key"| REG[("MySQL 8 Tracking DB")]
    LOCK["LockManager + HeartbeatThread (dedicated conn)"] <-->|"ONIX_GLOBAL_LOCK + fencing_token"| REG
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
    [*] --> QUEUED: Scanner registers stable ZIP
    QUEUED --> RUNNING: LockManager acquires ONIX_GLOBAL_LOCK
    RUNNING --> COMPLETED: All 6 steps & VERIFY succeed
    RUNNING --> SKIPPED: SUPERSEDED or DUPLICATE_SKIPPED
    RUNNING --> FAILED: Retryable error / SIGTERM / WORKER_LOST
    FAILED --> RUNNING: next_retry_at <= UTC_TIMESTAMP() & retry_count <= max_retries
    RUNNING --> HOLD: NonRetryableError or retries exhausted
    HOLD --> QUEUED: Operator CLI requeue
    HOLD --> SKIPPED: Operator CLI skip
```

---

## 2. Quickstart (Local & Docker Compose)

### Docker Compose
```bash
cp .env.example .env
docker compose up -d --build
docker compose exec app python -m onix_automation.main migrate
docker compose exec app python scripts/generate_dummy_files.py --clean
docker compose exec app python -m onix_automation.main run-once
```

### Local Python 3.11+
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python scripts/generate_dummy_files.py --clean
python scripts/dummy_ftp_server.py
```

In a second terminal (with MySQL 8 running):
```bash
python -m onix_automation.main migrate
python -m onix_automation.main run-once
python -m onix_automation.main status
```

---

## 3. Swapping Dummy FTP to Real FTP / FTPS

Update `.env` (never hardcode credentials):
- `FTP_HOST`, `FTP_PORT`, `FTP_USER`, `FTP_PASSWORD`, `FTP_REMOTE_DIR`
- `FTP_PASSIVE=true`
- **FTPS**: set `FTP_USE_FTPS=true`. Keep `FTP_TLS_VERIFY=true` in production (optionally set `FTP_TLS_CA_FILE=/path/to/ca.pem`). Only set `FTP_TLS_VERIFY=false` for self-signed dev servers.
- **Remote Timestamp Handling (`FTP_TIME_SOURCE`)**:
  - `auto` (default): prefers `MLSD` (`modify` fact, UTC), falls back to `NLST` + `MDTM` (UTC), and falls back to `LIST` only if `MDTM` is unavailable.
  - `FTP_LIST_TIMEZONE`: IANA timezone (e.g. `America/New_York`) **required** if `LIST` parsing is used (logs a warning; fails fast if unset).
  - All remote mtimes are normalized to UTC and truncated to whole seconds before storage and `dedupe_key` hashing. Re-uploading a file with a new size or mtime generates a new `dedupe_key` and is registered as a new file.

---

## 4. Plugging In the Existing Parser & Item-Type Mapping

Configure `CODE_UPDATER_ADAPTER` and `ONIX_ENGINE_ADAPTER` in `.env`:

1. **Stubs (dev/test)**:
   - `onix_automation.adapters.stubs.StubCodeUpdaterAdapter`
   - `onix_automation.adapters.stubs.StubOnixEngineAdapter`
2. **Python Service (`onix_automation.adapters.python_service.PythonServiceAdapter`)**:
   - Set `CODE_UPDATER_PYTHON_TARGET=pkg.mod.func` / `ONIX_ENGINE_PYTHON_TARGET=pkg.mod.func`.
   - Runs in an isolated `multiprocessing` (`spawn`) child process so `ITEM_TIMEOUT_SECONDS` can terminate it.
   - If the parser needs business DB access, configure `BUSINESS_DB_HOST`, `BUSINESS_DB_PORT`, `BUSINESS_DB_NAME`, `BUSINESS_DB_USER`, `BUSINESS_DB_PASSWORD` (connections are created inside the child process, never shared across processes) and set `PYTHON_SERVICE_REQUIRES_BUSINESS_DB=true`.
   - **Timeout limitation**: If your existing Python library cannot run inside a `spawn` subprocess, hard timeouts are NOT guaranteed because Python threads cannot be forcibly killed.
3. **CLI Subprocess (`onix_automation.adapters.cli.CliAdapter`)**:
   - Set `CODE_UPDATER_CLI_CMD=/path/to/parser --flag` / `ONIX_ENGINE_CLI_CMD=...`.
   - Kills the entire process group on `ITEM_TIMEOUT_SECONDS` or self-fence.
   - Expects exit code `0` and JSON on stdout: `{"status": "SUCCESS|FAILED|PARTIAL", "counts": [...], "records_processed": 10, "error_message": null}`.

**Item-Type Mapping**:
- `.add` -> `ADD`, `.xml` -> `XML`, `DD_FILE_PATTERNS` -> `DD`, `UPD_FILE_PATTERNS` -> `UPD`, else `OTHER`.
- `CODE_UPDATER_ITEM_TYPES` (default `ADD`) and `ONIX_ENGINE_ITEM_TYPES` (default `XML,DD,UPD`) **must not overlap** (validated at startup).

---

## 5. Choosing `ORDERING_MODE`

- `skip_blocked` (default): `HOLD` or waiting-for-retry (`FAILED`) files do not block newer `QUEUED` files. Best when daily ONIX batches are independent.
- `strict`: Processes the oldest non-`COMPLETED`/non-`SKIPPED` file strictly in `(file_seq IS NULL) ASC, file_seq ASC, COALESCE(remote_mtime, found_at) ASC, file_id ASC` order (numeric filename sequence primary, FTP modified time secondary, `file_id ASC` tie-breaker; unsequenced filenames sort after valid sequenced files). If the head file is `HOLD`, `RUNNING`, or waiting for `retry_at`, no newer file is picked (and `healthcheck` reports a warning). Use this when full/update ONIX files must apply in strict chronological/sequence order.

### 5.1 Scheduled 3x Daily FTP Scanning & Internal SMTP Notifications
- **Scheduled Scanner (`daemon`)**: Executes FTP discovery, two-pass stability checks, sequence sorting, and registration on **3 unique daily slots** configured via `FTP_SCAN_TIMES` (default `10:00,14:00,18:00`) in `FTP_SCAN_TIMEZONE` (default `Asia/Kolkata`), separate from `Worker.process_queued_files()`. Slot execution and notification state are persisted on `scan_runs`, and `GET_LOCK` fails closed if DB locking fails.
- **Email Notifications**: Uses **Internal SMTP only** (`mail.bookswagon.in:587`) with `STARTTLS` + `ssl.create_default_context()` and strict mandatory sender identity (`INTERNAL_EMAIL_USER=pradeep.jaiswal@bookswagon.in`, `EMAIL_FROM=pradeep.jaiswal@bookswagon.in`). Gmail SMTP is never used. `EMAIL_ENABLED=false` and `EMAIL_TEST_MODE=true` are the safe defaults; in `APP_ENV=production`, if `EMAIL_ENABLED=true`, `EMAIL_TEST_MODE` must be `false` and `SMTP_USE_TLS` must be `true`. Failed notifications for completed/partial scans are retried boundedly without re-scanning FTP or duplicating accepted notifications.

---

## 6. Idempotency & Fencing Limitations (Important)

- **Parser Idempotency Requirement**: Every `ItemContext` includes a deterministic `idempotency_key` (`SHA-256(source_zip_checksum | item_path_hash | item_content_checksum | component_name)`) and `fencing_token`. The existing parser **must** be idempotent (e.g. keyed on `idempotency_key` or natural ONIX keys) because retries or item-level resume may re-deliver an item.
- **Tracking-DB Fencing Limitation**: `LockManager` and `HeartbeatThread` fence all writes to the tracking DB (`onix_tracking`), and self-fencing aborts/kills the local parser process group after `HEARTBEAT_FAIL_LIMIT_SECONDS`. However, **tracking-DB fencing cannot stop an external parser that is already executing a write against the business DB**. Therefore, business-DB idempotency in the parser itself is mandatory.

---

## 7. Least-Privilege Database Users, Consolidated Schema & Migrations

The tracking schema lives in [`db/migrations/V001__core_schema.sql`](db/migrations/V001__core_schema.sql) (6 operational InnoDB tables: `scan_runs`, `ftp_files`, `file_history`, `file_items`, `update_logs`, `app_locks` + `schema_migrations`), applied under `GET_LOCK('onix_migrations', timeout)` with SHA-256 checksum verification:

```bash
python -m onix_automation.main migrate
```

```mermaid
erDiagram
    scan_runs ||--o{ ftp_files : "discovers"
    scan_runs ||--o{ file_history : "logs"
    ftp_files ||--o{ file_history : "tracks"
    ftp_files ||--o{ file_items : "contains"
    ftp_files ||--o{ update_logs : "records"
    ftp_files ||--o{ app_locks : "locked_by"
    file_history ||--o{ update_logs : "attempt"
    file_items ||--o{ update_logs : "updates"
```

Provision least-privilege users using the template [`db/grants.sql`](db/grants.sql) and [`scripts/render_grants.py`](scripts/render_grants.py):
- `onix_migrator`: DDL + DML on `${DB_NAME}.*` only.
- `onix_app`: DML (`SELECT, INSERT, UPDATE, DELETE`) on `${DB_NAME}.*` only (no DDL, no business DB rights).
- `onix_report`: `SELECT` only on `${DB_NAME}.*`.
- Set `DB_ALLOWED_HOST` to a restricted subnet/host (e.g. `10.0.%`) in production. The parser's business-DB user is managed separately.

---

## 8. Deployment, Backups, Retention & Monitoring

- **Staging -> Production**: Deploy to staging with `StubCodeUpdaterAdapter` / `StubOnixEngineAdapter` first, run `migrate` and `run-once`, verify `manager_report.sql`, then switch to production adapter + real FTP.
- **Managed MySQL & Least-Privilege Production**: In production, use a managed MySQL 8.0+ instance (or bind local MySQL to `127.0.0.1` as in `docker-compose.yml`) and apply `db/grants.sql` via `scripts/render_grants.py` so the app container uses only `onix_app`.
- **Vendor Upload Stability**: Set `STABLE_AGE_SECONDS=120` (default) and ask FTP vendors to upload to a `.part` temporary filename and atomically rename to `.zip` upon completion.
- **Process Supervision**:
  - Docker: `restart: unless-stopped` with `daemon` (polling controlled by `DOWNLOAD_POLL_INTERVAL_SECONDS=1800` and `ORDERING_KEY_MODE=date_seq`, with built-in `HEALTHCHECK` failing only on critical exit `2`).
  - `systemd`: Run `python -m onix_automation.main daemon` with `Restart=on-failure` and `KillSignal=SIGTERM` (`SIGTERM` triggers cooperative abort without incrementing `retry_count`).
  - Cron alternative: Run `python -m onix_automation.main run-once` on a schedule (safe due to `ONIX_GLOBAL_LOCK`).
- **Backups & Archive Retention**: Daily `mysqldump --single-transaction --routines --triggers onix_tracking` + regular backups of `ARCHIVE_DIR`. Set `ARCHIVE_RETENTION_DAYS` according to your audit compliance policy (default `30` days; increase to `90`–`365` if long-term audit replay is required).
- **Retention & Cleanup**:
  ```bash
  python -m onix_automation.main cleanup --dry-run
  python -m onix_automation.main cleanup
  ```
  Never touches files belonging to `RUNNING`, `FAILED`, or `HOLD` processes.
- **Exit Codes**:
  - `run-once`: `0` = clean (or clean `SIGTERM`), `3` = finished with failed/`HOLD` files, `2` = configuration error, `1` = unexpected crash.
  - `healthcheck` (JSON): `0` = ok, `1` = warning (`HOLD` files, strict-mode block, idle > `HEALTH_MAX_IDLE_HOURS` while queued), `2` = critical (DB unreachable, stale lock, stuck `RUNNING`).
- **Monitoring & Alerts**: Run [`db/queries/manager_report.sql`](db/queries/manager_report.sql) and [`db/queries/alerts.sql`](db/queries/alerts.sql), and optionally set `ALERT_WEBHOOK_URL` for `MOVED_TO_HOLD` / `WORKER_LOST` notifications.

---

## 9. Troubleshooting Runbook

| Symptom | Cause | Resolution |
|---|---|---|
| `healthcheck` returns `2` (`stale_lock_beyond_lease`) | Worker crashed or lost network | Next `run-once` / `daemon` cycle automatically takes over the stale lock, increments `fence_token`, marks `RUNNING` attempts `FAILED` (`worker lost`), resets `PROCESSING` items to `EXTRACTED`, and schedules retry or `HOLD`. |
| File stuck in `HOLD` | Corrupt/malicious ZIP or retries exhausted | Inspect `error_msg` in `ftp_files` / `status`. Fix upstream or run `requeue --file-id N [--from-download]`, or permanently bypass with `skip --file-id N --reason "..."`. |
| `strict` mode not picking new files | Head file is `HOLD` or waiting for retry | Run `status` to identify the blocking `file_id`, then `requeue` or `skip` it. |
| Leftover `.old-*` or `.staging-*` dirs | Crash during `EXTRACT` publish | Automatically recovered/cleaned on the next `EXTRACT` run or via `cleanup`. |
| `Insufficient disk space` (`FAILED`) | Volume below `MIN_FREE_DISK_BYTES` | Free disk space or run `cleanup`; file will automatically retry after `retry_at`. |
| `MigrationError: half-applied DDL` or checksum mismatch | Manual edit to applied SQL or crash mid-DDL | Inspect `schema_migrations` (`status IN ('STARTED','FAILED')`) and database state; never edit an already-applied migration file (add a new `V002__*.sql` instead). |

---

## 10. Clean Release Packaging & Adapter Status

- **Clean Release Packaging**: Build and verify source-only release archives (excluding `.env`, `.venv`, `.git`, `storage/`, and caches):
  ```bash
  python scripts/check_release_clean.py --build-archive dist/onix-release.zip
  ```
- **Adapter & Production Readiness Note**: `StubCodeUpdaterAdapter` and `StubOnixEngineAdapter` are stub adapters for dev/test only (`APP_ENV=production` rejects stubs). Real business-table processing requires configuring `CliAdapter` or `PythonServiceAdapter` against the external ONIX parser.
