# Operations, Schema Upgrades & Incident Runbook

## 1. Pre-Upgrade Backup & Tools Image

Never modify a live tracking database without a verified backup and maintenance window (daemon stopped, zero `RUNNING` files).

If running in Docker, use the multi-stage `tools` image (contains `mysqldump`) rather than the `runtime` image:

```bash
docker build --target tools -t onix-automation-tools .
docker run --rm --env-file .env -v $(pwd)/backups:/app/backups onix-automation-tools \
  python scripts/upgrade_schema.py --mode v005 --confirm-maintenance --backup-dir /app/backups
```

Manual `mysqldump` example (read-only consistent snapshot):

```bash
mysqldump --single-transaction --routines --triggers --databases "${DB_NAME}" \
  --result-file=./backups/pre_upgrade.sql
```

Never pass DB passwords on the CLI (`MYSQL_PWD` env or `--defaults-extra-file`), and never delete or overwrite verified backups automatically.

## 2. Schema Initialization & Upgrade Modes (`scripts/upgrade_schema.py`)

| Target State | Command | Notes |
|---|---|---|
| Empty DB | `python -m onix_automation.main init-db` | Applies `db/schema/schema.sql` (6 `tab_*` tables, 74 cols) + seed lock row; refuses non-empty DBs. |
| Legacy V001..V003 (`schema_migrations`) | `python scripts/upgrade_schema.py --confirm-maintenance --backup-dir ./backups` | Atomic multi-table rename, `UPPER_SNAKE_CASE`, `SCHEDULED` status, column reduction, V005 counters. Add `--legacy-no-migrations-table` if a previously rolled-back DB lacks `schema_migrations`. |
| Rolled-back 85-col `tab_*` -> 75-col | `python scripts/upgrade_schema.py --mode reduce --confirm-maintenance --backup-dir ./backups` | Applies `db/upgrade/V004__column_reduction.sql`. Irreversible metadata loss for dropped columns unless restoring backup. |
| 75-col `tab_fto_files` -> 74-col `tab_ftp_files` | `python scripts/upgrade_schema.py --mode v005 --confirm-maintenance --backup-dir ./backups` | Applies `db/upgrade/V005__naming_and_scan_counters.sql` (`tab_fto_files` -> `tab_ftp_files`, `FILE_STATUS='SCHEDULED'`, `SCHEDULED_COUNT`, drops `tab_scan.COMPLETED`). |

## 3. Rollback Procedures

All rollbacks require maintenance confirmation (`--confirm-maintenance --confirm-rollback`) and an existing non-empty backup (`--backup-file`). Legacy `--rollback` recreates `schema_migrations` (`V001..V003`, LF SHA-256 checksums, status `APPLIED`) so subsequent re-upgrades remain cleanly idempotent.

```bash
# Reverse V005 only (74-col -> 75-col):
python scripts/upgrade_schema.py --mode rollback-v005 --confirm-maintenance --confirm-rollback --backup-file ./backups/<bkp>.sql

# Reverse V004 column reduction (85-col structural restore):
python scripts/upgrade_schema.py --mode rollback-reduce --confirm-maintenance --confirm-rollback --backup-file ./backups/<bkp>.sql

# Full reverse to V001..V003 legacy identifiers:
python scripts/upgrade_schema.py --rollback --confirm-maintenance --confirm-rollback --backup-file ./backups/<bkp>.sql
```

If an online DDL sequence fails mid-way, stop immediately, preserve the pre-upgrade `.sql` backup, inspect the last printed step, and restore from backup if state is ambiguous.

## 4. Alert Event Reference

| Event / Notification | Meaning | Operator Action |
|---|---|---|
| `MOVED_TO_HOLD` | Non-retryable validation/corrupt ZIP/XML error, exhausted `MAX_RETRIES`, or `STRICT_MODE_MAX_BLOCK_MINUTES` exceeded | Inspect `tab_ftp_files.ERROR_MSG` / `status`; fix upstream or `requeue` / `skip` |
| `WORKER_LOST` | Worker heartbeat expired (`LEASE_TIMEOUT_SECONDS`); lock stolen by active instance | Verify host health/OOM logs; file is auto-retried unless retries exhausted |
| `SCANNER_FAILURE` | FTP outage or listing error during scheduled scan slot (up to 6 exponential-backoff attempts) | Check vendor FTPS/SFTP availability & credentials (use `diagnose_smtp_tls.py` only for SMTP TLS diagnostics) |
| `SCAN_EMPTY_SUSPECT` | Directory `NLST` found files but zero passed `SIZE` / stat | Check FTP permissions or ASCII vs binary `SIZE` support (`FTP_TIME_SOURCE`) |
| `UNEXPECTED_SKIPPED` | File hit unexpected `SKIPPED_*` (`MALFORMED_XML`, `UNEXPECTED_XML_ROOT`, `UNSUPPORTED_FILE_TYPE`) | Confirm with vendor whether upload was corrupted or invalid format (expected TSV skips and configured extension exclusions do not alert) |
| `REMOTE_ACTION_SKIPPED_CHANGED` | Vendor modified size/mtime on FTP before `REMOTE_ACTION` (`move`/`delete`); remote file preserved | Safe no-op; next scan registers updated remote file |
| `CLOCK_SKEW_WARNING` | Server vs UTC clock offset exceeded threshold (`FTP_CLOCK_OFFSET_AUTO` / probe permissions) | Enable `FTP_CLOCK_OFFSET_AUTO=true` (and `FTP_CLOCK_PROBE_ALLOW_UPLOAD=true` only with vendor approval) |

## 5. Runbooks

### Handling `HOLD` or `FAILED` Files
```bash
# Inspect queue & failing FILE_IDs:
python -m onix_automation.main status --json

# Requeue from EXTRACT (already downloaded) or from DOWNLOAD:
python -m onix_automation.main requeue --file-id <ID>
python -m onix_automation.main requeue --file-id <ID> --from-download

# Permanently skip a corrupt/obsolete HOLD or FAILED file:
python -m onix_automation.main skip --file-id <ID> --reason "Confirmed bad batch by vendor"

# Reprocess an already COMPLETED file (uses archived ZIP, resets all items, records audit event):
python -m onix_automation.main reprocess --file-id <ID> --reason "Reload after parser update"
```

### Graceful Shutdown (`STOP_GRACE_PERIOD` vs `ITEM_TIMEOUT_SECONDS`)
- On `SIGTERM`, `Worker` sets `shutdown_event`, calls `adapter.abort_active()` (killing child CLI / `PythonServiceAdapter` process trees), rolls incomplete `PROCESSING` items back to `EXTRACTED`, marks the file `FAILED` with `ERROR_MSG='interrupted'` without incrementing `RETRIES`, and releases `ONIX_GLOBAL_LOCK`.
- Set `STOP_GRACE_PERIOD` (Docker Compose, default `120s`) >= maximum expected child-abort cleanup window. For very large ONIX files adjust `ITEM_TIMEOUT_SECONDS` (default `1800`).
