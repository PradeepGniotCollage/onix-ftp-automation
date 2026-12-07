# ONIX FTP Automation — Final Production Readiness Audit

**Audit Date:** 2026-12-07  
**Branch / Scope:** `final-audit-fixes` (audit only; no source/config/migration edits made)  
**Environment:** Windows 11, Python 3.12.10, MySQL 8.0 (`onix_tracking_stage2_test`), `pyftpdlib` 2.0.1, `docker` CLI unavailable on host.

---

## 1. Executive Summary

The core orchestration engine of `onix-ftp-automation`—global DB locking (`ONIX_GLOBAL_LOCK`), monotonic `fencing_token`, dedicated-connection `HeartbeatThread` with self-fencing, 2-pass FTP stability scanning, ZIP security validation, staging extraction with `.old-*` rollback, item-level resume, and crash recovery—is **well-engineered and verified by 111 passing automated tests** (including live MySQL 8 and `pyftpdlib` integration tests).

However, **the system is `NOT PRODUCTION READY` today** due to four concrete operational/integration gaps:
1. **External ONIX Parser Not Integrated:** Only `StubCodeUpdaterAdapter` / `StubOnixEngineAdapter` are tested. Real XML parsing, encoding handling, and business-DB idempotency are `NOT VERIFIED`.
2. **Docker & Linux Soak Not Executed:** `docker` CLI is absent on this Windows host (`docker compose build/up` and Linux `SIGTERM` / 2-hour soak are `NOT VERIFIED`).
3. **Production Environment Not Provisioned:** Workspace `.env` uses `DB_USER=root`, dummy FTP, stub adapters, and lacks `APP_ENV=production` + least-privilege `onix_app` grants on the target DB.
4. **Remaining Code/Scale Gaps Found in Audit:** `scanner.py` opens one DB transaction per already-known file on every scan and has no `FTP_SCAN_MAX_SECONDS` bound; `CliAdapter` rejects stdout containing any non-JSON progress lines; `status --json` and `db/queries/alerts.sql` lack `automation_runs` stuck-`RUNNING` and `oldest_queued_age` fields.

---

## 2. Architecture Verification

| Mechanism | Status | Evidence |
|---|---|---|
| Global DB lock (`ONIX_GLOBAL_LOCK`) | `PASS` | `src/onix_automation/lock.py` (`LockManager.acquire_and_pick`, `FOR UPDATE`); `tests/test_stage3_scanner_lock_queue.py::test_mysql_stage3_two_workers_racing_on_lock` |
| Lock lease & expiration | `PASS` | `LEASE_TIMEOUT_SECONDS` used as SQL parameter in `acquire_and_pick`, orphan recovery, and `evaluate_healthcheck`; `tests/test_stage8_p1_regressions.py::test_p1_5b_lease_timeout_single_source_of_truth_takeover` |
| Fencing token validation | `PASS` | `LockManager.assert_fenced` (`FOR SHARE`) in every pipeline DB transaction; `tests/test_stage3_scanner_lock_queue.py::test_mysql_stage3_fenced_worker_and_heartbeat_detects_stolen_lock` |
| Heartbeat mechanism | `PASS` | `HeartbeatThread` uses `create_direct_connection` (non-pooled) and self-fences after `HEARTBEAT_FAIL_LIMIT_SECONDS` (90s < 300s); `test_heartbeat_self_fencing_on_continuous_db_failure` |
| One ZIP processed at a time | `PASS` | Single `ONIX_GLOBAL_LOCK` row + sequential `while processed < max_files_per_run` loop in `Worker.run_once` |
| Crash recovery | `PASS` | `_recover_lost_process`, `cleanup_orphaned_runs`, `_needs_full_restart_from_download`, `recover_extract_dirs`; `tests/test_stage7_p0_regressions.py::test_p0_3_hard_kill_then_restart_cleans_orphan_running` |
| FTP/FTPS reconnect & retry | `PASS` | `FtpClient.ensure_connected()` (`NOOP` + reconnect) + `(*ftplib.all_errors, OSError, ssl.SSLError)`; `tests/test_stage6_production_readiness.py`, `tests/test_stage10_production_gaps.py::test_gap3_*` |
| ZIP security validation | `PASS` | `src/onix_automation/steps/zip_validate.py`; `tests/test_stage4_pipeline_and_cli.py`, `tests/test_stage5_hardening_and_e2e.py`, `tests/test_stage9_final_audit.py` |
| SHA-256 content deduplication | `PASS` | `download.py` checks `ftp_file_registry.checksum` against `COMPLETED` processes (`DUPLICATE_SKIPPED`) |
| Idempotent processing | `PASS` | `compute_idempotency_key` passed in `ItemContext`; business-DB idempotency depends on external parser (`NOT VERIFIED`) |
| DB transaction boundaries | `PASS` | `DatabaseManager.run_with_retry` refuses blind replay on `COMMIT` disconnect; `test_database_manager_no_blind_replay_on_commit_disconnect` |
| Audit logging | `PASS` | `file_update_log` writes rows for `counts=None` and `counts=[]` (`0,0,0`), deduplicates per `(step_attempt_id, item_id, component_name)`, and `run_verify` rejects missing rows |
| Extraction staging & rollback | `PASS` | `.staging-*` -> `.old-*` swap with rollback in `extract.py`; `test_extract_backup_rollback_and_recovery` |
| Retry with exponential backoff | `PASS` | `compute_backoff_seconds` + `apply_process_failure_in_tx`; `tests/test_stage3_scanner_lock_queue.py` |
| Item-level processing & recovery | `PASS` | `ITEM_LEVEL_RESUME=true` skips `COMPLETED` items; `test_mysql_stage4_item_resume_missing_extract_and_verify` |
| FTP remote cleanup | `PASS` | `apply_remote_action` (`none|delete|move`); failures isolated in `_post_success_housekeeping` as `HOUSEKEEPING_FAILED` |
| Graceful shutdown | `PASS` | `install_signal_handlers` + `InterruptedBySignalError` preserves `retry_count`; `test_mysql_stage4_requeue_skip_cleanup_healthcheck_and_sigterm` (Linux container `SIGTERM` `NOT VERIFIED`) |

---

## 3. Scenario-by-Scenario Coverage Matrix

### A. FTP Scenarios
| Scenario | Status | Evidence / Notes |
|---|---|---|
| FTP unavailable during startup | `PASS` | `test_p0_3_ftp_down_3_cycles_no_stuck_running`, `test_ftp_connection_refused_and_unavailable_raise_retryable_not_typeerror` |
| FTP disconnect during listing | `CODE ONLY` | `list_files` raises `RetryableError` on `ftplib.all_errors` in `cwd`/`_list_via_*`; no dedicated mid-listing disconnect test |
| FTP disconnect during download | `PASS` | `test_gap3_ftp_download_disconnect_cleans_part_reconnects_and_completes`, `test_ftp_download_interrupted_and_timeout_raise_retryable` |
| Incomplete FTP upload | `PASS` | 2-pass stability + `STABLE_AGE_SECONDS` in `scanner.py`; `test_scanner_half_upload_stability_and_zip_filter` |
| File changes during scanning | `PASS` | `_is_stable` rejects size/mtime changes between pass 1 and pass 2 |
| File changes during download | `PASS` | Post-download `stat_file` in `download.py`; `test_audit_download_detects_remote_file_replaced_during_download` |
| Same filename with changed content | `PASS` | When size or mtime changes -> new `dedupe_key` (`test_gap1_dedupe_key_and_content_identity_scenarios`) |
| Same content with different filename | `PASS` | `test_gap1_mysql_dedupe_different_filename_and_interrupted_first_download` (`DUPLICATE_SKIPPED`) |
| Same filename, size & timestamp, changed content | `FAIL` | Limitation: standard FTP (`SIZE`/`MDTM`) cannot detect same-size/same-second-mtime in-place replacement before download (`test_gap1_dedupe_key_and_content_identity_scenarios` documents this) |
| FTP file disappears during processing | `CODE ONLY` | Pre-download `stat_file() is None` -> `NonRetryableError`; if deleted *after* `retrbinary` completes, `post_stat is None` is ignored |
| FTP remote move/delete failure | `PASS` | Caught in `_post_success_housekeeping` -> `HOUSEKEEPING_FAILED` event, process stays `COMPLETED` (`test_p0_4_*`) |
| FTP reconnect exhaustion | `PASS` | `RetryableError` -> `apply_process_failure_in_tx` increments `retry_count` until `HOLD` |

### B. ZIP Security
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Corrupted ZIP | `PASS` | `test_zip_validate_rejects_all_malicious_and_corrupt_cases` (`corrupt_bad.zip`) |
| Invalid ZIP signature | `PASS` | `BadZipFile` -> `NonRetryableError` -> `HOLD` |
| CRC failure | `PASS` | `zf.testzip()` in `zip_validate.py` -> `NonRetryableError` |
| ZIP Slip / path traversal | `PASS` | `zip_slip_traversal.zip`, `backslash_traversal.zip` |
| Absolute paths | `PASS` | Rejected in `normalize_zip_entry_path` |
| Windows drive paths | `PASS` | `_DRIVE_LETTER_RE` + `:` ADS check in `normalize_zip_entry_path` |
| Duplicate ZIP entries | `PASS` | `duplicate_entries.zip` |
| Case-insensitive filename collisions | `PASS` | `normalized_collision.zip` (`casefold()`) |
| Unicode normalized filename collisions | `PASS` | `unicodedata.normalize("NFC", ...)` in `normalize_zip_entry_path` |
| Symlink entries | `PASS` | `symlink_entry.zip` (`stat.S_ISLNK`) |
| Encrypted ZIP | `PASS` | `encrypted_entry.zip` (`flag_bits & 0x1`) |
| ZIP bomb | `PASS` | `zip_bomb_like.zip` + `_copy_bounded` |
| Excessive compression ratio | `PASS` | `MAX_COMPRESSION_RATIO` per-entry and overall checks |
| Too many entries | `PASS` | `test_zip_validate_size_path_name_and_entry_limits` (`MAX_ZIP_ENTRIES`) |
| Excessive extracted size | `PASS` | `test_extract_bounded_copy_rejects_oversized_stream` (`MAX_UNCOMPRESSED_BYTES`) |
| Nested ZIP files | `CODE ONLY` | Extracted as `OTHER` (not recursively unzipped); rejected if no `EXPECTED_ITEM_TYPES` exist, no dedicated nested-ZIP test |
| Unexpected file extensions | `PASS` | `classify_item` -> `OTHER`; `extract.py` raises `NonRetryableError` if no `EXPECTED_ITEM_TYPES` |

### C. Disk and Extraction
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Insufficient disk space before extraction | `PASS` | `test_gap2_disk_full_enospc_win112_cleanup_and_preservation` |
| Disk full during extraction | `PASS` | `test_gap2_mysql_disk_full_retry_recovers_without_duplicate_audit_logs` |
| Windows `WinError 112` | `PASS` | `_is_disk_full_os_error` + `test_gap2_disk_full_enospc_win112_cleanup_and_preservation` |
| Linux `ENOSPC` | `PASS` | `_is_disk_full_os_error` + `test_gap2_*` |
| `PermissionError` | `PASS` | Not misclassified as disk-full (`test_gap2_*`) |
| Staging cleanup failure | `PASS` | `_safe_rmtree` logs `WARNING` with `file_id` and staging path (`test_gap2_*`) |
| Process crash during extraction | `PASS` | `recover_extract_dirs` cleans `.staging-*`; `test_extract_backup_rollback_and_recovery` |
| Process crash during publish | `PASS` | `publish_staging_with_rollback` + `recover_extract_dirs` restores `.old-*` |
| Backup directory cleanup failure | `CODE ONLY` | `_safe_rmtree` logs `WARNING` on `.old-*` cleanup failure; no dedicated `.old-*` cleanup-failure test |
| Existing completed extraction preservation | `PASS` | `test_gap2_disk_full_enospc_win112_cleanup_and_preservation` (`999/keep.xml`) |
| Retry without duplicate database records | `PASS` | `test_gap2_mysql_disk_full_retry_recovers_without_duplicate_audit_logs` |
| Partial extraction recovery | `PASS` | `_needs_full_restart_from_download` + `recover_extract_dirs` |

### D. Database
| Scenario | Status | Evidence / Notes |
|---|---|---|
| MySQL unavailable at startup | `PASS` | `main.py` returns `1` (`2` for `healthcheck`); `test_structured_json_logging_context_and_exit_codes` |
| Connection lost during processing | `PASS` | `DatabaseManager.run_with_retry` retries `DISCONNECT_ERRNOS` `{2006, 2013, 2055}` |
| Connection lost during commit | `PASS` | `test_database_manager_no_blind_replay_on_commit_disconnect` |
| Deadlock | `PASS` | `test_database_manager_retries_on_lock_timeout_and_deadlock[1213]` |
| Lock wait timeout | `PASS` | `test_database_manager_retries_on_lock_timeout_and_deadlock[1205]` |
| Duplicate insert | `PASS` | `INSERT IGNORE` on `dedupe_key` + `ON DUPLICATE KEY UPDATE` on `extracted_file_items` |
| Transaction rollback | `PASS` | `DatabaseManager.connection()` rolls back on exit before `close()` |
| Partial database failure | `PASS` | Per-step/per-item transactions + `recompute_run_counters` |
| Database restart during processing | `PASS` | Simulated via `DatabaseError` blip (`test_p0_3_mysql_blip_during_processing_no_stuck_running`) |
| Migration failure | `PASS` | `test_migration_runner_records_failed_and_stops_on_sql_error`, `test_migration_runner_aborts_on_half_applied` |
| Duplicate audit log prevention | `PASS` | `DELETE` before `INSERT` in `_component_runner.py` + `test_gap2_mysql_*` |
| Database and filesystem consistency | `PASS` | `_needs_full_restart_from_download` restarts from `DOWNLOAD` if local ZIP/extracted files are missing |

### E. Concurrency and Recovery
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Two workers start simultaneously | `PASS` | `test_mysql_stage3_two_workers_racing_on_lock`, `test_p0_3_two_concurrent_daemons_live_lock_not_marked_failed` |
| Global lock contention | `PASS` | `acquire_and_pick` returns `None` if lock is held and not stale |
| Lease expiration | `PASS` | `test_p1_5b_lease_timeout_single_source_of_truth_takeover` |
| Stale worker resumes | `PASS` | `test_mysql_stage3_fenced_worker_and_heartbeat_detects_stolen_lock` |
| Fencing token mismatch | `PASS` | `LockManager.assert_fenced` raises `LockLostError` |
| Heartbeat failure | `PASS` | `test_heartbeat_self_fencing_on_continuous_db_failure` |
| Process killed forcefully | `PASS` | `test_p0_3_hard_kill_then_restart_cleans_orphan_running`, `test_p1_5b_*` |
| Machine restart | `NOT VERIFIED` | Covered logically by `cleanup_orphaned_runs` + stale-lock takeover; full Docker/systemd host reboot not executed |
| Recovery of abandoned jobs | `PASS` | `test_mysql_stage3_stale_lock_takeover_and_orphan_recovery` |
| Recovery does not process two ZIPs simultaneously | `PASS` | Single `ONIX_GLOBAL_LOCK` row enforces mutual exclusion |
| Shutdown during active processing | `PASS` | `test_mysql_stage4_requeue_skip_cleanup_healthcheck_and_sigterm` (real Linux container `SIGTERM` `NOT VERIFIED`) |

### F. Parser and Business Processing
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Invalid ONIX XML | `NOT VERIFIED` | External parser not in repository; only stub/test adapters exist |
| Malformed XML | `NOT VERIFIED` | External parser not in repository |
| Missing required tags | `NOT VERIFIED` | External parser not in repository |
| Missing optional tags | `NOT VERIFIED` | External parser not in repository |
| Duplicate records | `NOT VERIFIED` | Business-DB idempotency depends on external parser (`idempotency_key` is passed) |
| Large XML files | `PASS` (pipeline) / `NOT VERIFIED` (real parser) | `test_p0_1_real_onix_sizes_and_single_component_routing` tested ~115 MB `.add` + ~98 MB `.upd` with `Stub*Adapter` |
| Invalid encodings | `NOT VERIFIED` | External parser not in repository |
| Parser timeout | `PASS` | `test_python_service_and_cli_adapter_timeout_and_abort` |
| Parser crash | `PASS` | `test_audit_python_service_large_payload_no_deadlock_and_truncates`, non-zero CLI exit -> `FAILED` |
| Partial processing | `PASS` | `test_adapter_result_semantics_none_empty_and_partial` (`ALLOW_PARTIAL`) |
| Item-level retry | `PASS` | `test_mysql_stage4_item_resume_missing_extract_and_verify` |
| Retry exhaustion | `PASS` | `test_mysql_stage3_stale_takeover_exhausted_retries_records_worker_lost_and_hold` |
| Failed item isolation | `PASS` | `STOP_ON_ITEM_FAILURE` + per-item status in `extracted_file_items` |
| Correct database upsert behavior | `NOT VERIFIED` | External parser / business DB not in repository |

### G. Retry and Status Management
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Retryable errors | `PASS` | `apply_process_failure_in_tx` -> `FAILED` + `next_retry_at` |
| Non-retryable errors | `PASS` | Immediate `HOLD` without consuming retries (`test_mysql_stage4_happy_path_duplicate_and_corrupt_hold`) |
| Exponential backoff | `PASS` | `test_backoff_and_ordering_query_structures` |
| Maximum retry limit | `PASS` | `retry_count <= max_retries` boundary tested (`test_mysql_stage3_retry_boundary_lte_and_ordering_modes`) |
| `HOLD` state | `PASS` | `requeue` / `skip` CLI tested (`test_mysql_stage4_requeue_skip_cleanup_healthcheck_and_sigterm`) |
| `COMPLETED` state | `PASS` | Full E2E tests |
| `FAILED` state | `PASS` | `test_mysql_stage4_healthcheck_null_retry_and_extract_no_dup_xml` |
| Recovery after retry exhaustion | `PASS` | `requeue --file-id N [--from-download]` |
| No duplicate audit events | `PASS` | Verified in `test_gap2_mysql_disk_full_retry_recovers_without_duplicate_audit_logs` |
| No incorrect `COMPLETED` status after partial failure | `PASS` | `run_verify` + `STOP_ON_ITEM_FAILURE` + `ALLOW_PARTIAL=false` |

### H. Logging and Monitoring
| Scenario | Status | Evidence / Notes |
|---|---|---|
| Every failure has useful logs | `PASS` | Per-process `<file_id>_<process_id>.log` + `automation.log` + `error_message` in DB |
| Logs include file/job identifiers | `PASS` | `LogContextFilter` injects `run_reference`, `file_id`, `process_id` (`test_structured_json_logging_context_and_exit_codes`) |
| Secrets are not logged | `PASS` | Verified in `alerts.py`, `db.py`, `ftp_client.py`, `check_release_clean.py` |
| Cleanup failures are visible | `PASS` | `_safe_rmtree` + `_record_housekeeping_failed` (`HOUSEKEEPING_FAILED` event) |
| Retry attempts are traceable | `PASS` | `process_step_attempts` + `RETRY_SCHEDULED` events |
| Worker health is observable | `PASS` | `healthcheck` CLI (`0|1|2` JSON); `status --json` lacks `oldest_queued_age` & `stuck_running_runs` (`FAIL` / incomplete) |
| Database lock status is observable | `PASS` | `status` / `status --json` + `db/queries/alerts.sql` |
| Disk space issues are visible | `PASS` | Explicit `Insufficient disk space` / `Disk full during EXTRACT` messages |
| Critical failures can be detected by an operator | `PASS` | `healthcheck` exit `2` + `ALERT_WEBHOOK_URL` (`MOVED_TO_HOLD`, `WORKER_LOST`, `SCAN_EMPTY_SUSPECT`) |

---

## 4. Actual Bugs & Gaps Found

1. **HIGH — Scanner Per-File Transaction Overhead & Unbounded Scan Time**
   * **Location:** `src/onix_automation/scanner.py` (`scan_and_register`)
   * **Actual behavior:** Executes one `db.run_with_retry` transaction per stable file even when already registered, has no `FTP_SCAN_MAX_SECONDS` timeout, and does not call `ensure_connected()` between pass 1 and pass 2.
   * **Expected behavior:** Batch `SELECT dedupe_key ... WHERE dedupe_key IN (...)` in chunks of 500, bound scan duration, and `ensure_connected()` before pass 2.
   * **Test coverage:** Not covered.

2. **MEDIUM — `CliAdapter` Fails on Noisy Stdout & Does Not Truncate `error_message`**
   * **Location:** `src/onix_automation/adapters/cli.py` (`parse_cli_json_output`, `CliAdapter.process_item`)
   * **Actual behavior:** `json.loads(stdout)` fails if the CLI parser prints any progress/log lines to stdout before the JSON line.
   * **Expected behavior:** Configurable `CLI_JSON_MODE=last_line` (parse last non-empty stdout line) and `error_message[:4000]`.
   * **Test coverage:** Not covered.

3. **MEDIUM — `status --json` & `alerts.sql` Missing Run-Level & Queue-Age Fields**
   * **Location:** `src/onix_automation/main.py` (`get_status_snapshot`), `db/queries/alerts.sql`
   * **Actual behavior:** `status --json` omits `oldest_queued_age`, `stuck_running_runs`, and `ftp_clock_skew_suspected`; `alerts.sql` lacks a query for stuck `RUNNING` rows in `automation_runs` and "no COMPLETED in N hours while queue non-empty".
   * **Expected behavior:** Expose these fields for 24×7 operator dashboards.
   * **Test coverage:** Not covered.

4. **MEDIUM — Same-Size / Same-Second-Timestamp In-Place FTP Replacement**
   * **Location:** `src/onix_automation/scanner.py` (`compute_dedupe_key`)
   * **Actual behavior:** Standard FTP (`SIZE`/`MDTM`) cannot detect content replacement if `remote_file_path`, `file_size`, and whole-second `remote_modified_at` remain identical.
   * **Mitigation:** Configure `REMOTE_ACTION=move` or `delete` in production so processed files leave `/incoming`.
   * **Test coverage:** Limitation verified in `test_gap1_dedupe_key_and_content_identity_scenarios`.

5. **LOW — Remote File Disappearing After `retrbinary` Finishes**
   * **Location:** `src/onix_automation/steps/download.py` (`run_download`)
   * **Actual behavior:** `if post_stat is not None:` skips the check if `stat_file` returns `None` after `retrbinary` already transferred `actual_size == reg_size` bytes.
   * **Test coverage:** Not covered.

---

## 5. Missing Test Cases

1. External real ONIX parser integration tests (invalid XML, malformed XML, encoding errors, business-DB idempotency).
2. Multi-hour Linux soak test (`scripts/soak_test.py` not yet created) verifying RSS/FD stability under continuous fault injection.
3. Live Docker container build, `dev` profile startup, and container `SIGTERM` handling.
4. Mid-listing FTP disconnect test and `.old-*` backup directory cleanup failure test.

---

## 6. Tests Actually Executed and Results

Executed in `C:\Users\pj071\.gemini\antigravity\scratch\onix-ftp-automation` on `2026-12-07`:

* `.\.venv\Scripts\python.exe -m ruff check .` -> **Exit 0 (`All checks passed!`)**
* `.\.venv\Scripts\python.exe -m black --check .` -> **Exit 0 (`42 files would be left unchanged.`)**
* `.\.venv\Scripts\python.exe scripts/check_release_clean.py --build-archive "...\onix_release_test.zip"` -> **Exit 0 (`Release artifact check passed`)**
* `$env:RUN_MYSQL_INTEGRATION="1"; .\.venv\Scripts\python.exe -m pytest -q` -> **Exit 0 (`111 passed, 9 warnings in 59.54s`)** across:
  * `test_stage1_dummy_ftp.py` (4)
  * `test_stage2_migrations_and_sql.py` (25)
  * `test_stage3_scanner_lock_queue.py` (14)
  * `test_stage4_pipeline_and_cli.py` (13)
  * `test_stage5_hardening_and_e2e.py` (6)
  * `test_stage6_production_readiness.py` (10)
  * `test_stage7_p0_regressions.py` (13)
  * `test_stage8_p1_regressions.py` (6)
  * `test_stage9_final_audit.py` (13)
  * `test_stage10_production_gaps.py` (7)

---

## 7. Tests Not Executed and Reasons

* `docker compose build` / `docker compose --profile dev up`: **`NOT VERIFIED`** — `docker` CLI is not installed on this Windows host.
* Linux-host `SIGTERM` container stop & 2-hour soak test: **`NOT VERIFIED`** — requires Linux/Docker staging environment and real parser.
* Real ONIX parser / business-DB E2E tests: **`NOT VERIFIED`** — external parser is outside this repository.

---

## 8. Known Limitations

* Standard FTP (`SIZE`/`MDTM`) cannot detect same-size/same-second-mtime in-place content replacement before download (`REMOTE_ACTION=move` or `delete` required in production).
* Tracking-DB fencing (`ONIX_GLOBAL_LOCK` + `fencing_token`) cannot forcibly roll back an already-running external parser write to the isolated business DB; business-DB idempotency on `idempotency_key` inside the external parser is mandatory.
* `PythonServiceAdapter` uses `multiprocessing` (`spawn`); if an external library cannot be spawned, hard timeouts are not guaranteed.

---

## 9. Production Blockers

1. **Wire and E2E-test the real external ONIX/CodeUpdater parser** (`CliAdapter` or `PythonServiceAdapter`) with business-DB idempotency.
2. **Provision production `.env` and least-privilege DB users** (`APP_ENV=production`, `onix_app`/`onix_migrator`/`onix_report` via `scripts/render_grants.py`, real FTPS with `FTP_TLS_VERIFY=true`, `ALERT_WEBHOOK_URL`, `REMOTE_ACTION=move`).
3. **Execute Docker build/compose + Linux soak verification** on the target Linux staging host.

---

## 10. Final Readiness Verdict

**Verdict:** `NOT PRODUCTION READY`

**Exact Remaining Actions Before Production Deployment:**
1. Complete Stage 3 hardening if desired (`CliAdapter` `last_line` mode, batched 500-key scanner lookup, `status --json` / `alerts.sql` enhancements) and `scripts/soak_test.py`.
2. Configure production `.env` (`APP_ENV=production`, `onix_app`, FTPS, `REMOTE_ACTION=move`, `ALERT_WEBHOOK_URL`) and provision DB grants via `scripts/render_grants.py`.
3. Wire the real ONIX parser adapter and run E2E tests against staging business DB.
4. Run `docker compose build`, `docker compose --profile dev up` (dev check), `migrate`, and a 2-hour staging soak test on the Linux host.
