-- =============================================================================
-- ONIX FTP Automation - Manager Report Queries
-- =============================================================================
-- All timestamps in the tracking schema are stored in UTC.
--
-- IMPORTANT SEMANTIC DIFFERENCE BETWEEN SECTION (A) AND SECTION (B):
--   Section (A) CURRENT STATE reflects the latest operational status of each
--   file, process, step, and item right now. If an item's latest attempt
--   FAILED, Section (A) shows that item as FAILED.
--
--   Section (B) HISTORY reports historical attempts, retries, and business
--   table counts. For business counts (inserted/updated/skipped per
--   target_table), Section (B) uses ONLY the latest SUCCESS or PARTIAL
--   attempt per (item_id, component_name) and NEVER sums counts across
--   retries. Consequently, if an item previously succeeded and a later retry
--   FAILED, Section (A) shows FAILED while Section (B) still reflects the
--   older successful attempt's counts.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- (A) CURRENT STATE
-- -----------------------------------------------------------------------------

-- A1. Summary counts of total files received, pending, completed, failed/HOLD, duplicates
SELECT
    COUNT(*) AS total_files_received,
    COALESCE(SUM(CASE WHEN pm.process_status = 'QUEUED' THEN 1 ELSE 0 END), 0) AS pending_queued_files,
    COALESCE(SUM(CASE WHEN pm.process_status = 'RUNNING' THEN 1 ELSE 0 END), 0) AS currently_processing_files,
    COALESCE(SUM(CASE WHEN pm.process_status = 'COMPLETED' THEN 1 ELSE 0 END), 0) AS successfully_processed_files,
    COALESCE(SUM(CASE WHEN pm.process_status IN ('FAILED', 'HOLD') THEN 1 ELSE 0 END), 0) AS failed_or_hold_files,
    COALESCE(SUM(CASE WHEN fr.file_status = 'DUPLICATE' OR pm.process_status = 'SKIPPED' THEN 1 ELSE 0 END), 0) AS duplicate_or_skipped_files
FROM ftp_file_registry fr
LEFT JOIN process_manager pm ON pm.file_id = fr.file_id;

-- A2. Currently active file and lock holder
SELECT
    al.lock_name,
    al.lock_status,
    al.worker_id,
    al.fencing_token,
    al.locked_at,
    al.heartbeat_at,
    pm.process_id,
    pm.file_id,
    fr.remote_file_name,
    pm.current_step,
    pm.started_at
FROM automation_lock al
LEFT JOIN process_manager pm ON pm.process_id = al.process_id
LEFT JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
WHERE al.lock_name = 'ONIX_GLOBAL_LOCK';

-- A3. Files discovered today (UTC) with current status
SELECT
    fr.file_id,
    fr.remote_file_name,
    fr.file_size,
    fr.file_status,
    pm.process_id,
    pm.process_status,
    pm.current_step,
    pm.retry_count,
    pm.max_retries,
    pm.next_retry_at,
    pm.error_message,
    fr.discovered_at
FROM ftp_file_registry fr
LEFT JOIN process_manager pm ON pm.file_id = fr.file_id
WHERE fr.discovered_at >= DATE(UTC_TIMESTAMP())
ORDER BY fr.discovered_at DESC, fr.file_id DESC;

-- A4. Latest attempt overall per (process_id, step_name)
SELECT
    psa.process_id,
    fr.remote_file_name,
    psa.step_name,
    psa.attempt_number,
    psa.step_status,
    psa.started_at,
    psa.completed_at,
    psa.duration_seconds,
    psa.records_processed,
    psa.error_message
FROM process_step_attempts psa
JOIN (
    SELECT process_id, step_name, MAX(attempt_number) AS max_attempt
    FROM process_step_attempts
    GROUP BY process_id, step_name
) latest
    ON latest.process_id = psa.process_id
    AND latest.step_name = psa.step_name
    AND latest.max_attempt = psa.attempt_number
JOIN process_manager pm ON pm.process_id = psa.process_id
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
ORDER BY psa.process_id DESC, psa.step_attempt_id DESC;

-- A5. Current item statuses
SELECT
    efi.file_id,
    fr.remote_file_name,
    efi.item_id,
    efi.item_name,
    efi.item_type,
    efi.storage_path,
    efi.item_status,
    efi.error_message,
    efi.created_at
FROM extracted_file_items efi
JOIN ftp_file_registry fr ON fr.file_id = efi.file_id
ORDER BY efi.file_id DESC, efi.item_id ASC;

-- A6. Recorded file artifacts (SOURCE_ZIP, EXTRACTED_XML, LOG, REPORT)
SELECT
    fa.artifact_id,
    fa.file_id,
    fr.remote_file_name,
    fa.process_id,
    fa.artifact_type,
    fa.artifact_name,
    fa.storage_path,
    fa.file_size,
    fa.created_at
FROM file_artifacts fa
JOIN ftp_file_registry fr ON fr.file_id = fa.file_id
ORDER BY fa.artifact_id DESC;


-- -----------------------------------------------------------------------------
-- (B) HISTORY & BUSINESS COUNTS
-- -----------------------------------------------------------------------------

-- B1. Full processing history (all step attempts including failures and durations)
SELECT
    ar.run_reference,
    fr.file_id,
    fr.remote_file_name,
    psa.process_id,
    psa.step_name,
    psa.attempt_number,
    psa.step_status,
    psa.started_at,
    psa.completed_at,
    psa.duration_seconds,
    psa.records_processed,
    psa.error_message
FROM process_step_attempts psa
JOIN automation_runs ar ON ar.run_id = psa.run_id
JOIN process_manager pm ON pm.process_id = psa.process_id
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
ORDER BY psa.step_attempt_id DESC;

-- B2. Retry history (files that experienced retries or failure/HOLD/worker-loss events)
SELECT
    fpe.event_id,
    fpe.created_at,
    fr.file_id,
    fr.remote_file_name,
    fpe.process_id,
    ar.run_reference,
    fpe.event_type,
    fpe.event_message
FROM file_processing_events fpe
JOIN ftp_file_registry fr ON fr.file_id = fpe.file_id
LEFT JOIN automation_runs ar ON ar.run_id = fpe.run_id
WHERE fpe.event_type IN (
    'STEP_FAILED', 'RETRY_SCHEDULED', 'MOVED_TO_HOLD',
    'WORKER_LOST', 'INTERRUPTED', 'REQUEUED'
)
ORDER BY fpe.created_at DESC, fpe.event_id DESC;

-- B3. Business counts per target_table using ONLY the latest SUCCESS/PARTIAL
--     item-level update per (item_id, component_name) — never sums across retries
--     and preserves counts for items skipped by ITEM_LEVEL_RESUME after a prior
--     parent step failure.
SELECT
    ful.component_name,
    COALESCE(ful.target_table, '(unreported)') AS target_table,
    COUNT(DISTINCT ful.item_id) AS items_reported,
    COALESCE(SUM(COALESCE(ful.records_inserted, 0)), 0) AS total_inserted,
    COALESCE(SUM(COALESCE(ful.records_updated, 0)), 0) AS total_updated,
    COALESCE(SUM(COALESCE(ful.records_skipped, 0)), 0) AS total_skipped
FROM file_update_log ful
JOIN (
    SELECT
        ful_inner.item_id,
        ful_inner.component_name,
        MAX(ful_inner.step_attempt_id) AS latest_success_attempt_id
    FROM file_update_log ful_inner
    WHERE ful_inner.item_id IS NOT NULL
      AND ful_inner.update_status IN ('SUCCESS', 'PARTIAL')
    GROUP BY ful_inner.item_id, ful_inner.component_name
) latest_ok
    ON latest_ok.item_id = ful.item_id
    AND latest_ok.component_name = ful.component_name
    AND latest_ok.latest_success_attempt_id = ful.step_attempt_id
GROUP BY ful.component_name, COALESCE(ful.target_table, '(unreported)')
ORDER BY ful.component_name, target_table;
