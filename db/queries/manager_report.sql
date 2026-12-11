-- =============================================================================
-- ONIX FTP Automation - Manager Report Queries
-- =============================================================================
-- All timestamps in the tracking schema are stored in UTC.
--
-- IMPORTANT SEMANTIC DIFFERENCE BETWEEN SECTION (A) AND SECTION (B):
--   Section (A) CURRENT STATE reflects the latest operational status of each
--   file, step, and item right now. If an item's latest attempt FAILED,
--   Section (A) shows that item as FAILED.
--
--   Section (B) HISTORY reports historical attempts, retries, and business
--   table counts. For business counts (inserted/updated/skipped per
--   target_table), Section (B) uses ONLY the latest SUCCESS or PARTIAL
--   attempt per (item_id, component) and NEVER sums counts across retries.
--   Consequently, if an item previously succeeded and a later retry FAILED,
--   Section (A) shows FAILED while Section (B) still reflects the older
--   successful attempt's counts.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- (A) CURRENT STATE
-- -----------------------------------------------------------------------------

-- A1. Summary counts of total files received, pending, completed, failed/HOLD, duplicates
SELECT
    COUNT(*) AS total_files_received,
    COALESCE(SUM(CASE WHEN status = 'QUEUED' THEN 1 ELSE 0 END), 0) AS pending_queued_files,
    COALESCE(SUM(CASE WHEN status = 'RUNNING' THEN 1 ELSE 0 END), 0) AS currently_processing_files,
    COALESCE(SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END), 0) AS successfully_processed_files,
    COALESCE(SUM(CASE WHEN status IN ('FAILED', 'HOLD') THEN 1 ELSE 0 END), 0) AS failed_or_hold_files,
    COALESCE(SUM(CASE WHEN file_status = 'DUPLICATE' OR status = 'SKIPPED' THEN 1 ELSE 0 END), 0) AS duplicate_or_skipped_files
FROM ftp_files;

-- A2. Currently active file and lock holder
SELECT
    al.lock_name,
    al.status AS lock_status,
    al.worker_id,
    al.fence_token,
    al.locked_at,
    al.heartbeat_at,
    ff.file_id,
    ff.file_name,
    ff.step,
    ff.started_at
FROM app_locks al
LEFT JOIN ftp_files ff ON ff.file_id = al.file_id
WHERE al.lock_name = 'ONIX_GLOBAL_LOCK';

-- A3. Files discovered today (UTC) with current status
SELECT
    file_id,
    file_name,
    file_size,
    file_status,
    status,
    step,
    retries,
    max_retries,
    retry_at,
    error_msg,
    found_at
FROM ftp_files
WHERE found_at >= DATE(UTC_TIMESTAMP())
ORDER BY found_at DESC, file_id DESC;

-- A4. Latest attempt overall per (file_id, step)
SELECT
    fh.file_id,
    ff.file_name,
    fh.name AS step_name,
    fh.attempt_no,
    fh.status AS step_status,
    fh.started_at,
    fh.completed_at,
    fh.duration_sec,
    fh.records,
    fh.message
FROM file_history fh
JOIN (
    SELECT file_id, name, MAX(attempt_no) AS max_attempt
    FROM file_history
    WHERE kind = 'STEP'
    GROUP BY file_id, name
) latest
    ON latest.file_id = fh.file_id
    AND latest.name = fh.name
    AND latest.max_attempt = fh.attempt_no
JOIN ftp_files ff ON ff.file_id = fh.file_id
WHERE fh.kind = 'STEP'
ORDER BY fh.file_id DESC, fh.history_id DESC;

-- A5. Current item statuses (extracted ZIP entries)
SELECT
    fi.file_id,
    ff.file_name,
    fi.item_id,
    fi.name,
    fi.kind,
    fi.path,
    fi.status,
    fi.error_msg,
    fi.created_at
FROM file_items fi
JOIN ftp_files ff ON ff.file_id = fi.file_id
WHERE fi.kind IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER')
ORDER BY fi.file_id DESC, fi.item_id ASC;

-- A6. Recorded file artifacts (SOURCE_ZIP, EXTRACTED_XML, LOG, REPORT)
SELECT
    fi.item_id,
    fi.file_id,
    ff.file_name,
    fi.kind,
    fi.name,
    fi.path,
    fi.size,
    fi.created_at
FROM file_items fi
JOIN ftp_files ff ON ff.file_id = fi.file_id
WHERE fi.kind IN ('SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')
ORDER BY fi.item_id DESC;


-- -----------------------------------------------------------------------------
-- (B) HISTORY & BUSINESS COUNTS
-- -----------------------------------------------------------------------------

-- B1. Full processing history (all step attempts including failures and durations)
SELECT
    sr.run_ref,
    ff.file_id,
    ff.file_name,
    fh.name AS step_name,
    fh.attempt_no,
    fh.status AS step_status,
    fh.started_at,
    fh.completed_at,
    fh.duration_sec,
    fh.records,
    fh.message
FROM file_history fh
LEFT JOIN scan_runs sr ON sr.run_id = fh.run_id
JOIN ftp_files ff ON ff.file_id = fh.file_id
WHERE fh.kind = 'STEP'
ORDER BY fh.history_id DESC;

-- B2. Retry history (files that experienced retries or failure/HOLD/worker-loss events)
SELECT
    fh.history_id,
    fh.started_at AS event_at,
    ff.file_id,
    ff.file_name,
    sr.run_ref,
    fh.name AS event_type,
    fh.message
FROM file_history fh
JOIN ftp_files ff ON ff.file_id = fh.file_id
LEFT JOIN scan_runs sr ON sr.run_id = fh.run_id
WHERE fh.kind = 'EVENT'
  AND fh.name IN (
      'STEP_FAILED', 'RETRY_SCHEDULED', 'MOVED_TO_HOLD',
      'WORKER_LOST', 'INTERRUPTED', 'REQUEUED'
  )
ORDER BY fh.started_at DESC, fh.history_id DESC;

-- B3. Business counts per target_table using ONLY the latest SUCCESS/PARTIAL
--     item-level update per (item_id, component) — never sums across retries
--     and preserves counts for items skipped by ITEM_LEVEL_RESUME after a prior
--     parent step failure.
SELECT
    ul.component,
    COALESCE(ul.target_table, '(unreported)') AS target_table,
    COUNT(DISTINCT ul.item_id) AS items_reported,
    COALESCE(SUM(COALESCE(ul.inserted, 0)), 0) AS total_inserted,
    COALESCE(SUM(COALESCE(ul.updated, 0)), 0) AS total_updated,
    COALESCE(SUM(COALESCE(ul.skipped, 0)), 0) AS total_skipped
FROM update_logs ul
JOIN (
    SELECT
        ul_inner.item_id,
        ul_inner.component,
        MAX(ul_inner.history_id) AS latest_success_history_id
    FROM update_logs ul_inner
    WHERE ul_inner.item_id IS NOT NULL
      AND ul_inner.status IN ('SUCCESS', 'PARTIAL')
    GROUP BY ul_inner.item_id, ul_inner.component
) latest_ok
    ON latest_ok.item_id = ul.item_id
    AND latest_ok.component = ul.component
    AND latest_ok.latest_success_history_id = ul.history_id
GROUP BY ul.component, COALESCE(ul.target_table, '(unreported)')
ORDER BY ul.component, target_table;
