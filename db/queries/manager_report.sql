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
    COALESCE(SUM(CASE WHEN STATUS = 'SCHEDULED' THEN 1 ELSE 0 END), 0) AS pending_queued_files,
    COALESCE(SUM(CASE WHEN STATUS = 'RUNNING' THEN 1 ELSE 0 END), 0) AS currently_processing_files,
    COALESCE(SUM(CASE WHEN STATUS = 'COMPLETED' THEN 1 ELSE 0 END), 0) AS successfully_processed_files,
    COALESCE(SUM(CASE WHEN STATUS IN ('FAILED', 'HOLD') THEN 1 ELSE 0 END), 0) AS failed_or_hold_files,
    COALESCE(SUM(CASE WHEN FILE_STATUS = 'DUPLICATE' OR STATUS = 'SKIPPED' THEN 1 ELSE 0 END), 0) AS duplicate_or_skipped_files
FROM tab_fto_files;

-- A2. Currently active file and lock holder
SELECT
    al.LOCK_NAME,
    al.STATUS AS lock_status,
    al.WORKER_ID,
    al.FENCE_TOKEN,
    al.LOCKED_AT,
    al.HEARTBEAT_AT,
    ff.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    ff.STEP,
    ff.STARTED_AT
FROM tab_app_locks al
LEFT JOIN tab_fto_files ff ON ff.FILE_ID = al.FILE_ID
WHERE al.LOCK_NAME = 'ONIX_GLOBAL_LOCK';

-- A3. Files discovered today (UTC) with current status
SELECT
    FILE_ID,
    SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME,
    FILE_SIZE,
    FILE_STATUS,
    STATUS,
    STEP,
    RETRIES,
    MAX_RETRIES,
    RETRY_AT,
    ERROR_MSG,
    FOUND_AT
FROM tab_fto_files
WHERE FOUND_AT >= DATE(UTC_TIMESTAMP())
ORDER BY FOUND_AT DESC, FILE_ID DESC;

-- A4. Latest attempt overall per (FILE_ID, STEP)
SELECT
    fh.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    fh.NAME AS step_name,
    fh.ATTEMPT_NO,
    fh.STATUS AS step_status,
    fh.STARTED_AT,
    fh.COMPLETED_AT,
    fh.DURATION_SEC,
    fh.RECORDS,
    fh.MESSAGE
FROM tab_file_history fh
JOIN (
    SELECT FILE_ID, NAME, MAX(ATTEMPT_NO) AS max_attempt
    FROM tab_file_history
    WHERE KIND = 'STEP'
    GROUP BY FILE_ID, NAME
) latest
    ON latest.FILE_ID = fh.FILE_ID
    AND latest.NAME = fh.NAME
    AND latest.max_attempt = fh.ATTEMPT_NO
JOIN tab_fto_files ff ON ff.FILE_ID = fh.FILE_ID
WHERE fh.KIND = 'STEP'
ORDER BY fh.FILE_ID DESC, fh.HISTORY_ID DESC;

-- A5. Current item statuses (extracted ZIP entries)
SELECT
    fi.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    fi.ITEM_ID,
    fi.NAME,
    fi.KIND,
    fi.PATH,
    fi.STATUS,
    fi.ERROR_MSG,
    fi.CREATED_AT
FROM tab_file_items fi
JOIN tab_fto_files ff ON ff.FILE_ID = fi.FILE_ID
WHERE fi.KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER')
ORDER BY fi.FILE_ID DESC, fi.ITEM_ID ASC;

-- A6. Recorded file artifacts (SOURCE_ZIP, EXTRACTED_XML, LOG, REPORT)
SELECT
    fi.ITEM_ID,
    fi.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    fi.KIND,
    fi.NAME,
    fi.PATH,
    fi.SIZE,
    fi.CREATED_AT
FROM tab_file_items fi
JOIN tab_fto_files ff ON ff.FILE_ID = fi.FILE_ID
WHERE fi.KIND IN ('SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')
ORDER BY fi.ITEM_ID DESC;


-- -----------------------------------------------------------------------------
-- (B) HISTORY & BUSINESS COUNTS
-- -----------------------------------------------------------------------------

-- B1. Full processing history (all step attempts including failures and durations)
SELECT
    CASE
        WHEN sr.RUN_ID IS NULL THEN NULL
        ELSE CONCAT(CASE WHEN sr.SLOT_DATE IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, sr.RUN_ID)
    END AS RUN_REF,
    ff.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    fh.NAME AS step_name,
    fh.ATTEMPT_NO,
    fh.STATUS AS step_status,
    fh.STARTED_AT,
    fh.COMPLETED_AT,
    fh.DURATION_SEC,
    fh.RECORDS,
    fh.MESSAGE
FROM tab_file_history fh
LEFT JOIN tab_scan sr ON sr.RUN_ID = fh.RUN_ID
JOIN tab_fto_files ff ON ff.FILE_ID = fh.FILE_ID
WHERE fh.KIND = 'STEP'
ORDER BY fh.HISTORY_ID DESC;

-- B2. Retry history (files that experienced retries or failure/HOLD/worker-loss events)
SELECT
    fh.HISTORY_ID,
    fh.STARTED_AT AS event_at,
    ff.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    CASE
        WHEN sr.RUN_ID IS NULL THEN NULL
        ELSE CONCAT(CASE WHEN sr.SLOT_DATE IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, sr.RUN_ID)
    END AS RUN_REF,
    fh.NAME AS event_type,
    fh.MESSAGE
FROM tab_file_history fh
JOIN tab_fto_files ff ON ff.FILE_ID = fh.FILE_ID
LEFT JOIN tab_scan sr ON sr.RUN_ID = fh.RUN_ID
WHERE fh.KIND = 'EVENT'
  AND fh.NAME IN (
      'STEP_FAILED', 'RETRY_SCHEDULED', 'MOVED_TO_HOLD',
      'WORKER_LOST', 'INTERRUPTED', 'REQUEUED'
  )
ORDER BY fh.STARTED_AT DESC, fh.HISTORY_ID DESC;

-- B3. Business counts per TARGET_TABLE using ONLY the latest SUCCESS/PARTIAL
--     item-level update per (ITEM_ID, COMPONENT) — never sums across retries
--     and preserves counts for items skipped by ITEM_LEVEL_RESUME after a prior
--     parent step failure.
SELECT
    ul.COMPONENT,
    COALESCE(ul.TARGET_TABLE, '(unreported)') AS target_table,
    COUNT(DISTINCT ul.ITEM_ID) AS items_reported,
    COALESCE(SUM(COALESCE(ul.INSERTED, 0)), 0) AS total_inserted,
    COALESCE(SUM(COALESCE(ul.UPDATED, 0)), 0) AS total_updated,
    COALESCE(SUM(COALESCE(ul.SKIPPED, 0)), 0) AS total_skipped
FROM tab_update_logs ul
JOIN (
    SELECT
        ul_inner.ITEM_ID,
        ul_inner.COMPONENT,
        MAX(ul_inner.HISTORY_ID) AS latest_success_history_id
    FROM tab_update_logs ul_inner
    WHERE ul_inner.ITEM_ID IS NOT NULL
      AND ul_inner.STATUS IN ('SUCCESS', 'PARTIAL')
    GROUP BY ul_inner.ITEM_ID, ul_inner.COMPONENT
) latest_ok
    ON latest_ok.ITEM_ID = ul.ITEM_ID
    AND latest_ok.COMPONENT = ul.COMPONENT
    AND latest_ok.latest_success_history_id = ul.HISTORY_ID
GROUP BY ul.COMPONENT, COALESCE(ul.TARGET_TABLE, '(unreported)')
ORDER BY ul.COMPONENT, target_table;
