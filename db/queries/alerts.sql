-- =============================================================================
-- ONIX FTP Automation - Operational Alert Queries
-- =============================================================================
-- All timestamp comparisons use MySQL UTC_TIMESTAMP().
-- =============================================================================

-- 1. Files currently on HOLD (require operator requeue or skip)
SELECT
    FILE_ID,
    SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME,
    FILE_PATH,
    STEP,
    RETRIES,
    MAX_RETRIES,
    ERROR_MSG,
    HEARTBEAT_AT
FROM tab_ftp_files
WHERE STATUS = 'HOLD'
ORDER BY FILE_ID ASC;

-- 2. Stale global lock (LOCKED with heartbeat older than LEASE_SEC)
SELECT
    LOCK_NAME,
    FILE_ID,
    WORKER_ID,
    FENCE_TOKEN,
    LOCKED_AT,
    HEARTBEAT_AT,
    LEASE_SEC,
    TIMESTAMPDIFF(SECOND, COALESCE(HEARTBEAT_AT, LOCKED_AT), UTC_TIMESTAMP()) AS seconds_since_heartbeat
FROM tab_app_locks
WHERE STATUS = 'LOCKED'
  AND COALESCE(HEARTBEAT_AT, LOCKED_AT) < DATE_SUB(UTC_TIMESTAMP(), INTERVAL LEASE_SEC SECOND);

-- 3. Processes stuck RUNNING (stale or missing heartbeat beyond lock LEASE_SEC)
SELECT
    ff.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    ff.STEP,
    ff.STARTED_AT,
    ff.HEARTBEAT_AT,
    COALESCE(CASE WHEN al.LEASE_SEC > 0 THEN al.LEASE_SEC ELSE NULL END, 300) AS effective_lease_seconds,
    TIMESTAMPDIFF(SECOND, COALESCE(ff.HEARTBEAT_AT, ff.STARTED_AT), UTC_TIMESTAMP()) AS seconds_without_heartbeat
FROM tab_ftp_files ff
LEFT JOIN tab_app_locks al ON al.LOCK_NAME = 'ONIX_GLOBAL_LOCK'
WHERE ff.STATUS = 'RUNNING'
  AND COALESCE(ff.HEARTBEAT_AT, ff.STARTED_AT) < DATE_SUB(
      UTC_TIMESTAMP(),
      INTERVAL COALESCE(CASE WHEN al.LEASE_SEC > 0 THEN al.LEASE_SEC ELSE NULL END, 300) SECOND
  )
ORDER BY ff.STARTED_AT ASC;

-- 4. Long-running processes (RUNNING for more than 30 minutes)
SELECT
    FILE_ID,
    SUBSTRING_INDEX(FILE_PATH, '/', -1) AS FILE_NAME,
    STEP,
    STARTED_AT,
    HEARTBEAT_AT,
    TIMESTAMPDIFF(SECOND, STARTED_AT, UTC_TIMESTAMP()) AS runtime_seconds
FROM tab_ftp_files
WHERE STATUS = 'RUNNING'
  AND STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1800 SECOND)
ORDER BY STARTED_AT ASC;

-- 5. Last successful file completion time
SELECT
    MAX(COMPLETED_AT) AS last_successful_completion_utc,
    TIMESTAMPDIFF(HOUR, MAX(COMPLETED_AT), UTC_TIMESTAMP()) AS hours_since_last_success
FROM tab_ftp_files
WHERE STATUS = 'COMPLETED';

-- 6. Recent operational alert events (last 24 hours)
SELECT
    fh.HISTORY_ID,
    fh.STARTED_AT AS event_at,
    fh.NAME AS event_type,
    fh.FILE_ID,
    SUBSTRING_INDEX(ff.FILE_PATH, '/', -1) AS FILE_NAME,
    fh.MESSAGE
FROM tab_file_history fh
JOIN tab_ftp_files ff ON ff.FILE_ID = fh.FILE_ID
WHERE fh.KIND = 'EVENT'
  AND fh.NAME IN ('MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED')
  AND fh.STARTED_AT >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
ORDER BY fh.STARTED_AT DESC, fh.HISTORY_ID DESC;

-- 7. Missing or invalid global lock configuration
SELECT
    'MISSING_OR_INVALID_GLOBAL_LOCK' AS alert_code,
    COUNT(*) AS matching_rows,
    MIN(LEASE_SEC) AS min_lease_sec
FROM tab_app_locks
WHERE LOCK_NAME = 'ONIX_GLOBAL_LOCK'
HAVING COUNT(*) <> 1 OR MIN(LEASE_SEC) <= 0 OR MIN(LEASE_SEC) IS NULL;

-- 8. Scan runs stuck in RUNNING state (> 15 minutes)
SELECT
    RUN_ID,
    CONCAT(CASE WHEN SLOT_DATE IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, RUN_ID) AS RUN_REF,
    STARTED_AT,
    TIMESTAMPDIFF(SECOND, STARTED_AT, UTC_TIMESTAMP()) AS runtime_seconds
FROM tab_scan
WHERE STATUS = 'RUNNING'
  AND STARTED_AT < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND)
ORDER BY STARTED_AT ASC;

-- 9. Queue items waiting while no processing is happening (no COMPLETED in 24h)
SELECT
    COUNT(*) AS queued_or_failed_count,
    MIN(FOUND_AT) AS oldest_waiting_utc
FROM tab_ftp_files
WHERE STATUS IN ('SCHEDULED', 'FAILED')
  AND NOT EXISTS (
      SELECT 1 FROM tab_ftp_files f2
      WHERE f2.STATUS = 'RUNNING'
  )
  AND NOT EXISTS (
      SELECT 1 FROM tab_ftp_files f3
      WHERE f3.STATUS = 'COMPLETED'
        AND f3.COMPLETED_AT >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
  )
HAVING COUNT(*) > 0;

-- 10. FTP clock-skew suspicion detected in recent runs
SELECT
    RUN_ID,
    CONCAT(CASE WHEN SLOT_DATE IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, RUN_ID) AS RUN_REF,
    STARTED_AT,
    CLOCK_SKEW
FROM tab_scan
WHERE CLOCK_SKEW > 0
ORDER BY RUN_ID DESC
LIMIT 10;
