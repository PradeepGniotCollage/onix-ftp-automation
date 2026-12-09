-- =============================================================================
-- ONIX FTP Automation - Operational Alert Queries
-- =============================================================================
-- All timestamp comparisons use MySQL UTC_TIMESTAMP().
-- =============================================================================

-- 1. Files currently on HOLD (require operator requeue or skip)
SELECT
    file_id,
    file_name,
    file_path,
    step,
    retries,
    max_retries,
    error_msg,
    heartbeat_at
FROM ftp_files
WHERE status = 'HOLD'
ORDER BY file_id ASC;

-- 2. Stale global lock (LOCKED with heartbeat older than lease_sec)
SELECT
    lock_id,
    lock_name,
    file_id,
    worker_id,
    fence_token,
    locked_at,
    heartbeat_at,
    lease_sec,
    TIMESTAMPDIFF(SECOND, COALESCE(heartbeat_at, locked_at), UTC_TIMESTAMP()) AS seconds_since_heartbeat
FROM app_locks
WHERE status = 'LOCKED'
  AND COALESCE(heartbeat_at, locked_at) < DATE_SUB(UTC_TIMESTAMP(), INTERVAL lease_sec SECOND);

-- 3. Processes stuck RUNNING (stale or missing heartbeat beyond lock lease_sec)
SELECT
    ff.file_id,
    ff.file_name,
    ff.step,
    ff.started_at,
    ff.heartbeat_at,
    COALESCE(CASE WHEN al.lease_sec > 0 THEN al.lease_sec ELSE NULL END, 300) AS effective_lease_seconds,
    TIMESTAMPDIFF(SECOND, COALESCE(ff.heartbeat_at, ff.started_at), UTC_TIMESTAMP()) AS seconds_without_heartbeat
FROM ftp_files ff
LEFT JOIN app_locks al ON al.lock_name = 'ONIX_GLOBAL_LOCK'
WHERE ff.status = 'RUNNING'
  AND COALESCE(ff.heartbeat_at, ff.started_at) < DATE_SUB(
      UTC_TIMESTAMP(),
      INTERVAL COALESCE(CASE WHEN al.lease_sec > 0 THEN al.lease_sec ELSE NULL END, 300) SECOND
  )
ORDER BY ff.started_at ASC;

-- 4. Long-running processes (RUNNING for more than 30 minutes)
SELECT
    file_id,
    file_name,
    step,
    started_at,
    heartbeat_at,
    TIMESTAMPDIFF(SECOND, started_at, UTC_TIMESTAMP()) AS runtime_seconds
FROM ftp_files
WHERE status = 'RUNNING'
  AND started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1800 SECOND)
ORDER BY started_at ASC;

-- 5. Failed or half-applied schema migrations
SELECT
    version,
    filename,
    checksum,
    status,
    applied_at,
    error_message
FROM schema_migrations
WHERE status IN ('STARTED', 'FAILED')
ORDER BY version ASC;

-- 6. Last successful file completion time
SELECT
    MAX(completed_at) AS last_successful_completion_utc,
    TIMESTAMPDIFF(HOUR, MAX(completed_at), UTC_TIMESTAMP()) AS hours_since_last_success
FROM ftp_files
WHERE status = 'COMPLETED';

-- 7. Recent operational alert events (last 24 hours)
SELECT
    fh.history_id,
    fh.started_at AS event_at,
    fh.name AS event_type,
    fh.file_id,
    ff.file_name,
    fh.message
FROM file_history fh
JOIN ftp_files ff ON ff.file_id = fh.file_id
WHERE fh.kind = 'EVENT'
  AND fh.name IN ('MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED')
  AND fh.started_at >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
ORDER BY fh.started_at DESC, fh.history_id DESC;

-- 8. Missing or invalid global lock configuration
SELECT
    'MISSING_OR_INVALID_GLOBAL_LOCK' AS alert_code,
    COUNT(*) AS matching_rows,
    MIN(lease_sec) AS min_lease_sec
FROM app_locks
WHERE lock_name = 'ONIX_GLOBAL_LOCK'
HAVING COUNT(*) <> 1 OR MIN(lease_sec) <= 0 OR MIN(lease_sec) IS NULL;

-- 9. Scan runs stuck in RUNNING state (> 15 minutes)
SELECT
    run_id,
    run_ref,
    started_at,
    TIMESTAMPDIFF(SECOND, started_at, UTC_TIMESTAMP()) AS runtime_seconds,
    ftp_entries
FROM scan_runs
WHERE status = 'RUNNING'
  AND started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND)
ORDER BY started_at ASC;

-- 10. Queue items waiting while no processing is happening (no COMPLETED in 24h)
SELECT
    COUNT(*) AS queued_or_failed_count,
    MIN(found_at) AS oldest_waiting_utc
FROM ftp_files
WHERE status IN ('QUEUED', 'FAILED')
  AND NOT EXISTS (
      SELECT 1 FROM ftp_files f2
      WHERE f2.status = 'RUNNING'
  )
  AND NOT EXISTS (
      SELECT 1 FROM ftp_files f3
      WHERE f3.status = 'COMPLETED'
        AND f3.completed_at >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
  )
HAVING COUNT(*) > 0;

-- 11. FTP clock-skew suspicion detected in recent runs
SELECT
    run_id,
    run_ref,
    started_at,
    clock_skew
FROM scan_runs
WHERE clock_skew > 0
ORDER BY run_id DESC
LIMIT 10;
