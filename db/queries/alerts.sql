-- =============================================================================
-- ONIX FTP Automation - Operational Alert Queries
-- =============================================================================
-- All timestamp comparisons use MySQL UTC_TIMESTAMP().
-- =============================================================================

-- 1. Files currently on HOLD (require operator requeue or skip)
SELECT
    pm.process_id,
    pm.file_id,
    fr.remote_file_name,
    fr.remote_file_path,
    pm.current_step,
    pm.retry_count,
    pm.max_retries,
    pm.error_message,
    pm.last_heartbeat_at
FROM process_manager pm
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
WHERE pm.process_status = 'HOLD'
ORDER BY pm.process_id ASC;

-- 2. Stale global lock (LOCKED with heartbeat older than lease_timeout_seconds)
SELECT
    lock_id,
    lock_name,
    process_id,
    worker_id,
    fencing_token,
    locked_at,
    heartbeat_at,
    lease_timeout_seconds,
    TIMESTAMPDIFF(SECOND, COALESCE(heartbeat_at, locked_at), UTC_TIMESTAMP()) AS seconds_since_heartbeat
FROM automation_lock
WHERE lock_status = 'LOCKED'
  AND COALESCE(heartbeat_at, locked_at) < DATE_SUB(UTC_TIMESTAMP(), INTERVAL lease_timeout_seconds SECOND);

-- 3. Processes stuck RUNNING (stale or missing heartbeat beyond lock lease_timeout_seconds)
SELECT
    pm.process_id,
    pm.file_id,
    fr.remote_file_name,
    pm.current_step,
    pm.started_at,
    pm.last_heartbeat_at,
    COALESCE(CASE WHEN al.lease_timeout_seconds > 0 THEN al.lease_timeout_seconds ELSE NULL END, 300) AS effective_lease_seconds,
    TIMESTAMPDIFF(SECOND, COALESCE(pm.last_heartbeat_at, pm.started_at), UTC_TIMESTAMP()) AS seconds_without_heartbeat
FROM process_manager pm
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
LEFT JOIN automation_lock al ON al.lock_name = 'ONIX_GLOBAL_LOCK'
WHERE pm.process_status = 'RUNNING'
  AND COALESCE(pm.last_heartbeat_at, pm.started_at) < DATE_SUB(
      UTC_TIMESTAMP(),
      INTERVAL COALESCE(CASE WHEN al.lease_timeout_seconds > 0 THEN al.lease_timeout_seconds ELSE NULL END, 300) SECOND
  )
ORDER BY pm.started_at ASC;

-- 4. Long-running processes (RUNNING for more than 30 minutes)
SELECT
    pm.process_id,
    pm.file_id,
    fr.remote_file_name,
    pm.current_step,
    pm.started_at,
    pm.last_heartbeat_at,
    TIMESTAMPDIFF(SECOND, pm.started_at, UTC_TIMESTAMP()) AS runtime_seconds
FROM process_manager pm
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
WHERE pm.process_status = 'RUNNING'
  AND pm.started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 1800 SECOND)
ORDER BY pm.started_at ASC;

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
FROM process_manager
WHERE process_status = 'COMPLETED';

-- 7. Recent operational alert events (last 24 hours)
SELECT
    fpe.event_id,
    fpe.created_at,
    fpe.event_type,
    fpe.file_id,
    fr.remote_file_name,
    fpe.process_id,
    fpe.event_message
FROM file_processing_events fpe
JOIN ftp_file_registry fr ON fr.file_id = fpe.file_id
WHERE fpe.event_type IN ('MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED')
  AND fpe.created_at >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
ORDER BY fpe.created_at DESC, fpe.event_id DESC;

-- 8. Missing or invalid global lock configuration
SELECT
    'MISSING_OR_INVALID_GLOBAL_LOCK' AS alert_code,
    COUNT(*) AS matching_rows,
    MIN(lease_timeout_seconds) AS min_lease_timeout_seconds
FROM automation_lock
WHERE lock_name = 'ONIX_GLOBAL_LOCK'
HAVING COUNT(*) <> 1 OR MIN(lease_timeout_seconds) <= 0 OR MIN(lease_timeout_seconds) IS NULL;

-- 9. Automation runs stuck in RUNNING state (> 15 minutes)
SELECT
    run_id,
    run_reference,
    started_at,
    TIMESTAMPDIFF(SECOND, started_at, UTC_TIMESTAMP()) AS runtime_seconds,
    ftp_entries_seen
FROM automation_runs
WHERE run_status = 'RUNNING'
  AND started_at < DATE_SUB(UTC_TIMESTAMP(), INTERVAL 900 SECOND)
ORDER BY started_at ASC;

-- 10. Queue items waiting while no processing is happening (no COMPLETED in 24h)
SELECT
    COUNT(*) AS queued_or_failed_count,
    MIN(fr.discovered_at) AS oldest_waiting_utc
FROM process_manager pm
JOIN ftp_file_registry fr ON fr.file_id = pm.file_id
WHERE pm.process_status IN ('QUEUED', 'FAILED')
  AND NOT EXISTS (
      SELECT 1 FROM process_manager p2
      WHERE p2.process_status = 'RUNNING'
  )
  AND NOT EXISTS (
      SELECT 1 FROM process_manager p3
      WHERE p3.process_status = 'COMPLETED'
        AND p3.completed_at >= DATE_SUB(UTC_TIMESTAMP(), INTERVAL 24 HOUR)
  )
HAVING COUNT(*) > 0;

-- 11. FTP clock-skew suspicion detected in recent runs
SELECT
    run_id,
    run_reference,
    started_at,
    clock_skew_count
FROM automation_runs
WHERE clock_skew_count > 0
ORDER BY run_id DESC
LIMIT 10;
