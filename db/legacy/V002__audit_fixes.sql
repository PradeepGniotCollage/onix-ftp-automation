-- V002: Audit fixes for B4 (REMOTE_ACTION_SKIPPED_CHANGED), B9 (app_locks.last_loop_at),
-- and local housekeeping recovery event (HOUSEKEEPING_RECOVERED).

ALTER TABLE file_history
    DROP CHECK chk_file_history_name,
    ADD CONSTRAINT chk_file_history_name CHECK (
        (kind = 'STEP' AND name IN (
            'DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY'
        ))
        OR
        (kind = 'EVENT' AND name IN (
            'DISCOVERED', 'QUEUED', 'LOCKED',
            'STEP_STARTED', 'STEP_SUCCESS', 'STEP_FAILED', 'STEP_SKIPPED',
            'RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED',
            'DUPLICATE_SKIPPED', 'SUPERSEDED', 'SKIPPED_BY_OPERATOR',
            'REQUEUED', 'COMPLETED',
            'HOUSEKEEPING_FAILED', 'HOUSEKEEPING_RECOVERED',
            'REMOTE_ACTION_SKIPPED_CHANGED',
            'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'
        ))
    );

ALTER TABLE app_locks
    ADD COLUMN last_loop_at DATETIME NULL;
