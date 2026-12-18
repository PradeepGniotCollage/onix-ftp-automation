-- V003: Separate network retry budget (B28) and REMOTE_GONE skipped event (B29).

ALTER TABLE ftp_files
    ADD COLUMN network_retries INT NOT NULL DEFAULT 0 AFTER retries;

ALTER TABLE ftp_files
    DROP CHECK chk_ftp_files_retry_bounds,
    ADD CONSTRAINT chk_ftp_files_retry_bounds CHECK (
        retries >= 0
        AND network_retries >= 0
        AND retries >= network_retries
        AND (retries - network_retries) <= max_retries
    );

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
            'DUPLICATE_SKIPPED', 'SUPERSEDED', 'REMOTE_GONE', 'SKIPPED_BY_OPERATOR',
            'REQUEUED', 'COMPLETED',
            'HOUSEKEEPING_FAILED', 'HOUSEKEEPING_RECOVERED',
            'REMOTE_ACTION_SKIPPED_CHANGED',
            'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'
        ))
    );
