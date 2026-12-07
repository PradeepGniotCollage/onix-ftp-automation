-- V006: Add automation_runs.error_message, ftp_entries_seen, and extend event types

ALTER TABLE automation_runs
    ADD COLUMN error_message TEXT NULL,
    ADD COLUMN ftp_entries_seen INT NULL;

ALTER TABLE file_processing_events
    DROP CHECK chk_events_type;

ALTER TABLE file_processing_events
    ADD CONSTRAINT chk_events_type
    CHECK (event_type IN (
        'DISCOVERED', 'QUEUED', 'LOCKED',
        'STEP_STARTED', 'STEP_SUCCESS', 'STEP_FAILED', 'STEP_SKIPPED',
        'RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED',
        'DUPLICATE_SKIPPED', 'SUPERSEDED', 'SKIPPED_BY_OPERATOR',
        'REQUEUED', 'COMPLETED',
        'HOUSEKEEPING_FAILED', 'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'
    ));
