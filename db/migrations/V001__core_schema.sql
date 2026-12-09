-- V001: Consolidated ONIX FTP Automation tracking schema (6 operational tables)

CREATE TABLE IF NOT EXISTS scan_runs (
    run_id BIGINT NOT NULL AUTO_INCREMENT,
    run_ref VARCHAR(80) NOT NULL,
    status VARCHAR(20) NOT NULL,
    started_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    completed_at DATETIME NULL,
    discovered INT NOT NULL DEFAULT 0,
    queued INT NOT NULL DEFAULT 0,
    completed INT NOT NULL DEFAULT 0,
    failed INT NOT NULL DEFAULT 0,
    ftp_entries INT NULL,
    clock_skew INT NOT NULL DEFAULT 0,
    slot_date DATE NULL,
    slot_time VARCHAR(5) NULL,
    timezone VARCHAR(64) NULL,
    notif_status VARCHAR(20) NULL,
    notif_type VARCHAR(40) NULL,
    notif_at DATETIME NULL,
    notif_hash CHAR(64) NULL,
    error_msg TEXT NULL,
    PRIMARY KEY (run_id),
    UNIQUE KEY uq_scan_runs_ref (run_ref),
    KEY idx_scan_runs_slot (slot_date, slot_time),
    CONSTRAINT chk_scan_runs_status
        CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'PARTIAL')),
    CONSTRAINT chk_scan_runs_notif_status
        CHECK (notif_status IS NULL OR notif_status IN ('SENT', 'FAILED', 'SKIPPED', 'TEST_CAPTURED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ftp_files (
    file_id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    file_name VARCHAR(255) NOT NULL,
    file_path VARCHAR(1000) NOT NULL,
    file_size BIGINT NOT NULL,
    file_seq BIGINT NULL,
    remote_mtime DATETIME NULL,
    checksum VARCHAR(128) NULL,
    dedupe_key CHAR(64) NOT NULL,
    found_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    file_status VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    step VARCHAR(40) NULL,
    started_at DATETIME NULL,
    completed_at DATETIME NULL,
    heartbeat_at DATETIME NULL,
    retries INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    retry_at DATETIME NULL,
    error_msg TEXT NULL,
    PRIMARY KEY (file_id),
    UNIQUE KEY uq_ftp_files_dedupe (dedupe_key),
    KEY idx_ftp_files_file_status (file_status),
    KEY idx_ftp_files_status_retry (status, retry_at),
    KEY idx_ftp_files_ordering (file_seq, remote_mtime, found_at, file_id),
    CONSTRAINT fk_ftp_files_run
        FOREIGN KEY (run_id) REFERENCES scan_runs (run_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_ftp_files_file_status
        CHECK (file_status IN ('DISCOVERED', 'QUEUED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    CONSTRAINT chk_ftp_files_status
        CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    CONSTRAINT chk_ftp_files_step
        CHECK (step IS NULL OR step IN (
            'DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY'
        )),
    CONSTRAINT chk_ftp_files_retry_bounds
        CHECK (retries >= 0 AND retries <= max_retries)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS file_history (
    history_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    run_id BIGINT NULL,
    kind VARCHAR(10) NOT NULL,
    name VARCHAR(60) NOT NULL,
    attempt_no INT NULL,
    status VARCHAR(20) NULL,
    started_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    completed_at DATETIME NULL,
    duration_sec INT NULL,
    records BIGINT NULL,
    message TEXT NULL,
    PRIMARY KEY (history_id),
    UNIQUE KEY uq_file_history_step_attempt (file_id, name, attempt_no),
    KEY idx_file_history_file_time (file_id, started_at),
    KEY idx_file_history_run_kind (run_id, kind, name),
    CONSTRAINT fk_file_history_file
        FOREIGN KEY (file_id) REFERENCES ftp_files (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_file_history_run
        FOREIGN KEY (run_id) REFERENCES scan_runs (run_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_file_history_kind
        CHECK (kind IN ('STEP', 'EVENT')),
    CONSTRAINT chk_file_history_attempt_positive
        CHECK (attempt_no IS NULL OR attempt_no >= 1),
    CONSTRAINT chk_file_history_duration_nonneg
        CHECK (duration_sec IS NULL OR duration_sec >= 0),
    CONSTRAINT chk_file_history_step_status
        CHECK (status IS NULL OR status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    CONSTRAINT chk_file_history_name
        CHECK (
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
                'HOUSEKEEPING_FAILED', 'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'
            ))
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS file_items (
    item_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    kind VARCHAR(20) NOT NULL,
    name VARCHAR(255) NOT NULL,
    path VARCHAR(1000) NOT NULL,
    path_hash CHAR(64) NULL,
    size BIGINT NOT NULL,
    checksum VARCHAR(128) NULL,
    status VARCHAR(20) NULL,
    error_msg TEXT NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (item_id),
    UNIQUE KEY uq_file_items_path_hash (file_id, path_hash),
    KEY idx_file_items_file_kind (file_id, kind),
    CONSTRAINT fk_file_items_file
        FOREIGN KEY (file_id) REFERENCES ftp_files (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_file_items_kind
        CHECK (kind IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER', 'SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')),
    CONSTRAINT chk_file_items_status
        CHECK (status IS NULL OR status IN ('EXTRACTED', 'PROCESSING', 'COMPLETED', 'FAILED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS update_logs (
    log_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    history_id BIGINT NOT NULL,
    item_id BIGINT NULL,
    component VARCHAR(30) NOT NULL,
    target_table VARCHAR(255) NULL,
    inserted BIGINT NULL,
    updated BIGINT NULL,
    skipped BIGINT NULL,
    status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (log_id),
    KEY idx_update_logs_file (file_id),
    KEY idx_update_logs_item (item_id),
    KEY idx_update_logs_attempt (history_id),
    CONSTRAINT fk_update_logs_file
        FOREIGN KEY (file_id) REFERENCES ftp_files (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_update_logs_history
        FOREIGN KEY (history_id) REFERENCES file_history (history_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_update_logs_item
        FOREIGN KEY (item_id) REFERENCES file_items (item_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_update_logs_component
        CHECK (component IN ('CODE_UPDATER', 'ONIX_ENGINE')),
    CONSTRAINT chk_update_logs_status
        CHECK (status IN ('SUCCESS', 'FAILED', 'PARTIAL'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS app_locks (
    lock_id BIGINT NOT NULL AUTO_INCREMENT,
    lock_name VARCHAR(80) NOT NULL,
    file_id BIGINT NULL,
    worker_id VARCHAR(100) NULL,
    fence_token BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL,
    locked_at DATETIME NULL,
    heartbeat_at DATETIME NULL,
    released_at DATETIME NULL,
    lease_sec INT NOT NULL DEFAULT 300,
    PRIMARY KEY (lock_id),
    UNIQUE KEY uq_app_locks_name (lock_name),
    CONSTRAINT fk_app_locks_file
        FOREIGN KEY (file_id) REFERENCES ftp_files (file_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_app_locks_status
        CHECK (status IN ('LOCKED', 'RELEASED')),
    CONSTRAINT chk_app_locks_lease_positive
        CHECK (lease_sec > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO app_locks (
    lock_name,
    fence_token,
    status,
    released_at,
    lease_sec
) VALUES (
    'ONIX_GLOBAL_LOCK',
    0,
    'RELEASED',
    UTC_TIMESTAMP(),
    300
);
