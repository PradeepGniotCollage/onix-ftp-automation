-- V002: Process manager and step attempts tables

CREATE TABLE IF NOT EXISTS process_manager (
    process_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    process_status VARCHAR(20) NOT NULL,
    current_step VARCHAR(40) NULL,
    started_at DATETIME NULL,
    completed_at DATETIME NULL,
    last_heartbeat_at DATETIME NULL,
    retry_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    next_retry_at DATETIME NULL,
    error_message TEXT NULL,
    PRIMARY KEY (process_id),
    UNIQUE KEY uq_process_manager_file_id (file_id),
    KEY idx_process_manager_status_retry (process_status, next_retry_at),
    CONSTRAINT fk_process_manager_file
        FOREIGN KEY (file_id) REFERENCES ftp_file_registry (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_process_manager_status
        CHECK (process_status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    CONSTRAINT chk_process_manager_step
        CHECK (current_step IS NULL OR current_step IN (
            'DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY'
        )),
    CONSTRAINT chk_process_manager_retry_bounds
        CHECK (retry_count >= 0 AND retry_count <= max_retries)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS process_step_attempts (
    step_attempt_id BIGINT NOT NULL AUTO_INCREMENT,
    process_id BIGINT NOT NULL,
    run_id BIGINT NOT NULL,
    step_name VARCHAR(30) NOT NULL,
    attempt_number INT NOT NULL,
    step_status VARCHAR(20) NOT NULL,
    started_at DATETIME NULL,
    completed_at DATETIME NULL,
    duration_seconds INT NULL,
    records_processed BIGINT NULL,
    error_message TEXT NULL,
    PRIMARY KEY (step_attempt_id),
    UNIQUE KEY uq_step_attempt (process_id, step_name, attempt_number),
    CONSTRAINT fk_step_attempts_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_step_attempts_run
        FOREIGN KEY (run_id) REFERENCES automation_runs (run_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_step_attempts_name
        CHECK (step_name IN (
            'DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY'
        )),
    CONSTRAINT chk_step_attempts_status
        CHECK (step_status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
