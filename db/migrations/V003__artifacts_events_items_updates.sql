-- V003: File artifacts, processing events, extracted items, and update log tables

CREATE TABLE IF NOT EXISTS file_artifacts (
    artifact_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    process_id BIGINT NOT NULL,
    artifact_type VARCHAR(30) NOT NULL,
    artifact_name VARCHAR(255) NOT NULL,
    storage_path VARCHAR(1000) NOT NULL,
    file_size BIGINT NOT NULL,
    checksum VARCHAR(128) NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (artifact_id),
    CONSTRAINT fk_file_artifacts_file
        FOREIGN KEY (file_id) REFERENCES ftp_file_registry (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_file_artifacts_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_file_artifacts_type
        CHECK (artifact_type IN ('SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS file_processing_events (
    event_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    process_id BIGINT NULL,
    run_id BIGINT NULL,
    event_type VARCHAR(60) NOT NULL,
    event_message TEXT NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (event_id),
    KEY idx_events_file_created (file_id, created_at),
    KEY idx_events_run_type (run_id, event_type),
    CONSTRAINT fk_events_file
        FOREIGN KEY (file_id) REFERENCES ftp_file_registry (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_events_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE SET NULL,
    CONSTRAINT fk_events_run
        FOREIGN KEY (run_id) REFERENCES automation_runs (run_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_events_type
        CHECK (event_type IN (
            'DISCOVERED', 'QUEUED', 'LOCKED',
            'STEP_STARTED', 'STEP_SUCCESS', 'STEP_FAILED', 'STEP_SKIPPED',
            'RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED',
            'DUPLICATE_SKIPPED', 'SUPERSEDED', 'SKIPPED_BY_OPERATOR',
            'REQUEUED', 'COMPLETED'
        ))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS extracted_file_items (
    item_id BIGINT NOT NULL AUTO_INCREMENT,
    file_id BIGINT NOT NULL,
    process_id BIGINT NOT NULL,
    item_name VARCHAR(255) NOT NULL,
    item_type VARCHAR(20) NOT NULL,
    storage_path VARCHAR(1000) NOT NULL,
    item_path_hash CHAR(64) NOT NULL,
    file_size BIGINT NOT NULL,
    checksum VARCHAR(128) NULL,
    item_status VARCHAR(20) NOT NULL,
    error_message TEXT NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (item_id),
    UNIQUE KEY uq_file_item_path_hash (file_id, item_path_hash),
    CONSTRAINT fk_extracted_items_file
        FOREIGN KEY (file_id) REFERENCES ftp_file_registry (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_extracted_items_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_extracted_items_type
        CHECK (item_type IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER')),
    CONSTRAINT chk_extracted_items_status
        CHECK (item_status IN ('EXTRACTED', 'PROCESSING', 'COMPLETED', 'FAILED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS file_update_log (
    update_id BIGINT NOT NULL AUTO_INCREMENT,
    process_id BIGINT NOT NULL,
    file_id BIGINT NOT NULL,
    step_attempt_id BIGINT NOT NULL,
    item_id BIGINT NULL,
    component_name VARCHAR(30) NOT NULL,
    target_table VARCHAR(255) NULL,
    records_inserted BIGINT NULL,
    records_updated BIGINT NULL,
    records_skipped BIGINT NULL,
    update_status VARCHAR(20) NOT NULL,
    created_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (update_id),
    KEY idx_update_log_process (process_id),
    KEY idx_update_log_item (item_id),
    CONSTRAINT fk_update_log_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_update_log_file
        FOREIGN KEY (file_id) REFERENCES ftp_file_registry (file_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_update_log_step_attempt
        FOREIGN KEY (step_attempt_id) REFERENCES process_step_attempts (step_attempt_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_update_log_item
        FOREIGN KEY (item_id) REFERENCES extracted_file_items (item_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_update_log_component
        CHECK (component_name IN ('CODE_UPDATER', 'ONIX_ENGINE')),
    CONSTRAINT chk_update_log_status
        CHECK (update_status IN ('SUCCESS', 'FAILED', 'PARTIAL'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
