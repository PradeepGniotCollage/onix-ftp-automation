-- V001: Automation runs and FTP file registry tables

CREATE TABLE IF NOT EXISTS automation_runs (
    run_id BIGINT NOT NULL AUTO_INCREMENT,
    run_reference VARCHAR(80) NOT NULL,
    run_status VARCHAR(20) NOT NULL,
    started_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    completed_at DATETIME NULL,
    files_discovered INT NOT NULL DEFAULT 0,
    files_queued INT NOT NULL DEFAULT 0,
    files_completed INT NOT NULL DEFAULT 0,
    files_failed INT NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id),
    UNIQUE KEY uq_automation_runs_reference (run_reference),
    CONSTRAINT chk_automation_runs_status
        CHECK (run_status IN ('RUNNING', 'COMPLETED', 'FAILED', 'PARTIAL'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ftp_file_registry (
    file_id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    remote_file_name VARCHAR(255) NOT NULL,
    remote_file_path VARCHAR(1000) NOT NULL,
    file_size BIGINT NOT NULL,
    remote_modified_at DATETIME NULL,
    checksum VARCHAR(128) NULL,
    discovered_at DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    file_status VARCHAR(20) NOT NULL,
    dedupe_key CHAR(64) NOT NULL,
    PRIMARY KEY (file_id),
    UNIQUE KEY uq_ftp_file_registry_dedupe_key (dedupe_key),
    KEY idx_ftp_file_registry_status (file_status),
    CONSTRAINT fk_ftp_file_registry_run
        FOREIGN KEY (run_id) REFERENCES automation_runs (run_id)
        ON DELETE RESTRICT,
    CONSTRAINT chk_ftp_file_registry_status
        CHECK (file_status IN ('DISCOVERED', 'QUEUED', 'DOWNLOADED', 'DUPLICATE', 'FAILED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
