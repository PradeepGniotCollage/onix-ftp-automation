-- V004: Global automation lock table and initial lock row seed

CREATE TABLE IF NOT EXISTS automation_lock (
    lock_id BIGINT NOT NULL AUTO_INCREMENT,
    lock_name VARCHAR(80) NOT NULL,
    process_id BIGINT NULL,
    worker_id VARCHAR(100) NULL,
    fencing_token BIGINT NOT NULL DEFAULT 0,
    lock_status VARCHAR(20) NOT NULL,
    locked_at DATETIME NULL,
    heartbeat_at DATETIME NULL,
    released_at DATETIME NULL,
    lease_timeout_seconds INT NOT NULL DEFAULT 300,
    PRIMARY KEY (lock_id),
    UNIQUE KEY uq_automation_lock_name (lock_name),
    CONSTRAINT fk_automation_lock_process
        FOREIGN KEY (process_id) REFERENCES process_manager (process_id)
        ON DELETE SET NULL,
    CONSTRAINT chk_automation_lock_status
        CHECK (lock_status IN ('LOCKED', 'RELEASED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT IGNORE INTO automation_lock (
    lock_name,
    fencing_token,
    lock_status,
    released_at,
    lease_timeout_seconds
) VALUES (
    'ONIX_GLOBAL_LOCK',
    0,
    'RELEASED',
    UTC_TIMESTAMP(),
    300
);
