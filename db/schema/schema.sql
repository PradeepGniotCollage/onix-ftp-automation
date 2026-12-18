-- ONIX FTP Automation - Final Production Schema (MySQL 8.0+)
-- Exactly six operational tables with UPPER_SNAKE_CASE columns; 74 columns total.
-- No separate migration tracking table.

CREATE TABLE tab_scan (
    RUN_ID BIGINT NOT NULL AUTO_INCREMENT,
    STATUS VARCHAR(20) NOT NULL,
    STARTED_AT DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    COMPLETED_AT DATETIME NULL,
    DISCOVERED INT NOT NULL DEFAULT 0,
    SCHEDULED_COUNT INT NOT NULL DEFAULT 0,
    CLOCK_SKEW INT NOT NULL DEFAULT 0,
    SLOT_DATE DATE NULL,
    SLOT_TIME VARCHAR(5) NULL,
    NOTIF_STATUS VARCHAR(20) NULL,
    NOTIF_TYPE VARCHAR(40) NULL,
    NOTIF_HASH CHAR(64) NULL,
    ERROR_MSG TEXT NULL,
    PRIMARY KEY (RUN_ID),
    KEY idx_tab_scan_slot (SLOT_DATE, SLOT_TIME),
    KEY idx_tab_scan_notif (NOTIF_TYPE, NOTIF_HASH, STARTED_AT),
    CONSTRAINT chk_tab_scan_status
        CHECK (STATUS IN ('RUNNING', 'COMPLETED', 'FAILED', 'PARTIAL')),
    CONSTRAINT chk_tab_scan_notif_status
        CHECK (NOTIF_STATUS IS NULL OR NOTIF_STATUS IN ('SENT', 'FAILED', 'SKIPPED', 'TEST_CAPTURED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE tab_ftp_files (
    FILE_ID BIGINT NOT NULL AUTO_INCREMENT,
    RUN_ID BIGINT NOT NULL,
    FILE_PATH VARCHAR(1000) NOT NULL,
    FILE_SIZE BIGINT NOT NULL,
    FILE_SEQ BIGINT NULL,
    REMOTE_MTIME DATETIME NULL,
    CHECKSUM VARCHAR(128) NULL,
    DEDUPE_KEY CHAR(64) NOT NULL,
    FOUND_AT DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    FILE_STATUS VARCHAR(20) NOT NULL,
    STATUS VARCHAR(20) NOT NULL,
    STEP VARCHAR(40) NULL,
    STARTED_AT DATETIME NULL,
    COMPLETED_AT DATETIME NULL,
    HEARTBEAT_AT DATETIME NULL,
    RETRIES INT NOT NULL DEFAULT 0,
    NETWORK_RETRIES INT NOT NULL DEFAULT 0,
    MAX_RETRIES INT NOT NULL DEFAULT 3,
    RETRY_AT DATETIME NULL,
    ERROR_MSG TEXT NULL,
    PRIMARY KEY (FILE_ID),
    UNIQUE KEY uq_tab_ftp_files_dedupe (DEDUPE_KEY),
    KEY idx_tab_ftp_files_file_status (FILE_STATUS),
    KEY idx_tab_ftp_files_status_retry (STATUS, RETRY_AT),
    KEY idx_tab_ftp_files_status_completed (STATUS, COMPLETED_AT, FILE_ID),
    KEY idx_tab_ftp_files_ordering (FILE_SEQ, REMOTE_MTIME, FOUND_AT, FILE_ID),
    KEY fk_tab_ftp_files_run (RUN_ID),
    CONSTRAINT fk_tab_ftp_files_run
        FOREIGN KEY (RUN_ID) REFERENCES tab_scan (RUN_ID)
        ON DELETE RESTRICT,
    CONSTRAINT chk_tab_ftp_files_file_status
        CHECK (FILE_STATUS IN ('DISCOVERED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    CONSTRAINT chk_tab_ftp_files_status
        CHECK (STATUS IN ('SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    CONSTRAINT chk_tab_ftp_files_step
        CHECK (
            STEP IS NULL OR STEP IN (
                'DOWNLOAD',
                'ZIP_VALIDATE',
                'EXTRACT',
                'CODE_UPDATER',
                'ONIX_ENGINE',
                'VERIFY'
            )
        ),
    CONSTRAINT chk_tab_ftp_files_retry_bounds
        CHECK (
            RETRIES >= 0
            AND NETWORK_RETRIES >= 0
            AND RETRIES >= NETWORK_RETRIES
            AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES
        )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE tab_file_history (
    HISTORY_ID BIGINT NOT NULL AUTO_INCREMENT,
    FILE_ID BIGINT NOT NULL,
    RUN_ID BIGINT NULL,
    KIND VARCHAR(10) NOT NULL,
    NAME VARCHAR(60) NOT NULL,
    ATTEMPT_NO INT NULL,
    STATUS VARCHAR(20) NULL,
    STARTED_AT DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    COMPLETED_AT DATETIME NULL,
    DURATION_SEC INT NULL,
    RECORDS BIGINT NULL,
    MESSAGE TEXT NULL,
    PRIMARY KEY (HISTORY_ID),
    UNIQUE KEY uq_tab_file_history_step_attempt (FILE_ID, NAME, ATTEMPT_NO),
    KEY idx_tab_file_history_file_time (FILE_ID, STARTED_AT),
    KEY idx_tab_file_history_run_kind (RUN_ID, KIND, NAME),
    CONSTRAINT fk_tab_file_history_file
        FOREIGN KEY (FILE_ID) REFERENCES tab_ftp_files (FILE_ID)
        ON DELETE RESTRICT,
    CONSTRAINT fk_tab_file_history_run
        FOREIGN KEY (RUN_ID) REFERENCES tab_scan (RUN_ID)
        ON DELETE SET NULL,
    CONSTRAINT chk_tab_file_history_kind
        CHECK (KIND IN ('STEP', 'EVENT')),
    CONSTRAINT chk_tab_file_history_name
        CHECK (
            (
                KIND = 'STEP'
                AND NAME IN (
                    'DOWNLOAD',
                    'ZIP_VALIDATE',
                    'EXTRACT',
                    'CODE_UPDATER',
                    'ONIX_ENGINE',
                    'VERIFY'
                )
            )
            OR (
                KIND = 'EVENT'
                AND NAME IN (
                    'DISCOVERED',
                    'QUEUED',
                    'LOCKED',
                    'STEP_STARTED',
                    'STEP_SUCCESS',
                    'STEP_FAILED',
                    'STEP_SKIPPED',
                    'RETRY_SCHEDULED',
                    'MOVED_TO_HOLD',
                    'WORKER_LOST',
                    'INTERRUPTED',
                    'DUPLICATE_SKIPPED',
                    'SUPERSEDED',
                    'REMOTE_GONE',
                    'SKIPPED_BY_OPERATOR',
                    'REQUEUED',
                    'COMPLETED',
                    'HOUSEKEEPING_FAILED',
                    'HOUSEKEEPING_RECOVERED',
                    'REMOTE_ACTION_SKIPPED_CHANGED',
                    'FTP_CLOCK_SKEW',
                    'SCAN_EMPTY_SUSPECT'
                )
            )
        ),
    CONSTRAINT chk_tab_file_history_step_status
        CHECK (STATUS IS NULL OR STATUS IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    CONSTRAINT chk_tab_file_history_attempt_positive
        CHECK (ATTEMPT_NO IS NULL OR ATTEMPT_NO >= 1),
    CONSTRAINT chk_tab_file_history_duration_nonneg
        CHECK (DURATION_SEC IS NULL OR DURATION_SEC >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE tab_file_items (
    ITEM_ID BIGINT NOT NULL AUTO_INCREMENT,
    FILE_ID BIGINT NOT NULL,
    KIND VARCHAR(20) NOT NULL,
    NAME VARCHAR(255) NOT NULL,
    PATH VARCHAR(1000) NOT NULL,
    PATH_HASH CHAR(64) NULL,
    SIZE BIGINT NOT NULL,
    CHECKSUM VARCHAR(128) NULL,
    STATUS VARCHAR(20) NULL,
    ERROR_MSG TEXT NULL,
    CREATED_AT DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()),
    PRIMARY KEY (ITEM_ID),
    UNIQUE KEY uq_tab_file_items_path_hash (FILE_ID, PATH_HASH),
    KEY idx_tab_file_items_file_kind (FILE_ID, KIND),
    CONSTRAINT fk_tab_file_items_file
        FOREIGN KEY (FILE_ID) REFERENCES tab_ftp_files (FILE_ID)
        ON DELETE RESTRICT,
    CONSTRAINT chk_tab_file_items_kind
        CHECK (KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER', 'SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')),
    CONSTRAINT chk_tab_file_items_status
        CHECK (STATUS IS NULL OR STATUS IN ('EXTRACTED', 'PROCESSING', 'COMPLETED', 'FAILED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE tab_update_logs (
    LOG_ID BIGINT NOT NULL AUTO_INCREMENT,
    HISTORY_ID BIGINT NOT NULL,
    ITEM_ID BIGINT NULL,
    COMPONENT VARCHAR(30) NOT NULL,
    TARGET_TABLE VARCHAR(255) NULL,
    INSERTED BIGINT NULL,
    UPDATED BIGINT NULL,
    SKIPPED BIGINT NULL,
    STATUS VARCHAR(20) NOT NULL,
    PRIMARY KEY (LOG_ID),
    KEY idx_tab_update_logs_item (ITEM_ID),
    KEY idx_tab_update_logs_attempt (HISTORY_ID),
    CONSTRAINT fk_tab_update_logs_history
        FOREIGN KEY (HISTORY_ID) REFERENCES tab_file_history (HISTORY_ID)
        ON DELETE RESTRICT,
    CONSTRAINT fk_tab_update_logs_item
        FOREIGN KEY (ITEM_ID) REFERENCES tab_file_items (ITEM_ID)
        ON DELETE SET NULL,
    CONSTRAINT chk_tab_update_logs_component
        CHECK (COMPONENT IN ('CODE_UPDATER', 'ONIX_ENGINE')),
    CONSTRAINT chk_tab_update_logs_status
        CHECK (STATUS IN ('SUCCESS', 'FAILED', 'PARTIAL'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE tab_app_locks (
    LOCK_NAME VARCHAR(80) NOT NULL,
    FILE_ID BIGINT NULL,
    WORKER_ID VARCHAR(100) NULL,
    FENCE_TOKEN BIGINT NOT NULL DEFAULT 0,
    STATUS VARCHAR(20) NOT NULL,
    LOCKED_AT DATETIME NULL,
    HEARTBEAT_AT DATETIME NULL,
    LEASE_SEC INT NOT NULL DEFAULT 300,
    LAST_LOOP_AT DATETIME NULL,
    PRIMARY KEY (LOCK_NAME),
    KEY fk_tab_app_locks_file (FILE_ID),
    CONSTRAINT fk_tab_app_locks_file
        FOREIGN KEY (FILE_ID) REFERENCES tab_ftp_files (FILE_ID)
        ON DELETE SET NULL,
    CONSTRAINT chk_tab_app_locks_status
        CHECK (STATUS IN ('LOCKED', 'RELEASED')),
    CONSTRAINT chk_tab_app_locks_lease_positive
        CHECK (LEASE_SEC > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

INSERT INTO tab_app_locks (
    LOCK_NAME,
    FENCE_TOKEN,
    STATUS,
    LEASE_SEC
) VALUES (
    'ONIX_GLOBAL_LOCK',
    0,
    'RELEASED',
    300
);
