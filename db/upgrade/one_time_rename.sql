-- ONIX FTP Automation - One-Time Controlled Schema Upgrade (Legacy V001..V003 -> 74-Column Final Schema)
-- Prerequisite: maintenance mode enabled, daemon stopped, no RUNNING files/scans,
-- and verified pre-upgrade mysqldump backup completed.
-- NOTE: MySQL DDL statements implicitly commit; do not claim full rollback atomicity.

-- 1. Atomic multi-table rename
RENAME TABLE
    ftp_files TO tab_ftp_files,
    file_items TO tab_file_items,
    file_history TO tab_file_history,
    update_logs TO tab_update_logs,
    scan_runs TO tab_scan,
    app_locks TO tab_app_locks;

-- 2. Drop foreign keys prior to column and index renames
ALTER TABLE `tab_app_locks` DROP FOREIGN KEY `fk_app_locks_file`;
ALTER TABLE `tab_update_logs` DROP FOREIGN KEY `fk_update_logs_file`, DROP FOREIGN KEY `fk_update_logs_history`, DROP FOREIGN KEY `fk_update_logs_item`;
ALTER TABLE `tab_file_items` DROP FOREIGN KEY `fk_file_items_file`;
ALTER TABLE `tab_file_history` DROP FOREIGN KEY `fk_file_history_file`, DROP FOREIGN KEY `fk_file_history_run`;
ALTER TABLE `tab_ftp_files` DROP FOREIGN KEY `fk_ftp_files_run`;

-- 3. Drop old CHECK constraints prior to column renames
ALTER TABLE `tab_ftp_files` DROP CHECK `chk_ftp_files_file_status`, DROP CHECK `chk_ftp_files_retry_bounds`, DROP CHECK `chk_ftp_files_status`, DROP CHECK `chk_ftp_files_step`;
ALTER TABLE `tab_file_items` DROP CHECK `chk_file_items_kind`, DROP CHECK `chk_file_items_status`;
ALTER TABLE `tab_file_history` DROP CHECK `chk_file_history_attempt_positive`, DROP CHECK `chk_file_history_duration_nonneg`, DROP CHECK `chk_file_history_kind`, DROP CHECK `chk_file_history_name`, DROP CHECK `chk_file_history_step_status`;
ALTER TABLE `tab_update_logs` DROP CHECK `chk_update_logs_component`, DROP CHECK `chk_update_logs_status`;
ALTER TABLE `tab_scan` DROP CHECK `chk_scan_runs_notif_status`, DROP CHECK `chk_scan_runs_status`;
ALTER TABLE `tab_app_locks` DROP CHECK `chk_app_locks_lease_positive`, DROP CHECK `chk_app_locks_status`;

-- 4. Rename retained columns to UPPER_SNAKE_CASE and remove redundant columns (V004+V005 included)
ALTER TABLE `tab_ftp_files`
    DROP COLUMN `file_name`,
    RENAME COLUMN `file_id` TO `FILE_ID`,
    RENAME COLUMN `run_id` TO `RUN_ID`,
    RENAME COLUMN `file_path` TO `FILE_PATH`,
    RENAME COLUMN `file_size` TO `FILE_SIZE`,
    RENAME COLUMN `file_seq` TO `FILE_SEQ`,
    RENAME COLUMN `remote_mtime` TO `REMOTE_MTIME`,
    RENAME COLUMN `checksum` TO `CHECKSUM`,
    RENAME COLUMN `dedupe_key` TO `DEDUPE_KEY`,
    RENAME COLUMN `found_at` TO `FOUND_AT`,
    RENAME COLUMN `file_status` TO `FILE_STATUS`,
    RENAME COLUMN `status` TO `STATUS`,
    RENAME COLUMN `step` TO `STEP`,
    RENAME COLUMN `started_at` TO `STARTED_AT`,
    RENAME COLUMN `completed_at` TO `COMPLETED_AT`,
    RENAME COLUMN `heartbeat_at` TO `HEARTBEAT_AT`,
    RENAME COLUMN `retries` TO `RETRIES`,
    RENAME COLUMN `network_retries` TO `NETWORK_RETRIES`,
    RENAME COLUMN `max_retries` TO `MAX_RETRIES`,
    RENAME COLUMN `retry_at` TO `RETRY_AT`,
    RENAME COLUMN `error_msg` TO `ERROR_MSG`;
ALTER TABLE `tab_file_items`
    RENAME COLUMN `item_id` TO `ITEM_ID`,
    RENAME COLUMN `file_id` TO `FILE_ID`,
    RENAME COLUMN `kind` TO `KIND`,
    RENAME COLUMN `name` TO `NAME`,
    RENAME COLUMN `path` TO `PATH`,
    RENAME COLUMN `path_hash` TO `PATH_HASH`,
    RENAME COLUMN `size` TO `SIZE`,
    RENAME COLUMN `checksum` TO `CHECKSUM`,
    RENAME COLUMN `status` TO `STATUS`,
    RENAME COLUMN `error_msg` TO `ERROR_MSG`,
    RENAME COLUMN `created_at` TO `CREATED_AT`;
ALTER TABLE `tab_file_history`
    RENAME COLUMN `history_id` TO `HISTORY_ID`,
    RENAME COLUMN `file_id` TO `FILE_ID`,
    RENAME COLUMN `run_id` TO `RUN_ID`,
    RENAME COLUMN `kind` TO `KIND`,
    RENAME COLUMN `name` TO `NAME`,
    RENAME COLUMN `attempt_no` TO `ATTEMPT_NO`,
    RENAME COLUMN `status` TO `STATUS`,
    RENAME COLUMN `started_at` TO `STARTED_AT`,
    RENAME COLUMN `completed_at` TO `COMPLETED_AT`,
    RENAME COLUMN `duration_sec` TO `DURATION_SEC`,
    RENAME COLUMN `records` TO `RECORDS`,
    RENAME COLUMN `message` TO `MESSAGE`;
ALTER TABLE `tab_update_logs`
    DROP INDEX `idx_update_logs_file`,
    DROP COLUMN `file_id`,
    DROP COLUMN `created_at`,
    RENAME COLUMN `log_id` TO `LOG_ID`,
    RENAME COLUMN `history_id` TO `HISTORY_ID`,
    RENAME COLUMN `item_id` TO `ITEM_ID`,
    RENAME COLUMN `component` TO `COMPONENT`,
    RENAME COLUMN `target_table` TO `TARGET_TABLE`,
    RENAME COLUMN `inserted` TO `INSERTED`,
    RENAME COLUMN `updated` TO `UPDATED`,
    RENAME COLUMN `skipped` TO `SKIPPED`,
    RENAME COLUMN `status` TO `STATUS`;
ALTER TABLE `tab_scan`
    DROP INDEX `uq_scan_runs_ref`,
    DROP COLUMN `run_ref`,
    DROP COLUMN `completed`,
    DROP COLUMN `failed`,
    DROP COLUMN `ftp_entries`,
    DROP COLUMN `timezone`,
    DROP COLUMN `notif_at`,
    RENAME COLUMN `run_id` TO `RUN_ID`,
    RENAME COLUMN `status` TO `STATUS`,
    RENAME COLUMN `started_at` TO `STARTED_AT`,
    RENAME COLUMN `completed_at` TO `COMPLETED_AT`,
    RENAME COLUMN `discovered` TO `DISCOVERED`,
    RENAME COLUMN `queued` TO `SCHEDULED_COUNT`,
    RENAME COLUMN `clock_skew` TO `CLOCK_SKEW`,
    RENAME COLUMN `slot_date` TO `SLOT_DATE`,
    RENAME COLUMN `slot_time` TO `SLOT_TIME`,
    RENAME COLUMN `notif_status` TO `NOTIF_STATUS`,
    RENAME COLUMN `notif_type` TO `NOTIF_TYPE`,
    RENAME COLUMN `notif_hash` TO `NOTIF_HASH`,
    RENAME COLUMN `error_msg` TO `ERROR_MSG`;
ALTER TABLE `tab_app_locks`
    MODIFY COLUMN `lock_id` BIGINT NOT NULL;
ALTER TABLE `tab_app_locks`
    DROP PRIMARY KEY,
    DROP INDEX `uq_app_locks_name`,
    DROP COLUMN `lock_id`,
    DROP COLUMN `released_at`,
    RENAME COLUMN `lock_name` TO `LOCK_NAME`,
    RENAME COLUMN `file_id` TO `FILE_ID`,
    RENAME COLUMN `worker_id` TO `WORKER_ID`,
    RENAME COLUMN `fence_token` TO `FENCE_TOKEN`,
    RENAME COLUMN `status` TO `STATUS`,
    RENAME COLUMN `locked_at` TO `LOCKED_AT`,
    RENAME COLUMN `heartbeat_at` TO `HEARTBEAT_AT`,
    RENAME COLUMN `lease_sec` TO `LEASE_SEC`,
    RENAME COLUMN `last_loop_at` TO `LAST_LOOP_AT`,
    ADD PRIMARY KEY (`LOCK_NAME`);

-- 5. Rename retained indexes consistently
ALTER TABLE `tab_ftp_files`
    RENAME INDEX `fk_ftp_files_run` TO `fk_tab_ftp_files_run`,
    RENAME INDEX `idx_ftp_files_file_status` TO `idx_tab_ftp_files_file_status`,
    RENAME INDEX `idx_ftp_files_ordering` TO `idx_tab_ftp_files_ordering`,
    RENAME INDEX `idx_ftp_files_status_retry` TO `idx_tab_ftp_files_status_retry`,
    RENAME INDEX `uq_ftp_files_dedupe` TO `uq_tab_ftp_files_dedupe`,
    ADD KEY `idx_tab_ftp_files_status_completed` (`STATUS`, `COMPLETED_AT`, `FILE_ID`);
ALTER TABLE `tab_file_items` RENAME INDEX `idx_file_items_file_kind` TO `idx_tab_file_items_file_kind`, RENAME INDEX `uq_file_items_path_hash` TO `uq_tab_file_items_path_hash`;
ALTER TABLE `tab_file_history` RENAME INDEX `idx_file_history_file_time` TO `idx_tab_file_history_file_time`, RENAME INDEX `idx_file_history_run_kind` TO `idx_tab_file_history_run_kind`, RENAME INDEX `uq_file_history_step_attempt` TO `uq_tab_file_history_step_attempt`;
ALTER TABLE `tab_update_logs` RENAME INDEX `idx_update_logs_attempt` TO `idx_tab_update_logs_attempt`, RENAME INDEX `idx_update_logs_item` TO `idx_tab_update_logs_item`;
ALTER TABLE `tab_scan`
    RENAME INDEX `idx_scan_runs_slot` TO `idx_tab_scan_slot`,
    ADD KEY `idx_tab_scan_notif` (`NOTIF_TYPE`, `NOTIF_HASH`, `STARTED_AT`);
ALTER TABLE `tab_app_locks` RENAME INDEX `fk_app_locks_file` TO `fk_tab_app_locks_file`;

-- 6. Re-add foreign keys with updated identifier names
ALTER TABLE `tab_ftp_files`
    ADD CONSTRAINT `fk_tab_ftp_files_run` FOREIGN KEY (`RUN_ID`) REFERENCES `tab_scan` (`RUN_ID`) ON DELETE RESTRICT;
ALTER TABLE `tab_file_history`
    ADD CONSTRAINT `fk_tab_file_history_file` FOREIGN KEY (`FILE_ID`) REFERENCES `tab_ftp_files` (`FILE_ID`) ON DELETE RESTRICT,
    ADD CONSTRAINT `fk_tab_file_history_run` FOREIGN KEY (`RUN_ID`) REFERENCES `tab_scan` (`RUN_ID`) ON DELETE SET NULL;
ALTER TABLE `tab_file_items`
    ADD CONSTRAINT `fk_tab_file_items_file` FOREIGN KEY (`FILE_ID`) REFERENCES `tab_ftp_files` (`FILE_ID`) ON DELETE RESTRICT;
ALTER TABLE `tab_update_logs`
    ADD CONSTRAINT `fk_tab_update_logs_history` FOREIGN KEY (`HISTORY_ID`) REFERENCES `tab_file_history` (`HISTORY_ID`) ON DELETE RESTRICT,
    ADD CONSTRAINT `fk_tab_update_logs_item` FOREIGN KEY (`ITEM_ID`) REFERENCES `tab_file_items` (`ITEM_ID`) ON DELETE SET NULL;
ALTER TABLE `tab_app_locks`
    ADD CONSTRAINT `fk_tab_app_locks_file` FOREIGN KEY (`FILE_ID`) REFERENCES `tab_ftp_files` (`FILE_ID`) ON DELETE SET NULL;

-- 7. Re-add CHECK constraints (using safe temporary constraint for QUEUED -> SCHEDULED status migration)
ALTER TABLE `tab_scan`
    ADD CONSTRAINT `chk_tab_scan_status` CHECK (STATUS IN ('RUNNING', 'COMPLETED', 'FAILED', 'PARTIAL')),
    ADD CONSTRAINT `chk_tab_scan_notif_status` CHECK (NOTIF_STATUS IS NULL OR NOTIF_STATUS IN ('SENT', 'FAILED', 'SKIPPED', 'TEST_CAPTURED'));
ALTER TABLE `tab_ftp_files`
    ADD CONSTRAINT `chk_tab_ftp_files_file_status_tmp` CHECK (FILE_STATUS IN ('DISCOVERED', 'QUEUED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_tab_ftp_files_status_tmp` CHECK (STATUS IN ('QUEUED', 'SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    ADD CONSTRAINT `chk_tab_ftp_files_step` CHECK (STEP IS NULL OR STEP IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')),
    ADD CONSTRAINT `chk_tab_ftp_files_retry_bounds` CHECK (RETRIES >= 0 AND NETWORK_RETRIES >= 0 AND RETRIES >= NETWORK_RETRIES AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES);
UPDATE `tab_ftp_files` SET `STATUS` = 'SCHEDULED' WHERE `STATUS` = 'QUEUED';
UPDATE `tab_ftp_files` SET `FILE_STATUS` = 'SCHEDULED' WHERE `FILE_STATUS` = 'QUEUED';
ALTER TABLE `tab_ftp_files` DROP CHECK `chk_tab_ftp_files_status_tmp`, DROP CHECK `chk_tab_ftp_files_file_status_tmp`;
ALTER TABLE `tab_ftp_files`
    ADD CONSTRAINT `chk_tab_ftp_files_file_status` CHECK (FILE_STATUS IN ('DISCOVERED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_tab_ftp_files_status` CHECK (STATUS IN ('SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED'));
ALTER TABLE `tab_file_history`
    ADD CONSTRAINT `chk_tab_file_history_kind` CHECK (KIND IN ('STEP', 'EVENT')),
    ADD CONSTRAINT `chk_tab_file_history_name` CHECK ((KIND = 'STEP' AND NAME IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')) OR (KIND = 'EVENT' AND NAME IN ('DISCOVERED', 'QUEUED', 'LOCKED', 'STEP_STARTED', 'STEP_SUCCESS', 'STEP_FAILED', 'STEP_SKIPPED', 'RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED', 'DUPLICATE_SKIPPED', 'SUPERSEDED', 'REMOTE_GONE', 'SKIPPED_BY_OPERATOR', 'REQUEUED', 'COMPLETED', 'HOUSEKEEPING_FAILED', 'HOUSEKEEPING_RECOVERED', 'REMOTE_ACTION_SKIPPED_CHANGED', 'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'))),
    ADD CONSTRAINT `chk_tab_file_history_step_status` CHECK (STATUS IS NULL OR STATUS IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    ADD CONSTRAINT `chk_tab_file_history_attempt_positive` CHECK (ATTEMPT_NO IS NULL OR ATTEMPT_NO >= 1),
    ADD CONSTRAINT `chk_tab_file_history_duration_nonneg` CHECK (DURATION_SEC IS NULL OR DURATION_SEC >= 0);
ALTER TABLE `tab_file_items`
    ADD CONSTRAINT `chk_tab_file_items_kind` CHECK (KIND IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER', 'SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')),
    ADD CONSTRAINT `chk_tab_file_items_status` CHECK (STATUS IS NULL OR STATUS IN ('EXTRACTED', 'PROCESSING', 'COMPLETED', 'FAILED'));
ALTER TABLE `tab_update_logs`
    ADD CONSTRAINT `chk_tab_update_logs_component` CHECK (COMPONENT IN ('CODE_UPDATER', 'ONIX_ENGINE')),
    ADD CONSTRAINT `chk_tab_update_logs_status` CHECK (STATUS IN ('SUCCESS', 'FAILED', 'PARTIAL'));
ALTER TABLE `tab_app_locks`
    ADD CONSTRAINT `chk_tab_app_locks_status` CHECK (STATUS IN ('LOCKED', 'RELEASED')),
    ADD CONSTRAINT `chk_tab_app_locks_lease_positive` CHECK (LEASE_SEC > 0);

-- 8. Wrapper drops schema_migrations ONLY after all post-upgrade verification checks pass.
