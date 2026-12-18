-- ONIX FTP Automation - Rollback Upgrade (74-Column Schema -> Original Legacy V001..V003 Schema)
-- Prerequisite: maintenance mode enabled, daemon stopped, explicit rollback confirmation.
-- NOTE: Does NOT recreate schema_migrations with invented data.
-- WARNING: Restores structural columns removed by V004; non-derivable historical metadata
-- (timezone, notif_at, ftp_entries, failed, exact run_ref/lock_id/created_at/released_at)
-- is restored as NULL / defaults / synthesized values unless restored from mysqldump backup.

-- 1. Atomic multi-table rename back to legacy table names
RENAME TABLE
    tab_ftp_files TO ftp_files,
    tab_file_items TO file_items,
    tab_file_history TO file_history,
    tab_update_logs TO update_logs,
    tab_scan TO scan_runs,
    tab_app_locks TO app_locks;

-- 2. Drop new foreign keys prior to restoring column and index names
ALTER TABLE `app_locks` DROP FOREIGN KEY `fk_tab_app_locks_file`;
ALTER TABLE `update_logs` DROP FOREIGN KEY `fk_tab_update_logs_history`, DROP FOREIGN KEY `fk_tab_update_logs_item`;
ALTER TABLE `file_items` DROP FOREIGN KEY `fk_tab_file_items_file`;
ALTER TABLE `file_history` DROP FOREIGN KEY `fk_tab_file_history_file`, DROP FOREIGN KEY `fk_tab_file_history_run`;
ALTER TABLE `ftp_files` DROP FOREIGN KEY `fk_tab_ftp_files_run`;

-- 3. Drop new CHECK constraints prior to column renames
ALTER TABLE `ftp_files` DROP CHECK `chk_tab_ftp_files_file_status`, DROP CHECK `chk_tab_ftp_files_retry_bounds`, DROP CHECK `chk_tab_ftp_files_status`, DROP CHECK `chk_tab_ftp_files_step`;
ALTER TABLE `file_items` DROP CHECK `chk_tab_file_items_kind`, DROP CHECK `chk_tab_file_items_status`;
ALTER TABLE `file_history` DROP CHECK `chk_tab_file_history_attempt_positive`, DROP CHECK `chk_tab_file_history_duration_nonneg`, DROP CHECK `chk_tab_file_history_kind`, DROP CHECK `chk_tab_file_history_name`, DROP CHECK `chk_tab_file_history_step_status`;
ALTER TABLE `update_logs` DROP CHECK `chk_tab_update_logs_component`, DROP CHECK `chk_tab_update_logs_status`;
ALTER TABLE `scan_runs` DROP CHECK `chk_tab_scan_notif_status`, DROP CHECK `chk_tab_scan_status`;
ALTER TABLE `app_locks` DROP CHECK `chk_tab_app_locks_lease_positive`, DROP CHECK `chk_tab_app_locks_status`;

-- 4. Restore original lowercase column names and re-add dropped columns in exact V001..V003 positions
ALTER TABLE `ftp_files`
    RENAME COLUMN `FILE_ID` TO `file_id`,
    RENAME COLUMN `RUN_ID` TO `run_id`,
    RENAME COLUMN `FILE_PATH` TO `file_path`,
    RENAME COLUMN `FILE_SIZE` TO `file_size`,
    RENAME COLUMN `FILE_SEQ` TO `file_seq`,
    RENAME COLUMN `REMOTE_MTIME` TO `remote_mtime`,
    RENAME COLUMN `CHECKSUM` TO `checksum`,
    RENAME COLUMN `DEDUPE_KEY` TO `dedupe_key`,
    RENAME COLUMN `FOUND_AT` TO `found_at`,
    RENAME COLUMN `FILE_STATUS` TO `file_status`,
    RENAME COLUMN `STATUS` TO `status`,
    RENAME COLUMN `STEP` TO `step`,
    RENAME COLUMN `STARTED_AT` TO `started_at`,
    RENAME COLUMN `COMPLETED_AT` TO `completed_at`,
    RENAME COLUMN `HEARTBEAT_AT` TO `heartbeat_at`,
    RENAME COLUMN `RETRIES` TO `retries`,
    RENAME COLUMN `NETWORK_RETRIES` TO `network_retries`,
    RENAME COLUMN `MAX_RETRIES` TO `max_retries`,
    RENAME COLUMN `RETRY_AT` TO `retry_at`,
    RENAME COLUMN `ERROR_MSG` TO `error_msg`,
    ADD COLUMN `file_name` VARCHAR(255) NULL AFTER `run_id`;
UPDATE `ftp_files` SET `file_name` = LEFT(SUBSTRING_INDEX(`file_path`, '/', -1), 255);
ALTER TABLE `ftp_files` MODIFY COLUMN `file_name` VARCHAR(255) NOT NULL;

ALTER TABLE `file_items`
    RENAME COLUMN `ITEM_ID` TO `item_id`,
    RENAME COLUMN `FILE_ID` TO `file_id`,
    RENAME COLUMN `KIND` TO `kind`,
    RENAME COLUMN `NAME` TO `name`,
    RENAME COLUMN `PATH` TO `path`,
    RENAME COLUMN `PATH_HASH` TO `path_hash`,
    RENAME COLUMN `SIZE` TO `size`,
    RENAME COLUMN `CHECKSUM` TO `checksum`,
    RENAME COLUMN `STATUS` TO `status`,
    RENAME COLUMN `ERROR_MSG` TO `error_msg`,
    RENAME COLUMN `CREATED_AT` TO `created_at`;

ALTER TABLE `file_history`
    RENAME COLUMN `HISTORY_ID` TO `history_id`,
    RENAME COLUMN `FILE_ID` TO `file_id`,
    RENAME COLUMN `RUN_ID` TO `run_id`,
    RENAME COLUMN `KIND` TO `kind`,
    RENAME COLUMN `NAME` TO `name`,
    RENAME COLUMN `ATTEMPT_NO` TO `attempt_no`,
    RENAME COLUMN `STATUS` TO `status`,
    RENAME COLUMN `STARTED_AT` TO `started_at`,
    RENAME COLUMN `COMPLETED_AT` TO `completed_at`,
    RENAME COLUMN `DURATION_SEC` TO `duration_sec`,
    RENAME COLUMN `RECORDS` TO `records`,
    RENAME COLUMN `MESSAGE` TO `message`;

ALTER TABLE `update_logs`
    RENAME COLUMN `LOG_ID` TO `log_id`,
    RENAME COLUMN `HISTORY_ID` TO `history_id`,
    RENAME COLUMN `ITEM_ID` TO `item_id`,
    RENAME COLUMN `COMPONENT` TO `component`,
    RENAME COLUMN `TARGET_TABLE` TO `target_table`,
    RENAME COLUMN `INSERTED` TO `inserted`,
    RENAME COLUMN `UPDATED` TO `updated`,
    RENAME COLUMN `SKIPPED` TO `skipped`,
    RENAME COLUMN `STATUS` TO `status`,
    ADD COLUMN `file_id` BIGINT NULL AFTER `log_id`,
    ADD COLUMN `created_at` DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()) AFTER `status`;
UPDATE `update_logs` ul
JOIN `file_history` fh ON fh.`history_id` = ul.`history_id`
SET ul.`file_id` = fh.`file_id`,
    ul.`created_at` = COALESCE(fh.`completed_at`, fh.`started_at`);
ALTER TABLE `update_logs` MODIFY COLUMN `file_id` BIGINT NOT NULL;

ALTER TABLE `scan_runs`
    RENAME COLUMN `RUN_ID` TO `run_id`,
    RENAME COLUMN `STATUS` TO `status`,
    RENAME COLUMN `STARTED_AT` TO `started_at`,
    RENAME COLUMN `COMPLETED_AT` TO `completed_at`,
    RENAME COLUMN `DISCOVERED` TO `discovered`,
    RENAME COLUMN `SCHEDULED_COUNT` TO `queued`,
    RENAME COLUMN `CLOCK_SKEW` TO `clock_skew`,
    RENAME COLUMN `SLOT_DATE` TO `slot_date`,
    RENAME COLUMN `SLOT_TIME` TO `slot_time`,
    RENAME COLUMN `NOTIF_STATUS` TO `notif_status`,
    RENAME COLUMN `NOTIF_TYPE` TO `notif_type`,
    RENAME COLUMN `NOTIF_HASH` TO `notif_hash`,
    RENAME COLUMN `ERROR_MSG` TO `error_msg`,
    ADD COLUMN `run_ref` VARCHAR(80) NULL AFTER `run_id`,
    ADD COLUMN `completed` INT NOT NULL DEFAULT 0 AFTER `queued`,
    ADD COLUMN `failed` INT NOT NULL DEFAULT 0 AFTER `completed`,
    ADD COLUMN `ftp_entries` INT NULL AFTER `failed`,
    ADD COLUMN `timezone` VARCHAR(64) NULL AFTER `slot_time`,
    ADD COLUMN `notif_at` DATETIME NULL AFTER `notif_type`;
UPDATE `scan_runs`
SET `run_ref` = CONCAT(CASE WHEN `slot_date` IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, `run_id`),
    `completed` = (SELECT COUNT(*) FROM `ftp_files` ff WHERE ff.`run_id` = `scan_runs`.`run_id` AND ff.`status` = 'COMPLETED');
ALTER TABLE `scan_runs` MODIFY COLUMN `run_ref` VARCHAR(80) NOT NULL;

ALTER TABLE `app_locks`
    DROP PRIMARY KEY,
    RENAME COLUMN `LOCK_NAME` TO `lock_name`,
    RENAME COLUMN `FILE_ID` TO `file_id`,
    RENAME COLUMN `WORKER_ID` TO `worker_id`,
    RENAME COLUMN `FENCE_TOKEN` TO `fence_token`,
    RENAME COLUMN `STATUS` TO `status`,
    RENAME COLUMN `LOCKED_AT` TO `locked_at`,
    RENAME COLUMN `HEARTBEAT_AT` TO `heartbeat_at`,
    RENAME COLUMN `LEASE_SEC` TO `lease_sec`,
    RENAME COLUMN `LAST_LOOP_AT` TO `last_loop_at`,
    ADD COLUMN `lock_id` BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST,
    ADD COLUMN `released_at` DATETIME NULL AFTER `heartbeat_at`,
    ADD UNIQUE KEY `uq_app_locks_name` (`lock_name`);

-- 5. Restore original index names
ALTER TABLE `ftp_files`
    DROP INDEX `idx_tab_ftp_files_status_completed`,
    RENAME INDEX `fk_tab_ftp_files_run` TO `fk_ftp_files_run`,
    RENAME INDEX `idx_tab_ftp_files_file_status` TO `idx_ftp_files_file_status`,
    RENAME INDEX `idx_tab_ftp_files_ordering` TO `idx_ftp_files_ordering`,
    RENAME INDEX `idx_tab_ftp_files_status_retry` TO `idx_ftp_files_status_retry`,
    RENAME INDEX `uq_tab_ftp_files_dedupe` TO `uq_ftp_files_dedupe`;
ALTER TABLE `file_items` RENAME INDEX `idx_tab_file_items_file_kind` TO `idx_file_items_file_kind`, RENAME INDEX `uq_tab_file_items_path_hash` TO `uq_file_items_path_hash`;
ALTER TABLE `file_history` RENAME INDEX `idx_tab_file_history_file_time` TO `idx_file_history_file_time`, RENAME INDEX `idx_tab_file_history_run_kind` TO `idx_file_history_run_kind`, RENAME INDEX `uq_tab_file_history_step_attempt` TO `uq_file_history_step_attempt`;
ALTER TABLE `update_logs` RENAME INDEX `idx_tab_update_logs_attempt` TO `idx_update_logs_attempt`, RENAME INDEX `idx_tab_update_logs_item` TO `idx_update_logs_item`, ADD KEY `idx_update_logs_file` (`file_id`);
ALTER TABLE `scan_runs`
    DROP INDEX `idx_tab_scan_notif`,
    RENAME INDEX `idx_tab_scan_slot` TO `idx_scan_runs_slot`,
    ADD UNIQUE KEY `uq_scan_runs_ref` (`run_ref`);
ALTER TABLE `app_locks` RENAME INDEX `fk_tab_app_locks_file` TO `fk_app_locks_file`;

-- 6. Restore original foreign keys
ALTER TABLE `ftp_files`
    ADD CONSTRAINT `fk_ftp_files_run` FOREIGN KEY (`run_id`) REFERENCES `scan_runs` (`run_id`) ON DELETE RESTRICT;
ALTER TABLE `file_history`
    ADD CONSTRAINT `fk_file_history_file` FOREIGN KEY (`file_id`) REFERENCES `ftp_files` (`file_id`) ON DELETE RESTRICT,
    ADD CONSTRAINT `fk_file_history_run` FOREIGN KEY (`run_id`) REFERENCES `scan_runs` (`run_id`) ON DELETE SET NULL;
ALTER TABLE `file_items`
    ADD CONSTRAINT `fk_file_items_file` FOREIGN KEY (`file_id`) REFERENCES `ftp_files` (`file_id`) ON DELETE RESTRICT;
ALTER TABLE `update_logs`
    ADD CONSTRAINT `fk_update_logs_file` FOREIGN KEY (`file_id`) REFERENCES `ftp_files` (`file_id`) ON DELETE RESTRICT,
    ADD CONSTRAINT `fk_update_logs_history` FOREIGN KEY (`history_id`) REFERENCES `file_history` (`history_id`) ON DELETE RESTRICT,
    ADD CONSTRAINT `fk_update_logs_item` FOREIGN KEY (`item_id`) REFERENCES `file_items` (`item_id`) ON DELETE SET NULL;
ALTER TABLE `app_locks`
    ADD CONSTRAINT `fk_app_locks_file` FOREIGN KEY (`file_id`) REFERENCES `ftp_files` (`file_id`) ON DELETE SET NULL;

-- 7. Restore original CHECK constraints (using safe temporary constraint for SCHEDULED -> QUEUED rollback)
ALTER TABLE `scan_runs`
    ADD CONSTRAINT `chk_scan_runs_status` CHECK (status IN ('RUNNING', 'COMPLETED', 'FAILED', 'PARTIAL')),
    ADD CONSTRAINT `chk_scan_runs_notif_status` CHECK (notif_status IS NULL OR notif_status IN ('SENT', 'FAILED', 'SKIPPED', 'TEST_CAPTURED'));
ALTER TABLE `ftp_files`
    ADD CONSTRAINT `chk_ftp_files_file_status_tmp` CHECK (file_status IN ('DISCOVERED', 'QUEUED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_ftp_files_status_tmp` CHECK (status IN ('QUEUED', 'SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    ADD CONSTRAINT `chk_ftp_files_step` CHECK (step IS NULL OR step IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')),
    ADD CONSTRAINT `chk_ftp_files_retry_bounds` CHECK (retries >= 0 AND network_retries >= 0 AND retries >= network_retries AND (retries - network_retries) <= max_retries);
UPDATE `ftp_files` SET `status` = 'QUEUED' WHERE `status` = 'SCHEDULED';
UPDATE `ftp_files` SET `file_status` = 'QUEUED' WHERE `file_status` = 'SCHEDULED';
ALTER TABLE `ftp_files` DROP CHECK `chk_ftp_files_status_tmp`, DROP CHECK `chk_ftp_files_file_status_tmp`;
ALTER TABLE `ftp_files`
    ADD CONSTRAINT `chk_ftp_files_file_status` CHECK (file_status IN ('DISCOVERED', 'QUEUED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_ftp_files_status` CHECK (status IN ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED'));
ALTER TABLE `file_history`
    ADD CONSTRAINT `chk_file_history_kind` CHECK (kind IN ('STEP', 'EVENT')),
    ADD CONSTRAINT `chk_file_history_name` CHECK ((kind = 'STEP' AND name IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')) OR (kind = 'EVENT' AND name IN ('DISCOVERED', 'QUEUED', 'LOCKED', 'STEP_STARTED', 'STEP_SUCCESS', 'STEP_FAILED', 'STEP_SKIPPED', 'RETRY_SCHEDULED', 'MOVED_TO_HOLD', 'WORKER_LOST', 'INTERRUPTED', 'DUPLICATE_SKIPPED', 'SUPERSEDED', 'REMOTE_GONE', 'SKIPPED_BY_OPERATOR', 'REQUEUED', 'COMPLETED', 'HOUSEKEEPING_FAILED', 'HOUSEKEEPING_RECOVERED', 'REMOTE_ACTION_SKIPPED_CHANGED', 'FTP_CLOCK_SKEW', 'SCAN_EMPTY_SUSPECT'))),
    ADD CONSTRAINT `chk_file_history_step_status` CHECK (status IS NULL OR status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    ADD CONSTRAINT `chk_file_history_attempt_positive` CHECK (attempt_no IS NULL OR attempt_no >= 1),
    ADD CONSTRAINT `chk_file_history_duration_nonneg` CHECK (duration_sec IS NULL OR duration_sec >= 0);
ALTER TABLE `file_items`
    ADD CONSTRAINT `chk_file_items_kind` CHECK (kind IN ('ADD', 'XML', 'DD', 'UPD', 'OTHER', 'SOURCE_ZIP', 'EXTRACTED_XML', 'LOG', 'REPORT')),
    ADD CONSTRAINT `chk_file_items_status` CHECK (status IS NULL OR status IN ('EXTRACTED', 'PROCESSING', 'COMPLETED', 'FAILED'));
ALTER TABLE `update_logs`
    ADD CONSTRAINT `chk_update_logs_component` CHECK (component IN ('CODE_UPDATER', 'ONIX_ENGINE')),
    ADD CONSTRAINT `chk_update_logs_status` CHECK (status IN ('SUCCESS', 'FAILED', 'PARTIAL'));
ALTER TABLE `app_locks`
    ADD CONSTRAINT `chk_app_locks_status` CHECK (status IN ('LOCKED', 'RELEASED')),
    ADD CONSTRAINT `chk_app_locks_lease_positive` CHECK (lease_sec > 0);
