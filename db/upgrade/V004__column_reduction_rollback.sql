-- ONIX FTP Automation - Rollback for Column Reduction Migration (75 -> 85 columns)
-- Prerequisite: maintenance mode confirmed, daemon stopped, explicit rollback confirmation.
-- WARNING & LIMITATIONS:
--   Structural rollback restores the 85-column schema and backfills derivable values:
--     - tab_fto_files.FILE_NAME backfilled from SUBSTRING_INDEX(FILE_PATH, '/', -1)
--     - tab_update_logs.FILE_ID backfilled from tab_file_history.FILE_ID via HISTORY_ID
--     - tab_scan.RUN_REF synthesized as CONCAT(CASE WHEN SLOT_DATE IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, RUN_ID)
--     - tab_update_logs.CREATED_AT bounded approximation backfilled from COALESCE(fh.COMPLETED_AT, fh.STARTED_AT)
--   IRREVERSIBLE HISTORICAL VALUES (cannot be reconstructed from schema alone without backup):
--     - tab_scan.TIMEZONE, tab_scan.NOTIF_AT, tab_scan.FTP_ENTRIES -> restored as NULL
--     - tab_scan.FAILED -> restored as 0
--     - tab_app_locks.RELEASED_AT -> restored as NULL
--     - Exact original tab_scan.RUN_REF / tab_app_locks.LOCK_ID / tab_update_logs.CREATED_AT values
--   Use the verified pre-upgrade mysqldump backup if exact historical values are needed.

-- 1. tab_app_locks: restore LOCK_ID (auto_increment PK), uq_tab_app_locks_name, and RELEASED_AT
ALTER TABLE `tab_app_locks`
    DROP PRIMARY KEY,
    ADD COLUMN `LOCK_ID` BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST,
    ADD COLUMN `RELEASED_AT` DATETIME NULL AFTER `HEARTBEAT_AT`,
    ADD UNIQUE KEY `uq_tab_app_locks_name` (`LOCK_NAME`);

-- 2. tab_update_logs: restore FILE_ID (backfilled from tab_file_history) and CREATED_AT
ALTER TABLE `tab_update_logs`
    ADD COLUMN `FILE_ID` BIGINT NULL AFTER `LOG_ID`,
    ADD COLUMN `CREATED_AT` DATETIME NOT NULL DEFAULT (UTC_TIMESTAMP()) AFTER `STATUS`;

UPDATE `tab_update_logs` ul
JOIN `tab_file_history` fh ON fh.`HISTORY_ID` = ul.`HISTORY_ID`
SET ul.`FILE_ID` = fh.`FILE_ID`,
    ul.`CREATED_AT` = COALESCE(fh.`COMPLETED_AT`, fh.`STARTED_AT`);

ALTER TABLE `tab_update_logs`
    MODIFY COLUMN `FILE_ID` BIGINT NOT NULL,
    ADD KEY `idx_tab_update_logs_file` (`FILE_ID`),
    ADD CONSTRAINT `fk_tab_update_logs_file` FOREIGN KEY (`FILE_ID`) REFERENCES `tab_fto_files` (`FILE_ID`) ON DELETE RESTRICT;

-- 3. tab_fto_files: restore FILE_NAME and backfill from FILE_PATH
ALTER TABLE `tab_fto_files`
    ADD COLUMN `FILE_NAME` VARCHAR(255) NULL AFTER `RUN_ID`;

UPDATE `tab_fto_files`
SET `FILE_NAME` = LEFT(SUBSTRING_INDEX(`FILE_PATH`, '/', -1), 255);

ALTER TABLE `tab_fto_files`
    MODIFY COLUMN `FILE_NAME` VARCHAR(255) NOT NULL;

-- 4. tab_scan: restore RUN_REF, FAILED, FTP_ENTRIES, TIMEZONE, NOTIF_AT in original order
ALTER TABLE `tab_scan`
    ADD COLUMN `RUN_REF` VARCHAR(80) NULL AFTER `RUN_ID`,
    ADD COLUMN `FAILED` INT NOT NULL DEFAULT 0 AFTER `COMPLETED`,
    ADD COLUMN `FTP_ENTRIES` INT NULL AFTER `FAILED`,
    ADD COLUMN `TIMEZONE` VARCHAR(64) NULL AFTER `SLOT_TIME`,
    ADD COLUMN `NOTIF_AT` DATETIME NULL AFTER `NOTIF_TYPE`;

UPDATE `tab_scan`
SET `RUN_REF` = CONCAT(CASE WHEN `SLOT_DATE` IS NOT NULL THEN 'SCAN-' ELSE 'RUN-' END, `RUN_ID`);

ALTER TABLE `tab_scan`
    MODIFY COLUMN `RUN_REF` VARCHAR(80) NOT NULL,
    ADD UNIQUE KEY `uq_tab_scan_ref` (`RUN_REF`);
