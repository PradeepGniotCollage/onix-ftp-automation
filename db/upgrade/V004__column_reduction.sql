-- ONIX FTP Automation - Forward Column Reduction Migration (V004: 85 -> 75 columns)
-- Prerequisite: maintenance mode confirmed, daemon stopped, ONIX_GLOBAL_LOCK='RELEASED',
-- 0 RUNNING rows in tab_fto_files and tab_scan, and verified mysqldump backup completed.
-- IRREVERSIBLE DATA LOSS IF EXECUTED WITHOUT BACKUP:
--   tab_scan.TIMEZONE, tab_scan.NOTIF_AT, tab_scan.RUN_REF, tab_scan.FTP_ENTRIES,
--   tab_scan.FAILED, tab_update_logs.CREATED_AT, tab_app_locks.LOCK_ID, tab_app_locks.RELEASED_AT.
-- Recoverable/derivable columns dropped:
--   tab_fto_files.FILE_NAME (derivable via SUBSTRING_INDEX(FILE_PATH, '/', -1)),
--   tab_update_logs.FILE_ID (derivable via NOT NULL HISTORY_ID -> tab_file_history.FILE_ID).

-- 1. tab_scan: remove TIMEZONE, NOTIF_AT, RUN_REF (+ uq_tab_scan_ref), FTP_ENTRIES, FAILED
ALTER TABLE `tab_scan`
    DROP INDEX `uq_tab_scan_ref`,
    DROP COLUMN `RUN_REF`,
    DROP COLUMN `FAILED`,
    DROP COLUMN `FTP_ENTRIES`,
    DROP COLUMN `TIMEZONE`,
    DROP COLUMN `NOTIF_AT`;

-- 2. tab_fto_files: remove FILE_NAME (derived from FILE_PATH)
ALTER TABLE `tab_fto_files`
    DROP COLUMN `FILE_NAME`;

-- 3. tab_update_logs: remove FILE_ID (+ fk_tab_update_logs_file, idx_tab_update_logs_file) and CREATED_AT
ALTER TABLE `tab_update_logs`
    DROP FOREIGN KEY `fk_tab_update_logs_file`,
    DROP INDEX `idx_tab_update_logs_file`,
    DROP COLUMN `FILE_ID`,
    DROP COLUMN `CREATED_AT`;

-- 4. tab_app_locks: promote LOCK_NAME to PRIMARY KEY; remove LOCK_ID, uq_tab_app_locks_name, RELEASED_AT
ALTER TABLE `tab_app_locks`
    MODIFY COLUMN `LOCK_ID` BIGINT NOT NULL;
ALTER TABLE `tab_app_locks`
    DROP PRIMARY KEY,
    ADD PRIMARY KEY (`LOCK_NAME`),
    DROP INDEX `uq_tab_app_locks_name`,
    DROP COLUMN `LOCK_ID`,
    DROP COLUMN `RELEASED_AT`;
