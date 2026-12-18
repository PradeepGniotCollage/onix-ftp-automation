-- ONIX FTP Automation - Rollback V005: 74-Column Schema -> 75-Column Pre-V005 Schema
-- Restores tab_scan.QUEUED, tab_scan.COMPLETED (backfilled from tab_ftp_files),
-- FILE_STATUS 'QUEUED', and tab_fto_files table/index/constraint names.

-- 1. Restore tab_scan.QUEUED and tab_scan.COMPLETED
ALTER TABLE `tab_scan`
    CHANGE COLUMN `SCHEDULED_COUNT` `QUEUED` INT NOT NULL DEFAULT 0,
    ADD COLUMN `COMPLETED` INT NOT NULL DEFAULT 0 AFTER `QUEUED`;

UPDATE `tab_scan` sc
SET sc.`COMPLETED` = (
    SELECT COUNT(*) FROM `tab_ftp_files` ff
    WHERE ff.`RUN_ID` = sc.`RUN_ID` AND ff.`STATUS` = 'COMPLETED'
);

-- 2. Revert FILE_STATUS 'SCHEDULED' -> 'QUEUED' and rename tab_ftp_files -> tab_fto_files
ALTER TABLE `tab_ftp_files`
    DROP FOREIGN KEY `fk_tab_ftp_files_run`,
    DROP CHECK `chk_tab_ftp_files_file_status`,
    DROP CHECK `chk_tab_ftp_files_status`,
    DROP CHECK `chk_tab_ftp_files_step`,
    DROP CHECK `chk_tab_ftp_files_retry_bounds`,
    RENAME INDEX `fk_tab_ftp_files_run` TO `fk_tab_fto_files_run`,
    RENAME INDEX `idx_tab_ftp_files_file_status` TO `idx_tab_fto_files_file_status`,
    RENAME INDEX `idx_tab_ftp_files_status_retry` TO `idx_tab_fto_files_status_retry`,
    RENAME INDEX `idx_tab_ftp_files_ordering` TO `idx_tab_fto_files_ordering`,
    RENAME INDEX `uq_tab_ftp_files_dedupe` TO `uq_tab_fto_files_dedupe`;

ALTER TABLE `tab_ftp_files`
    ADD CONSTRAINT `fk_tab_fto_files_run` FOREIGN KEY (`RUN_ID`) REFERENCES `tab_scan` (`RUN_ID`) ON DELETE RESTRICT,
    ADD CONSTRAINT `chk_tab_fto_files_file_status_tmp` CHECK (FILE_STATUS IN ('DISCOVERED', 'QUEUED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_tab_fto_files_status` CHECK (STATUS IN ('SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    ADD CONSTRAINT `chk_tab_fto_files_step` CHECK (STEP IS NULL OR STEP IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')),
    ADD CONSTRAINT `chk_tab_fto_files_retry_bounds` CHECK (RETRIES >= 0 AND NETWORK_RETRIES >= 0 AND RETRIES >= NETWORK_RETRIES AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES);

UPDATE `tab_ftp_files` SET `FILE_STATUS` = 'QUEUED' WHERE `FILE_STATUS` = 'SCHEDULED';

ALTER TABLE `tab_ftp_files`
    DROP CHECK `chk_tab_fto_files_file_status_tmp`,
    ADD CONSTRAINT `chk_tab_fto_files_file_status` CHECK (FILE_STATUS IN ('DISCOVERED', 'QUEUED', 'DOWNLOADED', 'DUPLICATE', 'FAILED'));

RENAME TABLE `tab_ftp_files` TO `tab_fto_files`;
