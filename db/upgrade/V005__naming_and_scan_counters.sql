-- ONIX FTP Automation - Forward Migration V005: F3 Naming Unification & F13 Counter Cleanup (75 -> 74 cols)
-- Renames tab_fto_files -> tab_ftp_files, unifies FILE_STATUS 'QUEUED' -> 'SCHEDULED',
-- renames tab_scan.QUEUED -> SCHEDULED_COUNT, and drops redundant tab_scan.COMPLETED.

-- 1. Rename tab_fto_files to tab_ftp_files and align index/constraint identifiers
RENAME TABLE `tab_fto_files` TO `tab_ftp_files`;

ALTER TABLE `tab_ftp_files`
    DROP FOREIGN KEY `fk_tab_fto_files_run`,
    DROP CHECK `chk_tab_fto_files_file_status`,
    DROP CHECK `chk_tab_fto_files_status`,
    DROP CHECK `chk_tab_fto_files_step`,
    DROP CHECK `chk_tab_fto_files_retry_bounds`,
    RENAME INDEX `fk_tab_fto_files_run` TO `fk_tab_ftp_files_run`,
    RENAME INDEX `idx_tab_fto_files_file_status` TO `idx_tab_ftp_files_file_status`,
    RENAME INDEX `idx_tab_fto_files_status_retry` TO `idx_tab_ftp_files_status_retry`,
    RENAME INDEX `idx_tab_fto_files_ordering` TO `idx_tab_ftp_files_ordering`,
    RENAME INDEX `uq_tab_fto_files_dedupe` TO `uq_tab_ftp_files_dedupe`;

ALTER TABLE `tab_ftp_files`
    ADD CONSTRAINT `fk_tab_ftp_files_run` FOREIGN KEY (`RUN_ID`) REFERENCES `tab_scan` (`RUN_ID`) ON DELETE RESTRICT,
    ADD CONSTRAINT `chk_tab_ftp_files_file_status_tmp` CHECK (FILE_STATUS IN ('DISCOVERED', 'QUEUED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED')),
    ADD CONSTRAINT `chk_tab_ftp_files_status` CHECK (STATUS IN ('SCHEDULED', 'RUNNING', 'COMPLETED', 'FAILED', 'HOLD', 'SKIPPED')),
    ADD CONSTRAINT `chk_tab_ftp_files_step` CHECK (STEP IS NULL OR STEP IN ('DOWNLOAD', 'ZIP_VALIDATE', 'EXTRACT', 'CODE_UPDATER', 'ONIX_ENGINE', 'VERIFY')),
    ADD CONSTRAINT `chk_tab_ftp_files_retry_bounds` CHECK (RETRIES >= 0 AND NETWORK_RETRIES >= 0 AND RETRIES >= NETWORK_RETRIES AND (RETRIES - NETWORK_RETRIES) <= MAX_RETRIES);

UPDATE `tab_ftp_files` SET `FILE_STATUS` = 'SCHEDULED' WHERE `FILE_STATUS` = 'QUEUED';

ALTER TABLE `tab_ftp_files`
    DROP CHECK `chk_tab_ftp_files_file_status_tmp`,
    ADD CONSTRAINT `chk_tab_ftp_files_file_status` CHECK (FILE_STATUS IN ('DISCOVERED', 'SCHEDULED', 'DOWNLOADED', 'DUPLICATE', 'FAILED'));

-- 2. Rename tab_scan.QUEUED -> SCHEDULED_COUNT and drop tab_scan.COMPLETED
ALTER TABLE `tab_scan`
    CHANGE COLUMN `QUEUED` `SCHEDULED_COUNT` INT NOT NULL DEFAULT 0,
    DROP COLUMN `COMPLETED`;
