-- =============================================================================
-- Nielsen Business DB: ISBN File-Wise History Table & Live Overall View
-- =============================================================================
-- Run this script manually on the Nielsen Business DB BEFORE enabling the
-- updated parser in production. The automation never auto-creates business tables.
--
-- Does NOT modify any of the existing 8 Nielsen business tables.
--
-- Upgrade existing installs that lack FILE_KEY using:
--   1. db/upgrade/V006__isbn_history_file_key.sql (safe 3-step ADD -> UPDATE -> INDEX)
--   2. scripts/backfill_isbn_history_file_key.py (run --dry-run first, then --apply)
-- =============================================================================

CREATE TABLE IF NOT EXISTS tab_isbn_history_nielsen (
    ID            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    ISBN13        VARCHAR(20)     NOT NULL,
    FILE_KEY      VARCHAR(64)     NOT NULL,
    FILE_NAME     VARCHAR(255)    NOT NULL,
    EVENT_DATE    DATE            NOT NULL,
    COUNT_IN_FILE INT UNSIGNED    NOT NULL DEFAULT 1,
    CREATED_AT    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (ID),
    UNIQUE KEY UQ_ISBN_FILE_KEY (ISBN13, FILE_KEY),
    KEY IDX_ISBN13_DATE (ISBN13, EVENT_DATE),
    KEY IDX_FILE_NAME (FILE_NAME)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE OR REPLACE VIEW vw_isbn_overall_nielsen AS
SELECT
    ISBN13,
    COUNT(*)           AS TOTAL_FILES,
    SUM(COUNT_IN_FILE) AS TOTAL_COUNT,
    MIN(EVENT_DATE)    AS FIRST_DATE,
    MAX(EVENT_DATE)    AS LAST_DATE
FROM tab_isbn_history_nielsen
GROUP BY ISBN13;
