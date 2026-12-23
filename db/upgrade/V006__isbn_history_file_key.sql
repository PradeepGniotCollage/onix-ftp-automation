-- =============================================================================
-- Upgrade: Add stable FILE_KEY to tab_isbn_history_nielsen (Bug #21 / M7)
-- =============================================================================
-- Safe 3-step order so existing rows with the same ISBN13 across multiple files
-- never fail with "Duplicate entry for key 'UQ_ISBN_FILE_KEY'".
--
-- Run manually on the Nielsen Business DB during a maintenance window after backup.
-- =============================================================================

-- Step (a): Add FILE_KEY with empty default so all existing rows remain valid.
ALTER TABLE tab_isbn_history_nielsen
    ADD COLUMN FILE_KEY VARCHAR(64) NOT NULL DEFAULT '' AFTER ISBN13;

-- Step (b): Backfill distinct deterministic key per existing FILE_NAME BEFORE
--           adding the new UNIQUE index.
UPDATE tab_isbn_history_nielsen
    SET FILE_KEY = SHA2(FILE_NAME, 256)
    WHERE FILE_KEY = '';

-- Step (c): Swap unique index to (ISBN13, FILE_KEY) and keep non-unique index
--           on FILE_NAME for fast filename lookups.
ALTER TABLE tab_isbn_history_nielsen
    DROP INDEX UQ_ISBN_FILE,
    ADD UNIQUE KEY UQ_ISBN_FILE_KEY (ISBN13, FILE_KEY),
    ADD KEY IDX_FILE_NAME (FILE_NAME);
