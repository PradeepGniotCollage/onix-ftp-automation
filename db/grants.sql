-- =============================================================================
-- ONIX FTP Automation - Least-Privilege MySQL 8 Grants TEMPLATE
-- =============================================================================
-- IMPORTANT:
--   1. This file is a TEMPLATE and must NOT be executed directly without
--      rendering via `python scripts/render_grants.py` (which validates that
--      real, non-placeholder credentials and host restrictions are provided).
--   2. In production, set DB_ALLOWED_HOST to a restricted subnet/host
--      (e.g. '10.0.%' or '172.18.0.%' or specific app hostnames) rather than
--      unrestricted '%' wildcard access.
--   3. The tracking schema (${DB_NAME}) is strictly isolated from business
--      tables. None of these users are granted privileges on business schemas.
--   4. The existing parser service's own business-DB user is owned and managed
--      by the existing parser service and is NOT defined here.
-- =============================================================================

CREATE DATABASE IF NOT EXISTS `${DB_NAME}`
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

-- 1. DBA / setup user: DDL + DML on tracking schema only (for init-db and controlled upgrades)
CREATE USER IF NOT EXISTS '${MIGRATOR_USER}'@'${DB_ALLOWED_HOST}' IDENTIFIED BY '${MIGRATOR_PASSWORD}';
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX, REFERENCES
    ON `${DB_NAME}`.* TO '${MIGRATOR_USER}'@'${DB_ALLOWED_HOST}';

-- 2. Runtime automation user: DML only on tracking schema (no DDL, no business DB)
CREATE USER IF NOT EXISTS '${APP_USER}'@'${DB_ALLOWED_HOST}' IDENTIFIED BY '${APP_PASSWORD}';
GRANT SELECT, INSERT, UPDATE, DELETE
    ON `${DB_NAME}`.* TO '${APP_USER}'@'${DB_ALLOWED_HOST}';

-- 3. Read-only reporting / monitoring user: SELECT only on tracking schema
CREATE USER IF NOT EXISTS '${REPORT_USER}'@'${DB_ALLOWED_HOST}' IDENTIFIED BY '${REPORT_PASSWORD}';
GRANT SELECT
    ON `${DB_NAME}`.* TO '${REPORT_USER}'@'${DB_ALLOWED_HOST}';

FLUSH PRIVILEGES;
