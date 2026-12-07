-- V007: Add clock_skew_count to automation_runs for FTP clock skew healthcheck

ALTER TABLE automation_runs
    ADD COLUMN clock_skew_count INT NOT NULL DEFAULT 0;
