-- V005: Additional CHECK constraints for attempt_number, duration_seconds, and lease_timeout_seconds
-- Preserves V001..V004 immutability for already-migrated databases.

ALTER TABLE process_step_attempts
    ADD CONSTRAINT chk_step_attempts_attempt_number CHECK (attempt_number >= 1),
    ADD CONSTRAINT chk_step_attempts_duration_nonneg CHECK (duration_seconds IS NULL OR duration_seconds >= 0);

ALTER TABLE automation_lock
    ADD CONSTRAINT chk_automation_lock_lease_positive CHECK (lease_timeout_seconds > 0);
