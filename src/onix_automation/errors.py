"""Domain exceptions for ONIX FTP Automation."""


class OnixAutomationError(Exception):
    """Base exception for all ONIX FTP Automation errors."""


class ConfigError(OnixAutomationError):
    """Raised when configuration is missing or invalid (exit code 2)."""


class RetryableError(OnixAutomationError):
    """Raised for transient failures eligible for retry with backoff."""


class NetworkRetryableError(RetryableError):
    """Raised for transient FTP/network/connectivity failures with extended retry budget."""


class TransferAbortedError(RetryableError):
    """Raised when an active FTP/SFTP transfer is cooperatively aborted for shutdown."""


class NonRetryableError(OnixAutomationError):
    """Raised for permanent failures that move the file to HOLD immediately."""


class LockLostError(OnixAutomationError):
    """Raised when the worker loses ownership or fencing token of the global lock."""


class DatabaseError(RetryableError):
    """Raised for transient MySQL connectivity or lock/deadlock errors."""


class PermanentDatabaseError(NonRetryableError):
    """Raised for permanent MySQL errors (constraints, data-too-long, schema errors)."""
