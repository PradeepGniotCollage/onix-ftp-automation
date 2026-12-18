"""MySQL 8 connection pooling, UTC session setup, and retry helpers."""

from __future__ import annotations

import contextlib
import itertools
import logging
import random
import threading
import time
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any, TypeVar

import mysql.connector
from mysql.connector import ClientFlag, pooling
from mysql.connector import Error as MySQLError
from mysql.connector.errors import PoolError

from onix_automation.config import DbConfig
from onix_automation.errors import DatabaseError, PermanentDatabaseError

logger = logging.getLogger(__name__)

T = TypeVar("T")

_POOL_COUNTER = itertools.count(1)
RETRYABLE_LOCK_ERRNOS = {1205, 1213}  # lock wait timeout, deadlock
DISCONNECT_ERRNOS = {2006, 2013, 2055}  # server gone away, lost connection


# Conn kwargs.
def _conn_kwargs(cfg: DbConfig) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "host": cfg.host,
        "port": cfg.port,
        "database": cfg.database,
        "user": cfg.user,
        "password": cfg.password,
        "charset": "utf8mb4",
        "use_unicode": True,
        "autocommit": False,
        "connection_timeout": cfg.connect_timeout,
        "time_zone": "+00:00",
        "client_flags": [ClientFlag.FOUND_ROWS],
    }
    if cfg.ssl_ca:
        kwargs["ssl_ca"] = cfg.ssl_ca
        kwargs["ssl_verify_cert"] = True
        kwargs["ssl_verify_identity"] = cfg.ssl_verify_identity
    return kwargs


# Create a standalone MySQL connection (not pooled) with UTC session timezone.
def create_direct_connection(cfg: DbConfig) -> mysql.connector.MySQLConnection:
    """Create a standalone MySQL connection (not pooled) with UTC session timezone."""
    kwargs = _conn_kwargs(cfg)
    conn = mysql.connector.connect(**kwargs)
    try:
        cur = conn.cursor()
        try:
            cur.execute("SET SESSION time_zone = '+00:00'")
        finally:
            cur.close()
    except Exception:
        with contextlib.suppress(Exception):
            conn.close()
        raise
    return conn


class DatabaseManager:
    """Manages a MySQLConnectionPool with UTC timezone enforcement and retry logic."""

    # Initialize the object with its configuration and state.
    def __init__(self, cfg: DbConfig, pool_name: str | None = None) -> None:
        self.cfg = cfg
        resolved_pool_name = pool_name or f"onix_pool_{next(_POOL_COUNTER)}"
        self._pool = pooling.MySQLConnectionPool(
            pool_name=resolved_pool_name,
            pool_size=cfg.pool_size,
            pool_reset_session=True,
            **_conn_kwargs(cfg),
        )
        self._tz_lock = threading.Lock()
        self._tz_initialized: weakref.WeakSet[Any] = weakref.WeakSet()

    # Borrow a pooled connection, ensure it is healthy, and set UTC timezone.
    @contextmanager
    def connection(self) -> Iterator[mysql.connector.MySQLConnection]:
        """Borrow a pooled connection, waiting briefly on pool exhaustion, and set UTC."""
        wait_cap = min(5.0, max(0.5, float(self.cfg.connect_timeout)))
        deadline = time.monotonic() + wait_cap
        delay = 0.05
        while True:
            try:
                conn = self._pool.get_connection()
                break
            except PoolError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(delay, remaining))
                delay = min(delay * 2.0, 0.25)
        try:
            raw_cnx = getattr(conn, "_cnx", conn)
            reconnected = False
            if not conn.is_connected():
                conn.reconnect(attempts=1, delay=0)
                reconnected = True
                raw_cnx = getattr(conn, "_cnx", conn)
            with self._tz_lock:
                needs_tz = reconnected or (raw_cnx not in self._tz_initialized)
            if needs_tz:
                cur = conn.cursor()
                try:
                    cur.execute("SET SESSION time_zone = '+00:00'")
                finally:
                    cur.close()
                with self._tz_lock, contextlib.suppress(TypeError):
                    self._tz_initialized.add(raw_cnx)
            yield conn
        finally:
            with contextlib.suppress(MySQLError):
                if conn.is_connected() and getattr(conn, "in_transaction", True):
                    conn.rollback()
            with contextlib.suppress(MySQLError):
                conn.close()

    # Execute a transactional operation with bounded retry on deadlocks/timeouts.
    def run_with_retry(
        self,
        operation: Callable[[mysql.connector.MySQLConnection], T],
        *,
        operation_name: str = "db_operation",
    ) -> T:
        """Execute a transactional operation with bounded retry on deadlocks/timeouts.

        A connection loss *during* commit raises DatabaseError without blind replay.
        """
        attempts = self.cfg.lock_retry_attempts
        base = self.cfg.lock_retry_base_seconds

        for attempt in range(1, attempts + 1):
            in_commit = False
            try:
                with self.connection() as conn:
                    result = operation(conn)
                    in_commit = True
                    conn.commit()
                    in_commit = False
                    return result
            except MySQLError as exc:
                errno = getattr(exc, "errno", None)
                if in_commit and errno in DISCONNECT_ERRNOS:
                    raise DatabaseError(
                        f"{operation_name}: connection lost during COMMIT (errno={errno}); "
                        "outcome uncertain, refusing blind replay"
                    ) from exc

                if isinstance(exc, PoolError) or errno in (
                    RETRYABLE_LOCK_ERRNOS | DISCONNECT_ERRNOS
                ):
                    if attempt < attempts:
                        delay = base * (2 ** (attempt - 1)) + random.uniform(0.0, base * 0.5)
                        logger.warning(
                            "%s failed with retryable MySQL errno=%s (attempt %d/%d); "
                            "retrying in %.2fs",
                            operation_name,
                            errno,
                            attempt,
                            attempts,
                            delay,
                        )
                        time.sleep(delay)
                        continue
                    raise DatabaseError(f"{operation_name} failed: {exc}") from exc

                raise PermanentDatabaseError(
                    f"{operation_name} failed (errno={errno}): {exc}"
                ) from exc

        raise DatabaseError(f"{operation_name} exhausted {attempts} retry attempts")
