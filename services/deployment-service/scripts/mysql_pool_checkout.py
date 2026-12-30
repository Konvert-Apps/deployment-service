"""Check out a *live* connection from a mysql.connector pool.

Why this exists: the tenant databases sit behind an AWS NLB, which silently
drops TCP connections that stay idle (~350 s). A pooled connection can
therefore be dead while the pool still hands it out, and the first use fails
with ``OperationalError("MySQL Connection not available.")``. The onboarding
backfill runs long, idle-in-pool stretches (e.g. the ShopifyQL sessions step),
so this happened mid-run.

This module has no heavy imports so it can be unit-tested on its own.
"""

import logging
import os
import time

import mysql.connector

logger = logging.getLogger(__name__)

# Errors that mean "this connection object is unusable"; anything else
# (bad credentials, unknown database, ...) is not retried.
_STALE_ERRORS = (
    mysql.connector.errors.OperationalError,
    mysql.connector.errors.InterfaceError,
)

# Transient connect failures worth retrying (server/NLB briefly unreachable or dropping us).
_TRANSIENT_CONNECT_ERRORS = _STALE_ERRORS + (ConnectionError, TimeoutError)


def _int_env(name: str, default: int, minimum: int) -> int:
    try:
        return max(minimum, int(os.getenv(name, str(default)).strip()))
    except ValueError:
        return default


def _float_env(name: str, default: float) -> float:
    try:
        return max(0.0, float(os.getenv(name, str(default)).strip()))
    except ValueError:
        return default


def connect_with_retry(connect, attempts=None, base_delay_s=None, sleep=time.sleep):
    """Open a brand-new connection and make sure it is usable, retrying transient failures.

    ``connect`` is a zero-argument callable returning a mysql.connector connection.
    A connection that opens but is immediately unusable (the "MySQL Connection not
    available" case) counts as a failure and is retried with exponential backoff
    (base, 2*base, 4*base, ...). Bad credentials / unknown database are not retried.

    Tunable via DB_CONNECT_ATTEMPTS (default 4) and DB_CONNECT_RETRY_DELAY_S (default 2).
    """
    attempts = attempts if attempts is not None else _int_env("DB_CONNECT_ATTEMPTS", 4, 1)
    base = base_delay_s if base_delay_s is not None else _float_env("DB_CONNECT_RETRY_DELAY_S", 2.0)
    last_err = None
    for n in range(1, attempts + 1):
        cnx = None
        try:
            cnx = connect()
            if not cnx.is_connected():
                raise mysql.connector.errors.OperationalError("MySQL Connection not available.")
            return cnx
        except _TRANSIENT_CONNECT_ERRORS as e:
            last_err = e
            if cnx is not None:
                try:
                    cnx.close()
                except Exception:
                    pass
            if n == attempts:
                break
            delay = base * (2 ** (n - 1))
            logger.warning(
                "MySQL connect attempt %d/%d failed: %s; retrying in %.1fs", n, attempts, e, delay
            )
            sleep(delay)
    raise last_err


def _get_from_pool(pool, attempts: int, sleep_s: float):
    """pool.get_connection(), waiting for a free slot when the pool is exhausted."""
    last_err = None
    for _ in range(attempts):
        try:
            return pool.get_connection()
        except mysql.connector.errors.PoolError as e:
            last_err = e
            time.sleep(sleep_s)
    raise last_err or mysql.connector.errors.PoolError("Failed getting connection; pool exhausted")


def checkout_live_connection(
    pool,
    attempts: int = 10,
    sleep_s: float = 0.2,
    validate_attempts: int = 3,
    ping_attempts: int = 3,
    ping_delay_s: float = 1.0,
):
    """Return a pooled connection that has been verified (reconnecting if needed).

    ``attempts``/``sleep_s`` govern waiting for a free pool slot (as before).
    ``validate_attempts`` is how many different connections we try before
    giving up when each one turns out to be dead.
    """
    last_err = None
    for n in range(1, validate_attempts + 1):
        cnx = _get_from_pool(pool, attempts, sleep_s)
        try:
            # reconnect=True revives a connection the server/NLB already dropped.
            cnx.ping(reconnect=True, attempts=ping_attempts, delay=ping_delay_s)
            return cnx
        except _STALE_ERRORS as e:
            last_err = e
            logger.warning(
                "Pooled MySQL connection was stale (attempt %d/%d): %s", n, validate_attempts, e
            )
            try:
                cnx.close()
            except Exception:
                pass
    raise last_err
