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
import time

import mysql.connector

logger = logging.getLogger(__name__)

# Errors that mean "this connection object is unusable"; anything else
# (bad credentials, unknown database, ...) is not retried.
_STALE_ERRORS = (
    mysql.connector.errors.OperationalError,
    mysql.connector.errors.InterfaceError,
    mysql.connector.errors.DatabaseError,
)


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
