"""Shared MongoDB access for the arch-auth (tenants/pipelinecreds) and speed clusters."""

import os
from contextlib import contextmanager
from typing import Iterator, Optional

ARCH_DB_FALLBACK = "arch-auth"


@contextmanager
def mongo_client(uri_env: str) -> Iterator:
    """Yield a MongoClient for the URI in env var `uri_env`, or None if it is unset."""
    uri = os.getenv(uri_env)
    if not uri:
        yield None
        return
    from pymongo import MongoClient

    client = MongoClient(uri, serverSelectionTimeoutMS=10000)
    try:
        yield client
    finally:
        client.close()


def arch_db(client):
    """ARCH_DB_URI carries the db name; fall back to arch-auth when it doesn't."""
    from pymongo.errors import ConfigurationError

    try:
        return client.get_default_database()
    except ConfigurationError:
        return client[ARCH_DB_FALLBACK]


def latest_read_replica(tenants_collection) -> Optional[str]:
    """rds_proxy_endpoint of the most recently added active tenant that has one.

    "Most recently added" is by _id (ObjectIds are time-ordered), mirroring step 2,
    which copies its schema from the newest master.brands row.
    """
    doc = tenants_collection.find_one(
        {"rds_proxy_endpoint": {"$nin": [None, ""]}, "is_active": {"$in": [True, 1]}},
        {"rds_proxy_endpoint": 1},
        sort=[("_id", -1)],
    )
    endpoint = str((doc or {}).get("rds_proxy_endpoint") or "").strip()
    return endpoint or None


def resolve_read_replica() -> str:
    """Read replica for a new tenant: copied from the latest active tenant in arch-auth.tenants.

    Falls back to the READ_REPLICA env var only when no active tenant has one (such as
    the first onboarding). Raises if neither source yields a value, or if Mongo is unreachable.
    """
    with mongo_client("ARCH_DB_URI") as client:
        if client is None:
            raise RuntimeError("ARCH_DB_URI is not set; cannot resolve read replica from tenants")
        endpoint = latest_read_replica(arch_db(client)["tenants"])
    if endpoint:
        return endpoint
    fallback = (os.getenv("READ_REPLICA") or "").strip()
    if fallback:
        return fallback
    raise RuntimeError("No active tenant has an rds_proxy_endpoint and READ_REPLICA is not set")
