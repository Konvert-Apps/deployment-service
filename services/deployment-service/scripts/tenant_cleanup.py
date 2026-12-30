"""Shared building blocks for removing a tenant's resources.

Used by both the DELETE endpoint (scripts/delete_tenant_logic.py) and onboarding
rollback (services/rollback.py). Every function here is idempotent: running it on a
resource that is already gone is a no-op, so rollback can safely be re-run.

`strict=True` (rollback) only matches documents where *both* the brand id and the
database name agree, so a rollback can never touch another brand's records.
`strict=False` (DELETE endpoint) keeps the historical "match any identifier" filters.
"""

import os
import re
from typing import List, Optional

from shared.utils.logger import get_logger
from scripts.mongo_utils import ARCH_DB_FALLBACK, arch_db as _arch_db, mongo_client as _mongo

logger = get_logger("deployment-service.tenant-cleanup")

PAGESPEED_DB = "pagespeed_brands"
PAGESPEED_COLLECTION = "brands"

# Schemas that must never be dropped, whatever a payload says.
_PROTECTED_SCHEMAS = {"mysql", "information_schema", "performance_schema", "sys"}
# MySQL allows almost anything in a backticked identifier; forbid the characters that
# could break out of the quoting or address another schema/path.
_DB_NAME_RE = re.compile(r"[^`/\\.\x00]{1,64}")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def validate_db_name(db_name: str) -> str:
    name = str(db_name or "").strip()
    if not _DB_NAME_RE.fullmatch(name):
        raise ValueError(f"Invalid database name: {db_name!r}")
    protected = _PROTECTED_SCHEMAS | {os.getenv("MASTER_DB", "master").lower()}
    if name.lower() in protected:
        raise ValueError(f"Refusing to operate on protected schema: {db_name!r}")
    return name


def brand_id_variants(brand_id) -> List:
    """Mongo stores brand ids as NumberInt; requests send them as strings. Match both."""
    variants = [str(brand_id)]
    try:
        as_int = int(str(brand_id).strip())
        variants.append(as_int)
    except (TypeError, ValueError):
        pass
    return variants


def _is_int(value) -> bool:
    try:
        int(str(value).strip())
        return True
    except (TypeError, ValueError):
        return False


def _mysql_connect(database: Optional[str] = None):
    """Connect with the same privileged credentials clone_database uses for CREATE."""
    import mysql.connector
    from scripts.mysql_pool_checkout import connect_with_retry

    kwargs = dict(
        host=os.getenv("MYSQL_ROOT_HOST") or os.getenv("DB_HOST", "localhost"),
        user=os.getenv("MYSQL_ROOT_USER") or os.getenv("DB_USER", "root"),
        password=os.getenv("MYSQL_ROOT_PASSWORD") or os.getenv("DB_PASSWORD", ""),
        port=int(os.getenv("DB_PORT", "3306")),
        ssl_disabled=False,
    )
    if database:
        kwargs["database"] = database
    return connect_with_retry(lambda: mysql.connector.connect(**kwargs))


def _tenant_filter(brand_id, db_name: str, brand_name: Optional[str], strict: bool) -> dict:
    ids = brand_id_variants(brand_id)
    if strict:
        return {"brand_num": {"$in": ids}, "database": db_name}
    clauses = [{"database": db_name}, {"brand_num": {"$in": ids}}]
    if brand_name:
        clauses.append({"brand_id": brand_name})
    return {"$or": clauses}


def _pipelinecreds_filter(brand_id, db_name: str, brand_name: Optional[str], strict: bool) -> dict:
    ids = brand_id_variants(brand_id)
    if strict:
        return {"brand_id": {"$in": ids}, "db_database": db_name}
    clauses = [{"db_database": db_name}, {"brand_id": {"$in": ids}}]
    if brand_name:
        clauses.append({"brand_name": brand_name})
    return {"$or": clauses}


# ---------------------------------------------------------------------------
# MySQL
# ---------------------------------------------------------------------------

def drop_database(db_name: str) -> None:
    name = validate_db_name(db_name)
    cnx = _mysql_connect()
    try:
        cursor = cnx.cursor()
        cursor.execute(f"DROP DATABASE IF EXISTS `{name}`")
        cursor.close()
        logger.info(f"Dropped database {name} (if it existed)")
    finally:
        cnx.close()


def delete_master_brand(brand_id, db_name: Optional[str] = None) -> int:
    """Delete the master.brands row. With db_name, only a row matching both is removed."""
    master_db = os.getenv("MASTER_DB", "master")
    cnx = _mysql_connect(master_db)
    try:
        cursor = cnx.cursor()
        if db_name:
            cursor.execute("DELETE FROM brands WHERE id = %s AND db_name = %s", (brand_id, db_name))
        else:
            cursor.execute("DELETE FROM brands WHERE id = %s", (brand_id,))
        deleted = cursor.rowcount
        cnx.commit()
        cursor.close()
        logger.info(f"Deleted {deleted} master.brands row(s) for brand_id={brand_id}")
        return deleted
    finally:
        cnx.close()


def get_master_brand(brand_id) -> Optional[dict]:
    cnx = _mysql_connect(os.getenv("MASTER_DB", "master"))
    try:
        cursor = cnx.cursor(dictionary=True)
        cursor.execute("SELECT name, db_name FROM brands WHERE id = %s", (brand_id,))
        row = cursor.fetchone()
        cursor.close()
        return row
    finally:
        cnx.close()


# ---------------------------------------------------------------------------
# Mongo
# ---------------------------------------------------------------------------

def delete_tenant_docs(brand_id, db_name: str, brand_name: Optional[str] = None, strict: bool = True) -> int:
    with _mongo("ARCH_DB_URI") as client:
        if client is None:
            logger.warning("ARCH_DB_URI not set; skipping tenants deletion")
            return 0
        res = _arch_db(client)["tenants"].delete_many(_tenant_filter(brand_id, db_name, brand_name, strict))
        logger.info(f"Deleted {res.deleted_count} tenants doc(s) for {db_name}")
        return res.deleted_count


def delete_pipelinecreds_docs(brand_id, db_name: str, brand_name: Optional[str] = None, strict: bool = True) -> int:
    """Delete pipelinecreds on the ARCH cluster and, if configured, the SPEED cluster.

    This is also what retires the brand's access_token and speed_key, which live in
    these documents.
    """
    flt = _pipelinecreds_filter(brand_id, db_name, brand_name, strict)
    total = 0
    with _mongo("ARCH_DB_URI") as client:
        if client is None:
            logger.warning("ARCH_DB_URI not set; skipping ARCH pipelinecreds deletion")
        else:
            total += _arch_db(client)["pipelinecreds"].delete_many(flt).deleted_count
    with _mongo("SPEED_DB_URI") as client:
        if client is not None:
            total += client[ARCH_DB_FALLBACK]["pipelinecreds"].delete_many(flt).deleted_count
    logger.info(f"Deleted {total} pipelinecreds doc(s) for {db_name}")
    return total


def pagespeed_state(brand_name: str, url: str) -> dict:
    """Snapshot used to decide how to undo step 3's $addToSet upsert."""
    with _mongo("SPEED_DB_URI") as client:
        if client is None:
            return {"doc_existed": True, "url_existed": True}  # nothing will be written
        doc = client[PAGESPEED_DB][PAGESPEED_COLLECTION].find_one({"brand_name": brand_name}, {"urls": 1})
        if not doc:
            return {"doc_existed": False, "url_existed": False}
        return {"doc_existed": True, "url_existed": url in (doc.get("urls") or [])}


def remove_pagespeed_url(brand_name: str, url: str, doc_existed: bool, url_existed: bool) -> None:
    if url_existed:
        return  # the step did not add anything
    with _mongo("SPEED_DB_URI") as client:
        if client is None:
            return
        coll = client[PAGESPEED_DB][PAGESPEED_COLLECTION]
        if doc_existed:
            coll.update_one({"brand_name": brand_name}, {"$pull": {"urls": url}})
        else:
            coll.delete_one({"brand_name": brand_name})
        logger.info(f"Reverted pagespeed entry for {brand_name}")


def delete_pagespeed_brand(brand_name: str) -> int:
    with _mongo("SPEED_DB_URI") as client:
        if client is None:
            return 0
        return client[PAGESPEED_DB][PAGESPEED_COLLECTION].delete_many({"brand_name": brand_name}).deleted_count


# ---------------------------------------------------------------------------
# Pre-flight
# ---------------------------------------------------------------------------

def brand_exists(brand_id, db_name: str) -> List[str]:
    """Return the reasons this brand is already (partly) provisioned; empty means free.

    Raises on connection errors: callers must treat "could not check" as "not safe".
    """
    reasons: List[str] = []
    name = validate_db_name(db_name)

    cnx = _mysql_connect()
    try:
        cursor = cnx.cursor()
        cursor.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (name,))
        if cursor.fetchone():
            reasons.append(f"database {name} exists")
        master_db = os.getenv("MASTER_DB", "master")
        if _is_int(brand_id):
            cursor.execute(
                f"SELECT id, db_name FROM `{master_db}`.brands WHERE id = %s OR db_name = %s",
                (int(str(brand_id).strip()), name),
            )
        else:
            cursor.execute(f"SELECT id, db_name FROM `{master_db}`.brands WHERE db_name = %s", (name,))
        for row_id, row_db in cursor.fetchall():
            reasons.append(f"master.brands row exists (id={row_id}, db_name={row_db})")
        cursor.close()
    finally:
        cnx.close()

    with _mongo("ARCH_DB_URI") as client:
        if client is not None:
            db = _arch_db(client)
            if db["tenants"].count_documents(_tenant_filter(brand_id, name, None, strict=False), limit=1):
                reasons.append("tenants record exists")
            if db["pipelinecreds"].count_documents(_pipelinecreds_filter(brand_id, name, None, strict=False), limit=1):
                reasons.append("pipelinecreds record exists")
    return reasons
