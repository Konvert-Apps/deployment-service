import os
from copy import deepcopy


STATE_INITIATED = "initiated"
STATE_ACCESS_TOKEN_GENERATED = "access_token_generated"
STATE_DATABASE_CREATED = "database_created"
STATE_SPEED_KEY_GENERATED = "speed_key_generated"
STATE_TENANT_RECORD_CREATED = "tenant_record_created"
STATE_PIPELINE_CREDENTIALS_CREATED = "pipeline_credentials_created"
STATE_MAIN_BACKFILL_COMPLETED = "main_backfill_completed"
STATE_PRODUCTS_PIPELINE_BACKFILL_COMPLETED = "products_pipeline_backfill_completed"
STATE_HOURLY_PRODUCTS_BACKFILL_COMPLETED = "hourly_products_backfill_completed"
STATE_UTM_AGGREGATION_BACKFILL_COMPLETED = "utm_aggregation_backfill_completed"
STATE_DATA_BACKFILL_COMPLETED = "data_backfill_completed"
STATE_TENANT_ADDED = "tenant_added"


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default)


def tenant_db_name(brand_name) -> str:
    """The tenant's MySQL database name. Single source of truth for this convention."""
    return str(brand_name).upper() if brand_name else ""


def ensure_workflow_payloads(event: dict) -> dict:
    data = deepcopy(event)

    brand_id = data.get("brand_id")
    brand_name = data.get("brand_name")
    shop_name = data.get("shop_name")
    store_timezone = data.get("store_timezone", "")
    brand_tag = str(brand_name).lower() if brand_name else ""
    brand_name_upper = str(brand_name).upper() if brand_name else ""

    tenant_payload = data.get("tenant_payload") or {
        "brand_id": brand_name_upper,
        "shard_id": brand_tag,
        "rds_proxy_endpoint": "",  # resolved in step 4 from the latest tenant
        "database": brand_name_upper,
        "db_host": _env("DB_HOST"),
        "brand_num": brand_id,
        "shop_name": shop_name,
        "store_timezone": store_timezone,
        "api_version": _env("API_VERSION"),
        "access_token": "",
        "session_url": "",
        "status": "active",
        "port": 3306,
        "user": "admin",
        "password": _env("DB_PASSWORD"),
        "speed_key": "",
        "app_id_mapping": data.get("app_id_mapping") or "",
    }

    DEFAULT_APP_ID_MAPPING = """{
    "238372913153": "GoKwik",
    "580111": "Online Store",
    "1354745": "Draft Order"
}"""
    app_id_mapping_val = data.get("app_id_mapping") or DEFAULT_APP_ID_MAPPING

    db_user = "admin"
    db_host = _env("DB_HOST")
    db_port = int(_env("DB_PORT", "3306"))
    db_password = _env("DB_PASSWORD")
    pipelinecreds_payload = data.get("pipelinecreds_payload") or {
        "brand_id": brand_id,
        "brand_name": brand_name_upper,
        "db_host": db_host,
        "port": db_port,
        "db_password": db_password,
        "db_user": db_user,
        "access_token": "",
        "api_version": _env("API_VERSION"),
        "app_id_mapping": app_id_mapping_val,
        "brand_tag": brand_tag,
        "db_database": brand_name_upper,
        "my_sql_url": f"mysql+pymysql://{db_user}:{db_password}@{db_host}:{db_port}/{brand_name_upper}?charset=utf8mb4" + ("&ssl=true" if db_host.lower() not in ["localhost", "127.0.0.1"] else ""),
        "shop_name": shop_name,
        "speed_key": "",
        "store_timezone": store_timezone,
    }

    data["brand_tag"] = brand_tag
    data["tenant_payload"] = tenant_payload
    data["pipelinecreds_payload"] = pipelinecreds_payload
    return data


def set_token_bundle(data: dict, bundle: dict) -> dict:
    """Carry an expiring token bundle through the job.

    The refresh token and expiry times go only into pipelinecreds, the durable
    credential store. The tenant record keeps just the access token it requires.
    """
    updated = ensure_workflow_payloads(data)
    access_token = bundle["access_token"]
    updated["access_token"] = access_token
    updated["tenant_payload"]["access_token"] = access_token
    updated["pipelinecreds_payload"]["access_token"] = access_token
    for key in ("refresh_token", "access_token_expires_at", "refresh_token_expires_at"):
        updated["pipelinecreds_payload"][key] = bundle[key]
    return updated


def set_speed_key(data: dict, speed_key: str) -> dict:
    updated = ensure_workflow_payloads(data)
    updated["speed_key"] = speed_key
    updated["pipelinecreds_payload"]["speed_key"] = speed_key
    if "speed_key" in updated["tenant_payload"]:
        updated["tenant_payload"]["speed_key"] = speed_key
    return updated


def set_shop_currency(data: dict, shop_currency: str) -> dict:
    updated = ensure_workflow_payloads(data)
    updated["shop_currency"] = shop_currency
    return updated


def set_store_timezone(data: dict, store_timezone: str) -> dict:
    updated = ensure_workflow_payloads(data)
    updated["store_timezone"] = store_timezone
    updated["tenant_payload"]["store_timezone"] = store_timezone
    updated["pipelinecreds_payload"]["store_timezone"] = store_timezone
    return updated

