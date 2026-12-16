# -*- coding: utf-8 -*-
"""
Standalone Tenant Record Creator
Consumes brand events from Kafka and creates tenant records via API.
"""

import json
import os
import sys

import requests

# Add config path for settings
service_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if service_dir not in sys.path:
    sys.path.insert(0, service_dir)

# Load .env relative from root
root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
from dotenv import load_dotenv

load_dotenv(os.path.join(root_dir, ".env"))

CREATE_TENANT_API = os.getenv("CREATE_TENANT_API")
X_PIPELINE_KEY = os.getenv("PIPELINE_AUTH_HEADER")
DB_HOST = os.getenv("DB_HOST")
DB_PASSWORD = os.getenv("DB_PASSWORD")
API_VERSION = os.getenv("API_VERSION")


def _missing_env_vars() -> list[str]:
    required = {
        "CREATE_TENANT_API": CREATE_TENANT_API,
        "X_PIPELINE_KEY": X_PIPELINE_KEY,
        "DB_HOST": DB_HOST,
        "DB_PASSWORD": DB_PASSWORD,
        "API_VERSION": API_VERSION,
    }
    return [name for name, value in required.items() if not value]


def _build_payload(data: dict) -> dict:
    brand_id = data.get("brand_id")
    brand_name = data.get("brand_name")
    shop_name = data.get("shop_name")
    access_token = data.get("access_token", "")
    app_id_mapping = data.get("app_id_mapping", "")
    speed_key = data.get("speed_key", "")
    store_timezone = data.get("store_timezone", "")

    return {
        "brand_id": brand_name.upper(),
        "brand_num": brand_id,
        "shard_id": brand_name.lower(),
        "rds_proxy_endpoint": "",  # set in process_event from the latest tenant
        "database": brand_name.upper(),
        "db_host": DB_HOST,
        "user": "admin",
        "app_id_mapping": app_id_mapping,
        "password": DB_PASSWORD,
        "shop_name": shop_name,
        "store_timezone": store_timezone,
        "api_version": API_VERSION,
        "access_token": access_token,
        "port": 3306,
        "status": "active",
        "speed_key": speed_key,
        "session_url": "",
    }


def _redact_payload(payload: dict) -> dict:
    redacted = dict(payload)
    for key in ("password", "access_token", "speed_key"):
        if redacted.get(key):
            redacted[key] = "<redacted>"
    return redacted


def create_tenant_record(payload: dict) -> bool:
    missing_env = _missing_env_vars()
    if missing_env:
        print(f"Missing required env vars: {', '.join(missing_env)}")
        return False

    headers = {"x-pipeline-key": X_PIPELINE_KEY}
    response = requests.post(
        CREATE_TENANT_API,
        json=payload,
        headers=headers,
        timeout=30,
    )
    if 200 <= response.status_code < 300:
        return True
    print(
        f"Tenant API failed ({response.status_code}) | "
        f"payload={json.dumps(_redact_payload(payload), ensure_ascii=True)}"
    )
    return False


from scripts.shopify_utils import get_dynamic_app_id_mapping
from scripts.mongo_utils import resolve_read_replica


def process_event(data: dict) -> bool:
    brand_name = data.get("brand_name")
    shop_name = data.get("shop_name")
    access_token = data.get("access_token")

    # Generate dynamic App ID mapping if NOT already present and possible
    if not data.get("app_id_mapping") and shop_name and access_token:
        dynamic_mapping = get_dynamic_app_id_mapping(shop_name, access_token, brand_name)
        data["app_id_mapping"] = dynamic_mapping

    tenant_payload = data.get("tenant_payload") or _build_payload(data)
    if not tenant_payload.get("brand_num") or not tenant_payload.get("brand_id") or not tenant_payload.get("shop_name"):
        print("Missing required fields for tenant payload.")
        return False

    # Same convention as step 2's schema source: copy the read replica from the most
    # recently added tenant rather than a fixed env var.
    try:
        tenant_payload["rds_proxy_endpoint"] = resolve_read_replica()
    except Exception as e:
        print(f"Failed to resolve read replica from latest tenant: {e}")
        return False
    print(f"Using read replica {tenant_payload['rds_proxy_endpoint']} from latest tenant")

    ok = create_tenant_record(tenant_payload)
    if ok:
        print(f"Tenant record created for brand_name={brand_name}")
    return ok


# Kafka Consumer logic removed.
pass


if __name__ == "__main__":
    # run() removed.
    pass
