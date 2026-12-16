# -*- coding: utf-8 -*-
"""Fetch Shopify shop metadata used during onboarding."""

import os
import sys

import requests

service_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if service_dir not in sys.path:
    sys.path.insert(0, service_dir)

root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if root_dir not in sys.path:
    sys.path.insert(0, root_dir)

from dotenv import load_dotenv

load_dotenv(os.path.join(root_dir, ".env"))

from shared.utils.logger import get_logger


logger = get_logger("deployment-service.shop-metadata")

NON_EXPIRING_TOKEN_MESSAGE = "Non-expiring access tokens are no longer accepted"


class NonExpiringTokenError(Exception):
    """Shopify refused the token type. Retrying the same token cannot succeed."""

    retryable = False

    def __init__(self):
        super().__init__(
            "Shopify rejected a non-expiring access token; the OAuth exchange must issue an expiring one"
        )


def fetch_shop_metadata(shop_name: str, access_token: str, api_version: str) -> dict | None:
    if not shop_name or not access_token or not api_version:
        logger.error("Missing shop_name/access_token/api_version for shop metadata fetch")
        return None

    url = f"https://{shop_name}.myshopify.com/admin/api/{api_version}/shop.json"
    try:
        resp = requests.get(
            url,
            headers={"X-Shopify-Access-Token": access_token},
            timeout=30,
        )
        if resp.status_code == 403 and NON_EXPIRING_TOKEN_MESSAGE in resp.text:
            raise NonExpiringTokenError()
        if resp.status_code != 200:
            logger.error(f"Shop metadata fetch failed: {resp.status_code} {resp.text[:500]}")
            return None
        shop = resp.json().get("shop") or {}
        currency = str(shop.get("currency") or "").strip().upper()
        timezone = str(shop.get("iana_timezone") or shop.get("timezone") or "").strip()
        if not currency:
            logger.error("Shop currency missing in Shopify shop response")
            return None
        if not timezone:
            logger.error("Shop timezone missing in Shopify shop response")
            return None
        return {
            "shop_currency": currency,
            "store_timezone": timezone,
        }
    except NonExpiringTokenError:
        raise
    except Exception as exc:
        logger.error(f"Shop metadata fetch request failed: {exc}")
        return None


def process_event(data: dict) -> dict | None:
    shop_name = data.get("shop_name")
    access_token = data.get("access_token")
    api_version = data.get("api_version") or os.getenv("API_VERSION", "2024-04")
    return fetch_shop_metadata(shop_name, access_token, api_version)
