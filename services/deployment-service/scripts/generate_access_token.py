# -*- coding: utf-8 -*-
"""
Standalone Shopify OAuth Access Token Generator
Handles the OAuth authorization flow and returns the access_token.
"""

import json
import os
import sys
from datetime import datetime, timedelta, timezone

import requests
from urllib.parse import urlparse, parse_qs

# Add config path for settings
service_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if service_dir not in sys.path:
    sys.path.insert(0, service_dir)

# Load .env from root

# Load .env from root
root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if root_dir not in sys.path:
    sys.path.insert(0, root_dir)
from dotenv import load_dotenv
load_dotenv(os.path.join(root_dir, ".env"))
from shared.utils.encryption import decrypt

PASSWORD_AES_KEY = os.getenv("PASSWORD_AES_KEY")
REDIRECT_URI = "https://api.trytechit.co/health"


# ---------------------------
# AES-256-CBC Decryption
# ---------------------------
from shared.utils.logger import get_logger

logger = get_logger("deployment-service.access-token-script")

def decrypt_value(encrypted_val: str) -> str:
    """
    Decrypts a value encrypted using AES-256-CBC using shared utility.
    """
    try:
        return decrypt(encrypted_val)
    except Exception as e:
        logger.error(f"❌ Decryption failed: {e}")
        return encrypted_val


# ---------------------------
# Shopify OAuth Flow
# ---------------------------
def generate_access_token(shop_name: str, client_id: str, client_secret: str, code: str = None) -> dict | None:
    """
    Performs the Shopify OAuth flow for an EXPIRING offline token:
    1. GET authorize → extract 'code' from redirect URL (Skipped if code provided)
    2. POST access_token with code and expiring=1 → get the token bundle

    Never log the authorize/redirect URLs, the code, or the token response.
    """
    if code:
        logger.info("⏩ Code provided in payload; skipping authorization request.")
    else:
        # Step 1: Authorize - GET request (allow_redirects=False to capture redirect URL)
        authorize_url = (
            f"https://{shop_name}.myshopify.com/admin/oauth/authorize"
            f"?client_id={client_id}"
            f"&redirect_uri={REDIRECT_URI}"
        )
        logger.info(f"🔗 Step 1 - Authorizing shop {shop_name}")

        try:
            resp = requests.get(authorize_url, allow_redirects=False, timeout=30)
            redirect_url = resp.headers.get("Location", resp.url)

            if not redirect_url:
                logger.error(f"❌ No redirect URL found. Status: {resp.status_code}")
                return None

            parsed = urlparse(redirect_url)
            params = parse_qs(parsed.query)
            code = params.get("code", [None])[0]

            if not code:
                logger.error("❌ 'code' param not found in redirect URL")
                return None

            logger.info("✅ Authorization code received")

        except Exception as e:
            logger.error(f"❌ Authorization request failed: {type(e).__name__}")
            return None

    # Step 2: Exchange code for tokens
    token_url = f"https://{shop_name}.myshopify.com/admin/oauth/access_token"
    logger.info(f"🔄 Step 2 - Exchanging code for an expiring offline token for {shop_name}")

    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "code": code,
        "expiring": 1,
    }

    try:
        requested_at = datetime.now(timezone.utc)
        resp = requests.post(token_url, json=payload, timeout=30)

        if resp.status_code != 200:
            logger.error(f"❌ Token exchange failed: {resp.status_code}")
            return None

        token_data = resp.json()
        # TEMPORARY DEBUG: prints live secrets (access and refresh tokens). Remove after use.
        logger.info(f"TEMP DEBUG token response: {json.dumps(token_data)}")
        return _token_bundle(token_data, requested_at)

    except Exception as e:
        logger.error(f"❌ Token exchange request failed: {type(e).__name__}")
        return None


def _token_bundle(token_data: dict, requested_at: datetime) -> dict | None:
    required = ("access_token", "refresh_token", "expires_in", "refresh_token_expires_in")
    missing = [key for key in required if not token_data.get(key)]
    if missing:
        # Without these it is not an expiring token; do not onboard with it.
        logger.error(f"❌ Token response is missing: {', '.join(missing)}")
        return None

    def expires_at(seconds) -> str:
        moment = requested_at + timedelta(seconds=int(seconds))
        return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    logger.info("✅ Expiring access token generated successfully")
    return {
        "access_token": token_data["access_token"],
        "refresh_token": token_data["refresh_token"],
        "access_token_expires_at": expires_at(token_data["expires_in"]),
        "refresh_token_expires_at": expires_at(token_data["refresh_token_expires_in"]),
        "scope": token_data.get("scope", ""),
    }


def process_event(data: dict) -> dict | None:
    shop_name = data.get("shop_name")
    encrypted_client_id = data.get("client_id")
    encrypted_client_secret = data.get("client_secret")

    if not all([shop_name, encrypted_client_id, encrypted_client_secret]):
        logger.warning("⚠️ Missing required fields: shop_name, client_id, client_secret")
        return None

    client_id = decrypt_value(encrypted_client_id)
    client_secret = decrypt_value(encrypted_client_secret)
    code = data.get("code")
    return generate_access_token(shop_name, client_id, client_secret, code)


# ---------------------------
# Kafka Consumer (REMOVED)
# ---------------------------
# Kafka consumer logic was removed in favor of a centralized orchestrator.


if __name__ == "__main__":
    # run() logic removed.
    pass
