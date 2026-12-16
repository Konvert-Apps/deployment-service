"""On-demand Shopify access tokens for tenants stored in arch-auth.pipelinecreds.

Two credential kinds share the collection, told apart by `refresh_token` alone:
  * absent  -> legacy permanent offline token: returned as stored, never refreshed,
               the document is never written;
  * present -> expiring offline token: refreshed when it is within the safety buffer of
               expiry (or after a 401), with Shopify rotating the refresh token.

Refreshes are serialised per installation with a Redis lock, the credential is re-read
under the lock, and both rotated tokens are written in one conditional update.
No token is ever logged or placed in an exception message.
"""

import hashlib
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import requests

from shared.utils.encryption import decrypt, decrypt_node, encrypt_node
from shared.utils.logger import get_logger
from scripts.tenant_cleanup import brand_id_variants

logger = get_logger("deployment-service.shopify-token")

ACCESS_TOKEN_REFRESH_FAILED = "ACCESS_TOKEN_REFRESH_FAILED"
CREDENTIAL_NOT_FOUND = "CREDENTIAL_NOT_FOUND"
REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED = "REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED"

DEFAULT_REFRESH_BUFFER_SECONDS = 300
LOCK_TTL_SECONDS = 90          # well above the worst case spent holding the lock
LOCK_WAIT_SECONDS = 100
HTTP_TIMEOUT_SECONDS = 10
HTTP_ATTEMPTS = 3
SAVE_ATTEMPTS = 3
MAX_BACKOFF_SECONDS = 5
MONGO_TIMEOUT_MS = 5000


class ShopifyTokenError(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code
        # Retrying cannot fix a dead refresh token; the merchant has to reauthorize.
        self.retryable = code != REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_utc(value) -> Optional[datetime]:
    """Mongo returns naive UTC datetimes; payloads carry ISO strings."""
    if not value:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _plain(value: str) -> str:
    """Decrypt a stored secret written by either service (or left in plain text)."""
    if not value or value.startswith("shp"):
        return value
    if ":" in value:
        return decrypt_node(value)
    return decrypt(value)


def _buffer_seconds() -> int:
    raw = os.getenv("SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS", "").strip()
    try:
        return max(0, int(raw)) if raw else DEFAULT_REFRESH_BUFFER_SECONDS
    except ValueError:
        logger.warning("Invalid SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS; using the default")
        return DEFAULT_REFRESH_BUFFER_SECONDS


class ShopifyTokenManager:
    def __init__(
        self,
        collection,
        redis_client,
        *,
        http_post: Optional[Callable] = None,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = utcnow,
    ):
        self.collection = collection
        self.redis = redis_client
        self._post = http_post
        self._sleep = sleep
        self._now = now

    # -- public -----------------------------------------------------------------

    def get_valid_access_token(self, brand_id, stale_token: Optional[str] = None) -> str:
        """Return a usable access token for the brand, refreshing it if needed.

        `stale_token` is the token Shopify just rejected with 401. It only triggers a
        refresh while it is still the stored one; the database stays authoritative.
        """
        try:
            doc = self._load(brand_id)
            token = self._usable(doc, stale_token)
            if token is not None:
                return token
            return self._refresh_locked(brand_id, doc, stale_token)
        except ShopifyTokenError as exc:
            logger.error(f"event={exc.code} brand_id={brand_id} detail={exc}")
            raise
        except Exception as exc:
            logger.error(f"event={ACCESS_TOKEN_REFRESH_FAILED} brand_id={brand_id} error={type(exc).__name__}")
            raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, type(exc).__name__) from None

    def verify_persisted(self, brand_id, expected_refresh_token: str) -> None:
        """Prove an onboarding credential was stored complete and encrypted."""
        doc = self._load(brand_id)
        stored = str(doc.get("refresh_token") or "")
        problem = None
        if not stored:
            problem = "refresh_token was not stored (is tenant-router up to date?)"
        elif ":" not in stored:
            problem = "refresh_token is not encrypted"
        else:
            try:
                if decrypt_node(stored) != expected_refresh_token:
                    problem = "stored refresh_token does not match the issued one"
            except Exception:
                problem = "refresh_token cannot be decrypted (PASSWORD_AES_KEY mismatch?)"
        if not problem and not (doc.get("access_token_expires_at") and doc.get("refresh_token_expires_at")):
            problem = "token expiry timestamps were not stored"
        if problem:
            raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, f"credential verification failed: {problem}")

    # -- internals --------------------------------------------------------------

    def _load(self, brand_id) -> dict:
        doc = self.collection.find_one({"brand_id": {"$in": brand_id_variants(brand_id)}})
        if not doc:
            raise ShopifyTokenError(CREDENTIAL_NOT_FOUND, "no pipelinecreds document for brand")
        return doc

    def _usable(self, doc: dict, stale_token: Optional[str]) -> Optional[str]:
        """The stored access token if it can be used as is, else None."""
        access_token = _plain(doc.get("access_token") or "")
        if not doc.get("refresh_token"):
            return access_token  # legacy permanent token
        if stale_token is not None and access_token == stale_token:
            return None
        expires_at = _as_utc(doc.get("access_token_expires_at"))
        if expires_at and expires_at - timedelta(seconds=_buffer_seconds()) > self._now():
            return access_token
        return None

    def _refresh_locked(self, brand_id, doc: dict, stale_token: Optional[str]) -> str:
        client_id = _plain(doc.get("client_id") or "")
        client_secret = _plain(doc.get("client_secret") or "")
        if not client_id or not client_secret:
            raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, "client credentials missing")

        installation = hashlib.sha256(client_id.encode("utf-8")).hexdigest()[:16]
        lock = self.redis.lock(
            f"shopify-token-refresh:{doc.get('shop_name')}:{installation}",
            timeout=LOCK_TTL_SECONDS,
            blocking_timeout=LOCK_WAIT_SECONDS,
        )
        if not lock.acquire():
            raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, "timed out waiting for the refresh lock")
        try:
            doc = self._load(brand_id)  # another worker may have refreshed while we waited
            token = self._usable(doc, stale_token)
            if token is not None:
                return token
            return self._refresh(brand_id, doc, client_id, client_secret, stale_token)
        finally:
            try:
                lock.release()
            except Exception as exc:  # expired or already gone; the TTL covers it
                logger.warning(f"Could not release token refresh lock: {type(exc).__name__}")

    def _refresh(self, brand_id, doc, client_id, client_secret, stale_token) -> str:
        refresh_expires_at = _as_utc(doc.get("refresh_token_expires_at"))
        if refresh_expires_at and refresh_expires_at <= self._now():
            raise ShopifyTokenError(REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED, "refresh token has expired")

        old_ciphertext = doc["refresh_token"]
        requested_at = self._now()
        bundle = self._request_refresh(doc.get("shop_name"), {
            "client_id": client_id,
            "client_secret": client_secret,
            "grant_type": "refresh_token",
            "refresh_token": decrypt_node(old_ciphertext),
        })
        update = {
            "access_token": encrypt_node(bundle["access_token"]),
            "refresh_token": encrypt_node(bundle["refresh_token"]),
            "access_token_expires_at": requested_at + timedelta(seconds=int(bundle["expires_in"])),
            "refresh_token_expires_at": requested_at + timedelta(seconds=int(bundle["refresh_token_expires_in"])),
            "updated_at": self._now(),
        }

        for attempt in range(1, SAVE_ATTEMPTS + 1):
            try:
                previous = self.collection.find_one_and_update(
                    {"_id": doc["_id"], "refresh_token": old_ciphertext}, {"$set": update}
                )
                break
            except Exception as exc:
                if attempt == SAVE_ATTEMPTS:
                    # The old refresh token stays valid until the new one is used, so
                    # a later attempt can simply refresh again with it.
                    raise ShopifyTokenError(
                        ACCESS_TOKEN_REFRESH_FAILED, f"could not save rotated tokens ({type(exc).__name__})"
                    ) from None
                self._sleep(attempt)

        if previous is None:
            # Someone else changed the credential (or an earlier save attempt did land).
            # Use what is stored; never refresh a second time.
            return _plain(self._load(brand_id).get("access_token") or "")
        logger.info(f"event=SHOPIFY_TOKEN_REFRESHED brand_id={brand_id}")
        return bundle["access_token"]

    def _request_refresh(self, shop_name, form: dict) -> dict:
        shop = str(shop_name or "").removesuffix(".myshopify.com")
        url = f"https://{shop}.myshopify.com/admin/oauth/access_token"
        post = self._post or requests.post
        for attempt in range(1, HTTP_ATTEMPTS + 1):
            delay = attempt
            try:
                resp = post(url, data=form, headers={"Accept": "application/json"}, timeout=HTTP_TIMEOUT_SECONDS)
            except Exception as exc:  # timeout / connection failure
                reason = type(exc).__name__
            else:
                if resp.status_code == 200:
                    bundle = resp.json()
                    required = ("access_token", "refresh_token", "expires_in", "refresh_token_expires_in")
                    if not all(bundle.get(key) for key in required):
                        raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, "incomplete refresh response")
                    return bundle
                if resp.status_code == 401 and _error_code(resp) == "invalid_request":
                    raise ShopifyTokenError(
                        REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED, "Shopify rejected the refresh token"
                    )
                reason = f"HTTP {resp.status_code}"
                if resp.status_code != 429 and resp.status_code < 500:
                    raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, reason)
                if resp.status_code == 429:
                    delay = _retry_after(resp, delay)
            if attempt < HTTP_ATTEMPTS:
                self._sleep(min(delay, MAX_BACKOFF_SECONDS))
        raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, f"{reason} after {HTTP_ATTEMPTS} attempts")


def _error_code(resp) -> str:
    try:
        return str(resp.json().get("error") or "")
    except Exception:
        return ""


def _retry_after(resp, default: float) -> float:
    try:
        return float(resp.headers.get("Retry-After", default))
    except (TypeError, ValueError):
        return default


# ---------------------------------------------------------------------------
# Default manager (lazy) and the request-time helpers used by long backfills
# ---------------------------------------------------------------------------

_default: Optional[ShopifyTokenManager] = None
_default_lock = threading.Lock()


def default_manager() -> ShopifyTokenManager:
    global _default
    with _default_lock:
        if _default is None:
            from pymongo import MongoClient
            from redis import Redis
            from scripts.mongo_utils import arch_db

            arch_uri, redis_uri = os.getenv("ARCH_DB_URI"), os.getenv("REDIS_URI")
            if not arch_uri or not redis_uri:
                raise ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, "ARCH_DB_URI and REDIS_URI are required")
            client = MongoClient(arch_uri, serverSelectionTimeoutMS=MONGO_TIMEOUT_MS, socketTimeoutMS=MONGO_TIMEOUT_MS)
            _default = ShopifyTokenManager(
                arch_db(client)["pipelinecreds"],
                Redis.from_url(redis_uri, decode_responses=True, socket_connect_timeout=5, socket_timeout=10),
            )
        return _default


class TokenProvider:
    """A brand's token, resolved on every request.

    Several backfill fetchers swallow exceptions and return [], so auth failures are
    also remembered here; call raise_if_failed() when the step ends.
    """

    def __init__(self, brand_id, manager: Optional[ShopifyTokenManager] = None):
        self.brand_id = brand_id
        self._manager = manager
        self.error: Optional[ShopifyTokenError] = None

    def __call__(self, stale_token: Optional[str] = None) -> str:
        try:
            manager = self._manager or default_manager()
            return manager.get_valid_access_token(self.brand_id, stale_token=stale_token)
        except ShopifyTokenError as exc:
            self.error = exc
            raise

    def rejected(self) -> None:
        """Shopify still answered 401 after the one allowed retry."""
        self.error = ShopifyTokenError(ACCESS_TOKEN_REFRESH_FAILED, "Shopify rejected the access token (401)")
        logger.error(f"event={self.error.code} brand_id={self.brand_id} detail={self.error}")

    def raise_if_failed(self) -> None:
        if self.error:
            raise self.error


def resolve_token(token) -> str:
    """`token` is either a plain access token or a TokenProvider."""
    return token() if isinstance(token, TokenProvider) else token


def send_with_token(token, send: Callable[[str], object]):
    """Run send(access_token); on 401 retry once if the manager has a different token."""
    used = resolve_token(token)
    resp = send(used)
    if resp.status_code != 401 or not isinstance(token, TokenProvider):
        return resp
    fresh = token(used)
    if fresh != used:
        resp = send(fresh)
    if resp.status_code == 401:
        token.rejected()
    return resp
