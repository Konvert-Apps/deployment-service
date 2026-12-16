import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from services import shopify_token_manager as stm
from shared.utils.encryption import decrypt_node, encrypt, encrypt_node

NOW = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def key(monkeypatch):
    monkeypatch.setenv("PASSWORD_AES_KEY", "dummy-test-key")
    monkeypatch.delenv("SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS", raising=False)


def naive(moment):
    return moment.replace(tzinfo=None)  # how pymongo returns datetimes


def expiring_doc(expires_in=60, access="A1", refresh="R1"):
    return {
        "_id": "doc1", "brand_id": 7, "shop_name": "acme",
        "client_id": encrypt("client-id"), "client_secret": encrypt("client-secret"),
        "access_token": encrypt_node(access), "refresh_token": encrypt_node(refresh),
        "access_token_expires_at": naive(NOW + timedelta(seconds=expires_in)),
        "refresh_token_expires_at": naive(NOW + timedelta(days=90)),
    }


class FakeCollection:
    def __init__(self, doc, fail_saves=0):
        self.doc, self.fail_saves, self.writes = doc, fail_saves, 0
        self.mutex = threading.Lock()

    def find_one(self, flt):
        assert 7 in flt["brand_id"]["$in"]
        return dict(self.doc) if self.doc else None

    def find_one_and_update(self, flt, update):
        with self.mutex:
            if self.fail_saves:
                self.fail_saves -= 1
                raise ConnectionError("mongo down")
            if any(self.doc.get(k) != v for k, v in flt.items()):
                return None
            previous = dict(self.doc)
            self.doc.update(update["$set"])
            self.writes += 1
            return previous


class FakeRedis:
    def __init__(self):
        self.locks, self.names = {}, []

    def lock(self, name, timeout, blocking_timeout):
        self.names.append(name)
        assert timeout == stm.LOCK_TTL_SECONDS
        inner = self.locks.setdefault(name, threading.Lock())
        return SimpleNamespace(
            acquire=lambda: inner.acquire(timeout=5), release=inner.release
        )


def response(status, body=None, headers=None):
    return SimpleNamespace(status_code=status, json=lambda: body or {}, headers=headers or {})


def rotated(access="A2", refresh="R2"):
    return response(200, {"access_token": access, "refresh_token": refresh,
                          "expires_in": 3600, "refresh_token_expires_in": 7776000})


class Shopify:
    def __init__(self, *responses, delay=0):
        self.responses, self.calls, self.delay = list(responses), [], delay

    def __call__(self, url, data, headers, timeout):
        self.calls.append((url, data))
        if self.delay:
            threading.Event().wait(self.delay)
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make(doc, shopify, now=NOW, **collection_args):
    collection = FakeCollection(doc, **collection_args)
    manager = stm.ShopifyTokenManager(
        collection, FakeRedis(), http_post=shopify, sleep=lambda s: None, now=lambda: now
    )
    return manager, collection


def test_legacy_token_is_returned_without_refresh_or_write():
    doc = {"_id": "d", "brand_id": 7, "shop_name": "old", "access_token": encrypt_node("permanent-token")}
    shopify = Shopify()
    manager, collection = make(dict(doc), shopify)
    assert manager.get_valid_access_token(7) == "permanent-token"
    # even a 401 on a legacy token must not trigger a refresh
    assert manager.get_valid_access_token("7", stale_token="permanent-token") == "permanent-token"
    assert shopify.calls == [] and collection.writes == 0 and collection.doc == doc
    assert manager.redis.names == []


def test_legacy_plaintext_token():
    manager, _ = make({"_id": "d", "brand_id": 7, "access_token": "shpat_plain"}, Shopify())
    assert manager.get_valid_access_token(7) == "shpat_plain"


def test_valid_token_is_not_refreshed():
    shopify = Shopify()
    manager, collection = make(expiring_doc(expires_in=3000), shopify)
    assert manager.get_valid_access_token(7) == "A1"
    assert shopify.calls == [] and collection.writes == 0


def test_buffer_is_configurable(monkeypatch):
    monkeypatch.setenv("SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS", "10")
    manager, _ = make(expiring_doc(expires_in=60), Shopify())
    assert manager.get_valid_access_token(7) == "A1"


def test_near_expiry_refreshes_and_saves_the_pair_together():
    shopify = Shopify(rotated())
    manager, collection = make(expiring_doc(), shopify)
    assert manager.get_valid_access_token(7) == "A2"
    url, form = shopify.calls[0]
    assert url == "https://acme.myshopify.com/admin/oauth/access_token"
    assert form == {"client_id": "client-id", "client_secret": "client-secret",
                    "grant_type": "refresh_token", "refresh_token": "R1"}
    assert collection.writes == 1
    assert decrypt_node(collection.doc["access_token"]) == "A2"
    assert decrypt_node(collection.doc["refresh_token"]) == "R2"
    assert collection.doc["access_token_expires_at"] == NOW + timedelta(seconds=3600)
    assert collection.doc["refresh_token_expires_at"] == NOW + timedelta(seconds=7776000)


def test_next_refresh_uses_the_rotated_token():
    shopify = Shopify(rotated(), rotated("A3", "R3"))
    manager, _ = make(expiring_doc(), shopify)
    manager.get_valid_access_token(7)
    assert manager.get_valid_access_token(7, stale_token="A2") == "A3"
    assert shopify.calls[1][1]["refresh_token"] == "R2"


def test_stale_token_that_was_already_replaced_is_not_refreshed():
    shopify = Shopify()
    manager, _ = make(expiring_doc(expires_in=3000, access="A2"), shopify)
    assert manager.get_valid_access_token(7, stale_token="A1") == "A2"
    assert shopify.calls == []


def test_concurrent_workers_refresh_once():
    shopify = Shopify(rotated(), delay=0.05)
    manager, collection = make(expiring_doc(), shopify)
    results = []
    threads = [threading.Thread(target=lambda: results.append(manager.get_valid_access_token(7))) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results == ["A2", "A2"]
    assert len(shopify.calls) == 1 and collection.writes == 1


def test_lock_is_scoped_to_the_installation():
    manager, _ = make(expiring_doc(), Shopify(rotated()))
    manager.get_valid_access_token(7)
    (name,) = manager.redis.names
    assert name.startswith("shopify-token-refresh:acme:") and "client-id" not in name


def test_rejected_refresh_token_requires_reauth_after_one_attempt():
    shopify = Shopify(response(401, {"error": "invalid_request"}))
    manager, collection = make(expiring_doc(), shopify)
    before = dict(collection.doc)
    with pytest.raises(stm.ShopifyTokenError) as err:
        manager.get_valid_access_token(7)
    assert err.value.code == stm.REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED
    assert err.value.retryable is False
    assert len(shopify.calls) == 1 and collection.doc == before
    assert "R1" not in str(err.value)


def test_expired_refresh_token_never_calls_shopify():
    shopify = Shopify()
    manager, _ = make(expiring_doc(), shopify, now=NOW + timedelta(days=91))
    with pytest.raises(stm.ShopifyTokenError) as err:
        manager.get_valid_access_token(7)
    assert err.value.code == stm.REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED
    assert shopify.calls == []


def test_transient_failures_retry_with_the_same_refresh_token():
    shopify = Shopify(TimeoutError(), response(503), rotated())
    manager, _ = make(expiring_doc(), shopify)
    assert manager.get_valid_access_token(7) == "A2"
    assert [form["refresh_token"] for _, form in shopify.calls] == ["R1", "R1", "R1"]


def test_transient_failures_stop_after_three_attempts():
    shopify = Shopify(response(429), response(500), response(502))
    manager, collection = make(expiring_doc(), shopify)
    with pytest.raises(stm.ShopifyTokenError) as err:
        manager.get_valid_access_token(7)
    assert err.value.code == stm.ACCESS_TOKEN_REFRESH_FAILED
    assert len(shopify.calls) == 3 and collection.writes == 0


def test_failed_save_keeps_the_old_pair():
    shopify = Shopify(rotated())
    manager, collection = make(expiring_doc(), shopify, fail_saves=3)
    with pytest.raises(stm.ShopifyTokenError) as err:
        manager.get_valid_access_token(7)
    assert err.value.code == stm.ACCESS_TOKEN_REFRESH_FAILED
    assert decrypt_node(collection.doc["access_token"]) == "A1"
    assert decrypt_node(collection.doc["refresh_token"]) == "R1"
    assert len(shopify.calls) == 1


def test_conditional_update_miss_uses_stored_pair_without_second_refresh():
    doc = expiring_doc()

    def shopify_while_someone_else_writes(url, data, headers, timeout):
        collection.doc.update(access_token=encrypt_node("OTHER"), refresh_token=encrypt_node("R9"))
        calls.append(1)
        return rotated()

    calls = []
    manager, collection = make(doc, shopify_while_someone_else_writes)
    assert manager.get_valid_access_token(7) == "OTHER"
    assert len(calls) == 1 and decrypt_node(collection.doc["refresh_token"]) == "R9"


def test_verify_persisted():
    manager, collection = make(expiring_doc(), Shopify())
    manager.verify_persisted(7, "R1")
    for broken in (
        {"refresh_token": None},
        {"refresh_token": "shprt_plaintext"},
        {"refresh_token": encrypt_node("different")},
        {"access_token_expires_at": None},
    ):
        collection.doc = {**expiring_doc(), **broken}
        with pytest.raises(stm.ShopifyTokenError):
            manager.verify_persisted(7, "R1")


def test_node_ciphertext_is_readable():
    # produced by Node's crypto with PASSWORD_AES_KEY="dummy-test-key", as tenant-router does
    fixture = "BwcHBwcHBwcHBwcHBwcHBw==:aL2dzadw3focJ1JLp6NuXbqqasQTOTjz38HpDJ4/gJE="
    assert decrypt_node(fixture) == "shprt_fixture_from_node"


def test_send_with_token_retries_401_once():
    shopify = Shopify(rotated())
    manager, _ = make(expiring_doc(expires_in=3000), shopify)
    provider = stm.TokenProvider(7, manager)
    seen = []

    def send(token):
        seen.append(token)
        return response(401 if token == "A1" else 200)

    assert stm.send_with_token(provider, send).status_code == 200
    assert seen == ["A1", "A2"]
    provider.raise_if_failed()


def test_persistent_401_is_recorded_and_not_looped():
    manager, _ = make(expiring_doc(expires_in=3000), Shopify(rotated()))
    provider = stm.TokenProvider(7, manager)
    seen = []
    stm.send_with_token(provider, lambda token: seen.append(token) or response(401))
    assert seen == ["A1", "A2"]
    with pytest.raises(stm.ShopifyTokenError):
        provider.raise_if_failed()


def test_plain_string_token_passes_through():
    assert stm.send_with_token("tok", lambda t: response(401)).status_code == 401
