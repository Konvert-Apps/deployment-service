"""POST /internal/shopify/token: the real token manager behind fake Mongo, Redis and Shopify."""
import logging
import threading

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient  # noqa: E402

from services import api_service  # noqa: E402
from shared.utils.encryption import decrypt_node, encrypt, encrypt_node  # noqa: E402
from test_shopify_token_manager import Shopify, expiring_doc, make, response, rotated  # noqa: E402

KEY = "service-key"


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("PASSWORD_AES_KEY", "dummy-test-key")
    monkeypatch.setenv("SHOPIFY_TOKEN_SERVICE_KEY", KEY)
    monkeypatch.delenv("SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS", raising=False)


@pytest.fixture
def serve(monkeypatch):
    def build(doc, *responses, **collection_args):
        shopify = Shopify(*responses)
        manager, collection = make(doc, shopify, **collection_args)
        monkeypatch.setattr(api_service, "default_manager", lambda: manager)
        client = TestClient(api_service.app)

        def post(stale_token=None, key=KEY, brand_id=7):
            body = {"brand_id": brand_id}
            if stale_token is not None:
                body["stale_token"] = stale_token
            headers = {} if key is None else {"x-token-service-key": key}
            return client.post("/internal/shopify/token", json=body, headers=headers)

        return post, shopify, collection

    return build


def legacy_doc():
    return {"_id": "doc1", "brand_id": 7, "shop_name": "acme", "access_token": encrypt_node("PERMANENT"),
            "client_id": encrypt("client-id"), "client_secret": encrypt("client-secret")}


def assert_only_token(result, token):
    assert result.status_code == 200
    assert result.json() == {"access_token": token}
    assert result.headers["cache-control"] == "no-store"


def test_legacy_token_is_returned_even_when_rejected(serve):
    post, shopify, collection = serve(legacy_doc())
    assert_only_token(post(stale_token="PERMANENT"), "PERMANENT")
    assert shopify.calls == [] and collection.writes == 0


def test_valid_expiring_token_is_not_refreshed(serve):
    post, shopify, collection = serve(expiring_doc(expires_in=3000))
    assert_only_token(post(), "A1")
    assert shopify.calls == [] and collection.writes == 0


def test_expired_token_is_refreshed_and_rotated(serve):
    post, shopify, collection = serve(expiring_doc(expires_in=-10), rotated())
    assert_only_token(post(), "A2")
    assert decrypt_node(collection.doc["refresh_token"]) == "R2"
    assert collection.writes == 1


def test_rejected_stored_token_is_refreshed(serve):
    post, shopify, _ = serve(expiring_doc(expires_in=3000), rotated())
    assert_only_token(post(stale_token="A1"), "A2")
    assert len(shopify.calls) == 1


def test_already_replaced_token_is_not_refreshed(serve):
    post, shopify, _ = serve(expiring_doc(expires_in=3000, access="A2"))
    assert_only_token(post(stale_token="A1"), "A2")
    assert shopify.calls == []


def test_concurrent_callers_cause_one_refresh(serve):
    post, shopify, collection = serve(expiring_doc(expires_in=3000), rotated())
    results = []
    threads = [threading.Thread(target=lambda: results.append(post(stale_token="A1"))) for _ in range(6)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert [r.json() for r in results] == [{"access_token": "A2"}] * 6
    assert len(shopify.calls) == 1 and collection.writes == 1


def test_reauth_required(serve):
    post, _, _ = serve(expiring_doc(expires_in=-10), response(401, {"error": "invalid_request"}))
    result = post()
    assert result.status_code == 409
    assert result.json() == {"error": "REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED"}


def test_temporary_shopify_failure(serve):
    post, _, collection = serve(expiring_doc(expires_in=-10), *[response(503)] * 3)
    result = post()
    assert result.status_code == 503
    assert result.json() == {"error": "ACCESS_TOKEN_REFRESH_FAILED"}
    assert collection.writes == 0


@pytest.mark.parametrize("key", [None, "", "wrong"])
def test_bad_service_key(serve, key):
    post, shopify, _ = serve(expiring_doc(expires_in=-10))
    result = post(key=key)
    assert result.status_code == 401 and result.json() == {"error": "UNAUTHORIZED"}
    assert shopify.calls == []


def test_endpoint_is_disabled_without_a_configured_key(serve, monkeypatch):
    post, shopify, _ = serve(expiring_doc(expires_in=-10))
    monkeypatch.delenv("SHOPIFY_TOKEN_SERVICE_KEY")
    assert post().status_code == 503
    assert shopify.calls == []


def test_unknown_brand(serve):
    post, _, _ = serve(None)
    result = post()
    assert result.status_code == 404 and result.json() == {"error": "CREDENTIAL_NOT_FOUND"}


def test_no_secret_reaches_the_logs_or_an_error_body(serve, caplog, capsys):
    post, _, _ = serve(expiring_doc(expires_in=3000), rotated())
    with caplog.at_level(logging.DEBUG):
        assert_only_token(post(stale_token="A1"), "A2")
    failing, _, _ = serve(expiring_doc(expires_in=-10), response(401, {"error": "invalid_request"}))
    with caplog.at_level(logging.DEBUG):
        error_body = failing(stale_token="A1").text
    logged = caplog.text + capsys.readouterr().out + error_body
    for secret in ("A1", "A2", "R1", "R2", "client-secret", KEY):
        assert secret not in logged


def test_lost_conditional_update_returns_the_stored_token(serve):
    doc = expiring_doc(expires_in=-10)
    post, shopify, collection = serve(doc, rotated())
    original = collection.find_one_and_update

    def someone_else_first(flt, update):
        collection.doc.update(access_token=encrypt_node("OTHER"), refresh_token=encrypt_node("R-OTHER"))
        return original(flt, update)

    collection.find_one_and_update = someone_else_first
    assert_only_token(post(), "OTHER")
    assert len(shopify.calls) == 1 and collection.writes == 0
