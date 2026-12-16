"""The real exchange and shop-metadata scripts (conftest fakes them for the orchestrator)."""

import importlib.util
import os
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

SCRIPTS = os.path.join(os.path.dirname(__file__), "..", "scripts")


def load(name):
    spec = importlib.util.spec_from_file_location(f"real_{name}", os.path.join(SCRIPTS, f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


TOKENS = {"access_token": "shpat_secretA", "refresh_token": "shprt_secretR", "scope": "read_orders",
          "expires_in": 1800, "refresh_token_expires_in": 5000}


def exchange(monkeypatch, body):
    module = load("generate_access_token")
    posted = []

    def post(url, json, timeout):
        posted.append(json)
        return SimpleNamespace(status_code=200, json=lambda: body)

    monkeypatch.setattr(module.requests, "post", post)
    records = []
    for level in ("info", "warning", "error"):
        monkeypatch.setattr(module.logger, level, lambda msg, *a: records.append(str(msg)))
    result = module.generate_access_token("acme", "cid", "csecret", code="secret-code-123456")
    return result, posted, " ".join(records)


def test_requests_expiring_token_and_keeps_the_bundle_without_logging_it(monkeypatch):
    result, posted, logs = exchange(monkeypatch, TOKENS)
    assert posted[0]["expiring"] == 1
    assert result["access_token"] == "shpat_secretA" and result["refresh_token"] == "shprt_secretR"
    parse = lambda v: datetime.fromisoformat(v.replace("Z", "+00:00"))
    # lifetimes come from Shopify, not constants
    assert parse(result["refresh_token_expires_at"]) - parse(result["access_token_expires_at"]) == timedelta(seconds=3200)
    for secret in ("shpat_secretA", "shprt_secretR", "csecret", "secret-c"):
        assert secret not in logs


def test_non_expiring_response_is_refused(monkeypatch):
    result, _, logs = exchange(monkeypatch, {"access_token": "shpat_secretA", "scope": "x"})
    assert result is None and "shpat_secretA" not in logs


def test_non_expiring_rejection_raises_non_retryable(monkeypatch):
    module = load("fetch_shop_currency")
    body = '{"errors":"Non-expiring access tokens are no longer accepted for the Admin API"}'
    monkeypatch.setattr(module.requests, "get", lambda *a, **k: SimpleNamespace(status_code=403, text=body))
    with pytest.raises(module.NonExpiringTokenError) as err:
        module.fetch_shop_metadata("acme", "tok", "2026-01")
    assert err.value.retryable is False


def test_other_403_keeps_previous_behaviour(monkeypatch):
    module = load("fetch_shop_currency")
    monkeypatch.setattr(module.requests, "get",
                        lambda *a, **k: SimpleNamespace(status_code=403, text="missing scope"))
    assert module.fetch_shop_metadata("acme", "tok", "2026-01") is None
