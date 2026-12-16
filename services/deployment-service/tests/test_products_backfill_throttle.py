"""A failed ShopifyQL query must never be treated as a day with no data."""
import importlib.util
import os
import sys

import pytest

PATH = os.path.join(os.path.dirname(__file__), "..", "scripts", "backfill_products_pipeline_data.py")


@pytest.fixture
def module(monkeypatch):
    hourly = sys.modules["scripts.backfill_hourly_products_data"]
    monkeypatch.setattr(hourly, "fetch_brand_config", lambda *_: None, raising=False)
    monkeypatch.setattr(hourly, "sync_products", lambda *_: None, raising=False)
    spec = importlib.util.spec_from_file_location("real_products_backfill", PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.sleeps = []
    monkeypatch.setattr(mod.time, "sleep", mod.sleeps.append)
    monkeypatch.setattr(mod, "send_with_token", lambda token, send: send("tok"))
    return mod


class Response:
    def __init__(self, body, status=200):
        self.body, self.status_code, self.headers = body, status, {}

    def json(self):
        return self.body


OK = {"data": {"shopifyqlQuery": {"tableData": {"columns": [{"name": "sessions"}], "rows": [["5"]]}}}}
EMPTY = {"data": {"shopifyqlQuery": {"tableData": {"columns": [], "rows": []}}}}
THROTTLED = {"errors": [{"message": "Too many requests", "extensions": {
    "code": "THROTTLED", "cost": {"windowResetAt": "2000-01-01T00:00:00Z"}}}]}


def run(module, monkeypatch, responses):
    queue = list(responses)
    calls = []

    def post(*args, **kwargs):
        calls.append(1)
        return queue.pop(0) if len(queue) > 1 else queue[0]

    monkeypatch.setattr(module.requests, "post", post)
    brand = {"brand_tag": "t", "shop_name": "s", "token_provider": object()}
    return module.run_shopifyql_query(brand, "FROM sessions", "test"), calls


def test_throttle_waits_without_using_up_attempts(module, monkeypatch):
    rows, calls = run(module, monkeypatch, [Response(THROTTLED)] * 8 + [Response(OK)])
    assert rows == [{"sessions": "5"}] and len(calls) == 9


def test_empty_day_is_not_an_error(module, monkeypatch):
    assert run(module, monkeypatch, [Response(EMPTY)])[0] == []


@pytest.mark.parametrize("response", [
    Response({"errors": [{"message": "boom"}]}),
    Response({}, status=500),
    Response(THROTTLED),
])
def test_persistent_failure_raises(module, monkeypatch, response):
    with pytest.raises(module.ShopifyQLFetchError):
        run(module, monkeypatch, [response])


def test_access_denied_is_not_retried(module, monkeypatch):
    denied = Response({"errors": [{"message": "Access denied", "extensions": {"code": "ACCESS_DENIED"}}]})
    with pytest.raises(module.ShopifyQLFetchError, match="Access denied"):
        run(module, monkeypatch, [denied])
    assert module.sleeps == []
