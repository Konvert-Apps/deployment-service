from types import SimpleNamespace

from scripts import create_pipelinecreds as credentials


def test_onboarding_metadata_and_encrypted_credentials_reach_the_writer(monkeypatch, capsys):
    monkeypatch.setattr(credentials, "_missing_env_vars", lambda: [])
    posted = []

    def post(_url, *, json, **_kwargs):
        posted.append(json)
        return SimpleNamespace(status_code=201)

    monkeypatch.setattr(credentials.requests, "post", post)
    metadata = {
        "currency": "EUR",
        "cron": "15,45",
        "rto_tags": ["#RTO"],
        "intent_db_mapping": {"ajmal_shop": "AJMAL"},
        "rto_assumption_period": 30,
        "client_id": "encrypted-client-id",
        "client_secret": "encrypted-client-secret",
    }
    job = {
        **metadata,
        "shop_currency": "INR",
        "pipelinecreds_payload": {"brand_id": "7", "brand_name": "AJMAL", "shop_name": "ajmal"},
    }

    assert credentials.process_event(job)
    assert {key: posted[0][key] for key in metadata} == metadata
    logs = capsys.readouterr().out
    assert metadata["client_id"] not in logs
    assert metadata["client_secret"] not in logs


def test_older_jobs_store_shopify_currency(monkeypatch):
    posted = []

    def create(payload):
        posted.append(payload)
        return True

    monkeypatch.setattr(credentials, "create_pipelinecreds", create)
    job = {
        "shop_currency": "INR",
        "pipelinecreds_payload": {"brand_id": "7", "brand_name": "AJMAL", "shop_name": "ajmal"},
    }

    assert credentials.process_event(job)
    assert posted[0]["currency"] == "INR"
    assert "cron" not in posted[0]
