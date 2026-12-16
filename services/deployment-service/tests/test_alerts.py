from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from services import alerts, worker_service


FAILURE = alerts.AlertEvent(
    "ONBOARDING_FAILED", "Step 2", "Database cloning failed",
    "7", "Acme", "job-id", "completed",
)


def test_alerts_dedupe_escalate_and_recover_once(monkeypatch):
    dispatcher = alerts.AlertDispatcher()
    enqueue = Mock(return_value=True)
    monkeypatch.setattr(dispatcher, "_enqueue", enqueue)

    dispatcher.report(FAILURE)
    dispatcher.report(replace(FAILURE, job_id="second-attempt"))
    partial = replace(FAILURE, rollback_status="partial")
    dispatcher.report(partial)
    dispatcher.report(partial)
    dispatcher.recover(brand_id="7", job_id="successful-job")
    dispatcher.recover(brand_id="7", job_id="successful-job")
    dispatcher.report(FAILURE)

    events = [call.args[0] for call in enqueue.call_args_list]
    assert events[:2] == [FAILURE, partial]
    assert events[2].kind == "RECOVERED"
    assert events[2].job_id == "successful-job"
    assert events[3:] == [FAILURE]


def test_background_delivery_attempts_slack_after_email_failure(monkeypatch, caplog):
    monkeypatch.setenv("ALERT_ENV_LABEL", "staging")
    monkeypatch.setenv("ALERT_EMAIL_FROM", "sender@example.invalid")
    monkeypatch.setenv("ALERT_EMAIL_TO", "recipient@example.invalid")
    monkeypatch.setenv("EMAIL_ALERTS_SWITCH", "true")
    monkeypatch.setenv("SLACK_ALERTS_WEBHOOK_URL", "https://example.invalid/secret")
    monkeypatch.setenv("SLACK_ALERTS_SWITCH", "true")
    dispatcher = alerts.AlertDispatcher()
    delivery = Mock()
    delivery.email.side_effect = RuntimeError("do not log this detail")
    delivery.slack.return_value = SimpleNamespace(status_code=200)
    monkeypatch.setattr(dispatcher, "_send_email", delivery.email)
    monkeypatch.setattr(alerts.requests, "post", delivery.slack)

    dispatcher.start()
    dispatcher.report(FAILURE)
    dispatcher.close()

    assert [call[0] for call in delivery.mock_calls] == ["email", "slack"]
    post = delivery.slack.call_args.kwargs
    assert "Environment: staging" in post["json"]["text"]
    assert "Rollback: completed" in post["json"]["text"]
    assert post["timeout"] == 5
    assert "ALERT_EMAIL_FAILED" in caplog.text
    assert "do not log this detail" not in caplog.text


@pytest.mark.parametrize("gmail", [False, True])
def test_email_transport_uses_configured_sender_and_recipients(monkeypatch, gmail):
    monkeypatch.setenv("ALERT_EMAIL_FROM", "sender@example.invalid")
    monkeypatch.setenv("ALERT_EMAIL_TO", "a@example.invalid, b@example.invalid")
    monkeypatch.setenv("GMAIL_APP_PASS", "test-password" if gmail else "")
    dispatcher = alerts.AlertDispatcher()
    dispatcher._ses = Mock()
    smtp_server = Mock()
    smtp_server.send_message.return_value = {}
    smtp = Mock()
    smtp.return_value.__enter__ = Mock(return_value=smtp_server)
    smtp.return_value.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(alerts.smtplib, "SMTP", smtp)

    dispatcher._send_email("subject", "body")

    if gmail:
        smtp_server.starttls.assert_called_once()
        smtp_server.login.assert_called_once_with("sender@example.invalid", "test-password")
        assert smtp_server.send_message.call_args.args[0]["To"] == "a@example.invalid, b@example.invalid"
        dispatcher._ses.send_email.assert_not_called()
    else:
        smtp.assert_not_called()
        message = dispatcher._ses.send_email.call_args.kwargs
        assert message["Source"] == "sender@example.invalid"
        assert message["Destination"] == {"ToAddresses": ["a@example.invalid", "b@example.invalid"]}


def test_worker_keeps_job_outcome_through_redis_error(monkeypatch):
    dispatcher = Mock()
    stop = Event()
    monkeypatch.setattr(stop, "wait", lambda _: stop.is_set())
    queue = Mock()
    job = {"job_id": "job-id", "brand_id": "7", "brand_name": "Acme"}
    queue.pop.side_effect = [ConnectionError("Redis unavailable"), job]

    def finish_job(*_):
        if queue.mark_finished.call_count == 1:
            raise ConnectionError("Redis unavailable")
        stop.set()

    queue.mark_finished.side_effect = finish_job
    pipeline = Mock(return_value=True)
    monkeypatch.setattr(worker_service, "run_pipeline", pipeline)

    worker_service._worker_loop(queue, stop, 1, dispatcher)

    pipeline.assert_called_once_with(job, queue=queue, alerts=dispatcher)
    assert [call.args for call in queue.mark_finished.call_args_list] == [
        ("job-id", "succeeded", ""), ("job-id", "succeeded", ""),
    ]
    assert [call.args[0].component for call in dispatcher.report.call_args_list] == [
        "Queue polling", "Finish job",
    ]
    dispatcher.recover.assert_any_call(brand_id="7", brand_name="Acme", job_id="job-id")
