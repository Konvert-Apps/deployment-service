from unittest.mock import Mock

import pytest

import services.orchestrator as orch
import services.rollback as rollback_mod
from tests.test_rollback import FakeQueue, RecordingExecutors

JOB = {
    "job_id": "job1",
    "brand_id": "7",
    "brand_name": "Acme",
    "client_id": "enc-id",
    "client_secret": "enc-secret",
    "shop_name": "acme",
    "website_url": "https://acme.example",
}

BUNDLE = {
    "access_token": "tok",
    "refresh_token": "refresh-tok",
    "access_token_expires_at": "2026-12-16T13:00:00.000Z",
    "refresh_token_expires_at": "2027-03-16T12:00:00.000Z",
}

# Undo actions each step records, in recording order.
EXPECTED_BY_STEP = {
    2: ["drop_database", "delete_master_brand"],
    3: ["remove_pagespeed_url"],
    4: ["delete_tenant_doc"],
    5: ["delete_pipelinecreds_doc"],
}

STEP_FUNCS = {
    1: "process_access_token",
    2: "process_clone_db",
    3: "process_speed_token",
    4: "process_tenant_record",
    5: "process_pipelinecreds",
    6: "process_main_backfill_event",
    7: "process_products_pipeline_backfill",
    8: "process_hourly_products_backfill",
    9: "process_utm_aggregation_backfill",
}


@pytest.fixture
def env(monkeypatch):
    monkeypatch.delenv("LOGS_URL", raising=False)
    monkeypatch.delenv("TEST_MODE", raising=False)
    monkeypatch.delenv("ONBOARDING_FAIL_AFTER_STEP", raising=False)
    monkeypatch.setenv("NUM_OF_RETRIES", "0")
    monkeypatch.setenv("STEP_RETRY_DELAY_S", "0")  # no real sleeping in tests

    called = []

    def ok(value):
        def fn(data):
            called.append(fn)
            return value
        return fn

    monkeypatch.setattr(orch, "process_access_token", ok(dict(BUNDLE)))
    monkeypatch.setattr(orch, "verify_persisted_credential", lambda data: None)
    monkeypatch.setattr(orch, "process_shop_metadata", ok({"shop_currency": "INR", "store_timezone": "Asia/Kolkata"}))
    monkeypatch.setattr(orch, "process_clone_db", ok(True))
    monkeypatch.setattr(orch, "process_speed_token", ok("speed"))
    monkeypatch.setattr(orch, "process_tenant_record", ok(True))
    monkeypatch.setattr(orch, "process_pipelinecreds", ok(True))
    for n in (6, 7, 8, 9):
        monkeypatch.setattr(orch, STEP_FUNCS[n], ok(True))
    # The step table captured the original backfill functions; rebuild it from patched names.
    monkeypatch.setattr(orch, "STEPS", _rebuild_steps())

    monkeypatch.setattr(orch.tenant_cleanup, "brand_exists", lambda brand_id, db: [])
    monkeypatch.setattr(orch.tenant_cleanup, "pagespeed_state",
                        lambda name, url: {"doc_existed": False, "url_existed": False})

    executors = RecordingExecutors()
    monkeypatch.setattr(rollback_mod, "_default_executors", lambda: executors)

    def fail_step(n, exc=None):
        def fn(data):
            if exc:
                raise exc
            return None
        monkeypatch.setattr(orch, STEP_FUNCS[n], fn)
        monkeypatch.setattr(orch, "STEPS", _rebuild_steps())

    return types_ns(executors=executors, fail_step=fail_step, monkeypatch=monkeypatch)


class types_ns:
    def __init__(self, **kw):
        self.__dict__.update(kw)


def _rebuild_steps():
    steps = list(orch.STEPS)
    for i, n in enumerate((6, 7, 8, 9)):
        fn_name = STEP_FUNCS[n]
        steps[5 + i] = orch.Step(
            n, steps[5 + i].title, steps[5 + i].done, steps[5 + i].state,
            orch._simple(lambda data, _name=fn_name: getattr(orch, _name)(data), f"Step {n}", f"Step {n} failed"),
        )
    return steps


def _expected_rollback(failed_step):
    recorded = [a for n in sorted(EXPECTED_BY_STEP) if n <= failed_step for a in EXPECTED_BY_STEP[n]]
    return list(reversed(recorded))


def test_success_runs_no_rollback(env):
    queue = FakeQueue()
    assert orch.run_pipeline(dict(JOB), queue=queue) is True
    assert env.executors.calls == []
    assert "rollback_status" not in queue.fields


def test_terminal_alert_includes_completed_rollback_after_retries(env):
    env.monkeypatch.setenv("NUM_OF_RETRIES", "1")
    provision = Mock(return_value=False)
    env.monkeypatch.setattr(orch, "process_clone_db", provision)
    dispatcher = Mock()
    queue = FakeQueue()

    assert orch.run_pipeline(dict(JOB), queue=queue, alerts=dispatcher) is False

    assert provision.call_count == 2
    dispatcher.report.assert_called_once()
    alert = dispatcher.report.call_args.args[0]
    assert alert.component.startswith("Step 2/")
    assert alert.rollback_status == queue.fields["rollback_status"] == "completed"


def test_successful_retry_does_not_report_an_alert(env):
    env.monkeypatch.setenv("NUM_OF_RETRIES", "1")
    provision = Mock(side_effect=[False, True])
    env.monkeypatch.setattr(orch, "process_clone_db", provision)
    dispatcher = Mock()

    assert orch.run_pipeline(dict(JOB), alerts=dispatcher) is True
    assert provision.call_count == 2
    dispatcher.report.assert_not_called()


def test_retries_wait_between_attempts(env):
    env.monkeypatch.setenv("NUM_OF_RETRIES", "2")
    env.monkeypatch.setenv("STEP_RETRY_DELAY_S", "3")
    sleeps = []
    env.monkeypatch.setattr(orch.time, "sleep", sleeps.append)
    provision = Mock(side_effect=[False, False, True])
    env.monkeypatch.setattr(orch, "process_clone_db", provision)

    assert orch.run_pipeline(dict(JOB), alerts=Mock()) is True
    assert provision.call_count == 3
    assert sleeps == [3, 6]  # linear backoff: 3s then 6s


def test_partial_rollback_marks_alert_as_needing_cleanup(env):
    env.fail_step(5)
    executors = RecordingExecutors(fail={"drop_database"})
    env.monkeypatch.setattr(rollback_mod, "_default_executors", lambda: executors)
    dispatcher = Mock()

    assert orch.run_pipeline(dict(JOB), queue=FakeQueue(), alerts=dispatcher) is False

    alert = dispatcher.report.call_args.args[0]
    assert alert.rollback_status == "partial"
    assert alert.needs_cleanup


@pytest.mark.parametrize("failed_step", range(1, 10))
def test_failure_rolls_back_exactly_what_was_created(env, failed_step):
    env.fail_step(failed_step)
    queue = FakeQueue()
    assert orch.run_pipeline(dict(JOB), queue=queue) is False
    assert env.executors.calls == _expected_rollback(failed_step)
    expected_status = "none" if failed_step == 1 else "completed"
    assert queue.fields["rollback_status"] == expected_status


def test_exception_in_step_also_rolls_back(env):
    env.fail_step(6, exc=RuntimeError("shopify down"))
    assert orch.run_pipeline(dict(JOB), queue=FakeQueue()) is False
    assert env.executors.calls == _expected_rollback(6)


def test_partial_step_is_rolled_back(env):
    # Step 2 creates the DB then fails: undo was recorded before it ran.
    env.fail_step(2)
    orch.run_pipeline(dict(JOB))
    assert env.executors.calls == ["delete_master_brand", "drop_database"]


def test_pagespeed_url_not_rolled_back_if_it_already_existed(env):
    env.monkeypatch.setattr(orch.tenant_cleanup, "pagespeed_state",
                            lambda name, url: {"doc_existed": True, "url_existed": True})
    env.fail_step(4)
    orch.run_pipeline(dict(JOB))
    assert "remove_pagespeed_url" not in env.executors.calls


def test_forced_failure_hook(env):
    env.monkeypatch.setenv("TEST_MODE", "true")
    env.monkeypatch.setenv("ONBOARDING_FAIL_AFTER_STEP", "9")
    assert orch.run_pipeline(dict(JOB)) is False
    assert env.executors.calls == _expected_rollback(9)


def test_forced_failure_hook_ignored_outside_test_mode(env):
    env.monkeypatch.setenv("ONBOARDING_FAIL_AFTER_STEP", "3")
    assert orch.run_pipeline(dict(JOB)) is True


def test_rollback_actions_target_this_brand(env):
    queue = FakeQueue()
    env.fail_step(9)
    orch.run_pipeline(dict(JOB), queue=queue)
    import json
    for action in json.loads(queue.fields["rollback_actions"]):
        if "db" in action:
            assert action["db"] == "ACME"
        if "brand_id" in action:
            assert action["brand_id"] == "7"


def test_token_bundle_reaches_pipelinecreds_only(env, capsys):
    seen = {}
    env.monkeypatch.setattr(orch, "process_pipelinecreds", lambda data: seen.update(data) or True)
    assert orch.run_pipeline(dict(JOB)) is True
    creds, tenant = seen["pipelinecreds_payload"], seen["tenant_payload"]
    assert {key: creds[key] for key in BUNDLE} == BUNDLE
    assert tenant["access_token"] == "tok" and "refresh_token" not in tenant
    assert "refresh-tok" not in capsys.readouterr().out


def test_unverified_credential_fails_and_rolls_back(env):
    def not_stored(data):
        raise RuntimeError("refresh_token was not stored")

    env.monkeypatch.setattr(orch, "verify_persisted_credential", not_stored)
    assert orch.run_pipeline(dict(JOB)) is False
    assert env.executors.calls == _expected_rollback(5)


def test_non_retryable_error_is_not_retried(env):
    env.monkeypatch.setenv("NUM_OF_RETRIES", "3")
    attempts = []

    class Refused(Exception):
        retryable = False

    def metadata(data):
        attempts.append(1)
        raise Refused("non-expiring token")

    env.monkeypatch.setattr(orch, "process_shop_metadata", metadata)
    assert orch.run_pipeline(dict(JOB)) is False
    assert len(attempts) == 1
