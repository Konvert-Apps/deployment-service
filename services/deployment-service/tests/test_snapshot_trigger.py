"""Initial brand snapshot: trigger after onboarding, idempotency, retry and recovery."""
import json
from threading import Event
from unittest.mock import Mock

import pytest

from services import snapshot_client, snapshot_queue, worker_service
from services.snapshot_queue import QUEUE_KEY, SnapshotQueue
from tests.test_onboarding_queue import FakeRedis


@pytest.fixture
def queue():
    q = SnapshotQueue.__new__(SnapshotQueue)
    q.client = FakeRedis()
    return q


def _queued(queue):
    return [json.loads(item) for item in queue.client.lists.get(QUEUE_KEY, [])]


def _stop():
    stop = Event()
    stop.wait = lambda _timeout=None: stop.is_set()  # never really sleep
    return stop


# -- queueing / idempotency -------------------------------------------------------

def test_enqueue_payload_has_the_required_fields(queue):
    job_id = queue.enqueue("3", "Acme", "onboard-1")
    (payload,) = _queued(queue)
    assert payload == {
        "job_type": "BRAND_SNAPSHOT_GENERATE", "job_id": job_id, "brand_id": "3", "brand_name": "Acme",
        "snapshot_type": "initial", "onboarding_job_id": "onboard-1", "period_days": 30,
    }


def test_duplicate_completion_does_not_queue_twice(queue):
    assert queue.enqueue("3", "Acme", "onboard-1")
    assert queue.enqueue("3", "Acme", "onboard-1") is None
    assert len(_queued(queue)) == 1


def test_different_onboarding_run_queues_again(queue):
    queue.enqueue("3", "Acme", "onboard-1")
    queue.enqueue("3", "Acme", "onboard-2")
    assert len(_queued(queue)) == 2


def test_force_queues_again_for_a_retry(queue):
    queue.enqueue("3", "Acme", "onboard-1")
    assert queue.enqueue("3", "Acme", "onboard-1", force=True)
    assert len(_queued(queue)) == 2


def test_failed_push_releases_the_marker_so_it_can_be_retried(queue):
    def boom(*_):
        raise ConnectionError("redis down")

    queue.client.rpush = boom
    with pytest.raises(ConnectionError):
        queue.enqueue("3", "Acme", "onboard-1")
    queue.client.rpush = FakeRedis.rpush.__get__(queue.client)
    assert queue.enqueue("3", "Acme", "onboard-1")


def test_orphaned_running_job_is_requeued(queue):
    job_id = queue.enqueue("3", "Acme", "onboard-1")
    queue.client.lists[QUEUE_KEY].clear()  # a worker popped it, then died
    queue.mark_running(job_id, 1)

    assert queue.recover_orphaned_jobs() == 1
    assert [p["job_id"] for p in _queued(queue)] == [job_id]
    assert queue.client.hget(f"{snapshot_queue.JOB_KEY_PREFIX}:{job_id}", "status") == "queued"
    assert queue.recover_orphaned_jobs() == 0


# -- trigger: only after a successful onboarding ----------------------------------

def _run_worker_once(monkeypatch, pipeline_ok, snapshot_queue_obj):
    stop = _stop()
    queue = Mock()
    job = {"job_id": "onboard-1", "brand_id": "3", "brand_name": "Acme"}
    queue.pop.return_value = job
    queue.mark_finished.side_effect = lambda *_: stop.set()
    monkeypatch.setattr(worker_service, "run_pipeline", Mock(return_value=pipeline_ok))
    dispatcher = Mock()
    worker_service._worker_loop(queue, stop, 1, dispatcher, snapshot_queue_obj)
    return queue, dispatcher


def test_successful_onboarding_queues_a_snapshot_after_the_job_is_marked_succeeded(monkeypatch):
    snap = Mock()
    queue, _ = _run_worker_once(monkeypatch, True, snap)
    assert queue.mark_finished.call_args.args == ("onboard-1", "succeeded", "")
    snap.enqueue.assert_called_once_with("3", "Acme", "onboard-1")


def test_failed_onboarding_does_not_queue_a_snapshot(monkeypatch):
    snap = Mock()
    _run_worker_once(monkeypatch, False, snap)
    snap.enqueue.assert_not_called()


def test_snapshot_enqueue_failure_never_changes_the_onboarding_result(monkeypatch):
    snap = Mock()
    snap.enqueue.side_effect = ConnectionError("redis down")
    queue, dispatcher = _run_worker_once(monkeypatch, True, snap)
    assert queue.mark_finished.call_args.args == ("onboard-1", "succeeded", "")
    alert = dispatcher.report.call_args.args[0]
    assert alert.kind == "SNAPSHOT_FAILED" and "onboarded" in alert.reason


# -- snapshot worker: retries and failure ------------------------------------------

JOB = {
    "job_id": "snap-1", "brand_id": "3", "brand_name": "Acme", "snapshot_type": "initial",
    "onboarding_job_id": "onboard-1", "period_days": 30,
}


def test_snapshot_job_succeeds_after_a_transient_failure(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("SNAPSHOT_RETRY_BACKOFF_S", "0")
    calls = iter([snapshot_client.SnapshotRequestError("HTTP 503"), "READY"])

    def request(_job):
        result = next(calls)
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(worker_service, "request_generation", request)
    queue, dispatcher = Mock(), Mock()
    worker_service._process_snapshot_job(queue, dict(JOB), _stop(), dispatcher)

    assert queue.mark_finished.call_args.args == ("snap-1", "succeeded")
    dispatcher.report.assert_not_called()


def test_snapshot_job_fails_after_all_attempts_and_alerts(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_MAX_ATTEMPTS", "2")
    monkeypatch.setenv("SNAPSHOT_RETRY_BACKOFF_S", "0")
    request = Mock(side_effect=snapshot_client.SnapshotRequestError("HTTP 500"))
    monkeypatch.setattr(worker_service, "request_generation", request)
    queue, dispatcher = Mock(), Mock()

    worker_service._process_snapshot_job(queue, dict(JOB), _stop(), dispatcher)

    assert request.call_count == 2
    assert queue.mark_finished.call_args.args == ("snap-1", "failed", "HTTP 500")
    alert = dispatcher.report.call_args.args[0]
    assert alert.kind == "SNAPSHOT_FAILED" and alert.brand_id == "3"


def test_shutdown_during_backoff_leaves_the_job_for_recovery(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_MAX_ATTEMPTS", "3")
    monkeypatch.setattr(
        worker_service, "request_generation", Mock(side_effect=snapshot_client.SnapshotRequestError("HTTP 500")),
    )
    stop = Event()
    stop.set()
    stop.wait = lambda _timeout=None: True
    queue = Mock()
    worker_service._process_snapshot_job(queue, dict(JOB), stop, Mock())
    queue.mark_finished.assert_not_called()


# -- analytics client --------------------------------------------------------------

class _Response:
    def __init__(self, status_code, body=None):
        self.status_code, self._body = status_code, body

    def json(self):
        if self._body is None:
            raise ValueError("not json")
        return self._body


def _configure(monkeypatch):
    monkeypatch.setenv("ANALYTICS_URL", "http://analytics:3000/")
    monkeypatch.setenv("SNAPSHOT_SERVICE_KEY", "key-for-tests")


def test_client_posts_the_job_with_the_service_key(monkeypatch):
    _configure(monkeypatch)
    post = Mock(return_value=_Response(200, {"status": "READY"}))
    monkeypatch.setattr(snapshot_client.requests, "post", post)

    assert snapshot_client.request_generation(dict(JOB)) == "READY"
    url = post.call_args.args[0]
    assert url == "http://analytics:3000/internal/brand-snapshot/generate"
    assert post.call_args.kwargs["headers"] == {"x-snapshot-service-key": "key-for-tests"}
    assert post.call_args.kwargs["json"]["onboarding_job_id"] == "onboard-1"


@pytest.mark.parametrize("response", [
    _Response(500), _Response(200, {"status": "FAILED"}), _Response(200),
])
def test_client_treats_failure_responses_as_retryable(monkeypatch, response):
    _configure(monkeypatch)
    monkeypatch.setattr(snapshot_client.requests, "post", Mock(return_value=response))
    with pytest.raises(snapshot_client.SnapshotRequestError):
        snapshot_client.request_generation(dict(JOB))


def test_client_needs_configuration(monkeypatch):
    monkeypatch.delenv("ANALYTICS_URL", raising=False)
    monkeypatch.delenv("SNAPSHOT_SERVICE_KEY", raising=False)
    with pytest.raises(snapshot_client.SnapshotRequestError):
        snapshot_client.request_generation(dict(JOB))
