import fnmatch
import json

import pytest

from services.onboarding_queue import DuplicateJobError, OnboardingQueue


class FakeRedis:
    def __init__(self):
        self.kv, self.hashes, self.lists = {}, {}, {}

    def get(self, k):
        return self.kv.get(k)

    def set(self, k, v, nx=False, ex=None):
        if nx and k in self.kv:
            return None
        self.kv[k] = v
        return True

    def delete(self, *keys):
        for k in keys:
            self.kv.pop(k, None)
            self.hashes.pop(k, None)

    def hset(self, k, field=None, value=None, mapping=None):
        h = self.hashes.setdefault(k, {})
        if mapping:
            h.update(mapping)
        if field is not None:
            h[field] = value

    def hget(self, k, f):
        return self.hashes.get(k, {}).get(f)

    def hgetall(self, k):
        return dict(self.hashes.get(k, {}))

    def rpush(self, k, v):
        self.lists.setdefault(k, []).append(v)

    def scan_iter(self, match, count=None):
        return [k for k in list(self.hashes) if fnmatch.fnmatch(k, match)]

    def pipeline(self):
        redis = self

        class Pipe:
            def __init__(self):
                self.ops = []

            def hset(self, *a, **k):
                self.ops.append(lambda: redis.hset(*a, **k))

            def delete(self, *a):
                self.ops.append(lambda: redis.delete(*a))

            def execute(self):
                for op in self.ops:
                    op()

        return Pipe()


@pytest.fixture
def queue():
    q = OnboardingQueue.__new__(OnboardingQueue)
    q.client = FakeRedis()
    return q


def _payload(brand_id, brand_name):
    return {"brand_id": brand_id, "brand_name": brand_name}


def test_same_brand_name_different_id_is_rejected(queue):
    queue.enqueue(_payload("1", "Acme"))
    with pytest.raises(DuplicateJobError):
        queue.enqueue(_payload("2", "ACME"))
    # the losing job must not leave its brand-id lock behind
    assert queue.client.get("deployment-service:onboarding:active:2") is None


def test_finish_releases_both_locks(queue):
    job_id = queue.enqueue(_payload("1", "Acme"))
    queue.mark_finished(job_id, "failed")
    assert queue.enqueue(_payload("2", "Acme"))


def test_recovery_rolls_back_orphans_and_releases_locks(queue):
    job_id = queue.enqueue(_payload("1", "Acme"))
    queue.mark_running(job_id)
    queue.save_rollback_actions(job_id, [{"action": "drop_database", "db": "ACME"}])

    seen = []

    def rollback(jid, actions):
        seen.append((jid, actions))
        return {"rollback_status": "completed", "rollback_errors": "[]"}

    recovered = []

    def on_recovered(jid, job, status):
        assert queue.client.hget(f"deployment-service:onboarding:job:{jid}", "status") == "failed"
        recovered.append((jid, job["brand_id"], status))

    assert queue.recover_orphaned_jobs(rollback=rollback, on_recovered=on_recovered) == 1
    assert seen == [(job_id, [{"action": "drop_database", "db": "ACME"}])]
    assert recovered == [(job_id, "1", "completed")]
    job = queue.client.hgetall(f"deployment-service:onboarding:job:{job_id}")
    assert job["status"] == "failed" and job["rollback_status"] == "completed"
    assert queue.enqueue(_payload("1", "Acme"))  # locks released


def test_recovery_records_partial_when_rollback_raises(queue):
    job_id = queue.enqueue(_payload("1", "Acme"))
    queue.mark_running(job_id)

    def rollback(jid, actions):
        raise RuntimeError("mysql down")

    queue.recover_orphaned_jobs(rollback=rollback)
    job = queue.client.hgetall(f"deployment-service:onboarding:job:{job_id}")
    assert job["rollback_status"] == "partial"
    assert "mysql down" in json.loads(job["rollback_errors"])[0]
