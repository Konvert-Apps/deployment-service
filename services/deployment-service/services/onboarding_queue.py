import json
import os
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional
from uuid import uuid4

from redis import Redis

from shared.utils.logger import get_logger
from services.workflow import tenant_db_name


logger = get_logger("deployment-service.queue")

QUEUE_KEY = "deployment-service:onboarding:queue"
JOB_KEY_PREFIX = "deployment-service:onboarding:job"
ACTIVE_KEY_PREFIX = "deployment-service:onboarding:active"
# Second lock on the tenant database name: two different brand_ids with the same
# brand_name would otherwise race to create (and roll back) the same database.
ACTIVE_DB_KEY_PREFIX = "deployment-service:onboarding:active-db"


def _active_lock_ttl() -> int:
    """Safety-net TTL (seconds) so an active-brand lock can never stay stuck forever."""
    raw = os.getenv("ACTIVE_LOCK_TTL", "21600").strip()
    try:
        return max(60, int(raw))
    except ValueError:
        return 21600


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class DuplicateJobError(Exception):
    def __init__(self, brand_id: str, active_job_id: Optional[str]):
        self.brand_id = brand_id
        self.active_job_id = active_job_id
        super().__init__(f"Brand {brand_id} already has an active onboarding job")


class OnboardingQueue:
    def __init__(self, redis_uri: Optional[str] = None):
        self.redis_uri = redis_uri or os.getenv("REDIS_URI")
        if not self.redis_uri:
            raise RuntimeError("REDIS_URI environment variable is required")
        self.client = Redis.from_url(
            self.redis_uri,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=30,
            health_check_interval=30,
        )
        self.blocking_client = Redis.from_url(
            self.redis_uri,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=30,
            health_check_interval=30,
        )

    def _job_key(self, job_id: str) -> str:
        return f"{JOB_KEY_PREFIX}:{job_id}"

    def _active_key(self, brand_id: str) -> str:
        return f"{ACTIVE_KEY_PREFIX}:{brand_id}"

    def _active_db_key(self, db_name: str) -> str:
        return f"{ACTIVE_DB_KEY_PREFIX}:{db_name}"

    def _release_if_owner(self, key: str, job_id: str) -> None:
        if self.client.get(key) == job_id:
            self.client.delete(key)

    def enqueue(self, payload: Dict[str, Any]) -> str:
        brand_id = str(payload.get("brand_id") or "").strip()
        if not brand_id:
            raise ValueError("brand_id is required to enqueue an onboarding job")

        db_name = tenant_db_name(payload.get("brand_name"))
        if not db_name:
            raise ValueError("brand_name is required to enqueue an onboarding job")

        active_key = self._active_key(brand_id)
        active_db_key = self._active_db_key(db_name)
        existing_job_id = self.client.get(active_key) or self.client.get(active_db_key)
        if existing_job_id:
            raise DuplicateJobError(brand_id, existing_job_id)

        job_id = uuid4().hex
        queued_at = _utc_now_iso()
        payload_with_job = dict(payload)
        payload_with_job["job_id"] = job_id

        if not self.client.set(active_key, job_id, nx=True, ex=_active_lock_ttl()):
            raise DuplicateJobError(brand_id, self.client.get(active_key))
        if not self.client.set(active_db_key, job_id, nx=True, ex=_active_lock_ttl()):
            self._release_if_owner(active_key, job_id)
            raise DuplicateJobError(brand_id, self.client.get(active_db_key))

        job_key = self._job_key(job_id)
        try:
            self.client.hset(
                job_key,
                mapping={
                    "job_id": job_id,
                    "brand_id": brand_id,
                    "brand_name": str(payload.get("brand_name") or ""),
                    "db_name": db_name,
                    "status": "queued",
                    "queued_at": queued_at,
                    "payload": json.dumps(payload_with_job),
                },
            )
            self.client.rpush(QUEUE_KEY, json.dumps(payload_with_job))
            logger.info(f"Queued onboarding job {job_id} for brand_id={brand_id}")
            return job_id
        except Exception:
            self._release_if_owner(active_key, job_id)
            self._release_if_owner(active_db_key, job_id)
            self.client.delete(job_key)
            raise

    def pop(self, timeout: int = 5) -> Optional[Dict[str, Any]]:
        item = self.blocking_client.blpop(QUEUE_KEY, timeout=timeout)
        if not item:
            return None
        _, raw_payload = item
        job = json.loads(raw_payload)
        if not isinstance(job, dict) or not isinstance(job.get("job_id"), str) or not job["job_id"]:
            raise ValueError("Queued onboarding payload is missing a valid job ID")
        return job

    def recover_orphaned_jobs(
        self,
        rollback: Optional[Callable[[str, List[Dict[str, Any]]], Dict[str, str]]] = None,
        on_recovered: Optional[Callable[[str, Dict[str, str], str], None]] = None,
    ) -> int:
        """Fail jobs left in 'running' by a dead worker, roll them back, release their locks.

        `rollback(job_id, actions)` replays the job's persisted undo actions and returns
        the rollback_* fields to store on the job hash.
        `on_recovered(job_id, job, rollback_status)` runs after the failed status is saved.

        Only safe when a single worker service owns the queue (jobs are popped, so a
        'running' job at startup can only belong to a previous, now-dead process).
        """
        recovered = 0
        for job_key in self.client.scan_iter(match=f"{JOB_KEY_PREFIX}:*", count=100):
            if self.client.hget(job_key, "status") != "running":
                continue
            job_id = job_key.rsplit(":", 1)[-1]
            rollback_status = "unverified"
            if rollback is not None:
                actions = self.get_rollback_actions(job_id)
                try:
                    fields = rollback(job_id, actions)
                except Exception as exc:
                    logger.exception(f"Rollback of orphaned job {job_id} raised")
                    fields = {"rollback_status": "partial", "rollback_errors": json.dumps([str(exc)])}
                self.set_job_fields(job_id, fields)
                rollback_status = fields.get("rollback_status", "unverified")
            job = self.mark_finished(job_id, "failed", "worker restarted while job was running")
            if on_recovered is not None:
                on_recovered(job_id, job, rollback_status)
            logger.warning(f"Recovered orphaned onboarding job {job_id}: rolled back, marked failed, locks released")
            recovered += 1
        return recovered

    def set_job_fields(self, job_id: str, fields: Dict[str, str]) -> None:
        self.client.hset(self._job_key(job_id), mapping=fields)

    def save_rollback_actions(self, job_id: str, actions: List[Dict[str, Any]]) -> None:
        self.client.hset(self._job_key(job_id), "rollback_actions", json.dumps(actions))

    def get_rollback_actions(self, job_id: str) -> List[Dict[str, Any]]:
        raw = self.client.hget(self._job_key(job_id), "rollback_actions")
        return json.loads(raw) if raw else []

    def mark_running(self, job_id: str) -> None:
        self.client.hset(
            self._job_key(job_id),
            mapping={
                "status": "running",
                "started_at": _utc_now_iso(),
            },
        )

    def mark_finished(self, job_id: str, status: str, error: str = "") -> Dict[str, str]:
        job_key = self._job_key(job_id)
        job_meta = self.client.hgetall(job_key)
        brand_id = job_meta.get("brand_id")
        db_name = job_meta.get("db_name")
        pipe = self.client.pipeline()
        pipe.hset(
            job_key,
            mapping={
                "status": status,
                "finished_at": _utc_now_iso(),
                "error": error,
            },
        )
        if brand_id:
            active_key = self._active_key(brand_id)
            active_job_id = self.client.get(active_key)
            if active_job_id == job_id:
                pipe.delete(active_key)
        if db_name:
            active_db_key = self._active_db_key(db_name)
            if self.client.get(active_db_key) == job_id:
                pipe.delete(active_db_key)
        pipe.execute()
        return job_meta
