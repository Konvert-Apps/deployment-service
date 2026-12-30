"""Redis queue for BRAND_SNAPSHOT_GENERATE jobs.

Deliberately separate from the onboarding queue and its locks: a snapshot is a follow-up
to a *successful* onboarding, has nothing to roll back, and its failure must never touch
the tenant. Same Redis instance and the same conventions as OnboardingQueue.
"""

import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from uuid import uuid4

from redis import Redis

from shared.utils.logger import get_logger


logger = get_logger("deployment-service.snapshot-queue")

JOB_TYPE = "BRAND_SNAPSHOT_GENERATE"
SNAPSHOT_TYPE_INITIAL = "initial"
DEFAULT_PERIOD_DAYS = 30

QUEUE_KEY = "deployment-service:snapshot:queue"
JOB_KEY_PREFIX = "deployment-service:snapshot:job"
# One marker per (brand, onboarding job): the same completion event cannot enqueue twice.
ENQUEUED_KEY_PREFIX = "deployment-service:snapshot:enqueued"
ENQUEUED_TTL_SECONDS = 30 * 24 * 3600


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class SnapshotQueue:
    def __init__(self, redis_uri: Optional[str] = None):
        self.redis_uri = redis_uri or os.getenv("REDIS_URI")
        if not self.redis_uri:
            raise RuntimeError("REDIS_URI environment variable is required")
        options = dict(
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=30,
            health_check_interval=30,
        )
        self.client = Redis.from_url(self.redis_uri, **options)
        self.blocking_client = Redis.from_url(self.redis_uri, **options)

    def _job_key(self, job_id: str) -> str:
        return f"{JOB_KEY_PREFIX}:{job_id}"

    @staticmethod
    def _enqueued_key(brand_id: str, onboarding_job_id: str) -> str:
        return f"{ENQUEUED_KEY_PREFIX}:{brand_id}:{onboarding_job_id}"

    def enqueue(
        self,
        brand_id: str,
        brand_name: str,
        onboarding_job_id: str,
        snapshot_type: str = SNAPSHOT_TYPE_INITIAL,
        period_days: int = DEFAULT_PERIOD_DAYS,
        force: bool = False,
    ) -> Optional[str]:
        """Queue a snapshot job. Returns its job id, or None if this onboarding run already
        queued one. `force` skips that check (manual retry of a failed snapshot)."""
        brand_id = str(brand_id or "").strip()
        onboarding_job_id = str(onboarding_job_id or "").strip()
        if not brand_id or not onboarding_job_id:
            raise ValueError("brand_id and onboarding_job_id are required to queue a snapshot")

        marker = self._enqueued_key(brand_id, onboarding_job_id)
        claimed = self.client.set(marker, "1", nx=True, ex=ENQUEUED_TTL_SECONDS)
        if not claimed and not force:
            logger.info(
                f"[brand_id={brand_id}][onboarding_job_id={onboarding_job_id}] "
                "Snapshot already queued for this onboarding run; skipping duplicate"
            )
            return None

        job_id = uuid4().hex
        payload = {
            "job_type": JOB_TYPE,
            "job_id": job_id,
            "brand_id": brand_id,
            "brand_name": str(brand_name or ""),
            "snapshot_type": snapshot_type,
            "onboarding_job_id": onboarding_job_id,
            "period_days": int(period_days),
        }
        try:
            self.client.hset(
                self._job_key(job_id),
                mapping={
                    "job_id": job_id,
                    "brand_id": brand_id,
                    "status": "queued",
                    "attempts": "0",
                    "queued_at": _utc_now_iso(),
                    "payload": json.dumps(payload),
                },
            )
            self.client.rpush(QUEUE_KEY, json.dumps(payload))
        except Exception:
            if claimed:
                self.client.delete(marker)  # let a later completion event try again
            self.client.delete(self._job_key(job_id))
            raise
        logger.info(
            f"[snapshot_job_id={job_id}][brand_id={brand_id}][onboarding_job_id={onboarding_job_id}] "
            f"Snapshot job queued (type={snapshot_type}, period_days={period_days})"
        )
        return job_id

    def pop(self, timeout: int = 5) -> Optional[Dict[str, Any]]:
        item = self.blocking_client.blpop(QUEUE_KEY, timeout=timeout)
        if not item:
            return None
        job = json.loads(item[1])
        if not isinstance(job, dict) or not isinstance(job.get("job_id"), str) or not job["job_id"]:
            raise ValueError("Queued snapshot payload is missing a valid job ID")
        return job

    def mark_running(self, job_id: str, attempt: int) -> None:
        self.client.hset(
            self._job_key(job_id),
            mapping={"status": "running", "attempts": str(attempt), "started_at": _utc_now_iso()},
        )

    def mark_finished(self, job_id: str, status: str, error: str = "") -> None:
        self.client.hset(
            self._job_key(job_id),
            mapping={"status": status, "finished_at": _utc_now_iso(), "error": error},
        )

    def recover_orphaned_jobs(self) -> int:
        """Re-queue jobs a dead worker left in 'running'. Safe because generation is idempotent
        and there is nothing to undo. Like the onboarding queue, this assumes one worker service
        owns the queue, so a 'running' job at startup belongs to a previous process."""
        recovered = 0
        for job_key in self.client.scan_iter(match=f"{JOB_KEY_PREFIX}:*", count=100):
            if self.client.hget(job_key, "status") != "running":
                continue
            raw = self.client.hget(job_key, "payload")
            if not raw:
                continue
            self.client.hset(job_key, mapping={"status": "queued", "error": "worker restarted while running"})
            self.client.rpush(QUEUE_KEY, raw)
            job_id = job_key.rsplit(":", 1)[-1]
            logger.warning(f"[snapshot_job_id={job_id}] Re-queued snapshot job left running by a dead worker")
            recovered += 1
        return recovered
