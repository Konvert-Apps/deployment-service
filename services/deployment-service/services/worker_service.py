import os
import threading
import time
from typing import Callable

from services.alerts import AlertDispatcher, AlertEvent
from services.onboarding_queue import OnboardingQueue
from services.orchestrator import run_pipeline
from services.rollback import rollback_fields, run_rollback
from services.snapshot_client import SnapshotRequestError, request_generation
from services.snapshot_queue import SnapshotQueue
from shared.utils.logger import get_logger


logger = get_logger("deployment-service.worker")


def _report_worker_error(alerts: AlertDispatcher, component: str, exc: Exception, job_id: str = "") -> None:
    logger.exception("Onboarding worker error in %s (job_id=%s)", component, job_id)
    alerts.report(AlertEvent(
        "WORKER_FAILED", component, f"Worker operation failed ({type(exc).__name__}).", job_id=job_id,
    ))


def _update_job(
    action: Callable[[], object], component: str, job_id: str,
    stop_event: threading.Event, alerts: AlertDispatcher,
) -> bool:
    # Keep the popped job and its outcome while Redis is unavailable.
    while True:
        try:
            action()
        except Exception as exc:
            _report_worker_error(alerts, component, exc, job_id)
            if stop_event.wait(1):
                return False
        else:
            alerts.recover(component=component, job_id=job_id)
            return True


def _worker_loop(
    queue: OnboardingQueue, stop_event: threading.Event, worker_id: int, alerts: AlertDispatcher,
    snapshot_queue: SnapshotQueue | None = None,
) -> None:
    logger.info(f"Starting onboarding worker loop {worker_id}")
    while not stop_event.is_set():
        try:
            job = queue.pop(timeout=5)
        except Exception as exc:
            _report_worker_error(alerts, "Queue polling", exc)
            stop_event.wait(1)
            continue
        alerts.recover(component="Queue polling")
        if not job:
            continue

        job_id = job.get("job_id", "")
        brand_id = str(job.get("brand_id") or "").strip()
        brand_name = str(job.get("brand_name") or "")
        logger.info(f"[job_id={job_id}][brand_id={brand_id}] Picked onboarding job")
        if not _update_job(lambda: queue.mark_running(job_id), "Start job", job_id, stop_event, alerts):
            return

        try:
            ok = run_pipeline(job, queue=queue, alerts=alerts)
            error = "" if ok else "Pipeline returned failed status"
        except Exception as exc:
            ok = False
            error = f"Unexpected pipeline error ({type(exc).__name__})"
            logger.exception("Unexpected pipeline error for job %s", job_id)
            alerts.report(AlertEvent(
                "ONBOARDING_FAILED", "Onboarding", error, brand_id, brand_name, job_id, "unverified",
            ))

        status = "succeeded" if ok else "failed"
        if not _update_job(lambda: queue.mark_finished(job_id, status, error), "Finish job", job_id, stop_event, alerts):
            return
        if ok and brand_id:
            alerts.recover(brand_id=brand_id, brand_name=brand_name, job_id=job_id)
        if ok and snapshot_queue is not None:
            _enqueue_snapshot(snapshot_queue, job, alerts)


def _enqueue_snapshot(snapshot_queue: SnapshotQueue, job: dict, alerts: AlertDispatcher) -> None:
    """Queue the initial Brand Snapshot for a successfully onboarded brand.

    Runs only after the onboarding job has been marked succeeded. It is a follow-up, not a
    step: whatever happens here must never change the onboarding result.
    """
    job_id = job.get("job_id", "")
    brand_id = str(job.get("brand_id") or "").strip()
    brand_name = str(job.get("brand_name") or "")
    try:
        snapshot_queue.enqueue(brand_id, brand_name, job_id)
    except Exception as exc:
        logger.exception(f"[job_id={job_id}][brand_id={brand_id}] Could not queue the initial brand snapshot")
        alerts.report(AlertEvent(
            "SNAPSHOT_FAILED", "Brand snapshot",
            f"Could not queue the initial brand snapshot ({type(exc).__name__}). "
            "The tenant is onboarded; retry with POST /tenant/{brand_id}/snapshot/retry.",
            brand_id, brand_name, job_id,
        ))


def _int_env(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(os.getenv(name, str(default)).strip()))
    except ValueError:
        return default


def _snapshot_tag(job: dict) -> str:
    return f"[snapshot_job_id={job.get('job_id', '')}][brand_id={job.get('brand_id', '')}]"


def _safely(action: Callable[[], object], description: str, job: dict) -> None:
    try:
        action()
    except Exception:
        logger.exception(f"{_snapshot_tag(job)} Could not update snapshot job state ({description})")


def _process_snapshot_job(
    queue: SnapshotQueue, job: dict, stop_event: threading.Event, alerts: AlertDispatcher,
) -> None:
    job_id = job["job_id"]
    tag = _snapshot_tag(job)
    max_attempts = _int_env("SNAPSHOT_MAX_ATTEMPTS", 3)
    backoff = _int_env("SNAPSHOT_RETRY_BACKOFF_S", 30, minimum=0)
    last_error = ""
    for attempt in range(1, max_attempts + 1):
        _safely(lambda: queue.mark_running(job_id, attempt), "running", job)
        logger.info(f"{tag} Snapshot generation requested (attempt {attempt}/{max_attempts})")
        try:
            status = request_generation(job)
        except SnapshotRequestError as exc:
            last_error = str(exc)
            logger.warning(f"{tag} Snapshot attempt {attempt}/{max_attempts} failed: {last_error}")
            if attempt < max_attempts and stop_event.wait(backoff * 2 ** (attempt - 1)):
                return  # shutting down: stays 'running' and is re-queued on the next start
            continue
        _safely(lambda: queue.mark_finished(job_id, "succeeded"), "succeeded", job)
        logger.info(f"{tag} Snapshot job finished (analytics status={status})")
        return

    _safely(lambda: queue.mark_finished(job_id, "failed", last_error), "failed", job)
    logger.error(f"{tag} Snapshot generation failed after {max_attempts} attempts: {last_error}")
    alerts.report(AlertEvent(
        "SNAPSHOT_FAILED", "Brand snapshot",
        f"Snapshot generation failed after {max_attempts} attempts ({last_error}). The tenant is onboarded.",
        str(job.get("brand_id") or ""), str(job.get("brand_name") or ""), str(job.get("onboarding_job_id") or ""),
    ))


def _snapshot_loop(
    queue: SnapshotQueue, stop_event: threading.Event, worker_id: int, alerts: AlertDispatcher,
) -> None:
    logger.info(f"Starting snapshot worker loop {worker_id}")
    while not stop_event.is_set():
        try:
            job = queue.pop(timeout=5)
        except Exception as exc:
            _report_worker_error(alerts, "Snapshot queue polling", exc)
            stop_event.wait(1)
            continue
        alerts.recover(component="Snapshot queue polling")
        if not job:
            continue
        try:
            _process_snapshot_job(queue, job, stop_event, alerts)
        except Exception as exc:  # never let one job kill the loop
            _report_worker_error(alerts, "Snapshot job", exc, job.get("job_id", ""))


def _rollback_orphan(job_id: str, actions: list) -> dict:
    logger.warning(f"[job_id={job_id}] Rolling back {len(actions)} action(s) of orphaned job")
    ok, errors = run_rollback(actions, lambda msg: logger.info(f"[job_id={job_id}] {msg}"))
    return rollback_fields(actions, ok, errors)


def run_worker() -> None:
    alerts = AlertDispatcher()
    alerts.start()
    try:
        _run_worker(alerts)
    except Exception as exc:
        _report_worker_error(alerts, "Worker startup", exc)
        raise
    finally:
        alerts.close()


def _run_worker(alerts: AlertDispatcher) -> None:
    redis_uri = os.getenv("REDIS_URI")
    if not redis_uri:
        raise RuntimeError("REDIS_URI environment variable is required")

    parallel_workers = int(os.getenv("PARALLEL_WORKERS", "1"))
    if parallel_workers < 1:
        raise RuntimeError("PARALLEL_WORKERS must be >= 1")

    queue = OnboardingQueue(redis_uri)
    snapshot_queue = SnapshotQueue(redis_uri)
    def report_interrupted(job_id: str, job: dict, rollback_status: str) -> None:
        alerts.report(AlertEvent(
            "JOB_INTERRUPTED", "Worker restart", "The worker restarted while onboarding was running.",
            job.get("brand_id", ""), job.get("brand_name", ""), job_id, rollback_status,
        ))

    recovered = queue.recover_orphaned_jobs(rollback=_rollback_orphan, on_recovered=report_interrupted)
    if recovered:
        logger.warning(f"Recovered {recovered} orphaned onboarding job(s) from a previous worker run")
    requeued = snapshot_queue.recover_orphaned_jobs()
    if requeued:
        logger.warning(f"Re-queued {requeued} snapshot job(s) left running by a previous worker run")
    stop_event = threading.Event()
    threads = []

    logger.info(f"Starting onboarding worker service with {parallel_workers} parallel workers")
    for worker_id in range(1, parallel_workers + 1):
        thread = threading.Thread(
            target=_worker_loop,
            args=(queue, stop_event, worker_id, alerts, snapshot_queue),
            daemon=True,
            name=f"onboarding-worker-{worker_id}",
        )
        thread.start()
        threads.append(thread)

    for worker_id in range(1, _int_env("SNAPSHOT_WORKERS", 1) + 1):
        thread = threading.Thread(
            target=_snapshot_loop,
            args=(snapshot_queue, stop_event, worker_id, alerts),
            daemon=True,
            name=f"snapshot-worker-{worker_id}",
        )
        thread.start()
        threads.append(thread)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Stopping onboarding worker service")
        stop_event.set()
        for thread in threads:
            thread.join(timeout=10)
