import os
import threading
import time
from typing import Callable

from services.alerts import AlertDispatcher, AlertEvent
from services.onboarding_queue import OnboardingQueue
from services.orchestrator import run_pipeline
from services.rollback import rollback_fields, run_rollback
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
    def report_interrupted(job_id: str, job: dict, rollback_status: str) -> None:
        alerts.report(AlertEvent(
            "JOB_INTERRUPTED", "Worker restart", "The worker restarted while onboarding was running.",
            job.get("brand_id", ""), job.get("brand_name", ""), job_id, rollback_status,
        ))

    recovered = queue.recover_orphaned_jobs(rollback=_rollback_orphan, on_recovered=report_interrupted)
    if recovered:
        logger.warning(f"Recovered {recovered} orphaned onboarding job(s) from a previous worker run")
    stop_event = threading.Event()
    threads = []

    logger.info(f"Starting onboarding worker service with {parallel_workers} parallel workers")
    for worker_id in range(1, parallel_workers + 1):
        thread = threading.Thread(
            target=_worker_loop,
            args=(queue, stop_event, worker_id, alerts),
            daemon=True,
            name=f"onboarding-worker-{worker_id}",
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
