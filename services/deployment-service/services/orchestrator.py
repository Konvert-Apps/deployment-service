import os
import time
import json
import ast
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, TypeVar

import requests

from shared.utils.logger import get_logger
from services.alerts import AlertDispatcher, AlertEvent
from services.rollback import RollbackLog
from services.shopify_token_manager import default_manager
from services.workflow import (
    STATE_INITIATED,
    STATE_ACCESS_TOKEN_GENERATED,
    STATE_DATABASE_CREATED,
    STATE_SPEED_KEY_GENERATED,
    STATE_TENANT_RECORD_CREATED,
    STATE_PIPELINE_CREDENTIALS_CREATED,
    STATE_MAIN_BACKFILL_COMPLETED,
    STATE_PRODUCTS_PIPELINE_BACKFILL_COMPLETED,
    STATE_HOURLY_PRODUCTS_BACKFILL_COMPLETED,
    STATE_UTM_AGGREGATION_BACKFILL_COMPLETED,
    STATE_DATA_BACKFILL_COMPLETED,
    STATE_TENANT_ADDED,
    ensure_workflow_payloads,
    set_token_bundle,
    set_shop_currency,
    set_store_timezone,
    set_speed_key,
)

from scripts import tenant_cleanup
from scripts.generate_access_token import process_event as process_access_token
from scripts.fetch_shop_currency import process_event as process_shop_metadata
from scripts.clone_database import process_event as process_clone_db, resolve_target_db
from scripts.generate_speed_token import process_event as process_speed_token
from scripts.create_tenant_record import process_event as process_tenant_record
from scripts.create_pipelinecreds import process_event as process_pipelinecreds
from scripts.backfill_data import process_main_backfill_event
from scripts.backfill_products_pipeline_data import process_event as process_products_pipeline_backfill
from scripts.backfill_hourly_products_data import process_event as process_hourly_products_backfill
from scripts.backfill_utm_aggregation import process_event as process_utm_aggregation_backfill

logger = get_logger("deployment-service.orchestrator")
T = TypeVar("T")

TOTAL_STEPS = 9


class StepFailed(Exception):
    """A pipeline step gave up (after retries). The message is the user-facing reason."""


def _send_external_log(brand_id: str, brand_name: str, message: str) -> None:
    try:
        logs_url_str = (os.getenv("LOGS_URL", "") or "").strip()
        if not logs_url_str:
            return

        try:
            urls = json.loads(logs_url_str)
        except json.JSONDecodeError:
            try:
                urls = ast.literal_eval(logs_url_str)
            except (ValueError, SyntaxError):
                urls = [logs_url_str]

        auth_header = os.getenv("PIPELINE_AUTH_HEADER", "")

        if isinstance(urls, str):
            urls = [urls]

        if not isinstance(urls, list):
            return

        payload = {
            "brand_id": brand_id,
            "brand_name": brand_name,
            "log": message,
        }
        headers = {
            "x-pipeline-key": auth_header,
            "Content-Type": "application/json",
        }

        for url in urls:
            try:
                requests.post(url, json=payload, headers=headers, timeout=5)
            except Exception as exc:
                logger.error(f"Failed to send log to {url}: {exc}")
    except Exception as exc:
        logger.error(f"Error in _send_external_log: {exc}")


def _prefix(job_id: str) -> str:
    return f"[job_id={job_id}] " if job_id else ""


def _num_retries() -> int:
    raw = os.getenv("NUM_OF_RETRIES", "0").strip()
    try:
        value = int(raw)
    except ValueError:
        logger.warning(f"Invalid NUM_OF_RETRIES={raw!r}; defaulting to 0")
        return 0
    return max(0, value)


def _retry_delay_s(attempt: int) -> float:
    """Wait before retry number `attempt` (linear: base, 2*base, ...), base = STEP_RETRY_DELAY_S (default 5).

    Without a pause, three retries land within a fraction of a second, so a brief database or
    network blip fails the whole job.
    """
    raw = os.getenv("STEP_RETRY_DELAY_S", "5").strip()
    try:
        base = max(0.0, float(raw))
    except ValueError:
        base = 5.0
    return base * attempt


def _forced_failure_step() -> int:
    """TEST_MODE-only hook: ONBOARDING_FAIL_AFTER_STEP=N fails the job after step N."""
    if os.getenv("TEST_MODE", "false").strip().lower() != "true":
        return 0
    try:
        return int(os.getenv("ONBOARDING_FAIL_AFTER_STEP", "0").strip() or 0)
    except ValueError:
        return 0


def _run_with_retries(
    action: Callable[[], T],
    *,
    step_label: str,
    brand_id: str,
    brand_name: str,
    log_prefix: str,
) -> T | None:
    retries = _num_retries()
    attempts = retries + 1
    for attempt in range(1, attempts + 1):
        try:
            result = action()
            if result:
                if attempt > 1:
                    msg = f"{log_prefix}{step_label} succeeded on retry attempt {attempt}/{attempts}"
                    logger.info(msg)
                    _send_external_log(brand_id, brand_name, msg)
                return result
            msg = f"{log_prefix}{step_label} returned empty/failed result on attempt {attempt}/{attempts}"
            logger.warning(msg)
            _send_external_log(brand_id, brand_name, msg)
        except Exception as exc:
            msg = f"{log_prefix}{step_label} raised error on attempt {attempt}/{attempts}: {exc}"
            logger.exception(msg)
            _send_external_log(brand_id, brand_name, msg)
            if getattr(exc, "retryable", True) is False:
                raise StepFailed(str(exc)) from None

        if attempt < attempts:
            delay = _retry_delay_s(attempt)
            retry_msg = (
                f"{log_prefix}Retrying {step_label} (next attempt {attempt + 1}/{attempts})"
                + (f" in {delay:g}s" if delay else "")
            )
            logger.info(retry_msg)
            _send_external_log(brand_id, brand_name, retry_msg)
            if delay:
                time.sleep(delay)

    return None


# ---------------------------------------------------------------------------
# Steps
#
# Each step has:
#   run(data, retry) -> data     raises StepFailed on failure
#   undo(data) -> [actions]      undo actions to record BEFORE run() starts, so a
#                                half-finished step is rolled back too
# `retry(fn, label)` wraps fn in _run_with_retries for this job.
# ---------------------------------------------------------------------------

Retry = Callable[[Callable[[], Any], str], Any]


@dataclass
class Step:
    number: int
    title: str
    done: str
    state: str
    run: Callable[[dict, Retry], dict]
    undo: Callable[[dict], List[dict]] = field(default=lambda data: [])


def _run_access_token(data: dict, retry: Retry) -> dict:
    bundle = retry(lambda: process_access_token(data), "Step 1 access token generation")
    if not bundle:
        raise StepFailed("Access token generation failed")
    data = set_token_bundle(data, bundle)

    shop_metadata = retry(lambda: process_shop_metadata(data), "Step 1 shop metadata fetch")
    if not shop_metadata:
        raise StepFailed("Shop metadata fetch failed")
    shop_currency = str(shop_metadata.get("shop_currency") or "").strip().upper()
    store_timezone = str(shop_metadata.get("store_timezone") or "").strip()
    if not shop_currency or not store_timezone:
        raise StepFailed("Shop metadata incomplete")

    data["_step_notes"] = [f"Shop currency fetched: {shop_currency}", f"Shop timezone fetched: {store_timezone}"]
    data = set_shop_currency(data, shop_currency)
    return set_store_timezone(data, store_timezone)


def _run_clone_db(data: dict, retry: Retry) -> dict:
    if not retry(lambda: process_clone_db(data), "Step 2 database clone"):
        raise StepFailed("Database cloning failed")
    return data


def _undo_clone_db(data: dict) -> List[dict]:
    db = resolve_target_db(data)
    return [
        {"action": "drop_database", "db": db},
        {"action": "delete_master_brand", "brand_id": data.get("brand_id"), "db": db},
    ]


def _run_speed_token(data: dict, retry: Retry) -> dict:
    speed_key = retry(lambda: process_speed_token(data), "Step 3 speed token generation")
    if not speed_key:
        raise StepFailed("Speed token generation failed")
    return set_speed_key(data, speed_key)


def _undo_speed_token(data: dict) -> List[dict]:
    # The speed key itself is retired when step 5's pipelinecreds doc is deleted.
    # Here we only undo the pagespeed URL upsert, and only what this job adds.
    brand_name = data.get("brand_name")
    url = data.get("website_url")
    if not (brand_name and url):
        return []
    try:
        state = tenant_cleanup.pagespeed_state(brand_name, url)
    except Exception as exc:
        logger.warning(f"Could not snapshot pagespeed state for {brand_name}; URL will not be rolled back: {exc}")
        return []
    if state["url_existed"]:
        return []
    return [{"action": "remove_pagespeed_url", "brand_name": brand_name, "url": url, **state}]


def _run_tenant_record(data: dict, retry: Retry) -> dict:
    if not retry(lambda: process_tenant_record(data), "Step 4 tenant record creation"):
        raise StepFailed("Tenant record creation failed")
    return data


def _undo_tenant_record(data: dict) -> List[dict]:
    return [{"action": "delete_tenant_doc", "brand_id": data.get("brand_id"), "db": data["tenant_payload"]["database"]}]


def verify_persisted_credential(data: dict) -> None:
    """Read pipelinecreds back from Mongo (never the API, which hides refresh_token)."""
    default_manager().verify_persisted(
        data.get("brand_id"), data["pipelinecreds_payload"]["refresh_token"]
    )


def _run_pipelinecreds(data: dict, retry: Retry) -> dict:
    if not retry(lambda: process_pipelinecreds(data), "Step 5 pipeline credentials creation"):
        raise StepFailed("Pipeline credentials creation failed")
    try:
        verify_persisted_credential(data)
    except Exception as exc:
        raise StepFailed(f"Pipeline credentials were not stored correctly: {exc}") from None
    return data


def _undo_pipelinecreds(data: dict) -> List[dict]:
    return [{
        "action": "delete_pipelinecreds_doc",
        "brand_id": data.get("brand_id"),
        "db": data["pipelinecreds_payload"]["db_database"],
    }]


def _simple(fn: Callable[[dict], Any], label: str, failure: str) -> Callable[[dict, Retry], dict]:
    def run(data: dict, retry: Retry) -> dict:
        if not retry(lambda: fn(data), label):
            raise StepFailed(failure)
        return data
    return run


# Steps 6–9 only write rows into the tenant database, which step 2's
# drop_database already covers, so they record no undo actions of their own.
STEPS: List[Step] = [
    Step(1, "Generating Shopify access token", "Access token generated and shop metadata resolved",
         STATE_ACCESS_TOKEN_GENERATED, _run_access_token),
    Step(2, "Cloning database", "Database cloned",
         STATE_DATABASE_CREATED, _run_clone_db, _undo_clone_db),
    Step(3, "Generating speed token", "Speed token generated",
         STATE_SPEED_KEY_GENERATED, _run_speed_token, _undo_speed_token),
    Step(4, "Creating tenant record", "Tenant record created",
         STATE_TENANT_RECORD_CREATED, _run_tenant_record, _undo_tenant_record),
    Step(5, "Creating pipeline credentials", "Pipeline credentials created",
         STATE_PIPELINE_CREDENTIALS_CREATED, _run_pipelinecreds, _undo_pipelinecreds),
    Step(6, "Starting main data backfill", "Main data backfill finished",
         STATE_MAIN_BACKFILL_COMPLETED,
         _simple(process_main_backfill_event, "Step 6 main data backfill", "Main data backfill failed")),
    Step(7, "Starting products pipeline backfill", "Products pipeline backfill finished",
         STATE_PRODUCTS_PIPELINE_BACKFILL_COMPLETED,
         _simple(process_products_pipeline_backfill, "Step 7 products pipeline backfill",
                 "Products pipeline backfill failed")),
    Step(8, "Starting hourly product backfill", "Hourly product backfill finished",
         STATE_HOURLY_PRODUCTS_BACKFILL_COMPLETED,
         _simple(process_hourly_products_backfill, "Step 8 hourly product backfill",
                 "Hourly product backfill failed")),
    Step(9, "Starting UTM aggregation backfill", "UTM aggregation backfill finished",
         STATE_UTM_AGGREGATION_BACKFILL_COMPLETED,
         _simple(process_utm_aggregation_backfill, "Step 9 UTM aggregation backfill",
                 "UTM aggregation backfill failed")),
]


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def run_pipeline(initial_data: Dict[str, Any], queue=None, alerts: AlertDispatcher | None = None) -> bool:
    """Run all steps. On failure, undo everything this job created. Returns success.

    `queue` (OnboardingQueue) is optional; when given, undo actions are persisted on
    the job hash (for crash recovery) and the rollback outcome is written there too.
    """
    brand_id = str(initial_data.get("brand_id", "unknown")).strip()
    brand_name = initial_data.get("brand_name", "Unknown Brand")
    job_id = str(initial_data.get("job_id", "")).strip()
    log_prefix = _prefix(job_id)

    def announce(msg: str) -> None:
        full = f"{log_prefix}{msg}"
        print(full)
        _send_external_log(brand_id, brand_name, full)

    def retry(fn: Callable[[], Any], label: str) -> Any:
        return _run_with_retries(fn, step_label=label, brand_id=brand_id, brand_name=brand_name, log_prefix=log_prefix)

    def report_failure(component: str, reason: str, rollback_status: str) -> None:
        if alerts is not None:
            alerts.report(AlertEvent(
                "ONBOARDING_FAILED", component, reason, brand_id, brand_name, job_id, rollback_status,
            ))

    announce(f"Starting pipeline for {brand_name}")

    # Step 0: pre-flight. Refuse to touch a brand that already has any resources, so
    # rollback can only ever remove what this job created. Nothing to roll back here.
    try:
        data = ensure_workflow_payloads(initial_data)
        data["state"] = STATE_INITIATED
        existing = tenant_cleanup.brand_exists(brand_id, resolve_target_db(data))
    except Exception as exc:
        announce(f"Failed at pre-flight check: could not verify brand is new: {exc}")
        logger.exception(f"Pre-flight check failed for {brand_name}")
        report_failure("Preflight", f"Could not verify brand resources ({type(exc).__name__}).", "none")
        return False
    if existing:
        announce(f"Failed at pre-flight check: brand already exists ({'; '.join(existing)}). Nothing was changed.")
        return False

    rollback = RollbackLog(queue, job_id)
    component = "Onboarding"
    forced_fail_after = _forced_failure_step()
    try:
        for step in STEPS:
            component = f"Step {step.number}/{TOTAL_STEPS}: {step.title}"
            announce(component)
            for action in step.undo(data):
                rollback.record(action)
            data = step.run(data, retry)
            for note in data.pop("_step_notes", []):
                announce(note)
            data["state"] = step.state
            announce(f"Step {step.number} Complete: {step.done}")
            if forced_fail_after == step.number:
                raise StepFailed(f"Forced failure after step {step.number} (ONBOARDING_FAIL_AFTER_STEP)")
    except StepFailed as exc:
        announce(f"Failed at Step {step.number}: {exc}")
        report_failure(component, str(exc), _rollback(rollback, announce))
        return False
    except Exception as exc:
        announce(f"Critical error in pipeline for {brand_name}: {exc}")
        logger.exception(f"Pipeline failed for {brand_name}")
        report_failure(component, f"Unexpected onboarding error ({type(exc).__name__}).", _rollback(rollback, announce))
        return False

    data["state"] = STATE_DATA_BACKFILL_COMPLETED
    data["state"] = STATE_TENANT_ADDED
    final_msg = f"Pipeline successfully completed for {brand_name}"
    announce(final_msg)
    logger.info(f"{log_prefix}{final_msg}")
    return True


def _rollback(rollback: RollbackLog, announce: Callable[[str], None]) -> str:
    if not rollback.actions:
        announce("Rollback: nothing to undo")
    else:
        announce(f"Rollback: undoing {len(rollback.actions)} action(s) created by this job")
    try:
        ok, errors = rollback.execute(announce)
    except Exception as exc:  # e.g. Redis down while writing the outcome
        logger.exception("Rollback raised")
        announce(f"Rollback: aborted with error: {exc}")
        return "unverified" if rollback.actions else "none"
    if not rollback.actions:
        return "none"
    if ok:
        announce("Rollback: completed, all resources created by this job were removed")
    else:
        announce(f"Rollback: PARTIAL, {len(errors)} action(s) failed; clean up manually: {errors}")
    return "completed" if ok else "partial"
