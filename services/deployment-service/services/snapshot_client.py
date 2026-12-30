"""Calls the analytics service, which runs the actual snapshot calculation.

The key and the response body are never logged.
"""

import os
from typing import Any, Dict

import requests

from shared.utils.logger import get_logger


logger = get_logger("deployment-service.snapshot-client")

GENERATE_PATH = "/internal/brand-snapshot/generate"


class SnapshotRequestError(Exception):
    """The analytics service could not produce a READY snapshot (retryable)."""


def _timeout_seconds() -> float:
    try:
        return max(10.0, float(os.getenv("SNAPSHOT_REQUEST_TIMEOUT_S", "300")))
    except ValueError:
        return 300.0


def request_generation(job: Dict[str, Any]) -> str:
    """Ask analytics to generate (or finish) the snapshot for this job.

    Returns the snapshot status reported by analytics ("READY", or "GENERATING" when
    another request already holds it). Raises SnapshotRequestError for anything else.
    """
    base_url = os.getenv("ANALYTICS_URL", "").strip().rstrip("/")
    key = os.getenv("SNAPSHOT_SERVICE_KEY", "").strip()
    if not base_url or not key:
        raise SnapshotRequestError("ANALYTICS_URL or SNAPSHOT_SERVICE_KEY is not configured")

    body = {
        "brand_id": job.get("brand_id"),
        "brand_name": job.get("brand_name"),
        "snapshot_type": job.get("snapshot_type"),
        "onboarding_job_id": job.get("onboarding_job_id"),
        "period_days": job.get("period_days"),
    }
    try:
        resp = requests.post(
            base_url + GENERATE_PATH,
            json=body,
            headers={"x-snapshot-service-key": key},
            timeout=_timeout_seconds(),
        )
    except requests.RequestException as exc:
        raise SnapshotRequestError(f"analytics request failed ({type(exc).__name__})") from None

    if resp.status_code not in (200, 202):
        raise SnapshotRequestError(f"analytics returned HTTP {resp.status_code}")
    try:
        status = str((resp.json() or {}).get("status") or "")
    except ValueError:
        raise SnapshotRequestError("analytics returned a non-JSON response") from None
    if status not in ("READY", "GENERATING"):
        raise SnapshotRequestError(f"snapshot status is {status or 'unknown'}")
    return status
