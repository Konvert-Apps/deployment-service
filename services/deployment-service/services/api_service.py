import hmac
import os
import json
import uvicorn
from typing import Annotated, Literal, Optional
from fastapi import FastAPI, Header, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator
from starlette.concurrency import run_in_threadpool

from services.onboarding_queue import DuplicateJobError, JOB_KEY_PREFIX, OnboardingQueue
from services.snapshot_queue import SnapshotQueue
from services.shopify_token_manager import (
    ACCESS_TOKEN_REFRESH_FAILED,
    CREDENTIAL_NOT_FOUND,
    REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED,
    ShopifyTokenError,
    default_manager,
)
from shared.utils.encryption import encrypt
from shared.utils.logger import get_logger
from scripts.delete_tenant_logic import delete_tenant_logic
from scripts.tenant_cleanup import brand_exists
from services.workflow import tenant_db_name

logger = get_logger("deployment-service.api")

app = FastAPI(title="Deployment Service Webhook API")

Hashtag = Annotated[str, Field(pattern=r"^#[^\s#]+$")]
MappingEntry = Annotated[str, Field(min_length=1, pattern=r"\S")]


class OnboardRequest(BaseModel):
    brand_id: str
    brand_name: str
    client_id: str = Field(min_length=1)
    client_secret: str = Field(min_length=1)
    shop_name: str
    code: Optional[str] = None
    brand_url: Optional[str] = None
    website_url: Optional[str] = None
    app_id_mapping: Optional[dict] = None
    currency: Optional[str] = Field(default=None, pattern=r"^[A-Z]{3}$")
    cron: Optional[Literal["0,30", "15,45"]] = None
    rto_tags: Optional[list[Hashtag]] = None
    intent_db_mapping: Optional[dict[MappingEntry, MappingEntry]] = Field(default=None, max_length=1)
    rto_assumption_period: Optional[int] = Field(default=None, strict=True, gt=0)

    @field_validator("currency", mode="before")
    @classmethod
    def normalize_currency(cls, value):
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("intent_db_mapping")
    @classmethod
    def validate_mapping_keys(cls, mapping):
        if mapping is not None and any(
            key.startswith("$") or "." in key or key in {"__proto__", "constructor", "prototype"}
            for key in mapping
        ):
            raise ValueError("Intent shop names must be valid MongoDB map keys")
        return mapping


@app.exception_handler(RequestValidationError)
async def request_validation_error(_request: Request, exc: RequestValidationError):
    # FastAPI's default error response may echo the submitted Shopify credentials.
    detail = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, content={"detail": detail})

@app.post("/tenant/onboard", status_code=status.HTTP_202_ACCEPTED)
async def onboard_tenant(
    request: OnboardRequest,
    x_pipeline_key: str = Header(None, alias="x-pipeline-key")
):
    # 1. Validate Header
    required_key = os.getenv("PIPELINE_AUTH_HEADER")
    if not required_key:
        logger.error("PIPELINE_AUTH_HEADER environment variable is not set")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Server configuration error: PIPELINE_AUTH_HEADER is missing"
        )
        
    if x_pipeline_key != required_key:
        logger.warning("Unauthorized access attempt with invalid pipeline key")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid x-pipeline-key"
        )

    # 2. Pre-flight: onboarding is only for brands with no existing resources, so a
    #    failed job can safely roll back everything it touched. The worker re-checks.
    try:
        existing = await run_in_threadpool(brand_exists, request.brand_id, tenant_db_name(request.brand_name))
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(e))
    except Exception as e:
        logger.exception("Pre-flight brand existence check failed")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Could not verify that the brand is new: {e}",
        )
    if existing:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "status": "conflict",
                "brand_id": request.brand_id,
                "reasons": existing,
                "message": "Brand already exists. Delete it first (DELETE /tenant/{brand_id}) to re-onboard.",
            },
        )

    try:
        # 3. Encrypt sensitive fields
        encrypted_client_id = encrypt(request.client_id)
        encrypted_client_secret = encrypt(request.client_secret)
        
        # 4. Create payload
        payload = {
            "brand_id": request.brand_id,
            "brand_name": request.brand_name,
            "client_id": encrypted_client_id,
            "client_secret": encrypted_client_secret,
            "shop_name": request.shop_name
        }
        if request.code:
            payload["code"] = request.code
        if request.brand_url:
            payload["brand_url"] = request.brand_url
        if request.website_url:
            payload["website_url"] = request.website_url
        if request.app_id_mapping:
            payload["app_id_mapping"] = json.dumps(request.app_id_mapping)
        payload.update(request.model_dump(
            include={"currency", "cron", "rto_tags", "intent_db_mapping", "rto_assumption_period"},
            exclude_none=True,
        ))
        
        # 5. Enqueue onboarding job
        queue = OnboardingQueue()
        job_id = queue.enqueue(payload)
        logger.info(f"Queued onboarding pipeline for {request.brand_name} with job_id={job_id}")

        return {
            "status": "queued",
            "job_id": job_id,
            "brand_id": request.brand_id,
            "message": "Onboarding pipeline queued successfully",
        }

    except DuplicateJobError as e:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "status": "conflict",
                "brand_id": request.brand_id,
                "active_job_id": e.active_job_id,
                "message": "An onboarding job is already queued or running for this brand",
            },
        )

    except Exception as e:
        logger.exception("Failed to trigger onboarding pipeline")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Internal error: {str(e)}"
        )

@app.delete("/tenant/{brand_id}", status_code=status.HTTP_200_OK)
async def delete_tenant_endpoint(
    brand_id: int,
    x_pipeline_key: str = Header(None, alias="x-pipeline-key")
):
    # (Existing delete logic preserved)
    required_key = os.getenv("PIPELINE_AUTH_HEADER")
    if not required_key:
        raise HTTPException(status_code=500, detail="PIPELINE_AUTH_HEADER missing")
    if x_pipeline_key != required_key:
        raise HTTPException(status_code=401, detail="Invalid key")

    try:
        success, message = delete_tenant_logic(brand_id)
        if not success:
            raise HTTPException(status_code=500, detail=message)
        return {"status": "success", "message": f"Tenant {brand_id} deleted."}
    except Exception as e:
        logger.exception(f"Internal error during deletion of tenant {brand_id}")
        raise HTTPException(status_code=500, detail=str(e))


class SnapshotRetryRequest(BaseModel):
    # Defaults to the brand's most recent successful onboarding run.
    onboarding_job_id: Optional[str] = None


def _latest_successful_onboarding(brand_id: str) -> Optional[dict]:
    queue = OnboardingQueue()
    latest = None
    for key in queue.client.scan_iter(match=f"{JOB_KEY_PREFIX}:*", count=100):
        job = queue.client.hgetall(key)
        if job.get("brand_id") != brand_id or job.get("status") != "succeeded":
            continue
        if latest is None or job.get("finished_at", "") > latest.get("finished_at", ""):
            latest = job
    return latest


@app.post("/tenant/{brand_id}/snapshot/retry", status_code=status.HTTP_202_ACCEPTED)
async def retry_snapshot_endpoint(
    brand_id: int,
    payload: Optional[SnapshotRetryRequest] = None,
    x_pipeline_key: str = Header(None, alias="x-pipeline-key"),
):
    """Re-queue the initial brand snapshot without re-running onboarding."""
    required_key = os.getenv("PIPELINE_AUTH_HEADER")
    if not required_key:
        raise HTTPException(status_code=500, detail="PIPELINE_AUTH_HEADER missing")
    if x_pipeline_key != required_key:
        raise HTTPException(status_code=401, detail="Invalid key")

    brand_key = str(brand_id)
    onboarding_job_id = (payload.onboarding_job_id if payload else None) or ""
    brand_name = ""
    try:
        job = await run_in_threadpool(_latest_successful_onboarding, brand_key)
        if job:
            brand_name = job.get("brand_name", "")
            onboarding_job_id = onboarding_job_id or job.get("job_id", "")
        if not onboarding_job_id:
            raise HTTPException(status_code=404, detail="No successful onboarding run found for this brand")
        job_id = await run_in_threadpool(
            lambda: SnapshotQueue().enqueue(brand_key, brand_name, onboarding_job_id, force=True)
        )
    except HTTPException:
        raise
    except Exception:
        logger.exception(f"Could not queue snapshot retry for brand_id={brand_id}")
        raise HTTPException(status_code=500, detail="Could not queue the snapshot job")
    return {"status": "queued", "brand_id": brand_id, "snapshot_job_id": job_id}


class ShopifyTokenRequest(BaseModel):
    brand_id: int
    # The token Shopify just rejected with 401, if any.
    stale_token: Optional[str] = None


TOKEN_ERROR_STATUS = {
    CREDENTIAL_NOT_FOUND: status.HTTP_404_NOT_FOUND,
    REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED: status.HTTP_409_CONFLICT,
    ACCESS_TOKEN_REFRESH_FAILED: status.HTTP_503_SERVICE_UNAVAILABLE,
}


def _token_response(status_code: int, content: dict) -> JSONResponse:
    return JSONResponse(status_code=status_code, content=content, headers={"Cache-Control": "no-store"})


# Internal, service-to-service only. A plain `def` because the token manager blocks (Mongo, Redis,
# Shopify); FastAPI runs it in its thread pool.
@app.post("/internal/shopify/token")
def shopify_token_endpoint(
    payload: ShopifyTokenRequest,
    x_token_service_key: str = Header(None, alias="x-token-service-key"),
):
    # A dedicated key: PIPELINE_AUTH_HEADER can also onboard and delete tenants.
    required_key = os.getenv("SHOPIFY_TOKEN_SERVICE_KEY")
    if not required_key:
        logger.error("SHOPIFY_TOKEN_SERVICE_KEY is not set; the token endpoint is disabled")
        return _token_response(status.HTTP_503_SERVICE_UNAVAILABLE, {"error": ACCESS_TOKEN_REFRESH_FAILED})
    if not x_token_service_key or not hmac.compare_digest(
        x_token_service_key.encode("utf-8"), required_key.encode("utf-8")
    ):
        return _token_response(status.HTTP_401_UNAUTHORIZED, {"error": "UNAUTHORIZED"})

    try:
        access_token = default_manager().get_valid_access_token(payload.brand_id, stale_token=payload.stale_token)
    except ShopifyTokenError as exc:
        return _token_response(
            TOKEN_ERROR_STATUS.get(exc.code, status.HTTP_503_SERVICE_UNAVAILABLE), {"error": exc.code}
        )
    except Exception as exc:
        logger.error(f"Token request failed for brand_id={payload.brand_id}: {type(exc).__name__}")
        return _token_response(status.HTTP_503_SERVICE_UNAVAILABLE, {"error": ACCESS_TOKEN_REFRESH_FAILED})
    if not access_token:
        return _token_response(status.HTTP_404_NOT_FOUND, {"error": CREDENTIAL_NOT_FOUND})
    return _token_response(status.HTTP_200_OK, {"access_token": access_token})


def run() -> None:
    """Run the FastAPI application via uvicorn."""
    port = int(os.getenv("PORT", 8000))
    logger.info(f"Starting Webhook API server on port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port)
