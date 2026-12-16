# deployment-service

Tenant onboarding orchestrator for a multi-tenant Shopify analytics platform. Given a brand's
Shopify app credentials, it provisions everything that brand needs — OAuth access token, a
dedicated MySQL database, an API key, tenant/pipeline config records — and then backfills ~60 days
of analytics data into the new database. If any step fails, everything the job created is
rolled back. It also handles tenant teardown.

One HTTP call in, a fully onboarded and backfilled tenant out.

## Entry points

| Entry point | Command | Role |
|---|---|---|
| **API** | `python services/deployment-service/main.py` | FastAPI app (`services/api_service.py`). Accepts webhooks, encrypts secrets, pushes jobs to Redis. Does no pipeline work. |
| **Worker** | `python services/deployment-service/main_worker.py` | Pops jobs from Redis and runs the 9-step pipeline (`services/orchestrator.py`). This is where all the work happens. |
| **CLI** | `python delete_tenant.py <brand_id>` | Standalone tenant deletion, same logic as the DELETE endpoint. |

Both processes run from the same image; `docker-compose.yml` starts one of each.

### HTTP surface

Both routes require the header `x-pipeline-key: $PIPELINE_AUTH_HEADER`.

- `POST /tenant/onboard` → `202` `{status, job_id, brand_id}`. Enqueues; returns immediately.
  `409` if that `brand_id` (or another job for the same database name) is already in flight, or
  if the brand already exists anywhere (database, `master.brands`, tenants, pipelinecreds); the
  `reasons` field says which. `503` if that existence check can't reach MySQL/Mongo.
  Body: `brand_id`, `brand_name`, `client_id`, `client_secret`, `shop_name` (required);
  `code`, `brand_url`, `website_url`, `app_id_mapping` (optional).
  The Tenant Setup form also sends `currency` (a three-letter currency code), `cron` (`"0,30"` or `"15,45"`),
  `rto_tags` (an array of hashtags), `intent_db_mapping` (an object with at most one shop-to-database pair),
  and `rto_assumption_period` (a positive integer in days). The worker stores these values and the
  encrypted Shopify app credentials in `pipelinecreds`. Older requests may omit the five new fields.
  When `currency` is omitted, the worker stores the currency read from Shopify.
- `DELETE /tenant/{brand_id}` → `200`. Runs **synchronously in the API process** (not queued).

## Data flow map

```
 Caller (platform admin / provisioning UI)
   │  POST /tenant/onboard  { brand_id, brand_name, client_id, client_secret, shop_name, ... }
   │  x-pipeline-key
   ▼
┌───────────────────────────────────────────────┐
│ API process — main.py → api_service.py        │
│  • verify x-pipeline-key                      │
│  • AES-256-CBC encrypt client_id / secret     │  shared/utils/encryption.py
│  • enqueue                                    │
└───────────────────────────────────────────────┘
   │
   ▼  Redis (services/onboarding_queue.py)
   ├─ LIST  deployment-service:onboarding:queue          ← job payloads (RPUSH / BLPOP)
   ├─ HASH  deployment-service:onboarding:job:<job_id>   ← status, timestamps, error, payload
   └─ STR   deployment-service:onboarding:active:<brand> ← SETNX dedupe lock, cleared on finish
   │
   ▼
┌───────────────────────────────────────────────┐
│ Worker process — main_worker.py               │
│  worker_service.py: N threads (PARALLEL_WORKERS), each BLPOP → run_pipeline  │
└───────────────────────────────────────────────┘
   │
   ▼  orchestrator.run_pipeline(job)  — sequential, fail-fast, NUM_OF_RETRIES per step,
   │                                   rolls back everything on failure (see "Rollback")
   │
   │   payload is built once by workflow.ensure_workflow_payloads() into
   │   `tenant_payload` + `pipelinecreds_payload`, then threaded through every step
   │
   ├─ 0  pre-flight                    tenant_cleanup.brand_exists → abort if anything exists
   ├─ 1  generate_access_token.py     Shopify OAuth  → access_token
   │     fetch_shop_currency.py       GET /shop.json → currency + iana_timezone
   ├─ 2  clone_database.py            MySQL: CREATE DATABASE <BRAND> + CREATE TABLE … LIKE
   │                                  (schema copied from newest row in master.brands)
   │                                  then INSERT into master.brands
   ├─ 3  generate_speed_token.py      POST GET_SPEED_TOKEN_API → speed_key (stored encrypted)
   │                                  + upsert website_url into Mongo pagespeed_brands.brands
   ├─ 4  create_tenant_record.py      POST CREATE_TENANT_API  (→ Mongo arch-auth.tenants)
   │                                  rds_proxy_endpoint copied from the newest active tenant
   │                                  app_id_mapping derived from Shopify GraphQL if absent
   ├─ 5  create_pipelinecreds.py      POST CREATE_PIPELINECREDS_API (→ arch-auth.pipelinecreds)
   │                                  ── steps 4/5 are what make the tenant discoverable ──
   ├─ 6  backfill_data.py             main ETL: Shopify Admin REST orders + ShopifyQL sessions
   ├─ 7  backfill_products_pipeline_data.py   product sessions + materialized views
   ├─ 8  backfill_hourly_products_data.py     hourly product sessions/performance
   └─ 9  backfill_utm_aggregation.py          UTM daily + hourly aggregate tables
   │
   ▼
 Redis job hash → status=succeeded|failed;  active lock released
 Every step boundary is also POSTed as a log line to each URL in LOGS_URL
```

### Rollback (`services/rollback.py`)

A failed job undoes everything it created, so it can simply be re-submitted.

- **Pre-flight (step 0)** refuses any brand that already has a database, a `master.brands` row,
  or a tenants/pipelinecreds document. The API checks too (→ `409`); the worker's check is the
  authoritative one. So rollback only ever removes resources this job created.
- Before each step runs, it records the undo actions for what it is about to create. Actions are
  plain JSON stored on the job hash (`rollback_actions`), so a partly finished step is covered and
  a restarted worker can replay them.
- On failure the actions run newest-first; each runs independently and is idempotent. The outcome
  is written to the job hash as `rollback_status` (`none` | `completed` | `partial`) and
  `rollback_errors`, and every line goes to `LOGS_URL`. On `partial`, finish cleanup with
  `DELETE /tenant/{brand_id}`.

| Step | Undo |
|---|---|
| 1 access token | nothing stored yet (the token lives in the step 4/5 docs) |
| 2 clone DB | `DROP DATABASE`, delete the `master.brands` row |
| 3 speed token | `$pull` the website URL from `pagespeed_brands.brands` (delete the doc if this job created it) |
| 4 tenant record | delete `arch-auth.tenants` doc matching brand id **and** database |
| 5 pipelinecreds | delete `arch-auth.pipelinecreds` doc(s) matching brand id **and** `db_database` (ARCH and SPEED clusters); this also removes the stored `access_token` and `speed_key` |
| 6–9 backfills | covered by dropping the database |

Not undone: QStash alerts already published during steps 6–9, and the speed key / Shopify
token are not revoked at their source APIs; they are just no longer stored anywhere.

## Shopify access tokens

New tenants are onboarded with **expiring offline tokens** (`expiring=1`). Tenants onboarded
earlier keep their permanent tokens, which are never migrated, refreshed or rewritten.

| `pipelinecreds` field | Legacy tenant | New tenant |
|---|---|---|
| `access_token` | permanent | encrypted, ~1 hour |
| `refresh_token` | absent | encrypted (Node `iv:ct` format), rotated on every refresh |
| `access_token_expires_at`, `refresh_token_expires_at` | absent | UTC, from Shopify's response |

A stored `refresh_token` is the only thing that marks a credential as refreshable.

`services/shopify_token_manager.py` → `get_valid_access_token(brand_id, stale_token=None)`:
legacy tokens are returned as stored; expiring ones are refreshed when within
`SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS` (default 300) of expiry, or after a 401. Refreshes take a
Redis lock per installation (`shopify-token-refresh:{shop}:{hash}`), re-read the credential under
it, and write both new tokens in one conditional update. Steps 6–8 resolve the token on every
request. There is no polling worker.

Errors are logged as `event=<code>` and never contain tokens:

- `ACCESS_TOKEN_REFRESH_FAILED` — transient or configuration problem; may succeed later.
- `REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED` — the merchant must reauthorize. Stored credentials are
  left as they are.

**Deploy order:** tenant-router first (it must accept and hide the new fields), then this
service. Onboarding reads the credential back after step 5 and fails if the fields are missing.

**Do not** enable "Admin API token expiry" in the Shopify Dev Dashboard for an existing tenant's
app: it rejects that tenant's permanent token.

### Internal token endpoint (for the pipelines)

`POST /internal/shopify/token` on the API service gives other services a usable token.
Only this service refreshes; callers never see refresh tokens or client credentials.

- Header: `x-token-service-key`, matching `SHOPIFY_TOKEN_SERVICE_KEY`. Unset means every call gets 503.
- Body: `{"brand_id": 3, "stale_token": "<token Shopify rejected>"}` (`stale_token` optional).
- Success: `200 {"access_token": "..."}`, `Cache-Control: no-store`.
- Errors, as `{"error": CODE}`: 401 `UNAUTHORIZED`, 404 `CREDENTIAL_NOT_FOUND`,
  409 `REFRESH_TOKEN_EXPIRED_REAUTH_REQUIRED`, 503 `ACCESS_TOKEN_REFRESH_FAILED`.
  A malformed body gets FastAPI's 422.

Containers reach it on port 8001; Compose publishes it on the host as 8002, which must stay firewalled. The API service joins `pipeline-net` as well as `shared-net`
(`docker network create pipeline-net` once per host).

**Callers** (AWS, products, sessions, UTM and inventory pipelines, marketplace scraper) set
`SHOPIFY_TOKEN_SERVICE_URL` (for example `http://deployment-service:8001`) and
`SHOPIFY_TOKEN_SERVICE_KEY`. On a Shopify 401 they ask for a token and resend once. The changelog
worker goes through tenant-router's credential endpoint, so tenant-router needs the two variables
instead. Without them a 401 fails the step; legacy permanent tokens work as before.

Not covered: manual backfill scripts with their own credential loaders, the unused `aws_pipeline.py`,
reference copies, and jobs running outside the Docker host (such as GitHub-hosted runners).
`tenants.access_token` still holds only the initial token.

### Where each backfill step gets its config

Step 6 reads credentials **straight from the in-flight payload** (`pipelinecreds_payload` /
`tenant_payload`) — no external lookup. Steps 7–9 instead re-read the tenant from
`GET {GET_BRANDS_API}/{brand_id}` and decrypt `db_password` / `access_token` with
`PASSWORD_AES_KEY`. That means **steps 4 and 5 must have succeeded** for 7–9 to work; they
consume the records those steps wrote.

### Backfill windows (IST, `scripts/backfill_common.py`)

- Steps 6, 7, 9: yesterday − 60 days → yesterday (`ONBOARDING_BACKFILL_LOOKBACK_DAYS`).
- Step 8: `PRODUCTS_PIPELINE_DATE_RANGE` days ending yesterday (default 7).

### Tables written into the tenant database

`shopify_orders`, `shopify_orders_update`, `returns_fact`, `sessions_summary`,
`hourly_sessions_summary`, `hourly_sessions_summary_shopify`, `shopify_orders_utm_daily`,
`overall_utm_summary`, `overall_referrer_summary`, `pipeline_metadata`, the
`*_summary` / `*_summary_stage` family (sales, order, discount, gross, hour_wise, overall),
`product_sessions_snapshot`, `product_landing_mapping`, `hourly_product_sessions`,
`hourly_product_performance_rollup`, `mv_product_sessions_by_*_daily`, and the
`utm_*_daily` / `utm_*_hourly` aggregate tables.

Summaries are rebuilt **incrementally** — only for dates touched by the orders just ingested —
via staging tables merged into the main tables.

### Deletion flow

`DELETE /tenant/{brand_id}` → `scripts/delete_tenant_logic.py` (built on the same
`scripts/tenant_cleanup.py` functions as rollback, with looser "match any identifier" Mongo
filters): look up the brand in
`master.brands` → `DROP DATABASE` → delete the `master.brands` row → delete from Mongo
(`arch-auth.tenants`, `arch-auth.pipelinecreds` on both clusters, `pagespeed_brands.brands`).
MySQL is authoritative; Mongo failures are logged but do not fail the request.

## Naming conventions

Derived from `brand_name` and enforced throughout — worth knowing, since the backfills join on them:

- `brand_name.upper()` → database name, `tenant.brand_id`, `pipelinecreds.brand_name`
- `brand_name.lower()` → `brand_tag`, `shard_id`
- `brand_id` (int) → `brand_num`, and the `brand_index` used to key runtime state in `backfill_data.py`

## External dependencies

Redis (queue) · MySQL (`master` + one DB per tenant) · MongoDB (`arch-auth`, `pagespeed_brands`)
· Shopify Admin REST, GraphQL and ShopifyQL · internal tenant/pipelinecreds/speed-token APIs
· QStash (optional cache-invalidation webhook) · `LOGS_URL` sinks (optional).

## Configuration

All via environment (`.env` at repo root, loaded by `python-dotenv`).

**Required:** `PIPELINE_AUTH_HEADER` (shared secret for both inbound and outbound calls),
`PASSWORD_AES_KEY` (AES key, SHA-256 derived), `REDIS_URI`, `DB_HOST`, `DB_PASSWORD`, `DB_PORT`,
`DB_USER`, `MASTER_DB`, `API_VERSION`, `GET_BRANDS_API`, `CREATE_TENANT_API`,
`CREATE_PIPELINECREDS_API`, `GET_SPEED_TOKEN_API`, `ARCH_DB_URI`, `SPEED_DB_URI`.

**Required for expiring tokens:** `SHOPIFY_TOKEN_SERVICE_KEY` (its own secret, not
`PIPELINE_AUTH_HEADER`; shared only with the services listed under "Internal token endpoint").

**Tuning:** `PORT` (default 8000; compose sets 8001), `PARALLEL_WORKERS` (default 1), `NUM_OF_RETRIES` (default 0),
`ACTIVE_LOCK_TTL` (per-brand job lock expiry, seconds, default 21600),
`SHOPIFY_TOKEN_REFRESH_BUFFER_SECONDS` (300),
`PRODUCTS_PIPELINE_DATE_RANGE` (7), `BACKFILL_CONCURRENCY` (5), `BATCH_SIZE` (1000),
`SHOPIFYQL_TIMEZONE` (Asia/Kolkata), `LOGS_URL` (single URL or JSON array).

**Cloning creds:** `MYSQL_ROOT_HOST` / `MYSQL_ROOT_USER` / `MYSQL_ROOT_PASSWORD` — step 2, rollback
and deletion need CREATE/DROP DATABASE rights; they fall back to `DB_*` if unset.
`TEMPLATE_DB` pins the schema source for step 2 (default: newest `master.brands` row).

**Read replica:** step 4 copies `rds_proxy_endpoint` from the most recently added tenant in
`arch-auth.tenants` whose `is_active` is `true` or `1`. `READ_REPLICA` is only a fallback for when
no active tenant has one (such as the very first tenant).

**Mongo:** `ARCH_DB_URI` should include the database name (e.g. `.../arch-auth?...`); if it
doesn't, `arch-auth` is used.

**TLS:** `DB_TLS_CA_MODE` (`certifi` | `rds` | `custom` | `none`), `RDS_CA_PATH` /
`RDS_CA_BUNDLE_B64`, `CUSTOM_CA_PATH` / `CUSTOM_CA_BUNDLE_B64`, `DB_SSL_VERIFY_CERT`,
`DB_SSL_VERIFY_IDENTITY`. Connections retry without SSL if the TLS handshake fails.

**Optional:** `QSTASH_TOKEN`, `QSTASH_COMPLETION_TOKEN`, `ALERTS_WEBHOOK_URL`,
`TEST_MODE=true` (disables SSL and QStash, reads per-brand config from `*_<index>` env vars
instead of the tenant API, and enables `ONBOARDING_FAIL_AFTER_STEP=N`, which fails a job after
step N to exercise rollback).

## Operational alerts

The onboarding worker reports terminal failures after retries and cleanup, interrupted
jobs found during startup, and worker or Redis failures that prevent processing. Each alert
includes the affected job and the cleanup result when available. Partial or unverified cleanup
raises the priority. The first successful onboarding for an affected brand sends a recovery.
Routine request conflicts, validation errors, and retries that succeed stay in the service logs.

Set the variables for either or both channels in the worker's `.env`.

| Variable | Purpose |
|---|---|
| `ALERT_ENV_LABEL` | Optional label such as `production` or `staging` |
| `SLACK_ALERTS_WEBHOOK_URL` | Slack incoming webhook URL |
| `SLACK_ALERTS_SWITCH` | Defaults to `true`. Set to `false` to disable Slack |
| `ALERT_EMAIL_TO` | Comma-separated recipient addresses |
| `ALERT_EMAIL_FROM` | Gmail sender address or a verified SES sender identity |
| `EMAIL_ALERTS_SWITCH` | Defaults to `true`. Set to `false` to disable email |
| `GMAIL_APP_PASS` | Gmail app password. When omitted, the worker uses AWS SES for email |
| `AWS_REGION` or `AWS_DEFAULT_REGION` | SES region when using SES. AWS credentials come from the SDK's default credential chain, such as the worker's IAM role with `ses:SendEmail` |

Delivery uses a bounded in-process queue. Repeated failures for the same brand, step, and
reason are grouped until recovery, with priority escalation if cleanup later needs attention.
Repeated worker errors are grouped until the affected operation succeeds. A restart clears
the alert history. Failed deliveries are logged, and channel failures leave onboarding and
rollback results intact. An external monitor is needed for immediate worker or host outage alerts.
Operational alerts can run in `TEST_MODE` with staging destinations so the forced-failure hook
can exercise delivery. QStash business alerts use their own configuration.

## Running

```bash
docker network create shared-net    # once; compose expects it to exist
docker compose up --build           # API on :8002 → container $PORT, plus one worker

# or locally, from the repo root, with PYTHONPATH covering both roots:
PYTHONPATH=.:services/deployment-service python services/deployment-service/main.py
PYTHONPATH=.:services/deployment-service python services/deployment-service/main_worker.py

# unit tests (no external services needed)
pip install -r services/deployment-service/requirements-dev.txt
cd services/deployment-service && python -m pytest tests

# smoke test
curl -X POST localhost:8002/tenant/onboard -H 'content-type: application/json' \
  -H "x-pipeline-key: $PIPELINE_AUTH_HEADER" -d @payload.json
```

## Layout

```
services/deployment-service/
  main.py / main_worker.py      process entry points
  services/
    api_service.py             FastAPI routes, auth, encryption, enqueue
    onboarding_queue.py        Redis queue + job status + per-brand dedupe
    worker_service.py          threaded BLPOP loop
    orchestrator.py            pre-flight + the 9 steps, retries, rollback, external logging
    rollback.py                undo-action log, persisted on the job hash
    workflow.py                payload construction + state constants
  scripts/                     one module per step, each exposing process_event(data)
    backfill_common.py         shared IST date-window helpers
    tenant_cleanup.py          idempotent teardown + brand_exists (used by rollback and DELETE)
  tests/                       pytest suite; external services are stubbed
shared/utils/                  encryption.py (AES-256-CBC), logger.py
assets/                        reference implementations the backfills were ported from
                               (Node product pipelines, the standalone Python ETL, the
                               UTM aggregation service, cloneDBImage.sql) — not executed
delete_tenant.py               CLI wrapper around the deletion logic
```

## Notes / gotchas

- **Not resumable, but rolled back.** A failed step aborts the job and the rollback removes what
  the job created; re-submit to try again. The `STATE_*` constants in `workflow.py` are only set on
  the in-memory dict.
- **Queue durability.** `BLPOP` removes the payload before the pipeline runs, so a worker crash
  mid-pipeline loses the job itself. On restart the worker marks such `running` jobs failed,
  replays their persisted rollback actions and releases their locks. Locks also expire after
  `ACTIVE_LOCK_TTL`.
- **Step 2 picks its schema source dynamically** — the most recently inserted row in
  `master.brands`, unless `TEMPLATE_DB` is set. A malformed newest tenant propagates into every
  subsequent onboarding; set `TEMPLATE_DB` to avoid that. Step 2 now fails if any table fails to
  clone (views are skipped, as before).
- **`shared/` is imported as a top-level package**, so `PYTHONPATH` must include the repo root
  *and* `services/deployment-service`. The Dockerfile sets `PYTHONPATH=/app`; the scripts also
  patch `sys.path` themselves.
- `docker-compose.yml` maps host `8002` → container `8001` and sets `PORT=8001` for the API.
- Secrets are stored encrypted (`client_id`, `client_secret`, `speed_key`, `db_password`,
  `access_token`) and decrypted at point of use. `decrypt` accepts both the `iv:ciphertext` and
  raw base64 formats, and falls back to a NULL-padded key for values written by the Node APIs.
