"""Test bootstrap.

The orchestrator imports every pipeline step, and those pull in DB drivers, pandas,
Shopify clients, etc. Tests replace the steps with fakes, so they stub any third-party
module that is not installed and register lightweight stand-ins for the step scripts.
"""

import importlib
import os
import sys
import types

SERVICE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
REPO_ROOT = os.path.abspath(os.path.join(SERVICE_DIR, "..", ".."))
for path in (REPO_ROOT, SERVICE_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)


def _stub_if_missing(name: str, **attrs) -> None:
    try:
        importlib.import_module(name)
    except ImportError:
        parts = name.split(".")
        for i in range(1, len(parts) + 1):
            mod_name = ".".join(parts[:i])
            if mod_name not in sys.modules:
                sys.modules[mod_name] = types.ModuleType(mod_name)
            if i > 1:
                setattr(sys.modules[".".join(parts[:i - 1])], parts[i - 1], sys.modules[mod_name])
        for key, value in attrs.items():
            setattr(sys.modules[name], key, value)


class _Unavailable:
    def __init__(self, *args, **kwargs):
        raise RuntimeError("external dependency not available in unit tests")


_stub_if_missing("requests", post=lambda *a, **k: None, get=lambda *a, **k: None)
_stub_if_missing("dotenv", load_dotenv=lambda *a, **k: None)
_stub_if_missing("mysql.connector", connect=_Unavailable)
_stub_if_missing("redis", Redis=_Unavailable)
_stub_if_missing("redis.exceptions", TimeoutError=type("TimeoutError", (Exception,), {}))

# Step scripts with heavy imports -> fakes. Tests monkeypatch the names bound in
# services.orchestrator, so these bodies are never meant to run.
_FAKE_STEPS = {
    "scripts.generate_access_token": ["process_event"],
    "scripts.fetch_shop_currency": ["process_event"],
    "scripts.generate_speed_token": ["process_event"],
    "scripts.create_tenant_record": ["process_event"],
    "scripts.backfill_data": ["process_main_backfill_event"],
    "scripts.backfill_products_pipeline_data": ["process_event"],
    "scripts.backfill_hourly_products_data": ["process_event"],
    "scripts.backfill_utm_aggregation": ["process_event"],
}
import scripts  # noqa: E402  (real package, so scripts.tenant_cleanup etc. stay importable)

for mod_name, funcs in _FAKE_STEPS.items():
    mod = types.ModuleType(mod_name)
    for fn in funcs:
        setattr(mod, fn, _Unavailable)
    sys.modules[mod_name] = mod
    setattr(scripts, mod_name.split(".", 1)[1], mod)
