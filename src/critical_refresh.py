"""One-shot refresh of the data needed for accumulated forecasts."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, timezone

from .city_config import get_city_id, get_feature
from .runtime import app_mode

log = logging.getLogger(__name__)
_REFRESH_LOCK = threading.Lock()


def _refresh_power(force: bool) -> dict:
    if not get_feature("power_outages_url", ""):
        return {"status": "not_configured", "success": True}
    from .power_cache import is_power_stale
    if not force and not is_power_stale():
        return {"status": "fresh", "success": True}
    from .routes.data import post_power_update
    result = post_power_update()
    return {
        **result,
        "status": "updated" if result.get("success") else "error",
    }


def _refresh_ecology(force: bool) -> dict:
    from .ecology_cache import is_ecology_stale, is_forecast_stale
    current_stale = is_ecology_stale()
    forecast_stale = is_forecast_stale()
    if not force and not current_stale and not forecast_stale:
        return {"status": "fresh", "success": True, "forecast_success": True}
    from .routes.ecology import post_ecology_update
    result = post_ecology_update()
    success = bool(result.get("success") and result.get("forecast_success"))
    return {
        **result,
        "success": success,
        "status": "updated" if success else "error",
    }


def refresh_critical_data(force: bool = False) -> dict:
    """Refresh stale critical sources once, without leaving a background task."""
    if not _REFRESH_LOCK.acquire(blocking=False):
        return {
            "status": "already_running",
            "success": True,
            "app_mode": app_mode(),
            "results": {},
        }

    started_at = datetime.now(timezone.utc)
    started = started_at.timestamp()
    results = {}
    try:
        for name, operation in (("power", _refresh_power), ("ecology", _refresh_ecology)):
            try:
                results[name] = operation(force)
            except Exception as exc:
                log.warning("critical refresh %s: %s", name, exc)
                results[name] = {"status": "error", "success": False, "error": str(exc)}
        finished_at = datetime.now(timezone.utc)
        return {
            "status": "completed",
            "success": all(r.get("success") for r in results.values()),
            "app_mode": app_mode(),
            "city_id": get_city_id(),
            "force": force,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "duration_seconds": round(finished_at.timestamp() - started, 3),
            "results": results,
        }
    finally:
        _REFRESH_LOCK.release()
