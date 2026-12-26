"""Systematic critical refresh without a DEMO resident scheduler."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest


def test_ecology_update_stores_current_and_forecast_issue(tmp_path, monkeypatch):
    from src import cache
    from src.city_config import get_city_profile
    from src.routes.ecology import post_ecology_update

    monkeypatch.setattr("src.city_config.get_db_path", lambda: tmp_path / "cache.db")
    station = get_city_profile()["ecology_stations"][0]
    now = datetime.now(timezone.utc)
    current = [{
        "id": "critical-current", "station_id": station["station_id"],
        "measured_at": now.isoformat(), "pm25": 10.0, "pm10": 20.0,
        "no2": 5.0, "aqi": 30, "temperature_c": -2.0,
        "wind_speed_ms": 2.0, "wind_direction_deg": 90.0,
        "humidity_pct": 80.0, "pressure_hpa": 1000.0, "source": "test",
    }]
    forecast = [{
        "id": "critical-forecast", "station_id": station["station_id"],
        "district": station["district"],
        "forecast_date": str((now + timedelta(days=1)).date()),
        "temp_max": 1.0, "temp_min": -3.0, "wind_max": 5.0,
        "precipitation": 2.0, "snowfall_cm": 2.0, "rain_mm": 0.0,
        "weathercode": 71, "fetched_at": now.isoformat(),
    }]
    monkeypatch.setattr("src.ecology_fetcher.fetch_all_ecology", lambda: current)
    monkeypatch.setattr("src.ecology_fetcher.fetch_all_forecast", lambda: forecast)

    result = post_ecology_update()
    assert result["success"] is True
    assert result["forecast_success"] is True
    assert result["records_loaded"] == 1
    assert result["forecast_records_loaded"] == 1

    conn = cache._get_conn(str(tmp_path / "cache.db"))
    try:
        assert conn.execute("SELECT COUNT(*) FROM fact_measurements").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM eco_forecast").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM eco_forecast_issues").fetchone()[0] == 1
    finally:
        conn.close()
        cache.close_all_connections()


def test_critical_refresh_updates_all_stale_sources(monkeypatch):
    import src.critical_refresh as critical
    monkeypatch.setattr("src.city_config.get_feature", lambda key, default=None: "http://power" if key == "power_outages_url" else default)
    monkeypatch.setattr("src.power_cache.is_power_stale", lambda: True)
    monkeypatch.setattr("src.ecology_cache.is_ecology_stale", lambda: True)
    monkeypatch.setattr("src.ecology_cache.is_forecast_stale", lambda: True)
    calls = []
    monkeypatch.setattr("src.routes.data.post_power_update", lambda: calls.append("power") or {"success": True, "records_loaded": 3})
    monkeypatch.setattr("src.routes.ecology.post_ecology_update", lambda: calls.append("ecology") or {"success": True, "forecast_success": True, "records_loaded": 11, "forecast_records_loaded": 77})
    result = critical.refresh_critical_data()
    assert calls == ["power", "ecology"]
    assert result["success"] is True
    assert result["results"]["power"]["status"] == "updated"
    assert result["results"]["ecology"]["status"] == "updated"


def test_critical_refresh_skips_fresh_sources(monkeypatch):
    import src.critical_refresh as critical
    monkeypatch.setattr("src.city_config.get_feature", lambda key, default=None: "http://power" if key == "power_outages_url" else default)
    monkeypatch.setattr("src.power_cache.is_power_stale", lambda: False)
    monkeypatch.setattr("src.ecology_cache.is_ecology_stale", lambda: False)
    monkeypatch.setattr("src.ecology_cache.is_forecast_stale", lambda: False)
    monkeypatch.setattr("src.routes.data.post_power_update", lambda: pytest.fail("fresh power updated"))
    monkeypatch.setattr("src.routes.ecology.post_ecology_update", lambda: pytest.fail("fresh ecology updated"))
    result = critical.refresh_critical_data()
    assert result["success"] is True
    assert result["results"]["power"]["status"] == "fresh"
    assert result["results"]["ecology"]["status"] == "fresh"


def test_critical_refresh_force_and_single_writer(monkeypatch):
    import src.critical_refresh as critical
    monkeypatch.setattr("src.city_config.get_feature", lambda key, default=None: "")
    monkeypatch.setattr("src.ecology_cache.is_ecology_stale", lambda: False)
    monkeypatch.setattr("src.ecology_cache.is_forecast_stale", lambda: False)
    calls = []
    monkeypatch.setattr("src.routes.ecology.post_ecology_update", lambda: calls.append(1) or {"success": True, "forecast_success": True})
    assert critical.refresh_critical_data(force=True)["results"]["ecology"]["status"] == "updated"
    assert calls == [1]
    critical._REFRESH_LOCK.acquire()
    try:
        assert critical.refresh_critical_data(force=True)["status"] == "already_running"
    finally:
        critical._REFRESH_LOCK.release()


def test_critical_endpoint_passes_force(monkeypatch):
    from fastapi.testclient import TestClient
    from src.api import app
    import src.critical_refresh as critical
    monkeypatch.setattr(critical, "refresh_critical_data", lambda force=False: {"success": True, "force": force, "results": {}})
    response = TestClient(app).post("/critical/update?force=true")
    assert response.status_code == 200
    assert response.json() == {"success": True, "force": True, "results": {}}


def test_city_config_exposes_mode(monkeypatch):
    from src.routes.admin import city_config_endpoint
    monkeypatch.setenv("APP_MODE", "DEMO")
    assert city_config_endpoint()["app_mode"] == "DEMO"


def test_critical_ui_and_pages_boundary():
    html = Path("src/static/index.html").read_text(encoding="utf-8")
    assert 'id="criticalRefreshBtn"' in html
    assert 'onclick="refreshCriticalData()"' in html
    assert "/critical/update?force=true" in html
    assert 'id="criticalRefreshStatus"' in html
    assert "if (_cityCfg?.app_mode === 'LIVE')" in html
    import importlib.util
    spec = importlib.util.spec_from_file_location("dlya_pages", Path("scripts/dlya_pages.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert "refreshCriticalData" in module.OTKLYUCHIT


def test_external_critical_schedule_has_two_slots_and_cold_start_retry():
    workflow = Path(".github/workflows/critical-refresh.yml").read_text(encoding="utf-8")
    assert 'cron: "11,41 * * * *"' in workflow
    assert "workflow_dispatch:" in workflow
    assert "/critical/update" in workflow
    assert "--retry-all-errors" in workflow
    assert "GITHUB_PAGES_TOKEN" not in workflow


def test_live_loop_reuses_critical_operation(monkeypatch):
    import src.updater as updater
    calls = []
    monkeypatch.setattr("src.critical_refresh.refresh_critical_data", lambda: calls.append(1) or {"success": True})

    async def run():
        task = asyncio.create_task(updater.critical_data_refresh_loop(interval_minutes=60, initial_delay=0))
        for _ in range(100):
            if calls:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
    assert calls == [1]


def test_openmeteo_mirror_used_after_primary_failure(monkeypatch):
    import src.ecology_fetcher as fetcher
    monkeypatch.setattr(fetcher, "_WEATHER_MIRROR_UNTIL", 0.0)
    calls = []

    def fake_get(url, _params, timeout=0):
        calls.append(url)
        if url == fetcher._OPENMETEO_WEATHER_URL:
            return None
        return {"daily": {"time": ["2026-12-27"]}}

    monkeypatch.setattr(fetcher, "_get_with_retry", fake_get)
    assert fetcher._get_weather_with_mirror({})["daily"]["time"] == ["2026-12-27"]
    assert calls == [fetcher._OPENMETEO_WEATHER_URL, fetcher._OPENMETEO_WEATHER_MIRROR_URL]
    calls.clear()
    assert fetcher._get_weather_with_mirror({})["daily"]["time"] == ["2026-12-27"]
    assert calls == [fetcher._OPENMETEO_WEATHER_MIRROR_URL]


def test_openmeteo_primary_success_does_not_call_mirror(monkeypatch):
    import src.ecology_fetcher as fetcher
    monkeypatch.setattr(fetcher, "_WEATHER_MIRROR_UNTIL", 0.0)
    calls = []

    def fake_get(url, _params, timeout=0):
        calls.append(url)
        return {"current": {"temperature_2m": -2.0}}

    monkeypatch.setattr(fetcher, "_get_with_retry", fake_get)
    assert fetcher._get_weather_with_mirror({})["current"]["temperature_2m"] == -2.0
    assert calls == [fetcher._OPENMETEO_WEATHER_URL]
