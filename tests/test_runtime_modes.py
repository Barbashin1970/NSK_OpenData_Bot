"""LIVE/DEMO resource and network boundaries (RAILWAY-COST, phase B)."""

import asyncio

import pytest

import src.runtime as runtime


def test_live_is_default_and_demo_is_case_insensitive(monkeypatch):
    monkeypatch.delenv("APP_MODE", raising=False)
    assert runtime.app_mode() == "LIVE"
    assert runtime.automatic_refresh_enabled() is True
    monkeypatch.setenv("APP_MODE", "demo")
    assert runtime.app_mode() == "DEMO"
    assert runtime.automatic_refresh_enabled() is False


def test_version_reports_actual_mode(monkeypatch):
    from src.api import api_version
    monkeypatch.setenv("APP_MODE", "DEMO")
    assert api_version()["app_mode"] == "DEMO"


def test_unknown_mode_fails(monkeypatch):
    monkeypatch.setenv("APP_MODE", "test")
    with pytest.raises(ValueError, match="APP_MODE"):
        runtime.app_mode()


def test_demo_does_not_start_background_tasks(monkeypatch):
    import src.api as api
    monkeypatch.setenv("APP_MODE", "DEMO")
    api._BACKGROUND_TASKS.clear()
    asyncio.run(api._geocode_metro_stations())
    asyncio.run(api._preload_medical())
    asyncio.run(api._start_background_preloader())
    assert not api._BACKGROUND_TASKS


def test_live_starts_existing_five_background_directions(monkeypatch):
    import src.api as api
    monkeypatch.setenv("APP_MODE", "LIVE")
    api._BACKGROUND_TASKS.clear()

    async def wait(*_args, **_kwargs):
        await asyncio.sleep(3600)

    monkeypatch.setattr("src.updater.preload_all_async", wait)
    monkeypatch.setattr("src.updater.periodic_refresh_loop", wait)
    monkeypatch.setattr("src.updater.critical_data_refresh_loop", wait)
    monkeypatch.setattr("src.updater.multi_city_refresh_loop", wait)
    monkeypatch.setattr("src.pages_dispatch.pages_dispatch_loop", wait)

    async def run():
        await api._start_background_preloader()
        assert len(api._BACKGROUND_TASKS) == 5
        await api._stop_background_tasks()
        assert not api._BACKGROUND_TASKS

    asyncio.run(run())


def test_demo_lazy_load_and_stale_refresh_do_not_call_fetch(monkeypatch):
    import src.updater as updater
    import src.stale_refresh as stale
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr(updater, "table_exists", lambda _topic: False)
    monkeypatch.setattr(updater, "refresh_topic", lambda *_args: pytest.fail("DEMO started fetch"))
    assert updater.ensure_fresh("schools") is False
    assert stale.refresh_if_stale(
        "schools",
        lambda: pytest.fail("DEMO checked stale refresh"),
        lambda: False,
        lambda: pytest.fail("DEMO started refresh"),
    ) == "disabled"


def test_demo_ecology_auto_update_is_disabled(monkeypatch):
    import src.routes.ecology as ecology_routes
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr(
        "src.ecology_cache.is_ecology_stale",
        lambda: pytest.fail("DEMO started ecology refresh"),
    )
    ecology_routes._ecology_auto_update()


def test_demo_cameras_read_cache_without_overpass(monkeypatch):
    from fastapi.testclient import TestClient
    from src.api import app
    import src.cameras_cache as cameras_cache
    import src.cameras_fetcher as cameras_fetcher
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr(cameras_cache, "is_cameras_stale", lambda: True)
    monkeypatch.setattr(cameras_cache, "query_cameras", lambda **_kw: [{"osm_id": "cached"}])
    monkeypatch.setattr(cameras_cache, "count_cameras", lambda **_kw: 1)
    monkeypatch.setattr(cameras_cache, "get_cameras_meta", lambda: {"last_updated": "2026-11-01", "total_rows": 1})
    monkeypatch.setattr(cameras_fetcher, "fetch_cameras", lambda: pytest.fail("DEMO called Overpass"))
    response = TestClient(app).get("/cameras")
    assert response.status_code == 200
    assert response.json()["rows"] == [{"osm_id": "cached"}]
    assert response.json()["cameras_meta"]["total_rows"] == 1


def test_demo_power_ask_reads_cache(monkeypatch):
    from fastapi.testclient import TestClient
    from src.api import app
    import src.routes.data as data_routes
    import src.executor as executor
    import src.power_cache as power_cache
    import src.power_scraper as power_scraper
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr(data_routes, "_log_query", lambda **_kw: None)
    monkeypatch.setattr(power_cache, "is_power_stale", lambda: True)
    monkeypatch.setattr(power_cache, "get_power_meta", lambda **_kw: {"last_scraped": "2026-11-01"})
    monkeypatch.setattr(executor, "execute_power", lambda _plan: {"rows": [], "columns": [], "count": 0})
    monkeypatch.setattr(power_scraper, "fetch_all_outages", lambda: pytest.fail("DEMO called 051"))
    response = TestClient(app).get("/ask", params={"q": "отключения электричества сейчас"})
    assert response.status_code == 200
    assert response.json()["topic"] == "power_outages"
    assert response.json()["power_meta"]["last_scraped"] == "2026-11-01"


def test_live_power_ask_keeps_ttl_refresh(monkeypatch):
    from fastapi.testclient import TestClient
    from src.api import app
    import src.routes.data as data_routes
    import src.executor as executor
    import src.power_cache as power_cache
    import src.power_scraper as power_scraper
    monkeypatch.setenv("APP_MODE", "LIVE")
    monkeypatch.setattr(data_routes, "_log_query", lambda **_kw: None)
    monkeypatch.setattr(power_cache, "is_power_stale", lambda: True)
    monkeypatch.setattr(power_cache, "get_power_meta", lambda **_kw: {"last_scraped": "now"})
    monkeypatch.setattr(executor, "execute_power", lambda _plan: {"rows": [], "columns": [], "count": 0})
    monkeypatch.setattr(power_scraper, "fetch_all_outages", lambda: [{"id": "fresh"}])
    refreshed = []
    monkeypatch.setattr(power_cache, "upsert_outages", lambda records: refreshed.extend(records) or len(records))
    response = TestClient(app).get("/ask", params={"q": "отключения электричества сейчас"})
    assert response.status_code == 200
    assert refreshed == [{"id": "fresh"}]
    assert response.json()["power_meta"]["last_scraped"] == "now"


def test_demo_traffic_index_uses_only_cached_weather(monkeypatch):
    import src.traffic_index as traffic
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr("src.ecology_cache.query_current", lambda: [])
    monkeypatch.setattr("src.ecology_cache.query_forecast", lambda **_kw: [])
    monkeypatch.setattr("src.yandex_traffic.fetch_yandex_traffic", lambda: pytest.fail("DEMO called Yandex"))
    result = traffic.get_traffic_index_with_weather()
    assert "yandex_traffic" not in result
    assert result["weather_used"] == {}


def test_demo_manual_power_update_still_works(monkeypatch):
    import src.power_cache as power_cache
    import src.power_scraper as power_scraper
    import src.routes.data as data_routes
    monkeypatch.setenv("APP_MODE", "DEMO")
    monkeypatch.setattr(power_scraper, "fetch_all_outages", lambda: [{"id": "new"}])
    monkeypatch.setattr(power_cache, "upsert_outages", lambda records: len(records))
    monkeypatch.setattr(power_cache, "get_power_meta", lambda: {"active_houses": 1, "planned_houses": 0, "last_scraped": "now"})
    result = data_routes.post_power_update()
    assert result["success"] is True
    assert result["records_loaded"] == 1
