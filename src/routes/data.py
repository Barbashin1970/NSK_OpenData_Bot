"""Core data endpoints: /ask, /topics, /update, /power/update."""

import logging
import re as _re
import threading

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse

from ..city_config import (
    get_city_name, get_city_slug, get_districts,
    get_feature, get_opendata_base_url,
)
from ..registry import load_registry
from ..router import route, best_topic
from ..planner import make_plan, INFO_PATTERNS, DISTRICTS_PATTERNS
from ..executor import execute_plan
from ..fetcher import load_meta, is_stale
from ..cache import get_table_info, table_exists
from ..query_log import log_query as _log_query

log = logging.getLogger(__name__)

router = APIRouter()

# Мьютекс для предотвращения одновременного scrape+write в DuckDB
# (3 параллельных запроса из фронта все вызывают is_power_stale → upsert)
_power_update_lock = threading.Lock()

# Демо-копия на GitHub Pages (scripts/dlya_pages.py) раз в час снимает ~190 адресов /ask
# с этой подписью. Это не запросы людей: в журнал запросов и его статистику они не пишутся
# (иначе ~4 500 служебных строк в сутки; docs/PAGES-DEMO-RAZBOR.md, Р-10).
SNAPSHOT_UA = "SIMA-pages-snapshot/"


def _is_snapshot(request: Request) -> bool:
    return request.headers.get("user-agent", "").startswith(SNAPSHOT_UA)


def _no_log(**_kw) -> None:
    return None


# ── Метро-подсказки для транзитных маршрутов ──────────────────────────────────
_METRO_DISTRICT_ENTRY: dict[str, tuple[str, str]] = {
    "Заельцовский":    ("Заельцовская", "1"),
    "Калининский":     ("Гагаринская", "1"),
    "Октябрьский":     ("Площадь Маркса", "1"),
    "Дзержинский":     ("Золотая нива", "2"),
    "Железнодорожный": ("Площадь Гарина-Михайловского", "2"),
}
_METRO_NO_SERVICE = frozenset({"Советский", "Кировский", "Ленинский", "Первомайский", "Кольцово"})


def _metro_route_hint(from_d: str, to_d: str) -> dict:
    """Подсказка маршрута на метро между двумя районами НСК."""
    def _base(d: str) -> str:
        return d.replace(" район", "").strip()

    fb, tb = _base(from_d), _base(to_d)

    if fb in _METRO_NO_SERVICE:
        return {"available": False, "reason": f"{fb} район — станций метро нет"}
    if tb in _METRO_NO_SERVICE:
        return {"available": False, "reason": f"{tb} район — станций метро нет"}

    is_from_central = (fb == "Центральный")
    is_to_central   = (tb == "Центральный")

    if not is_from_central and fb not in _METRO_DISTRICT_ENTRY:
        return {"available": False}
    if not is_to_central and tb not in _METRO_DISTRICT_ENTRY:
        return {"available": False}

    if is_to_central:
        to_station, to_line = None, None
    else:
        to_station, to_line = _METRO_DISTRICT_ENTRY[tb]

    if is_from_central:
        target = to_line or "1"
        from_station = "Площадь Ленина" if target == "1" else "Сибирская"
        from_line    = target
    else:
        from_station, from_line = _METRO_DISTRICT_ENTRY[fb]

    if is_to_central:
        to_station = "Площадь Ленина" if from_line == "1" else "Сибирская"
        to_line    = from_line

    transfer = (from_line != to_line)
    result: dict = {
        "available":    True,
        "from_station": from_station,
        "from_line":    from_line,
        "to_station":   to_station,
        "to_line":      to_line,
        "transfer":     transfer,
    }
    if transfer:
        if from_line == "1":
            result["transfer_exit"]  = "Площадь Ленина"
            result["transfer_enter"] = "Сибирская"
        else:
            result["transfer_exit"]  = "Сибирская"
            result["transfer_enter"] = "Площадь Ленина"
    return result


def _handle_osm_topic(q: str, topic: str, route_result, plan, with_coords: bool) -> dict:
    """OSM-фоллбек для городов без CSV: lazy-load + query из osm_universal."""
    from ..osm_universal import (
        OSM_TOPICS, fetch_osm_topic, upsert_osm_topic,
        query_osm_topic, group_osm_topic, count_osm_topic,
        is_osm_topic_stale, get_osm_meta, osm_topic_available,
    )
    from ..city_config import get_city_profile, get_db_path
    from ..stale_refresh import refresh_if_stale

    cfg = OSM_TOPICS[topic]

    # Устарело — ответ сразу из кэша, обновление через Overpass в фоне; данных нет — качаем
    # в запросе (BEKLOG № 12, docs/OSM-OBNOVLENIE-RAZBOR.md). Город и база — на момент запроса.
    profile = get_city_profile()
    db_path = get_db_path()

    def _refresh() -> int:
        bb = profile["city"]["bbox"]
        def _fmt(v: float) -> str:
            s = f"{v:.10f}".rstrip("0")
            if "." not in s:
                return s + ".00"
            ip, dp = s.split(".")
            if len(dp) < 2:
                dp = dp.ljust(2, "0")
            return f"{ip}.{dp}"
        bbox_str = f"({_fmt(bb['lat_min'])},{_fmt(bb['lon_min'])},{_fmt(bb['lat_max'])},{_fmt(bb['lon_max'])})"

        from ..district_classifier import _load_boundaries
        boundaries = None
        try:
            boundaries = _load_boundaries()
        except Exception:
            pass

        eco_stations = profile.get("ecology_stations", [])
        rows = fetch_osm_topic(topic, bbox_str, bb, boundaries, eco_stations)
        return upsert_osm_topic(topic, rows, db_path=db_path) if rows else 0

    refresh_if_stale(f"{db_path}:{topic}",
                     lambda: is_osm_topic_stale(topic, db_path),
                     lambda: osm_topic_available(topic, db_path),
                     _refresh)

    op = plan.operation
    meta = get_osm_meta(topic)
    district = plan.district
    _source = {
        "last_updated": str(meta.get("last_updated") or ""),
        "total_rows": meta.get("total_rows", 0),
        "source": "OpenStreetMap · Overpass API · ODbL",
    }

    if op == "COUNT":
        total = count_osm_topic(topic, district_filter=district)
        return {
            "query": q, "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": "COUNT",
            "count": total,
            "rows": [], "columns": [],
            "osm_meta": _source,
        }
    elif op == "GROUP":
        rows = group_osm_topic(topic)
        return {
            "query": q, "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": "GROUP",
            "rows": rows,
            "columns": ["район", "количество"],
            "count": sum(r.get("количество", 0) for r in rows),
            "osm_meta": _source,
        }
    else:  # FILTER / TOP_N
        lim = plan.limit or 20
        off = plan.offset or 0
        rows, total = query_osm_topic(topic, limit=lim, offset=off, district_filter=district)
        return {
            "query": q, "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": "FILTER",
            "district": district or "",
            "sub_district": plan.sub_district,
            "count": total,
            "rows": rows,
            "columns": cfg["display_cols"] + ["_lat", "_lon"],
            "coords_enriched": True,
            "coords_source": "OpenStreetMap (предзагружены)",
            "osm_meta": _source,
        }


@router.get(
    "/topics",
    tags=["Данные"],
    summary="Список доступных тем",
    response_description="Массив `topics` с метаданными и состоянием кэша каждой темы",
)
def get_topics() -> dict:
    """
    Возвращает все поддерживаемые темы открытых данных с информацией о состоянии кэша.

    ### Поля каждой темы

    | Поле | Тип | Описание |
    |---|---|---|
    | `id` | string | Идентификатор для `POST /update?topic=<id>` |
    | `name` | string | Русское название |
    | `description` | string | Краткое описание набора данных |
    | `rows` | int or null | Число строк в кэше (`null` — данные не загружены) |
    | `last_updated` | string or null | Дата последней загрузки (ISO 8601) |
    | `stale` | bool | `true` если TTL истёк и рекомендуется обновление |
    | `passport_url` | string | Паспорт набора на opendata.novo-sibirsk.ru |

    Для обновления данных используйте `POST /update?topic=<id>` или `bot update --all` в CLI.
    """
    from ..city_config import get_feature as _gf

    result = []

    if _gf("opendata_csv_enabled", False):
        # CSV-темы (только для городов с порталом opendata)
        registry = load_registry()
        meta = load_meta()
        for tid, ds in registry.items():
            m = meta.get(tid, {})
            result.append({
                "id": tid,
                "name": ds.get("name"),
                "description": ds.get("description"),
                "rows": m.get("rows"),
                "last_updated": m.get("last_updated"),
                "stale": is_stale(tid, ds.get("ttl_hours", 24)),
                "passport_url": ds.get("passport_url"),
                "source": "csv",
            })
    else:
        # OSM-темы (для городов без CSV)
        from ..osm_universal import OSM_TOPICS, get_osm_meta, is_osm_topic_stale

        _OSM_NAMES = {
            "schools": "Школы",
            "kindergartens": "Детские сады",
            "pharmacies": "Аптеки",
            "stops": "Остановки транспорта",
            "libraries": "Библиотеки",
            "culture": "Культура",
            "parks": "Парки",
            "sport_grounds": "Спортивные площадки",
            "parking": "Парковки",
            "sport_orgs": "Спортивные организации",
        }
        for tid, cfg in OSM_TOPICS.items():
            meta = get_osm_meta(tid)
            rows = meta.get("total_rows", 0)
            result.append({
                "id": tid,
                "name": _OSM_NAMES.get(tid, cfg.get("type_label", tid)),
                "description": f"Данные OpenStreetMap · {cfg.get('type_label', '')}",
                "rows": rows if rows else None,
                "last_updated": str(meta.get("last_updated") or "") or None,
                "stale": is_osm_topic_stale(tid),
                "passport_url": "",
                "source": "osm",
            })

    return {"topics": result}


@router.get(
    "/ask",
    tags=["Запросы"],
    summary="Задать вопрос на русском языке",
    response_description="Результат: operation, rows, count + метаданные темы и кэша",
    responses={
        200: {
            "content": {
                "application/json": {
                    "examples": {
                        "count": {
                            "summary": "COUNT — «сколько школ»",
                            "value": {
                                "query": "сколько школ",
                                "topic": "schools",
                                "topic_name": "Школы",
                                "confidence": 0.857,
                                "operation": "COUNT",
                                "district": None,
                                "street": None,
                                "count": 214,
                                "rows": [],
                                "columns": [],
                                "cache": {"last_updated": "2026-03-04T10:00:00", "rows": 214},
                            },
                        },
                        "group": {
                            "summary": "GROUP — «парковки по районам»",
                            "value": {
                                "query": "парковки по районам",
                                "topic": "parking",
                                "topic_name": "Парковки",
                                "confidence": 0.75,
                                "operation": "GROUP",
                                "district": None,
                                "count": 2360,
                                "rows": [
                                    {"район": "Центральный район", "количество": 456},
                                    {"район": "Советский район", "количество": 312},
                                ],
                                "columns": ["район", "количество"],
                            },
                        },
                        "filter": {
                            "summary": "FILTER — «библиотеки для детей»",
                            "value": {
                                "query": "библиотеки для детей",
                                "topic": "libraries",
                                "operation": "FILTER",
                                "extra_filters": {"audience": "children"},
                                "count": 7,
                                "rows": [{"BiblName": "Детская библиотека № 1", "AdrDistr": "Ленинский район"}],
                                "columns": ["BiblName", "AdrDistr", "AdrStreet", "AdrDom", "Phone", "Site"],
                            },
                        },
                        "power": {
                            "summary": "POWER_STATUS — «отключения электричества сейчас»",
                            "value": {
                                "query": "отключения электричества сейчас",
                                "topic": "power_outages",
                                "topic_name": "Отключения электроснабжения",
                                "operation": "POWER_STATUS",
                                "district": None,
                                "count": 2,
                                "rows": [
                                    {"utility": "Электроснабжение", "group_type": "active",
                                     "district": "Ленинский район", "houses": "14",
                                     "scraped_at": "2026-03-04T09:30:00"},
                                ],
                                "columns": ["utility", "group_type", "district", "houses", "scraped_at"],
                                "power_meta": {"last_scraped": "2026-03-04T09:30:00", "active_houses": 14},
                            },
                        },
                    }
                }
            }
        }
    },
)
def get_ask(
    request: Request,
    q: str = Query(
        ...,
        description=(
            "Вопрос на русском языке. Примеры:\n"
            "- `сколько парковок по районам`\n"
            "- `школы в Советском районе`\n"
            "- `топ-5 аптек в центре`\n"
            "- `отключения электричества сейчас`\n"
            "- `плановые отключения света на неделю`\n"
            "- `библиотеки для детей`\n"
            "- `детские спортивные организации по районам`"
        ),
        examples={"default": {"summary": "Группировка по районам", "value": "сколько парковок по районам"}},
        min_length=2,
    ),
    with_coords: bool = Query(
        False,
        description=(
            "Обогатить строки результата координатами (_lat, _lon) через 2GIS Geocoder. "
            "Работает только для операций FILTER и TOP_N с адресными данными. "
            "Требует настроенный 2GIS API ключ; без ключа строки возвращаются без изменений."
        ),
    ),
    offset: int = Query(
        0, ge=0,
        description="Смещение строк для пагинации (0-based). Используется с операцией FILTER.",
    ),
    page_size: int = Query(
        20, ge=1, le=200,
        description="Размер страницы для операции FILTER (по умолчанию 20, макс. 200).",
    ),
) -> dict:
    """
    Основной endpoint. Принимает запрос на русском языке, автоматически определяет
    тему и тип операции, возвращает структурированный результат.

    ### Как работает

    1. **Маршрутизация** — определяет тему по ключевым словам (`router.py`)
    2. **Планирование** — определяет операцию COUNT / GROUP / TOP_N / FILTER / POWER_* (`planner.py`)
    3. **Выполнение** — SQL к DuckDB или скрапинг `051.novo-sibirsk.ru` (`executor.py`)

    ### Поля ответа

    | Поле | Тип | Описание |
    |---|---|---|
    | `query` | string | Исходный запрос |
    | `topic` | string | ID темы (`parking`, `schools`, `power_outages`, …) |
    | `topic_name` | string | Русское название темы |
    | `confidence` | float | Уверенность маршрутизатора (0–1) |
    | `operation` | string | COUNT / GROUP / TOP_N / FILTER / POWER_* |
    | `district` | string or null | Распознанный район (если указан в запросе) |
    | `street` | string or null | Распознанная улица (если указана) |
    | `extra_filters` | object | Доп. фильтры (`audience: children/adults`) |
    | `rows` | array | Строки результата |
    | `columns` | array | Названия колонок |
    | `count` | int | Общее число совпадений (без учёта лимита) |
    | `cache` | object | `last_updated` и `rows` — состояние кэша |

    ### Особые случаи

    - Если тема не определена → поле `error` + список `available_topics`
    - Если данные не загружены → `error` с инструкцией запустить `POST /update`
    - В LIVE запросы об отключениях ЖКХ автоматически обновляют кэш при истёкшем TTL; в DEMO читают накопленный кэш
    """
    route_result = best_topic(q)

    # Determine city for logging
    from ..city_config import get_city_id as _get_city_id
    _city_id = _get_city_id()
    # снимок демо-копии для GitHub Pages — не запрос человека: в журнал не пишется
    _log = _no_log if _is_snapshot(request) else _log_query

    if not route_result:
        q_lower = q.lower()
        if DISTRICTS_PATTERNS.search(q_lower):
            from ..router import DISTRICTS
            _log(query=q, operation="DISTRICTS", city_id=_city_id)
            return {
                "query": q,
                "operation": "DISTRICTS",
                "rows": list(DISTRICTS.keys()),
                "count": len(DISTRICTS),
            }
        if INFO_PATTERNS.search(q_lower):
            registry = load_registry()
            topics_list = [
                {"id": tid, "name": ds.get("name"), "description": ds.get("description")}
                for tid, ds in registry.items()
            ]
            _log(query=q, operation="INFO", city_id=_city_id)
            return {"query": q, "operation": "INFO", "topics": topics_list}
        log.info("UNKNOWN_QUERY: %s", q)
        _log(query=q, operation="UNKNOWN", city_id=_city_id)
        return {
            "query": q,
            "operation": "UNKNOWN",
        }

    topic = route_result.topic
    plan = make_plan(q, topic)
    plan.offset = offset
    if page_size != 20 or plan.limit is None:
        plan.limit = page_size

    # ── Логирование запроса ────────────────────────────────────────────────────
    _log(
        query=q,
        topic=topic,
        topic_name=route_result.name,
        confidence=route_result.confidence,
        operation=plan.operation,
        district=plan.district,
        sub_district=plan.sub_district,
        street=plan.street,
        extra_filters=plan.extra_filters or None,
        matched_keywords=route_result.matched_keywords,
        utility_type=route_result.utility_type,
        city_id=_city_id,
    )

    # ── Строительство ─────────────────────────────────────────────────────────
    if topic == "construction":
        from ..executor import execute_construction
        from ..construction_opendata import get_construction_meta, permits_available
        from ..city_config import get_feature as _get_feature

        if not _get_feature("has_construction"):
            return JSONResponse(
                status_code=404,
                content={
                    "error": f"Данные о строительстве недоступны для текущего города",
                    "topic": "construction",
                },
            )

        if not permits_available():
            log.info("Lazy load: construction_permits/commissioned не загружены, подгружаю")
            from ..updater import ensure_fresh
            ensure_fresh("construction_permits")
            ensure_fresh("construction_commissioned")

        if not permits_available():
            return JSONResponse(
                status_code=503,
                content={
                    "error": "Данные о строительстве не загружены",
                    "hint": "POST /update?topic=construction_permits и POST /update?topic=construction_commissioned",
                },
            )

        result = execute_construction(plan)

        if with_coords and plan.operation in ("CONSTRUCTION_ACTIVE", "CONSTRUCTION_COMMISSIONED") and result.get("rows"):
            from ..geocoder import geocode_rows
            result["rows"] = geocode_rows(result["rows"])
            result["coords_enriched"] = True
            result["coords_source"] = "2GIS Geocoder (кеш + API)"

        meta = get_construction_meta()
        return {
            "query": q,
            "topic": "construction",
            "topic_name": "Строительство",
            "operation": plan.operation,
            "district": plan.district,
            "meta": {
                "permits_total": meta.get("permits_total", 0),
                "commissioned_total": meta.get("commissioned_total", 0),
                "active_total": meta.get("active_total", 0),
                "permits_updated": meta.get("permits_updated", ""),
                "commissioned_updated": meta.get("commissioned_updated", ""),
            },
            **result,
        }

    # ── Метро ─────────────────────────────────────────────────────────────────
    if topic == "metro":
        from ..executor import execute_metro
        result = execute_metro(plan)
        return {
            "query": q,
            "topic": "metro",
            "topic_name": f"{get_city_name()} метрополитен",
            "confidence": route_result.confidence,
            "operation": result.get("operation", plan.operation),
            "district": plan.district,
            **result,
        }

    # ── Аэропорт ──────────────────────────────────────────────────────────────
    if topic == "airport":
        from ..executor import execute_airport
        result = execute_airport(plan)
        return {
            "query": q,
            "topic": "airport",
            "topic_name": f"{get_feature('airport_name', 'Аэропорт')} ({get_feature('airport_iata', '')})",
            "confidence": route_result.confidence,
            "operation": result.get("operation", plan.operation),
            **result,
        }

    # ── Экология и метеорология ───────────────────────────────────────────────
    if topic == "ecology":
        from ..executor import execute_ecology
        from ..ecology_cache import (
            is_ecology_stale, get_ecology_meta, upsert_stations, upsert_measurements,
            is_forecast_stale, upsert_forecast,
        )
        from ..ecology_fetcher import fetch_all_ecology, fetch_all_forecast

        from ..runtime import automatic_refresh_enabled
        if automatic_refresh_enabled():
            if is_ecology_stale():
                upsert_stations()
                upsert_measurements(fetch_all_ecology())

            if is_forecast_stale():
                upsert_forecast(fetch_all_forecast())

        result = execute_ecology(plan)
        meta = get_ecology_meta()
        if plan.operation == "ECO_STATUS":
            from ..ecology_cache import life_index_inputs, query_risks
            result["risks"] = query_risks(district_filter=plan.district)
            # входы индексов жизни — как у /ecology/status; без них ответ «качество воздуха»
            # считал индексы без гололёда и со снегопадом 0 (сверка с РАГРАФ 18.11)
            result.update(life_index_inputs(plan.district))
        return {
            "query": q,
            "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": plan.operation,
            "district": plan.district,
            "sub_district": plan.sub_district,
            "ecology_meta": {k: str(v) if not isinstance(v, (int, float, str, bool, type(None))) else v
                             for k, v in meta.items()},
            **result,
        }

    # ── Отключения ЖКХ ───────────────────────────────────────────────────────
    if topic == "power_outages":
        from ..executor import execute_power
        from ..power_cache import is_power_stale, get_power_meta, upsert_outages
        from ..power_scraper import fetch_all_outages

        from ..runtime import automatic_refresh_enabled
        if automatic_refresh_enabled() and is_power_stale():
            try:
                upsert_outages(fetch_all_outages())
            except Exception as e:
                logging.getLogger(__name__).error("Power outages fetch failed: %s", e, exc_info=True)

        try:
            result = execute_power(plan)
        except Exception as e:
            logging.getLogger(__name__).error("execute_power failed: %s", e, exc_info=True)
            result = {"rows": [], "columns": [], "count": 0}
        _raw = plan.extra_filters.get("utility", None)
        _uf = "электроснабж" if _raw is None else (_raw or None)
        try:
            meta = get_power_meta(utility_filter=_uf, district_filter=plan.district)
        except Exception:
            meta = {}
        return {
            "query": q,
            "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": plan.operation,
            "district": plan.district,
            "sub_district": plan.sub_district,
            "power_meta": {k: str(v) if not isinstance(v, (int, float, str, bool, type(None))) else v
                           for k, v in meta.items()},
            **result,
        }

    # ── Индекс дорожной нагрузки ──────────────────────────────────────────────
    if topic == "traffic_index":
        from ..traffic_index import get_traffic_index_with_weather
        ti = get_traffic_index_with_weather()
        return {
            "query":      q,
            "topic":      "traffic_index",
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation":  "TRAFFIC_INDEX",
            **ti,
        }

    # ── Маршруты общественного транспорта (из кэша остановок) ────────────────
    if topic == "transit":
        from ..cache import _get_conn
        from ..city_config import get_district_coords as _get_dc, get_feature as _gf

        from_district = plan.extra_filters.get("from_district") or ""
        to_district   = plan.extra_filters.get("to_district") or ""

        # Определяем таблицу и колонки: CSV (topic_stops) или OSM (topic_osm_stops)
        conn = _get_conn()
        try:
            def _tbl_exists(tbl: str) -> bool:
                r = conn.execute(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [tbl]
                ).fetchone()
                return bool(r and r[0] > 0)

            use_csv = _tbl_exists("topic_stops")
            use_osm = _tbl_exists("topic_osm_stops")

            if not use_csv and not use_osm:
                return {
                    "query": q, "topic": "transit", "topic_name": route_result.name,
                    "confidence": round(route_result.confidence, 3),
                    "operation": "TRANSIT_ROUTE",
                    "error": "Данные об остановках не загружены",
                    "hint": "POST /update?topic=stops",
                    "connections": [],
                }

            # Предпочитаем CSV если есть (больше данных о маршрутах), иначе OSM
            if use_csv:
                _tbl = "topic_stops"
                _name_col, _dist_col, _route_col = "OstName", "AdrDistr", "Marshryt"
            else:
                _tbl = "topic_osm_stops"
                _name_col, _dist_col, _route_col = "name", "district", "routes"

            def _split_routes(marshryt: str) -> list[str]:
                if not marshryt:
                    return []
                return _re.findall(r"\b\d+[а-яёa-z]?\b", marshryt)

            def _get_route_stops(kw: str) -> dict[str, list[str]]:
                if not kw:
                    return {}
                rows = conn.execute(
                    f"SELECT {_name_col}, {_route_col} FROM {_tbl} "
                    f"WHERE {_dist_col} ILIKE ? AND {_route_col} IS NOT NULL AND {_route_col} != ''",
                    [f"%{kw.split()[0]}%"],
                ).fetchall()
                result: dict[str, list[str]] = {}
                for stop_name, marshryt in rows:
                    for route in _split_routes(marshryt or ""):
                        if route not in result:
                            result[route] = []
                        if stop_name and stop_name not in result[route]:
                            result[route].append(stop_name)
                return result

            from_routes = _get_route_stops(from_district)
            to_routes   = _get_route_stops(to_district)
            common = sorted(set(from_routes) & set(to_routes))
            connections = [
                {"route": r, "from_stops": from_routes[r][:3], "to_stops": to_routes[r][:3]}
                for r in common[:20]
            ]

            _dc = _get_dc()
            from_coords = _dc.get(from_district)
            to_coords   = _dc.get(to_district)
            hint = None
            if from_coords and to_coords:
                hint = (
                    f"https://2gis.ru/{get_city_slug()}/routeSearch/rsType/publictransport/"
                    f"from/{from_coords[0]},{from_coords[1]}/to/{to_coords[0]},{to_coords[1]}"
                )

            # Метро-подсказка только для городов с метро
            metro_hint = None
            if _gf("has_metro", False):
                metro_hint = _metro_route_hint(from_district, to_district)

            _src_label = "OSM · Overpass API" if not use_csv else (get_opendata_base_url() or "opendata")
            _opendata_url = get_opendata_base_url() or "opendata"
            return {
                "query": q, "topic": "transit", "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "TRANSIT_ROUTE",
                "from": from_district, "to": to_district,
                "common_routes_count": len(common),
                "connections": connections,
                "metro_route": metro_hint,
                "hint": hint,
                "notice": (
                    f"⚠️ Данные о маршрутах взяты из открытых данных {get_city_name('genitive')} "
                    f"({_src_label}) и могут быть неполными или устаревшими. "
                    "Для построения точного маршрута воспользуйтесь приложением 2ГИС или Яндекс.Транспорт."
                ),
                "source": f"{_src_label} · остановки наземного транспорта",
            }
        except Exception as e:
            log.error(f"Ошибка /ask transit: {e}")
            return {"query": q, "topic": "transit", "error": str(e), "connections": []}
        finally:
            conn.close()

    # ── Камеры фиксации нарушений ПДД (OSM Overpass) ─────────────────────────
    if topic == "cameras":
        from ..cameras_cache import (
            query_cameras, count_cameras, get_cameras_meta,
            upsert_cameras, is_cameras_stale,
        )
        from ..cameras_fetcher import fetch_cameras
        from ..stale_refresh import refresh_if_stale
        from ..city_config import get_city_id as _cur_city

        _city = _cur_city()

        def _refresh_cameras() -> int:
            fetched = fetch_cameras()
            if not fetched or _cur_city() != _city:     # город сменился, пока качали, — не писать
                return 0
            return upsert_cameras(fetched)

        # BEKLOG № 12: устаревшие камеры — ответ сразу, обновление в фоне
        refresh_if_stale(f"{_city}:cameras", is_cameras_stale,
                         lambda: (get_cameras_meta().get("total_rows") or 0) > 0, _refresh_cameras)

        op = plan.operation
        meta = get_cameras_meta()
        district = plan.district
        total = count_cameras(district_filter=district)

        if op == "COUNT":
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "COUNT",
                "count": total,
                "rows": [],
                "columns": [],
                "cameras_meta": {
                    "last_updated": str(meta.get("last_updated") or ""),
                    "total_rows": meta.get("total_rows", 0),
                    "source": "OpenStreetMap · Overpass API",
                },
            }
        else:
            lim = plan.limit or 20
            off = plan.offset or 0
            rows = query_cameras(limit=lim, offset=off, district_filter=district)
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "FILTER",
                "district": district or "",
                "count": total,
                "rows": rows,
                "columns": ["osm_id", "_lat", "_lon", "maxspeed", "name", "direction", "ref", "district"],
                "coords_enriched": True,
                "coords_source": "OpenStreetMap (предзагружены)",
                "cameras_meta": {
                    "last_updated": str(meta.get("last_updated") or ""),
                    "total_rows": meta.get("total_rows", 0),
                    "source": "OpenStreetMap · Overpass API",
                },
            }

    # ── Медицинские учреждения (OSM Overpass, TTL 72ч) ────────────────────────
    if topic == "medical":
        from ..medical_cache import (
            query_medical, count_medical, group_by_district as _medical_group,
            get_medical_meta, upsert_medical, is_medical_stale,
        )
        from ..medical_fetcher import fetch_medical
        from ..stale_refresh import refresh_if_stale
        from ..city_config import get_city_id as _cur_city

        _city = _cur_city()

        def _refresh_medical() -> int:
            fetched = fetch_medical()
            if not fetched or _cur_city() != _city:     # город сменился, пока качали, — не писать
                return 0
            return upsert_medical(fetched)

        # BEKLOG № 12: устаревшие медучреждения — ответ сразу, обновление в фоне
        refresh_if_stale(f"{_city}:medical", is_medical_stale,
                         lambda: (get_medical_meta().get("total_rows") or 0) > 0, _refresh_medical)

        op = plan.operation
        meta = get_medical_meta()
        district = plan.district
        facility_type = plan.extra_filters.get("facility_type", "") or None
        emergency_only = plan.extra_filters.get("emergency_only", "") == "1"

        _medical_source = {
            "last_updated": str(meta.get("last_updated") or ""),
            "total_rows": meta.get("total_rows", 0),
            "source": "OpenStreetMap · Overpass API · ODbL",
            "ttl_hours": 72,
        }

        if op == "MEDICAL_COUNT":
            total = count_medical(
                district_filter=district,
                facility_type=facility_type,
                emergency_only=emergency_only,
            )
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "COUNT",
                "count": total,
                "rows": [],
                "columns": [],
                "medical_meta": _medical_source,
            }
        elif op == "MEDICAL_GROUP":
            rows = _medical_group()
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "GROUP",
                "rows": rows,
                "columns": ["район", "количество", "больниц", "поликлиник"],
                "count": sum(r.get("количество", 0) for r in rows),
                "medical_meta": _medical_source,
            }
        else:  # MEDICAL_LIST (FILTER)
            lim = plan.limit or 20
            off = plan.offset or 0
            rows = query_medical(
                limit=lim,
                offset=off,
                district_filter=district,
                facility_type=facility_type,
                emergency_only=emergency_only,
            )
            total = count_medical(
                district_filter=district,
                facility_type=facility_type,
                emergency_only=emergency_only,
            )
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "FILTER",
                "district": district or "",
                "count": total,
                "rows": rows,
                "columns": ["name", "type_label", "emergency", "address",
                            "phone", "district", "_lat", "_lon"],
                "coords_enriched": True,
                "coords_source": "OpenStreetMap (предзагружены)",
                "medical_meta": _medical_source,
            }

    # ── Тепловые источники (статический GeoJSON) ──────────────────────────────
    if topic == "heat_sources":
        from ..heat_sources import (
            query_heat_sources,
            count_heat_sources,
            get_heat_metadata,
            TABLE_COLUMNS,
        )

        extra = plan.extra_filters or {}
        operator_group = extra.get("operator_group", "")
        pilot_only = extra.get("pilot_only", False)

        rows = query_heat_sources(operator_group=operator_group, pilot_only=pilot_only)
        total = len(rows)

        if plan.operation == "COUNT":
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "COUNT",
                "count": total,
                "rows": [],
                "columns": [],
            }

        heat_meta = get_heat_metadata()
        return {
            "query": q,
            "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": "FILTER",
            "count": total,
            "district": plan.district,
            "sub_district": plan.sub_district,
            "rows": rows,
            "columns": TABLE_COLUMNS,
            "coords_enriched": True,
            "coords_source": "GeoJSON (статические координаты)",
            "_skipDistBar": True,
            "_heatMeta": {
                "note": heat_meta.get("note", ""),
                "insights": heat_meta.get("insights", []),
                "eco_comparison": heat_meta.get("eco_comparison", None),
            },
        }

    # ── Выбросы в атмосферу 2-ТП Воздух (статический JSON) ──────────────────
    if topic == "emissions":
        from ..emissions import query_emissions, get_emissions_meta, TABLE_COLUMNS as EMIT_COLS

        extra = plan.extra_filters or {}
        top_n = plan.limit if plan.operation == "TOP_N" else 0
        rows = query_emissions(top_n=top_n)
        meta = get_emissions_meta()
        total = len(rows)

        if plan.operation == "COUNT":
            return {
                "query": q,
                "topic": topic,
                "topic_name": route_result.name,
                "confidence": round(route_result.confidence, 3),
                "operation": "COUNT",
                "count": total,
                "rows": [],
                "columns": [],
            }

        return {
            "query": q,
            "topic": topic,
            "topic_name": route_result.name,
            "confidence": round(route_result.confidence, 3),
            "operation": "FILTER",
            "count": total,
            "rows": rows,
            "columns": EMIT_COLS,
            "coords_enriched": True,
            "coords_source": f"2-ТП Воздух {meta.get('year', 2024)} (центроиды МО)",
            "_skipDistBar": True,
            "_emissionsView": True,
            "meta": meta,
        }

    # ── Стандартные темы opendata ─────────────────────────────────────────────
    # Для городов без CSV пробуем OSM-фоллбек
    if not get_feature("opendata_csv_enabled", False):
        from ..osm_universal import OSM_TOPICS, osm_topic_available, is_osm_topic_stale
        if topic in OSM_TOPICS:
            return _handle_osm_topic(q, topic, route_result, plan, with_coords)
        return {
            "query": q,
            "topic": topic,
            "error": (
                f"Данные по теме «{topic}» недоступны для {get_city_name(case='genitive')}: "
                "портал открытых данных этого города не подключён."
            ),
        }

    if not table_exists(topic):
        log.info(f"Lazy load: тема '{topic}' не загружена, начинаю подгрузку")
        from ..updater import ensure_fresh
        if not ensure_fresh(topic):
            return {
                "query": q,
                "topic": topic,
                "error": "Не удалось загрузить данные. Проверьте доступность opendata.novo-sibirsk.ru",
            }

    result = execute_plan(plan)

    # ── Геокодирование (опционально) ──────────────────────────────────────────
    if with_coords and plan.operation in ("FILTER", "TOP_N", "CONSTRUCTION_ACTIVE", "CONSTRUCTION_COMMISSIONED") and result.get("rows"):
        from ..geocoder import geocode_rows
        result["rows"] = geocode_rows(result["rows"])
        result["coords_enriched"] = True
        result["coords_source"] = "2GIS Geocoder (кеш + API)"

    cache_info = load_meta().get(topic, {})
    cache_info.update(get_table_info(topic))

    return {
        "query": q,
        "topic": topic,
        "topic_name": route_result.name,
        "confidence": round(route_result.confidence, 3),
        "operation": plan.operation,
        "district": plan.district,
        "sub_district": plan.sub_district,
        "street": plan.street,
        "extra_filters": plan.extra_filters,
        "cache": {
            "last_updated": cache_info.get("last_updated"),
            "rows": cache_info.get("rows"),
        },
        **result,
    }


# ── Update & Power update ────────────────────────────────────────────────────

@router.post(
    "/update",
    tags=["Управление"],
    summary="Обновить данные из источника",
    response_description="Статус обновления по каждой теме: `rows` и `success`",
    responses={
        200: {
            "content": {
                "application/json": {
                    "example": {
                        "updated": {
                            "parking": {"rows": 2360, "success": True},
                            "schools": {"rows": 214, "success": True},
                            "pharmacies": {"rows": 27, "success": True},
                        }
                    }
                }
            }
        }
    },
)
def post_update(
    topic: str | None = Query(
        None,
        description=(
            "ID темы для обновления. Если не указан — обновляются все 10 тем (~1–2 мин).\n\n"
            "Доступные ID: `parking`, `stops`, `schools`, `kindergartens`, "
            "`libraries`, `pharmacies`, `sport_grounds`, `sport_orgs`, `culture`, "
            "`construction_permits`, `construction_commissioned`"
        ),
        examples={"default": {"summary": "Конкретная тема", "value": "parking"}},
    ),
) -> dict:
    """
    Загружает или обновляет данные с [opendata.novo-sibirsk.ru](http://opendata.novo-sibirsk.ru).

    - **Без `topic`** — обновляет все 12 тем (~1–2 минуты, ~4 МБ)
    - **С `topic`** — обновляет только указанную тему (несколько секунд)

    Данные сохраняются в локальный DuckDB-кэш (`DATA/cache.db`).
    TTL по умолчанию — 24 часа.
    """
    from ..cli import _do_update
    from ..registry import list_topics

    topics_to_update = [topic] if topic else list_topics()
    results = {}
    for t in topics_to_update:
        rows = _do_update(t)
        results[t] = {"rows": rows, "success": rows > 0}

    return {"updated": results}


@router.get(
    "/power/meta",
    tags=["Данные"],
    summary="Метаданные отключений ЖКХ (свежесть, кол-во записей)",
)
def get_power_meta_endpoint() -> dict:
    """Лёгкий read-only эндпоинт для проверки свежести данных ЖКХ."""
    from ..power_cache import is_power_stale, get_power_meta as _gpm
    try:
        meta = _gpm()
    except Exception:
        meta = {}
    meta["stale"] = is_power_stale()
    meta["source"] = get_feature("power_outages_url", "")
    return meta


@router.get(
    "/power/forecast",
    tags=["Данные"],
    summary="Прогноз загрузки ЖКХ на 2 недели: свободные и перегруженные дни, риск аварий",
    response_description=(
        "Правило по дню недели + гипотеза ёмкости бригад + самопроверка правила "
        "на прошлых неделях (docs/ZHKH-PROGNOZ-RAZBOR.md)"
    ),
)
def get_power_forecast(
    district: str | None = Query(
        None, description="Район, как в панели служащего (по первому слову); пусто — весь город",
    ),
    cells: bool | None = Query(
        None,
        description=(
            "Отдавать ячейки «район × услуга × день». По умолчанию — только при "
            "заданном районе: по городу это 700 ячеек, табло мэру они не нужны."
        ),
    ),
) -> dict:
    """Прогноз на текущих данных СИМА (суточный архив + снимки за 30 дней).

    Ёмкость бригад — гипотеза из регламента `power_forecast_rules.yaml`
    (численности бригад в данных нет); поле `hypothesis` это проговаривает,
    поле `backtest` показывает, как правило угадывало на прошлых неделях
    (это пересчёт нынешним кодом, а не проверка выданного).

    Паспорт выпуска: `issue_id`, `issued_at` (UTC, когда этот прогноз посчитан
    впервые), `rules_version`, `history_to` (последние наблюдённые сутки — по каким
    данным посчитан). Замолчи сборщик сводки 051 — выпуски пойдут со свежим `issued_at`,
    а `history_to` останется прежним: давность данных считается от него.
    Каждый выпуск по городу сохраняется
    (`power_forecast_issues`, `power_forecast_issue_cells`); прогноз района — часть
    выпуска по городу с тем же паспортом. У ячейки без оценки (выходной, нет опорных
    дней) полей `p_planned`, `p_free`, `p_overload` нет совсем — не 0 и не строка; у ячейки
    с неоценённой ёмкостью (нет поля `capacity`) нет и `p_overload`.

    Договор с РАГРАФ (18.11.2026): регламент `sima-brigady-peregruz` раз в час читает
    `?district=Советский`. Поля `days`, `cells`, `status`, `p_free`, `p_overload`,
    `issue_id`, `issued_at`, `rules_version`, `history_to` не переименовывать
    без предупреждения (`power_forecast.RAGRAF_POLYA`).
    """
    from ..power_forecast import get_forecast
    try:
        fc = get_forecast(district=district or None)
    except Exception as e:
        # Сбой расчёта и «свободных дней нет» — разные вещи: отдаём ошибку явно
        log.error("power forecast error: %s", e)
        return {
            "operation": "POWER_FORECAST", "error": str(e), "district": district,
            "days": [], "cells": [], "free_windows": [], "overloads": [],
            "risk": [], "capacity": [], "backtest": None,
        }
    if not (cells if cells is not None else bool(district)):
        fc["cells"] = []
    return fc


@router.get(
    "/power/history",
    tags=["Данные"],
    summary="История отключений ЖКХ по дням (до 365 дней)",
    response_description="Агрегированные данные: active/planned houses по дням, районам",
)
def get_power_history(
    days: int = Query(
        30, ge=1, le=365,
        description=(
            "Количество дней истории (1–365). Суточный архив хранится 365 дней, "
            "но сбор прерывался — реальная глубина в поле `days_observed`."
        ),
    ),
    district: str | None = Query(None, description="Фильтр по району"),
    utility: str | None = Query(None, description="Фильтр по типу ресурса"),
    group_by: str = Query("day", description="Группировка: day | district"),
) -> dict:
    """История отключений ЖКХ с агрегацией по дням или районам.

    Данные накапливаются при каждом обновлении power_outages (TTL 30 мин)
    и хранятся в power_daily_archive до 365 дней.
    """
    from ..power_cache import (
        is_power_stale, upsert_outages,
        query_power_history_by_day, query_power_history_by_district,
        get_power_meta,
    )
    # Auto-update if stale (с мьютексом — только один поток обновляет)
    from ..runtime import automatic_refresh_enabled
    if automatic_refresh_enabled() and is_power_stale() and _power_update_lock.acquire(blocking=False):
        try:
            from ..power_scraper import fetch_all_outages
            upsert_outages(fetch_all_outages())
        except Exception as e:
            log.error("power history auto-update: %s", e)
        finally:
            _power_update_lock.release()

    try:
        if group_by == "district":
            rows = query_power_history_by_district(utility_filter=utility, days=days)
            columns = ["district", "active_houses", "planned_houses", "days_with_outages"]
        else:
            rows = query_power_history_by_day(
                district_filter=district, utility_filter=utility, days=days,
            )
            columns = ["day", "active_houses", "planned_houses", "active_records", "planned_records"]

        meta = get_power_meta(utility_filter=utility, district_filter=district)
        query_error = None
    except Exception as e:
        # Пустой ответ и сбой чтения — разные вещи. Без этого флага UI считал
        # ошибку отсутствием отключений и рисовал период целиком «чистым».
        log.error("power history query error: %s", e)
        rows, columns, meta = [], [], {}
        query_error = str(e)

    # Фактическая глубина периода. Считается по всему городу: день без строк
    # по конкретному району означает отсутствие отключений, а не отсутствие
    # наблюдения, поэтому знаменатель нельзя брать из отфильтрованных строк.
    try:
        from ..power_cache import query_observed_days
        observed = query_observed_days(days=days)
    except Exception as e:
        log.error("power observed days error: %s", e)
        observed = []

    return {
        "operation": "POWER_HISTORY",
        "days": days,
        "error": query_error,
        "days_observed": len(observed),
        # Список нужен фронту, чтобы отличить чистый день от провала сбора
        "observed_days": observed if group_by != "district" else [],
        "period_from": observed[0] if observed else None,
        "period_to": observed[-1] if observed else None,
        "district": district,
        "utility": utility,
        "group_by": group_by,
        "count": len(rows),
        "rows": rows,
        "columns": columns,
        "power_meta": meta,
    }


@router.get(
    "/power/efficiency",
    tags=["Данные"],
    summary="Рейтинг эффективности ремонтных бригад по районам",
    response_description="Оценки A-F по скорости устранения аварий, ночным/вечерним/выходным отключениям",
)
def get_power_efficiency(
    days: int = Query(
        30, ge=1, le=365,
        description=(
            "Период анализа (1–365). Внутридневные метрики (вечер/ночь/скорость "
            "устранения) считаются только по дням с почасовыми снимками — это "
            "последние 30 дней. Глубже доступны лишь суточные итоги из архива, "
            "по ним считается доля чистых дней."
        ),
    ),
) -> dict:
    """Анализирует паттерны отключений внутри дня для оценки работы ремонтных бригад.

    Критерии:
    - Быстрое устранение (утро→вечер) = хорошо
    - Вечерние/ночные аварии = плохо (жители без ресурсов)
    - Выходные аварии = дополнительный штраф
    - Высокая нагрузка (домов×часов) = штраф
    """
    from ..power_cache import query_power_efficiency, is_power_stale, upsert_outages
    from ..runtime import automatic_refresh_enabled
    if automatic_refresh_enabled() and is_power_stale() and _power_update_lock.acquire(blocking=False):
        try:
            from ..power_scraper import fetch_all_outages
            upsert_outages(fetch_all_outages())
        except Exception as e:
            log.error("power efficiency auto-update: %s", e)
        finally:
            _power_update_lock.release()

    try:
        rows = query_power_efficiency(days=days)
    except Exception as e:
        log.error("power efficiency query error: %s", e)
        rows = []

    # Схема расчёта из YAML — чтобы frontend считал по тем же якорям и весам
    # для районов, по которым бэкенд не смог собрать метрики
    from ..rule_engine import rules as _rules
    cfg = _rules.get("power_rating_rules") or {}
    fallback_cfg = cfg.get("fallback", {})
    grades_cfg = cfg.get("grades", [])
    scoring_cfg = cfg.get("scoring", {})

    from ..constants import POWER_HISTORY_DAYS
    return {
        "operation": "POWER_EFFICIENCY",
        "days": days,
        # Наблюдённых дней — максимум по районам (у каждого свой ряд)
        "days_observed": max(
            (r.get("metrics", {}).get("days_observed") or 0 for r in rows), default=0
        ),
        # Окно почасовых снимков: внутридневные метрики глубже него не считаются
        "hourly_window_days": min(days, POWER_HISTORY_DAYS),
        "count": len(rows),
        "rows": rows,
        "fallback": fallback_cfg,
        "grades": grades_cfg,
        "scoring": scoring_cfg,
        "rules_version": cfg.get("version"),
    }


@router.post(
    "/critical/update",
    tags=["Управление"],
    summary="Обновить ЖКХ, текущую экологию и прогноз погоды",
    response_description="Результат по каждому критическому источнику и время выполнения",
)
def post_critical_update(
    force: bool = Query(False, description="Игнорировать TTL и загрузить все критические источники"),
) -> dict:
    """Синхронно выполняет один сбор и завершается, не оставляя фоновую задачу."""
    from ..critical_refresh import refresh_critical_data
    return refresh_critical_data(force=force)


@router.post(
    "/power/update",
    tags=["Управление"],
    summary="Обновить данные об отключениях ЖКХ",
    response_description="Статус обновления: количество загруженных записей",
)
def post_power_update() -> dict:
    """
    Принудительно загружает актуальные данные об отключениях ЖКХ.

    В LIVE обновление также происходит при запросах через `/ask` (тема `power_outages`),
    если TTL истёк. В DEMO этот POST — способ явной актуализации без фонового сбора.
    """
    from ..power_cache import upsert_outages, get_power_meta

    count = 0
    error_msg = None
    try:
        from ..power_scraper import fetch_all_outages
        records = fetch_all_outages()
        count = upsert_outages(records)
    except Exception as e:
        logging.getLogger(__name__).error("power/update failed: %s", e, exc_info=True)
        error_msg = str(e)
    try:
        meta = get_power_meta()
    except Exception:
        meta = {}
    result = {
        "success": count > 0,
        "records_loaded": count,
        "active_houses": meta.get("active_houses", 0),
        "planned_houses": meta.get("planned_houses", 0),
        "last_scraped": meta.get("last_scraped", ""),
        "source": get_feature("power_outages_url", ""),
    }
    if error_msg:
        result["error"] = error_msg
    return result


@router.get(
    "/osm/diagnose",
    tags=["Управление"],
    summary="Проверить доступность зеркал Overpass из сети сервера",
    response_description="По каждому зеркалу: код статуса, задержка, результат пробного запроса",
)
def get_osm_diagnose() -> dict:
    """Отвечает на вопрос «канал закрыт или сервер молчит».

    Для каждого зеркала: сервисный `/api/status` (лимиты и живость) и
    минимальный реальный запрос — счётчик аптек в одном квартале. Если
    статус отвечает, а пробный запрос даёт ноль — дело не в канале.
    """
    from ..osm_universal import diagnose_overpass
    rows = diagnose_overpass()
    reachable = sum(1 for r in rows if r.get("status_code") == 200)
    working = sum(1 for r in rows if r.get("probe_count"))
    return {
        "mirrors": rows,
        "summary": {
            "total": len(rows),
            "reachable": reachable,     # канал до зеркала есть
            "returning_data": working,  # и данные реально приходят
        },
    }


# Состояние фонового обновления OSM: /osm/update возвращает управление сразу,
# иначе обход десяти тем с паузами не укладывается в таймаут edge-прокси
# (наблюдали 502 от Railway) и клиент не узнаёт результат вовсе.
_osm_job: dict = {"running": False, "started_at": None, "finished_at": None, "results": {}}


@router.get(
    "/osm/update/status",
    tags=["Управление"],
    summary="Статус фонового обновления OSM-данных",
)
def get_osm_update_status() -> dict:
    return dict(_osm_job)


@router.post(
    "/osm/update",
    tags=["Управление"],
    summary="Обновить OSM-данные (все темы текущего города)",
    response_description="Статус обновления каждой OSM-темы",
)
def post_osm_update(
    topic: str | None = Query(
        None,
        description="ID OSM-темы. Если не указан — обновляются все OSM-темы.",
    ),
    background: bool = Query(
        True,
        description=(
            "Обновлять в фоне и вернуть управление сразу. Обход всех тем идёт "
            "с паузами между запросами к Overpass и не укладывается в таймаут "
            "прокси. Результат — в GET /osm/update/status."
        ),
    ),
) -> dict:
    """
    Загружает или обновляет данные OpenStreetMap (Overpass API) для текущего города.

    Темы: schools, kindergartens, pharmacies, stops, libraries, culture, parks,
    sport_grounds, parking, sport_orgs.

    Между запросами к Overpass делается пауза 5 сек (rate limit).
    """
    import time as _time
    from ..osm_universal import (
        OSM_TOPICS, fetch_osm_topic, upsert_osm_topic, is_osm_topic_stale,
    )
    from ..city_config import get_city_profile
    from ..district_classifier import _load_boundaries

    profile = get_city_profile()
    bb = profile["city"]["bbox"]

    def _fmt(v: float) -> str:
        s = f"{v:.10f}".rstrip("0")
        if "." not in s:
            return s + ".00"
        ip, dp = s.split(".")
        if len(dp) < 2:
            dp = dp.ljust(2, "0")
        return f"{ip}.{dp}"

    bbox_str = f"({_fmt(bb['lat_min'])},{_fmt(bb['lon_min'])},{_fmt(bb['lat_max'])},{_fmt(bb['lon_max'])})"
    boundaries = None
    try:
        boundaries = _load_boundaries()
    except Exception:
        pass
    eco_stations = profile.get("ecology_stations", [])

    topics_to_update = [topic] if topic and topic in OSM_TOPICS else list(OSM_TOPICS.keys())

    def _run(tids: list[str]) -> dict:
        out: dict = {}
        for tid in tids:
            out.update(_update_one(tid))
            if len(tids) > 1:
                _time.sleep(5)
        return out

    def _update_one(tid: str) -> dict:
        results: dict = {}
        try:
            rows = fetch_osm_topic(tid, bbox_str, bb, boundaries, eco_stations)
            if rows:
                n = upsert_osm_topic(tid, rows)
                results[tid] = {"rows": n, "success": True}
            else:
                # Пустой ответ почти всегда означает отказ зеркал, а не то, что
                # объектов нет. Отдаём конкретную причину, иначе её приходится
                # выяснять по логам контейнера.
                from ..osm_universal import last_overpass_errors, last_overpass_stats
                why = last_overpass_errors(tid).get(tid) or []
                st = last_overpass_stats(tid)
                results[tid] = {
                    "rows": 0, "success": False,
                    "error": "Overpass не отдал данные" if why else "пустой ответ Overpass",
                    "mirrors": why,
                    "diagnostics": {
                        "elements": st.get("elements"),
                        "kept": st.get("kept"),
                        "remark": st.get("remark"),
                        "query": st.get("query"),
                    },
                }
        except Exception as e:
            results[tid] = {"rows": 0, "success": False, "error": str(e)}
        return results

    # Одна тема укладывается в таймаут прокси — отдаём результат сразу
    if len(topics_to_update) == 1 or not background:
        results = _run(topics_to_update)
        ok = sum(1 for r in results.values() if r.get("success"))
        return {
            "updated": results,
            "summary": {"total": len(results), "success": ok, "failed": len(results) - ok},
        }

    if _osm_job["running"]:
        return {"status": "already_running", "started_at": _osm_job["started_at"],
                "hint": "Прогресс — в GET /osm/update/status"}

    def _job() -> None:
        from datetime import datetime, timezone
        _osm_job.update(running=True, started_at=datetime.now(timezone.utc).isoformat(),
                        finished_at=None, results={})
        try:
            for tid in topics_to_update:
                _osm_job["results"].update(_update_one(tid))
                _time.sleep(5)
        except Exception as e:
            log.error("osm update job: %s", e)
            _osm_job["results"]["_error"] = str(e)
        finally:
            from datetime import datetime, timezone
            _osm_job.update(running=False,
                            finished_at=datetime.now(timezone.utc).isoformat())

    threading.Thread(target=_job, daemon=True, name="osm-update").start()
    return {
        "status": "started",
        "topics": topics_to_update,
        "estimated_seconds": len(topics_to_update) * 10,
        "hint": "Прогресс и результат — в GET /osm/update/status",
    }


# ── Cross-city emissions (любой город из статических данных) ──────────────
@router.get(
    "/emissions/{city_slug}",
    tags=["Экология и погода"],
    summary="Выбросы 2-ТП Воздух для любого города",
)
def get_city_emissions(city_slug: str):
    """Загружает данные выбросов из data/cities/{city_slug}/emissions_2tp.json."""
    import json
    from pathlib import Path
    from ..constants import PROJECT_ROOT

    safe_slug = _re.sub(r"[^a-z0-9_-]", "", city_slug.lower())
    candidates = [
        Path(PROJECT_ROOT) / "data" / "cities" / safe_slug / "emissions_2tp.json",
    ]
    if safe_slug == "novosibirsk":
        candidates.insert(0, Path(PROJECT_ROOT) / "data" / "nsk_emissions_2tp.json")

    path = None
    for c in candidates:
        if c.exists():
            path = c
            break

    if not path:
        return JSONResponse({"error": f"Данные выбросов для '{city_slug}' не найдены"}, status_code=404)

    with open(path, encoding="utf-8") as f:
        data = json.load(f)

    rows = []
    for m in data.get("municipalities", []):
        rows.append({
            "name": m.get("name") or m.get("short", ""),
            "vsego_t": m.get("vsego_t", 0),
            "so2_t": m.get("so2_t", 0),
            "nox_t": m.get("nox_t", 0),
            "co_t": m.get("co_t", 0),
            "data_status": m.get("data_status", ""),
            "_lat": m.get("lat"),
            "_lon": m.get("lon"),
        })
    rows.sort(key=lambda r: r["vsego_t"], reverse=True)

    return {
        "city_slug": safe_slug,
        "scope": data.get("scope", safe_slug),
        "year": data.get("year", 2024),
        "form": data.get("form", "2-ТП Воздух"),
        "source": data.get("source", ""),
        "total_municipalities": len(rows),
        "rows": rows,
    }


# ── Budget data (бюджет любого города) ───────────────────────────────────
@router.get(
    "/budget/{city_slug}",
    tags=["Финансы и бюджет"],
    summary="Бюджет города (доходы, расходы по статьям)",
)
def get_city_budget(city_slug: str):
    """Загружает бюджетные данные из data/cities/{city_slug}/budget.json."""
    import json as _json
    from pathlib import Path
    from ..constants import PROJECT_ROOT

    safe_slug = _re.sub(r"[^a-z0-9_-]", "", city_slug.lower())
    path = Path(PROJECT_ROOT) / "data" / "cities" / safe_slug / "budget.json"
    if not path.exists():
        return JSONResponse({"error": f"Бюджет для '{city_slug}' не найден"}, status_code=404)
    return _json.loads(path.read_text(encoding="utf-8"))


@router.get(
    "/budget-compare",
    tags=["Финансы и бюджет"],
    summary="Сравнение бюджетов городов",
)
def compare_budgets():
    """Все доступные бюджеты для сравнительного рейтинга."""
    import json as _json
    from pathlib import Path
    from ..constants import PROJECT_ROOT

    cities_dir = Path(PROJECT_ROOT) / "data" / "cities"
    budgets = []
    for d in sorted(cities_dir.iterdir()):
        if not d.is_dir():
            continue
        bp = d / "budget.json"
        if not bp.exists():
            continue
        try:
            data = _json.loads(bp.read_text(encoding="utf-8"))
            pop = data.get("population", 1)
            total_exp = data.get("total_expense_mln", 0)
            expenses_map = {e["category"]: e["amount_mln"] for e in data.get("expenses", [])}
            budgets.append({
                "city": data.get("city", d.name),
                "city_id": data.get("city_id", d.name),
                "year": data.get("year"),
                "population": pop,
                "total_income_mln": data.get("total_income_mln", 0),
                "total_expense_mln": total_exp,
                "deficit_mln": data.get("deficit_mln", 0),
                "per_capita_rub": round(total_exp * 1e6 / pop) if pop else 0,
                "education_pct": next((e["pct"] for e in data.get("expenses", []) if "бразован" in e["category"]), 0),
                "zhkh_pct": next((e["pct"] for e in data.get("expenses", []) if "ЖКХ" in e["category"]), 0),
                "zhkh_per_capita": round(expenses_map.get("ЖКХ", 0) * 1e6 / pop) if pop else 0,
                "expenses": data.get("expenses", []),
            })
        except Exception:
            pass
    budgets.sort(key=lambda b: b["per_capita_rub"], reverse=True)
    return {"cities": budgets, "count": len(budgets)}
