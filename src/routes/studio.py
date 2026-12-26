"""Data Studio endpoints."""

import json
import logging
import os
import re as _re
from pathlib import Path

from fastapi import APIRouter, Query, UploadFile, File, Form, HTTPException, Request
from fastapi.responses import HTMLResponse

log = logging.getLogger(__name__)

router = APIRouter()

_STATIC = Path(__file__).parent.parent / "static"
_CONFIG_DIR = Path(__file__).parent.parent.parent / "config"
_DATA_DIR = Path(__file__).parent.parent.parent / "data"


@router.get("/studio", include_in_schema=False)
def studio_page():
    """Data Studio — визуальный интерфейс управления городскими данными."""
    html_file = _STATIC / "studio.html"
    if not html_file.exists():
        return HTMLResponse("<h1>studio.html не найден</h1>", status_code=404)
    content = html_file.read_text(encoding="utf-8")
    return HTMLResponse(content, headers={"Cache-Control": "no-store"})


@router.get("/studio/api/profiles", include_in_schema=False)
def studio_profiles():
    """Список всех city_profile*.yaml с информацией о датасетах."""
    import yaml as _yaml

    profiles = []
    for yaml_path in sorted(_CONFIG_DIR.glob("city_profile*.yaml")):
        try:
            with open(yaml_path, encoding="utf-8") as f:
                data = _yaml.safe_load(f)
            city = data.get("city", {})
            static_ds = data.get("static_datasets", {})

            datasets_status = []
            for ds_name, ds_cfg in static_ds.items():
                enabled = ds_cfg.get("enabled", False)
                file_rel = ds_cfg.get("file", "")
                file_exists = False
                if enabled and file_rel:
                    file_exists = (Path(__file__).parent.parent.parent / file_rel).exists()
                datasets_status.append({
                    "name": ds_name,
                    "enabled": enabled,
                    "file": file_rel,
                    "file_exists": file_exists,
                })

            profiles.append({
                "profile_file": yaml_path.name,
                "city_id": city.get("id", ""),
                "city_name": city.get("name", ""),
                "city_name_genitive": city.get("name_genitive", ""),
                "timezone": city.get("timezone", ""),
                "utc_offset": city.get("utc_offset", 0),
                "center": city.get("center", {}),
                "districts_count": len(data.get("districts", {})),
                "features": data.get("features", {}),
                "static_datasets": datasets_status,
            })
        except Exception as exc:
            profiles.append({"profile_file": yaml_path.name, "error": str(exc)})

    return {"profiles": profiles}


@router.post("/studio/api/set-active-city", include_in_schema=False)
def studio_set_active_city(body: dict):
    """Переключить активный город без перезапуска сервера.

    Body: {"city_id": "omsk"}
    Меняет os.environ["CITY_PROFILE"] и сбрасывает lru_cache.
    """
    import yaml as _yaml
    from ..city_config import get_city_profile as _gcp, get_district_strip_re as _gdsr

    city_id = (body.get("city_id") or "").strip()
    if not city_id or not _re.match(r'^[\w\-]+$', city_id):
        raise HTTPException(status_code=400, detail="Недопустимый city_id")

    # Ищем yaml-файл по city_id
    matched_path = None
    for p in sorted(_CONFIG_DIR.glob("city_profile*.yaml")):
        try:
            with open(p, encoding="utf-8") as f:
                d = _yaml.safe_load(f)
            if d and d.get("city", {}).get("id") == city_id:
                matched_path = p
                break
        except Exception:
            continue

    if not matched_path:
        raise HTTPException(status_code=404, detail=f"Профиль для '{city_id}' не найден")

    profile_name = matched_path.stem
    os.environ["CITY_PROFILE"] = profile_name

    _gcp.cache_clear()
    try:
        _gdsr.cache_clear()
    except Exception:
        pass

    # Сбросить кэш границ районов (district_boundaries.geojson)
    try:
        from ..district_classifier import reload_boundaries
        reload_boundaries()
    except Exception:
        pass

    # Сбросить кэши статических датасетов (emissions, heat_sources, metro, airport)
    try:
        from ..emissions import load_emissions
        load_emissions.cache_clear()
    except Exception:
        pass
    try:
        from ..heat_sources import load_heat_sources, _load_geojson
        load_heat_sources.cache_clear()
        _load_geojson.cache_clear()
    except Exception:
        pass
    try:
        from ..metro_data import _load as _load_metro
        _load_metro.cache_clear()
    except Exception:
        pass
    try:
        from ..airport_data import _load as _load_airport
        _load_airport.cache_clear()
    except Exception:
        pass

    # Сброс и prefetch экологии для нового города
    try:
        from ..ecology_cache import upsert_stations as _eco_upsert
        _eco_upsert()  # синхронизирует dim_stations для нового города
    except Exception:
        pass

    new_profile = _gcp()
    city_name = new_profile.get("city", {}).get("name", city_id)

    try:
        from .. import router as _router
        from ..city_config import get_districts as _gd, get_sub_districts_compiled as _gsdc, get_sub_districts_info as _gsdi
        _router.DISTRICTS = _gd()
        _router._SUB_DISTRICTS = _gsdc()
        _router.SUB_DISTRICTS_INFO = _gsdi()
    except Exception:
        pass

    # Фоновый prefetch экологических данных для нового города только в LIVE
    def _bg_ecology_prefetch():
        try:
            from ..ecology_cache import is_ecology_stale, upsert_measurements
            from ..ecology_fetcher import fetch_all_ecology
            if is_ecology_stale():
                upsert_measurements(fetch_all_ecology())
        except Exception:
            pass

    from ..runtime import automatic_refresh_enabled
    if automatic_refresh_enabled():
        import threading
        threading.Thread(target=_bg_ecology_prefetch, daemon=True).start()

    return {"ok": True, "city_id": city_id, "city_name": city_name, "profile_file": matched_path.name}


@router.get("/studio/api/schemas", include_in_schema=False)
def studio_schemas():
    """Канонические схемы из canonical_schemas.yaml."""
    import yaml as _yaml

    schemas_path = _CONFIG_DIR / "canonical_schemas.yaml"
    if not schemas_path.exists():
        return {"error": "canonical_schemas.yaml не найден"}
    with open(schemas_path, encoding="utf-8") as f:
        schemas = _yaml.safe_load(f)
    return schemas


def _find_profile_path(city_id: str) -> Path | None:
    """Находит yaml-файл профиля по city_id."""
    import yaml as _yaml
    for p in _CONFIG_DIR.glob("city_profile*.yaml"):
        try:
            d = _yaml.safe_load(p.read_text("utf-8"))
            if d and d.get("city", {}).get("id") == city_id:
                return p
        except Exception:
            continue
    return None


@router.get("/studio/api/profile-yaml", include_in_schema=False)
def studio_profile_yaml(city_id: str = Query(...)):
    """Возвращает YAML-текст профиля города для редактирования."""
    yaml_path = _find_profile_path(city_id)
    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")
    return {
        "city_id": city_id,
        "profile_file": yaml_path.name,
        "yaml_text": yaml_path.read_text("utf-8"),
    }


@router.put("/studio/api/profile-yaml", include_in_schema=False)
async def studio_save_profile_yaml(request: Request):
    """Сохранить отредактированный YAML профиля (существующий город)."""
    import yaml as _yaml

    body = await request.json()
    city_id: str = (body.get("city_id") or "").strip()
    yaml_text: str = body.get("yaml_text", "")

    if not city_id or not _re.match(r'^[\w\-]+$', city_id):
        raise HTTPException(status_code=400, detail="Недопустимый city_id")
    if not yaml_text.strip():
        raise HTTPException(status_code=400, detail="Пустой YAML")

    # Валидируем YAML
    try:
        parsed = _yaml.safe_load(yaml_text)
    except _yaml.YAMLError as e:
        raise HTTPException(status_code=422, detail=f"Ошибка парсинга YAML: {e}")

    if not isinstance(parsed, dict) or "city" not in parsed:
        raise HTTPException(status_code=422, detail="YAML должен содержать секцию 'city'")

    new_id = parsed.get("city", {}).get("id", "")
    if not new_id:
        raise HTTPException(status_code=422, detail="Поле city.id обязательно")

    yaml_path = _find_profile_path(city_id)
    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")

    yaml_path.write_text(yaml_text, encoding="utf-8")

    city_name = parsed.get("city", {}).get("name", new_id)
    return {"ok": True, "city_id": new_id, "city_name": city_name, "profile_file": yaml_path.name}


@router.post("/studio/api/profile-yaml", include_in_schema=False)
async def studio_create_profile_yaml(request: Request):
    """Создать новый профиль города из YAML-текста."""
    import yaml as _yaml

    body = await request.json()
    yaml_text: str = body.get("yaml_text", "")

    if not yaml_text.strip():
        raise HTTPException(status_code=400, detail="Пустой YAML")

    try:
        parsed = _yaml.safe_load(yaml_text)
    except _yaml.YAMLError as e:
        raise HTTPException(status_code=422, detail=f"Ошибка парсинга YAML: {e}")

    if not isinstance(parsed, dict) or "city" not in parsed:
        raise HTTPException(status_code=422, detail="YAML должен содержать секцию 'city'")

    city_id = (parsed.get("city", {}).get("id") or "").strip()
    if not city_id or not _re.match(r'^[\w\-]+$', city_id):
        raise HTTPException(status_code=422, detail="Поле city.id обязательно и должно содержать только [a-z0-9_-]")

    # Проверяем что такого city_id ещё нет
    if _find_profile_path(city_id):
        raise HTTPException(status_code=409, detail=f"Профиль с city_id='{city_id}' уже существует")

    # Сохраняем в config/city_profile_<city_id>.yaml
    filename = f"city_profile_{city_id}.yaml"
    yaml_path = _CONFIG_DIR / filename
    yaml_path.write_text(yaml_text, encoding="utf-8")

    # Создаём директорию data/cities/<city_id>/ если нет
    data_dir = _DATA_DIR / "cities" / city_id
    data_dir.mkdir(parents=True, exist_ok=True)

    city_name = parsed.get("city", {}).get("name", city_id)
    return {"ok": True, "city_id": city_id, "city_name": city_name, "profile_file": filename}


_DATASET_EXT = {
    "emissions": ".json",
    "heat_sources": ".geojson",
    "metro": ".json",
    "airport": ".json",
}


@router.get("/studio/api/dataset-json", include_in_schema=False)
def studio_get_dataset(city_id: str = Query(...), dataset: str = Query(...)):
    """Получить содержимое JSON/GeoJSON датасета для редактирования."""
    import yaml as _yaml

    if not _re.match(r'^[\w\-]+$', city_id) or not _re.match(r'^[\w\-]+$', dataset):
        raise HTTPException(status_code=400, detail="Недопустимые символы")

    yaml_path = _find_profile_path(city_id)
    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")

    with open(yaml_path, encoding="utf-8") as f:
        profile = _yaml.safe_load(f)

    ds_cfg = profile.get("static_datasets", {}).get(dataset, {})
    file_rel = ds_cfg.get("file", "")

    # Если файл указан в профиле — читаем его
    if file_rel:
        file_path = Path(__file__).parent.parent.parent / file_rel
    else:
        # Пробуем стандартный путь
        ext = _DATASET_EXT.get(dataset, ".json")
        # emissions может быть emissions_2tp.json
        candidates = [
            _DATA_DIR / "cities" / city_id / f"{dataset}{ext}",
            _DATA_DIR / "cities" / city_id / f"{dataset}_2tp{ext}",
        ]
        file_path = None
        for c in candidates:
            if c.exists():
                file_path = c
                break
        if not file_path:
            file_path = _DATA_DIR / "cities" / city_id / f"{dataset}{ext}"

    exists = file_path.exists()
    content = ""
    if exists:
        content = file_path.read_text("utf-8")

    return {
        "city_id": city_id,
        "dataset": dataset,
        "file_path": str(file_path.relative_to(Path(__file__).parent.parent.parent)),
        "exists": exists,
        "enabled": ds_cfg.get("enabled", False),
        "json_text": content,
    }


@router.put("/studio/api/dataset-json", include_in_schema=False)
async def studio_save_dataset(request: Request):
    """Сохранить отредактированный JSON/GeoJSON датасет."""
    import yaml as _yaml

    body = await request.json()
    city_id: str = (body.get("city_id") or "").strip()
    dataset: str = (body.get("dataset") or "").strip()
    json_text: str = body.get("json_text", "")

    if not _re.match(r'^[\w\-]+$', city_id) or not _re.match(r'^[\w\-]+$', dataset):
        raise HTTPException(status_code=400, detail="Недопустимые символы")
    if not json_text.strip():
        raise HTTPException(status_code=400, detail="Пустой JSON")

    # Валидируем JSON
    try:
        parsed = json.loads(json_text)
    except json.JSONDecodeError as e:
        raise HTTPException(status_code=422, detail=f"Ошибка парсинга JSON: {e}")

    if not isinstance(parsed, dict):
        raise HTTPException(status_code=422, detail="Ожидается JSON-объект (не массив)")

    yaml_path = _find_profile_path(city_id)
    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")

    with open(yaml_path, encoding="utf-8") as f:
        profile = _yaml.safe_load(f)

    ds_cfg = profile.get("static_datasets", {}).get(dataset, {})
    file_rel = ds_cfg.get("file", "")

    if file_rel:
        file_path = Path(__file__).parent.parent.parent / file_rel
    else:
        ext = _DATASET_EXT.get(dataset, ".json")
        file_path = _DATA_DIR / "cities" / city_id / f"{dataset}{ext}"

    # Создаём директорию если нет
    file_path.parent.mkdir(parents=True, exist_ok=True)

    # Форматируем и сохраняем
    formatted = json.dumps(parsed, ensure_ascii=False, indent=2)
    file_path.write_text(formatted + "\n", encoding="utf-8")

    # Если датасет не был enabled — обновляем профиль
    rel_path = str(file_path.relative_to(Path(__file__).parent.parent.parent))
    updated_profile = False
    if not ds_cfg.get("enabled") or not ds_cfg.get("file"):
        # Обновляем YAML через regex (сохраняя комментарии)
        content = yaml_path.read_text("utf-8")
        import re as _re2
        # Ищем секцию dataset и обновляем enabled + file
        pattern = rf'(  {_re.escape(dataset)}:\s*\n)((?:\s+\S.*\n)*)'
        def _replacer(m):
            block = m.group(2)
            # Обновляем enabled
            block = _re2.sub(r'(    enabled:\s*).*', rf'\g<1>true', block)
            # Обновляем file
            block = _re2.sub(r'(    file:\s*).*', rf'\g<1>"{rel_path}"', block)
            return m.group(1) + block

        new_content = _re2.sub(pattern, _replacer, content)
        if new_content != content:
            yaml_path.write_text(new_content, encoding="utf-8")
            updated_profile = True

    # Сбрасываем lru_cache для обновлённого датасета
    try:
        if dataset == "metro":
            from ..metro_data import _load as _load_metro
            _load_metro.cache_clear()
        elif dataset == "airport":
            from ..airport_data import _load as _load_airport
            _load_airport.cache_clear()
        elif dataset == "emissions":
            from ..emissions import load_emissions
            load_emissions.cache_clear()
        elif dataset == "heat_sources":
            from ..heat_sources import load_heat_sources, _load_geojson
            load_heat_sources.cache_clear()
            _load_geojson.cache_clear()
    except Exception:
        pass

    # Подсчитаем записи
    record_count = 0
    if "stations" in parsed:
        record_count = len(parsed["stations"])
    elif "features" in parsed:
        record_count = len(parsed["features"])
    elif "municipalities" in parsed:
        record_count = len(parsed["municipalities"])
    elif "terminals" in parsed:
        record_count = len(parsed.get("terminals", []))

    return {
        "ok": True,
        "city_id": city_id,
        "dataset": dataset,
        "file_path": rel_path,
        "records": record_count,
        "profile_updated": updated_profile,
    }


@router.post("/studio/api/preview", include_in_schema=False)
async def studio_preview(file: UploadFile = File(...)):
    """Загрузить CSV/JSON → вернуть {columns, sample[5], format}."""
    import csv as _csv
    import tempfile as _tmp
    import os as _os

    content = await file.read()
    filename = file.filename or "upload"
    suffix = Path(filename).suffix.lower()

    with _tmp.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(content)
        tmp_path = tmp.name

    try:
        if suffix in (".json", ".geojson"):
            raw = json.loads(content)
            if isinstance(raw, list):
                source_rows = raw
            elif isinstance(raw, dict):
                if "features" in raw:
                    source_rows = [
                        {
                            **f.get("properties", {}),
                            "_lon": (f.get("geometry") or {}).get("coordinates", [None, None])[0],
                            "_lat": (f.get("geometry") or {}).get("coordinates", [None, None])[1],
                        }
                        for f in raw["features"]
                    ]
                else:
                    source_rows = []
                    for v in raw.values():
                        if isinstance(v, list) and v:
                            source_rows = v
                            break
                    if not source_rows:
                        source_rows = [raw]
            else:
                source_rows = [raw]

            sample = source_rows[:5]
            columns = list(sample[0].keys()) if sample else []

        else:
            try:
                import duckdb as _ddb
                con = _ddb.connect()
                df = con.execute(
                    f"SELECT * FROM read_csv_auto('{tmp_path}') LIMIT 5"
                ).fetchdf()
                columns = list(df.columns)
                sample = df.to_dict(orient="records")
                con.close()
            except Exception:
                text = content.decode("utf-8-sig", errors="replace")
                reader = _csv.DictReader(text.splitlines())
                columns = list(reader.fieldnames or [])
                sample = [row for row, _ in zip(reader, range(5))]

        return {
            "filename": filename,
            "format": suffix.lstrip(".") or "csv",
            "columns": columns,
            "sample": sample,
        }
    finally:
        _os.unlink(tmp_path)


@router.get("/studio/api/profile-sources", include_in_schema=False)
def studio_profile_sources(city_id: str = Query(...)):
    """Возвращает конфиг онлайн-источников для конкретного профиля города."""
    import yaml as _yaml

    yaml_path = None
    for p in _CONFIG_DIR.glob("city_profile*.yaml"):
        try:
            d = _yaml.safe_load(p.read_text("utf-8"))
            if d.get("city", {}).get("id") == city_id:
                yaml_path = p
                break
        except Exception:
            continue

    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")

    with open(yaml_path, encoding="utf-8") as f:
        data = _yaml.safe_load(f)

    features = data.get("features", {})
    return {
        "city_id": city_id,
        "profile_file": yaml_path.name,
        "sources": [
            {
                "key":   "opendata_base_url",
                "label": "Портал открытых данных",
                "hint":  "Базовый URL городского opendata-портала (используется в ссылках и API docs)",
                "value": data.get("opendata_base_url", ""),
                "yaml_path": "top-level",
            },
            {
                "key":   "knowledge_base",
                "label": "База знаний",
                "hint":  "URL базы знаний / справочника (опционально)",
                "value": data.get("knowledge_base", ""),
                "yaml_path": "top-level",
            },
            {
                "key":   "power_outages_url",
                "label": "Отключения ЖКХ — страница",
                "hint":  "Полный URL страницы со списком отключений (аналог 051.novo-sibirsk.ru/sitepages/off.aspx)",
                "value": features.get("power_outages_url", ""),
                "yaml_path": "features",
            },
            {
                "key":   "power_outages_base",
                "label": "Отключения ЖКХ — базовый URL",
                "hint":  "Корневой URL сайта ЖКХ для построения относительных ссылок (аналог http://051.novo-sibirsk.ru)",
                "value": features.get("power_outages_base", ""),
                "yaml_path": "features",
            },
        ],
    }


@router.post("/studio/api/test-endpoint", include_in_schema=False)
async def studio_test_endpoint(request: Request):
    """Проверяет доступность URL — HTTP HEAD или GET с таймаутом 6 с."""
    import time as _time

    body = await request.json()
    url: str = (body.get("url") or "").strip()

    if not url:
        raise HTTPException(status_code=400, detail="url обязателен")
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Разрешены только http:// и https:// URL")

    import requests as _req
    import urllib3 as _urllib3
    _urllib3.disable_warnings(_urllib3.exceptions.InsecureRequestWarning)

    _hdrs = {"User-Agent": "CityBot-Studio/1.1"}
    t0 = _time.monotonic()
    ssl_warning = None
    try:
        try:
            resp = _req.head(url, timeout=6, allow_redirects=True, headers=_hdrs, verify=True)
        except _req.exceptions.SSLError:
            resp = _req.head(url, timeout=6, allow_redirects=True, headers=_hdrs, verify=False)
            ssl_warning = "SSL-сертификат сайта не прошёл проверку — сайт доступен, но сертификат ненадёжен"
        if resp.status_code in (405, 501):
            try:
                resp = _req.get(url, timeout=6, stream=True, headers=_hdrs, verify=True)
            except _req.exceptions.SSLError:
                resp = _req.get(url, timeout=6, stream=True, headers=_hdrs, verify=False)
                ssl_warning = ssl_warning or "SSL-сертификат не прошёл проверку"
            resp.close()
        latency = int((_time.monotonic() - t0) * 1000)
        return {
            "ok": resp.status_code < 400,
            "status_code": resp.status_code,
            "latency_ms": latency,
            "error": ssl_warning,
        }
    except _req.exceptions.Timeout:
        return {"ok": False, "status_code": None, "latency_ms": 6000, "error": "Таймаут (>6 с)"}
    except _req.exceptions.ConnectionError as e:
        return {"ok": False, "status_code": None, "latency_ms": int((_time.monotonic()-t0)*1000), "error": f"Ошибка соединения: {e}"}
    except Exception as e:
        return {"ok": False, "status_code": None, "latency_ms": 0, "error": str(e)}


@router.post("/studio/api/save-online-source", include_in_schema=False)
async def studio_save_online_source(request: Request):
    """Сохраняет значение онлайн-источника в city_profile*.yaml, сохраняя комментарии."""
    import yaml as _yaml
    import re as _re2

    body = await request.json()
    city_id: str = (body.get("city_id") or "").strip()
    key: str = (body.get("key") or "").strip()
    value: str = (body.get("value") or "").strip()

    ALLOWED_KEYS = {"opendata_base_url", "knowledge_base", "power_outages_url", "power_outages_base"}
    if not city_id or not _re.match(r'^[\w\-]+$', city_id):
        raise HTTPException(status_code=400, detail="Недопустимый city_id")
    if key not in ALLOWED_KEYS:
        raise HTTPException(status_code=400, detail=f"Ключ '{key}' не поддерживается. Допустимые: {sorted(ALLOWED_KEYS)}")

    yaml_path = None
    for p in _CONFIG_DIR.glob("city_profile*.yaml"):
        try:
            d = _yaml.safe_load(p.read_text("utf-8"))
            if d.get("city", {}).get("id") == city_id:
                yaml_path = p
                break
        except Exception:
            continue

    if not yaml_path:
        raise HTTPException(status_code=404, detail=f"Профиль '{city_id}' не найден")

    content = yaml_path.read_text("utf-8")
    escaped_value = value.replace('"', '\\"')

    if key in ("opendata_base_url", "knowledge_base"):
        pattern = rf'^({_re.escape(key)}:\s*).*'
        replacement = rf'\g<1>"{escaped_value}"'
        new_content = _re2.sub(pattern, replacement, content, flags=_re2.MULTILINE)
    else:
        pattern = rf'^(  {_re.escape(key)}:\s*).*'
        replacement = rf'\g<1>"{escaped_value}"'
        new_content = _re2.sub(pattern, replacement, content, flags=_re2.MULTILINE)

    if new_content == content:
        return {"ok": False, "error": f"Поле '{key}' не найдено в {yaml_path.name}. Добавьте его вручную."}

    yaml_path.write_text(new_content, encoding="utf-8")
    return {"ok": True, "profile_file": yaml_path.name, "key": key, "value": value}


@router.post("/studio/api/import", include_in_schema=False)
async def studio_import(
    city_id: str = Form(...),
    dataset_type: str = Form(...),
    mapping: str = Form(...),
    file: UploadFile = File(...),
):
    """Загрузить файл + маппинг → сохранить в data/cities/<city_id>/<dataset_type>.json."""
    import csv as _csv
    import tempfile as _tmp
    import os as _os

    if not _re.match(r'^[\w\-]+$', city_id) or not _re.match(r'^[\w\-]+$', dataset_type):
        raise HTTPException(status_code=400, detail="Недопустимые символы в city_id или dataset_type")

    content = await file.read()
    filename = file.filename or "upload"
    suffix = Path(filename).suffix.lower()
    col_map: dict = json.loads(mapping)

    with _tmp.NamedTemporaryFile(suffix=suffix, delete=False) as tmp:
        tmp.write(content)
        tmp_path = tmp.name

    try:
        if suffix in (".json", ".geojson"):
            raw = json.loads(content)
            if isinstance(raw, list):
                source_rows = raw
            elif isinstance(raw, dict):
                if "features" in raw:
                    source_rows = [
                        {
                            **f.get("properties", {}),
                            "_lon": (f.get("geometry") or {}).get("coordinates", [None, None])[0],
                            "_lat": (f.get("geometry") or {}).get("coordinates", [None, None])[1],
                        }
                        for f in raw["features"]
                    ]
                else:
                    source_rows = []
                    for v in raw.values():
                        if isinstance(v, list) and v:
                            source_rows = v
                            break
                    if not source_rows:
                        source_rows = [raw]
            else:
                source_rows = [raw]
        else:
            try:
                import duckdb as _ddb
                con = _ddb.connect()
                df = con.execute(
                    f"SELECT * FROM read_csv_auto('{tmp_path}')"
                ).fetchdf()
                source_rows = df.to_dict(orient="records")
                con.close()
            except Exception:
                text = content.decode("utf-8-sig", errors="replace")
                source_rows = list(_csv.DictReader(text.splitlines()))

        mapped_rows = []
        for row in source_rows:
            mapped = {}
            for canonical, source_col in col_map.items():
                if source_col and source_col in row:
                    mapped[canonical] = row[source_col]
            if mapped:
                mapped_rows.append(mapped)

        out_dir = _DATA_DIR / "cities" / city_id
        out_dir.mkdir(parents=True, exist_ok=True)
        out_file = out_dir / f"{dataset_type}.json"
        out_file.write_text(
            json.dumps({"rows": mapped_rows}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        rel_path = str(out_file.relative_to(Path(__file__).parent.parent.parent))
        # Автоматически включаем датасет в профиле города
        profile_enabled = False
        yaml_path = _find_profile_path(city_id)
        if yaml_path:
            try:
                content = yaml_path.read_text("utf-8")
                pattern = rf'(  {_re.escape(dataset_type)}:\s*\n)((?:\s+\S.*\n)*)'
                def _imp_replacer(m):
                    block = m.group(2)
                    block = _re.sub(r'(    enabled:\s*).*', r'\g<1>true', block)
                    block = _re.sub(r'(    file:\s*).*', rf'\g<1>"{rel_path}"', block)
                    return m.group(1) + block
                new_content = _re.sub(pattern, _imp_replacer, content)
                if new_content != content:
                    yaml_path.write_text(new_content, encoding="utf-8")
                    profile_enabled = True
            except Exception:
                pass

        return {
            "success": True,
            "city_id": city_id,
            "dataset_type": dataset_type,
            "rows_imported": len(mapped_rows),
            "saved_to": rel_path,
            "profile_enabled": profile_enabled,
        }
    finally:
        _os.unlink(tmp_path)
