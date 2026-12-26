"""Управление локальной базой данных DuckDB.

Таблица для каждой темы: topic_<name>
Мета-информация: meta.json (даты обновления, кол-во строк)
"""

import logging
import os
import threading
import time
from pathlib import Path
from typing import Any

import duckdb

from .constants import DATA_DIR
from .fetcher import load_meta, save_meta

log = logging.getLogger(__name__)

# Курсоры одного корня не конфликтуют по файловым дескрипторам DuckDB.
# Неактивные корни вытесняются по LRU, чтобы обход городов не удерживал все БД.
_ROOT_CONNS: dict[str, duckdb.DuckDBPyConnection] = {}
_ROOT_ACTIVE: dict[str, int] = {}
_ROOT_LAST_USED: dict[str, float] = {}
_ROOT_LOCK = threading.Lock()


def _positive_int_env(name: str, default: int) -> int:
    value = int(os.environ.get(name, str(default)))
    if value < 1:
        raise ValueError(f"{name} должен быть положительным целым")
    return value


def _connect(path: str) -> duckdb.DuckDBPyConnection:
    root = duckdb.connect(path)
    memory_mb = _positive_int_env("DUCKDB_MEMORY_LIMIT_MB", 128)
    threads = _positive_int_env("DUCKDB_THREADS", 1)
    root.execute(f"SET memory_limit='{memory_mb}MB'")
    root.execute(f"SET threads={threads}")
    return root


def _evict_idle_locked() -> None:
    limit = _positive_int_env("DUCKDB_MAX_ROOTS", 2)
    while len(_ROOT_CONNS) > limit:
        idle = [path for path in _ROOT_CONNS if _ROOT_ACTIVE.get(path, 0) == 0]
        if not idle:
            return
        path = min(idle, key=lambda item: _ROOT_LAST_USED.get(item, 0))
        root = _ROOT_CONNS.pop(path)
        _ROOT_ACTIVE.pop(path, None)
        _ROOT_LAST_USED.pop(path, None)
        try:
            root.close()
        except Exception as exc:
            log.warning("DuckDB: ошибка закрытия %s: %s", path, exc)


class _TrackedCursor:
    def __init__(self, cursor: duckdb.DuckDBPyConnection, path: str) -> None:
        self._cursor = cursor
        self._path = path
        self._closed = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._cursor, name)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._cursor.close()
        finally:
            with _ROOT_LOCK:
                if self._path in _ROOT_ACTIVE:
                    _ROOT_ACTIVE[self._path] = max(0, _ROOT_ACTIVE[self._path] - 1)
                    _ROOT_LAST_USED[self._path] = time.monotonic()
                _evict_idle_locked()

    def __enter__(self) -> "_TrackedCursor":
        return self

    def __exit__(self, *_args) -> None:
        self.close()


def _get_conn(db_path: str | Path | None = None) -> _TrackedCursor:
    """Возвращает отслеживаемый курсор к изолированной БД города.

    Вызывающий код закрывает курсор. Корневое соединение переиспользуется,
    пока не будет вытеснено из ограниченного пула после закрытия курсоров.
    """
    if db_path is None:
        from .city_config import get_db_path
        db_path = get_db_path()
    path = str(Path(db_path).resolve())

    with _ROOT_LOCK:
        root = _ROOT_CONNS.get(path)
        try:
            cursor = root.cursor() if root is not None else None
        except Exception as exc:
            log.warning("DuckDB: пересоздаю соединение к %s (%s)", path, exc)
            _ROOT_CONNS.pop(path, None)
            _ROOT_ACTIVE.pop(path, None)
            _ROOT_LAST_USED.pop(path, None)
            root = None
            cursor = None
        if root is None:
            root = _connect(path)
            _ROOT_CONNS[path] = root
            _ROOT_ACTIVE[path] = 0
            cursor = root.cursor()
        _ROOT_ACTIVE[path] += 1
        _ROOT_LAST_USED[path] = time.monotonic()
        _evict_idle_locked()
        return _TrackedCursor(cursor, path)


def close_all_connections() -> int:
    """Закрывает неактивные корни и возвращает их число."""
    with _ROOT_LOCK:
        before = len(_ROOT_CONNS)
        for path in list(_ROOT_CONNS):
            if _ROOT_ACTIVE.get(path, 0):
                continue
            root = _ROOT_CONNS.pop(path)
            _ROOT_ACTIVE.pop(path, None)
            _ROOT_LAST_USED.pop(path, None)
            try:
                root.close()
            except Exception as exc:
                log.warning("DuckDB: ошибка закрытия %s: %s", path, exc)
        return before - len(_ROOT_CONNS)


def connection_stats() -> dict[str, int]:
    with _ROOT_LOCK:
        return {
            "root_connections": len(_ROOT_CONNS),
            "active_cursors": sum(_ROOT_ACTIVE.values()),
            "max_root_connections": _positive_int_env("DUCKDB_MAX_ROOTS", 2),
        }


def table_name(topic: str) -> str:
    return f"topic_{topic}"


def load_into_db(topic: str, rows: list[dict[str, Any]], dataset_config: dict) -> int:
    """Загружает список строк в DuckDB-таблицу. Возвращает кол-во загруженных строк."""
    if not rows:
        log.warning(f"Нет данных для загрузки в таблицу {topic}")
        return 0

    tbl = table_name(topic)
    all_cols: set[str] = set()
    for row in rows:
        all_cols.update(row.keys())
    cols = sorted(all_cols)

    conn = _get_conn()
    try:
        conn.execute(f"DROP TABLE IF EXISTS {tbl}")
        col_defs = ", ".join(f'"{c}" VARCHAR' for c in cols)
        conn.execute(f"CREATE TABLE {tbl} ({col_defs})")

        placeholders = ", ".join(["?"] * len(cols))
        insert_sql = f"INSERT INTO {tbl} VALUES ({placeholders})"

        batch: list[list] = []
        for row in rows:
            batch.append([row.get(c, "") for c in cols])
            if len(batch) >= 1000:
                conn.executemany(insert_sql, batch)
                batch = []
        if batch:
            conn.executemany(insert_sql, batch)

        meta = load_meta()
        meta.setdefault(topic, {}).update({"rows": len(rows), "cols": len(cols)})
        save_meta(meta)

        log.info(f"Загружено {len(rows)} строк в таблицу '{tbl}'")
        return len(rows)
    finally:
        conn.close()


def query(sql: str, params: list | None = None) -> list[dict]:
    """Выполняет SQL-запрос и возвращает список словарей."""
    conn = _get_conn()
    try:
        cursor = conn.execute(sql, params) if params else conn.execute(sql)
        cols = [desc[0] for desc in cursor.description]
        return [dict(zip(cols, row)) for row in cursor.fetchall()]
    except Exception as e:
        log.error(f"Ошибка SQL: {e}\nЗапрос: {sql}")
        raise
    finally:
        conn.close()


def table_exists(topic: str) -> bool:
    """Проверяет, существует ли таблица темы в DuckDB."""
    tbl = table_name(topic)
    conn = _get_conn()
    try:
        result = conn.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?",
            [tbl],
        ).fetchone()
        return bool(result and result[0] > 0)
    except Exception:
        return False
    finally:
        conn.close()


def get_table_info(topic: str) -> dict:
    """Возвращает информацию о таблице (кол-во строк, колонок)."""
    tbl = table_name(topic)
    info = load_meta().get(topic, {})
    if not table_exists(topic):
        return info
    conn = _get_conn()
    try:
        count = conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
        cols_result = conn.execute(f"PRAGMA table_info({tbl})").fetchall()
        info["rows"] = count
        info["cols"] = len(cols_result)
    except Exception:
        pass
    finally:
        conn.close()
    return info
