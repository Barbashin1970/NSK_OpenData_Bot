"""Resource limits for shared DuckDB connections (RAILWAY-COST, phase A.2)."""

from concurrent.futures import ThreadPoolExecutor

import pytest

import src.cache as cache


@pytest.fixture(autouse=True)
def _close_connections():
    cache.close_all_connections()
    yield
    cache.close_all_connections()


def _select(db_path):
    conn = cache._get_conn(str(db_path))
    try:
        return conn.execute("SELECT 42").fetchone()[0]
    finally:
        conn.close()


def test_root_pool_is_bounded(tmp_path, monkeypatch):
    monkeypatch.setenv("DUCKDB_MAX_ROOTS", "2")
    monkeypatch.setenv("DUCKDB_MEMORY_LIMIT_MB", "32")
    paths = [tmp_path / f"{name}.db" for name in ("a", "b", "c")]
    for path in paths:
        assert _select(path) == 42
    assert cache.connection_stats()["root_connections"] == 2
    assert cache.connection_stats()["active_cursors"] == 0
    for path in paths:
        assert _select(path) == 42
    assert cache.connection_stats()["root_connections"] == 2


def test_active_cursor_is_not_evicted(tmp_path, monkeypatch):
    monkeypatch.setenv("DUCKDB_MAX_ROOTS", "1")
    first_path = str(tmp_path / "first.db")
    second_path = str(tmp_path / "second.db")
    first = cache._get_conn(first_path)
    assert first.execute("SELECT 1").fetchone() == (1,)
    second = cache._get_conn(second_path)
    try:
        assert cache.connection_stats()["root_connections"] == 2
        assert second.execute("SELECT 2").fetchone() == (2,)
    finally:
        first.close()
        second.close()
    assert cache.connection_stats()["root_connections"] == 1
    assert cache.connection_stats()["active_cursors"] == 0


def test_cursor_double_close_is_safe(tmp_path, monkeypatch):
    monkeypatch.setenv("DUCKDB_MAX_ROOTS", "1")
    conn = cache._get_conn(str(tmp_path / "double.db"))
    conn.close()
    conn.close()
    assert cache.connection_stats()["active_cursors"] == 0


def test_duckdb_limits_are_applied(tmp_path, monkeypatch):
    monkeypatch.setenv("DUCKDB_MEMORY_LIMIT_MB", "32")
    monkeypatch.setenv("DUCKDB_THREADS", "1")
    conn = cache._get_conn(str(tmp_path / "limits.db"))
    try:
        memory, unit = conn.execute("SELECT current_setting('memory_limit')").fetchone()[0].split()
        factor = 1024 ** 2 if unit == "MiB" else 1000 ** 2
        assert abs(float(memory) * factor - 32_000_000) < 1024 ** 2
        assert conn.execute("SELECT current_setting('threads')").fetchone()[0] == 1
    finally:
        conn.close()


def test_parallel_cursors_share_root_without_handle_conflict(tmp_path):
    db_path = tmp_path / "parallel.db"
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert list(pool.map(lambda _: _select(db_path), range(24))) == [42] * 24
    stats = cache.connection_stats()
    assert stats["root_connections"] == 1
    assert stats["active_cursors"] == 0
