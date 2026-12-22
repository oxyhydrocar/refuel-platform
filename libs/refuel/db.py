"""Postgres access. One async pool per process, sized per service through DB_POOL_MIN/DB_POOL_MAX."""
from __future__ import annotations

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from . import config

_pool: AsyncConnectionPool | None = None


async def open_pool() -> AsyncConnectionPool:
    global _pool
    if _pool is None:
        _pool = AsyncConnectionPool(
            config.DATABASE_URL,
            min_size=config.env_int("DB_POOL_MIN", 1),
            max_size=config.env_int("DB_POOL_MAX", 5),
            timeout=config.env_float("DB_POOL_TIMEOUT_S", 5.0),
            kwargs={"row_factory": dict_row},
            open=False,
        )
        await _pool.open(wait=True)
    return _pool


def pool() -> AsyncConnectionPool:
    if _pool is None:
        raise RuntimeError("database pool is not open")
    return _pool


async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None
